"""Remote isolated Neon acceptance; no production data or administrator credentials."""
import concurrent.futures as cf
import hashlib, json, os, re, sys, threading, time
from validator import verify, N, DB, ROLES, EPOCH_RE
from neon_diagnostics import LabConnectionError, safe_connection_category, validate_target, trusted_ca_bundle

OBSERVER = 'xray_lab_observer'
KEYS = {ROLES[0]:'XRAY_NEON_A', ROLES[1]:'XRAY_NEON_B', OBSERVER:'XRAY_NEON_OBSERVER'}
PAYLOAD = 'synthetic-remote-race-v1'
HOST_RE = re.compile(r'ep-[a-z0-9-]+(?:\.[a-z0-9-]+)+\.neon\.tech\Z')

def connection_options(raw, role):
    from psycopg.conninfo import conninfo_to_dict
    if not raw: raise ValueError('MISSING_LAB_SECRET')
    if not raw.startswith(('postgresql://','postgres://')): raise ValueError('RAW_POSTGRES_URI_REQUIRED')
    d=conninfo_to_dict(raw)
    if set(d)-{'host','port','dbname','user','password','sslmode','channel_binding','sslrootcert'}:
        raise ValueError('UNEXPECTED_CONNECTION_OPTION')
    host=d.get('host','')
    if not HOST_RE.fullmatch(host) or '-pooler.' in host or d.get('port','5432')!='5432':
        raise ValueError('DIRECT_NEON_ENDPOINT_REQUIRED')
    if d.get('dbname')!=DB or d.get('user')!=role or not d.get('password'):
        raise ValueError('WRONG_LAB_IDENTITY')
    channel=validate_target(host,d['password'],d.get('channel_binding','prefer'))
    return dict(host=host,port=5432,dbname=DB,user=role,password=d['password'],sslmode='verify-full',sslrootcert=trusted_ca_bundle(),channel_binding=channel,connect_timeout=12,application_name='xray-remote-race')

def main():
    import psycopg
    if os.environ.get('GITHUB_ACTIONS')!='true' or os.environ.get('XRAY_REMOTE_LAB')!='1':
        raise RuntimeError('MANUAL_LAB_ONLY')
    mode=os.environ.get('XRAY_MODE','race')
    if mode not in ('preflight','race'): raise ValueError('INVALID_MODE')
    epoch=os.environ.get('XRAY_TEST_EPOCH','')
    if mode=='race' and not EPOCH_RE.fullmatch(epoch): raise ValueError('INVALID_TEST_EPOCH')
    if any(os.environ.get(k) for k in ('PGSERVICE','PGHOSTADDR','PGOPTIONS','PGPASSWORD')):
        raise ValueError('UNEXPECTED_ENVIRONMENT_OVERRIDE')
    options={}
    checks=[]
    for r in KEYS:
        try:
            options[r]=connection_options(os.environ.get(KEYS[r],''),r)
        except Exception as e:
            checks.append({'role':r,'stage':'OPTIONS','pass':False,'category':safe_connection_category(e)})
    def connect(role):
        try:
            return psycopg.connect(**options[role])
        except psycopg.OperationalError as error:
            raise LabConnectionError(role,'CONNECT',safe_connection_category(error),psycopg.pq.version()) from None
    for r in KEYS:
        if r not in options:
            continue
        try:
            with connect(r) as c:
                db,login,version,pid=c.execute("SELECT current_database(),session_user,current_setting('server_version'),pg_backend_pid()").fetchone()
                tls=c.pgconn.ssl_in_use
                ok=(db==DB and login==r and version.startswith('17.') and tls is True)
                checks.append({'role':r,'stage':'IDENTITY_TLS','pass':ok,'server_major':version.split('.')[0],'backend':pid,'tls':bool(tls)})
        except LabConnectionError as e:
            checks.append({'pass':False,**e.proof()})
        except Exception as e:
            checks.append({'role':r,'stage':'IDENTITY_TLS','pass':False,'category':safe_connection_category(e)})
    preflight_ok=len(checks)==3 and all(x['pass'] for x in checks)
    print(json.dumps({'scope':'REMOTE_NEON_CONNECTION_PREFLIGHT_ONLY','pass':preflight_ok,'libpq_version':psycopg.pq.version(),'checks':checks}),flush=True)
    if not preflight_ok or mode=='preflight':
        return 0 if preflight_ok else 2
    with connect(OBSERVER) as c:
        db,role,version,observer_pid=c.execute("SELECT current_database(),session_user,current_setting('server_version'),pg_backend_pid()").fetchone()
        if db!=DB or role!=OBSERVER or not version.startswith('17.'):
            raise RuntimeError('OBSERVER_IDENTITY_MISMATCH')
        pre=c.execute("SELECT verdict, observed_at, valid_until FROM xray_observer_lab.observe(%s)",(epoch,)).fetchone()
        if pre[0]!='NOT_OBSERVED' or pre[2] is None or (pre[2]-pre[1]).total_seconds()<180:
            raise RuntimeError('ADMISSION_NOT_READY')
    connected=threading.Barrier(N,timeout=35)
    armed=threading.Barrier(N,timeout=35)
    pids={}
    attempts={}
    lock=threading.Lock()
    def worker(i):
        try:
            with connect(ROLES[i%2]) as c:
                c.execute("SET LOCAL statement_timeout='45s'")
                db,role,pid=c.execute('SELECT current_database(),session_user,pg_backend_pid()').fetchone()
                with lock: pids[i]=pid
                connected.wait()
                start=c.execute('SELECT clock_timestamp()').fetchone()[0]
                armed.wait()
                verdict,token,attempt,expiry,deadline=c.execute('SELECT * FROM xray_fenced_lab.claim(%s,120)',(epoch,)).fetchone()
                if verdict=='CLAIMED':
                    c.execute('SELECT pg_sleep(4)')
                end,pid_end=c.execute('SELECT clock_timestamp(),pg_backend_pid()').fetchone()
                c.commit()
                if verdict=='CLAIMED' and attempt is not None:
                    with lock: attempts[i]=attempt
                return dict(worker=i,epoch=epoch,db=db,role=role,pid=pid,pid_end=pid_end,verdict=verdict,token=token,attempt_present=attempt is not None,expiry=expiry.isoformat() if expiry else None,deadline=deadline.isoformat() if deadline else None,start=start.isoformat(),end=end.isoformat())
        except Exception as e:
            connected.abort();armed.abort()
            result=dict(worker=i,error=type(e).__name__)
            if isinstance(e,LabConnectionError): result.update(e.proof())
            return result
    max_waiters=0
    with connect(OBSERVER) as monitor, cf.ThreadPoolExecutor(max_workers=N) as pool:
        monitor.autocommit=True
        fs=[pool.submit(worker,i) for i in range(N)]
        until=time.monotonic()+65
        while not all(f.done() for f in fs) and time.monotonic()<until:
            with lock: known=list(pids.values())
            if known:
                n=monitor.execute("SELECT count(DISTINCT pid) FROM pg_locks WHERE NOT granted AND pid=ANY(%s)",(known,)).fetchone()[0]
                max_waiters=max(max_waiters,n)
            time.sleep(.08)
        rows=[f.result(timeout=60) for f in fs]
    verdict=verify(rows,epoch)
    if not verdict['pass'] or max_waiters<1 or len(attempts)!=1:
        print(json.dumps({'pass':False,'scope':'REMOTE_NEON_LAB_ONLY','race':verdict,'max_lock_waiters':max_waiters,'rows':rows}))
        return 1
    i=verdict['winner']
    with connect(ROLES[i%2]) as c:
        final=c.execute("SELECT xray_fenced_lab.advance(%s,%s,%s,'finish',NULL,%s)",(epoch,1,attempts[i],PAYLOAD)).fetchone()[0]
        c.commit()
    with connect(OBSERVER) as c:
        obs=c.execute("SELECT verdict,epoch,observed_at,valid_until,fence,payload_sha256,backend,observer FROM xray_observer_lab.observe(%s)",(epoch,)).fetchone()
    observed=(obs[0]=='OBSERVED_IN_WINDOW' and obs[1]==epoch and obs[2]<obs[3] and obs[4]==1 and obs[5]==hashlib.sha256(PAYLOAD.encode()).hexdigest() and obs[6] not in pids.values() and obs[7]==OBSERVER)
    receipt_ok=False
    receipt_status='NOT_ATTEMPTED'
    receipt_reader_pid=None
    if final=='COMMITTED' and observed:
        with connect(OBSERVER) as c:
            receipt_status=c.execute("SELECT xray_receipt_lab.record_observation(%s)",(epoch,)).fetchone()[0]
            c.commit()
        with connect(OBSERVER) as c:
            receipt_reader_pid=c.execute("SELECT pg_backend_pid()").fetchone()[0]
            stored=c.execute("SELECT epoch,fence,payload_sha256,observed_at,valid_until,observer_backend,observer_role FROM xray_receipt_lab.read_receipt(%s)",(epoch,)).fetchall()
        receipt_ok=(receipt_status in ('RECORDED_IN_TRANSACTION','ALREADY_RECORDED') and len(stored)==1 and stored[0][0]==epoch and stored[0][1]==1 and stored[0][2]==obs[5] and stored[0][3]<stored[0][4] and stored[0][4]==obs[3] and stored[0][5]!=receipt_reader_pid and stored[0][6]==OBSERVER)
    ok=bool(final=='COMMITTED' and observed and receipt_ok)
    print(json.dumps({'pass':ok,'scope':'REMOTE_NEON_LAB_ONLY','server_version':version,'max_lock_waiters':max_waiters,'race':verdict,'rows':rows,'commit_verdict':final,'independent_observer':observed,'observer_pid':obs[6],'observed_at':obs[2].isoformat(),'valid_until':obs[3].isoformat() if obs[3] else None,'payload_sha256':obs[5],'receipt_status':receipt_status,'receipt_readback':receipt_ok,'receipt_reader_pid':receipt_reader_pid},indent=2))
    return 0 if ok else 1

if __name__=='__main__':
    try: sys.exit(main())
    except LabConnectionError as exc:
        print(json.dumps({'pass':False,'scope':'REMOTE_NEON_LAB_ONLY',**exc.proof()}))
        sys.exit(2)
    except Exception as exc:
        # Never emit exception messages, DSNs, passwords or attempt IDs.
        print(json.dumps({'pass':False,'scope':'REMOTE_NEON_LAB_ONLY','error_type':type(exc).__name__}))
        sys.exit(2)
