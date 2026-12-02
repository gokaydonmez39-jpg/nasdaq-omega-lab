"""Remote isolated Neon acceptance; no production data or administrator credentials."""
import concurrent.futures as cf
import hashlib, json, os, re, sys, threading, time
from validator import verify, N, DB, ROLES, EPOCH_RE

OBSERVER = 'xray_lab_observer'
KEYS = {ROLES[0]:'XRAY_NEON_A', ROLES[1]:'XRAY_NEON_B', OBSERVER:'XRAY_NEON_OBSERVER'}
PAYLOAD = 'synthetic-remote-race-v1'
HOST_RE = re.compile(r'ep-[a-z0-9-]+(?:\.[a-z0-9-]+)+\.neon\.tech\Z')

def connection_options(raw, role):
    from psycopg.conninfo import conninfo_to_dict
    if not raw: raise ValueError('MISSING_LAB_SECRET')
    d=conninfo_to_dict(raw)
    if set(d)-{'host','port','dbname','user','password','sslmode','channel_binding','sslrootcert'}:
        raise ValueError('UNEXPECTED_CONNECTION_OPTION')
    host=d.get('host','')
    if not HOST_RE.fullmatch(host) or '-pooler.' in host or d.get('port','5432')!='5432':
        raise ValueError('DIRECT_NEON_ENDPOINT_REQUIRED')
    if d.get('dbname')!=DB or d.get('user')!=role or not d.get('password'):
        raise ValueError('WRONG_LAB_IDENTITY')
    return dict(host=host,port=5432,dbname=DB,user=role,password=d['password'],sslmode='verify-full',sslrootcert='system',connect_timeout=12,application_name='xray-remote-race')

def main():
    import psycopg
    if os.environ.get('GITHUB_ACTIONS')!='true' or os.environ.get('XRAY_REMOTE_LAB')!='1':
        raise RuntimeError('MANUAL_LAB_ONLY')
    epoch=os.environ.get('XRAY_TEST_EPOCH','')
    if not EPOCH_RE.fullmatch(epoch): raise ValueError('INVALID_TEST_EPOCH')
    if any(os.environ.get(k) for k in ('PGSERVICE','PGHOSTADDR','PGOPTIONS','PGPASSWORD')):
        raise ValueError('UNEXPECTED_ENVIRONMENT_OVERRIDE')
    options={r:connection_options(os.environ.get(KEYS[r],''),r) for r in KEYS}
    if len({v['host'] for v in options.values()})!=1: raise ValueError('MIXED_ENDPOINTS')
    def connect(role): return psycopg.connect(**options[role])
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
            return dict(worker=i,error=type(e).__name__)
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
        print(json.dumps(dict(pass_=False,scope='REMOTE_NEON_LAB',race=verdict,max_lock_waiters=max_waiters,rows=rows)))
        return 1
    i=verdict['winner']
    with connect(ROLES[i%2]) as c:
        final=c.execute("SELECT xray_fenced_lab.advance(%s,%s,%s,'finish',NULL,%s)",(epoch,1,attempts[i],PAYLOAD)).fetchone()[0]
        c.commit()
    with connect(OBSERVER) as c:
        obs=c.execute("SELECT verdict,epoch,observed_at,valid_until,fence,payload_sha256,backend,observer FROM xray_observer_lab.observe(%s)",(epoch,)).fetchone()
    observed=(obs[0]=='OBSERVED_IN_WINDOW' and obs[1]==epoch and obs[2]<obs[3] and obs[4]==1 and obs[5]==hashlib.sha256(PAYLOAD.encode()).hexdigest() and obs[6] not in pids.values() and obs[7]==OBSERVER)
    ok=bool(final=='COMMITTED' and observed)
    print(json.dumps({'pass':ok,'scope':'REMOTE_NEON_LAB_ONLY','server_version':version,'max_lock_waiters':max_waiters,'race':verdict,'rows':rows,'commit_verdict':final,'independent_observer':observed,'observer_pid':obs[6],'observed_at':obs[2].isoformat(),'valid_until':obs[3].isoformat() if obs[3] else None,'payload_sha256':obs[5]},indent=2))
    return 0 if ok else 1

if __name__=='__main__':
    try: sys.exit(main())
    except Exception as exc:
        # Never emit exception messages, DSNs, passwords or attempt IDs.
        print(json.dumps({'pass':False,'scope':'REMOTE_NEON_LAB_ONLY','error_type':type(exc).__name__}))
        sys.exit(2)
