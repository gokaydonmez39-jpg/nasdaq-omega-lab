"""One-shot ephemeral PostgreSQL CI. Never accepts external connection strings."""
import concurrent.futures as cf
import os, json, threading, time, uuid, sys
from pathlib import Path
from validator import verify, N, DB, ROLES

HOST, PORT = '127.0.0.1', 55432
OWNER='xray_lab_owner'

def connect(role):
    import psycopg
    return psycopg.connect(host=HOST,port=PORT,dbname=DB,user=role,sslmode='disable',connect_timeout=10,application_name='xray-ci-ephemeral')

def main():
    if os.environ.get('XRAY_EPHEMERAL_CI')!='1' or os.environ.get('GITHUB_ACTIONS')!='true':
        raise RuntimeError('EPHEMERAL_CI_ONLY')
    if os.environ.get('PGSERVICE') or os.environ.get('PGHOSTADDR') or os.environ.get('PGOPTIONS'):
        raise RuntimeError('UNEXPECTED_CONNECTION_OVERRIDE')
    with connect('postgres') as c:
        version, fresh = c.execute("SELECT current_setting('server_version'), NOT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname LIKE 'xray_%') AND NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname LIKE 'xray_lab_%')").fetchone()
        if not version.startswith('17.') or not fresh: raise RuntimeError('EXPECTED_FRESH_PG17')
        for role in (OWNER, *ROLES):
            # Fixed lab identifiers only.
            c.execute(f'CREATE ROLE {role} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOBYPASSRLS')
        c.execute(f'ALTER DATABASE nasdaq_lab OWNER TO {OWNER}')
    epoch='lab-fenced-race-'+uuid.uuid4().hex
    with connect(OWNER) as c:
        c.execute(Path(__file__).with_name('schema.sql').read_text(), prepare=False)
        c.execute("INSERT INTO xray_fenced_lab.admission VALUES (%s,clock_timestamp(),clock_timestamp()+interval '5 minutes')",(epoch,))
    connected=threading.Barrier(N,timeout=30); armed=threading.Barrier(N,timeout=30)
    def worker(i):
        try:
            with connect(ROLES[i%2]) as c:
                c.execute("SET LOCAL statement_timeout='40s'")
                db,role,pid=c.execute('SELECT current_database(),session_user,pg_backend_pid()').fetchone()
                connected.wait(); start=c.execute('SELECT clock_timestamp()').fetchone()[0]; armed.wait()
                verdict,token,present,expiry,deadline=c.execute('SELECT verdict,token,attempt_id IS NOT NULL,expiry,deadline FROM xray_fenced_lab.claim(%s,120)',(epoch,)).fetchone()
                if verdict=='CLAIMED': c.execute('SELECT pg_sleep(3)')
                end,pid_end=c.execute('SELECT clock_timestamp(),pg_backend_pid()').fetchone(); c.commit()
                return dict(worker=i,epoch=epoch,db=db,role=role,pid=pid,pid_end=pid_end,verdict=verdict,token=token,attempt_present=present,expiry=expiry.isoformat() if expiry else None,deadline=deadline.isoformat() if deadline else None,start=start.isoformat(),end=end.isoformat())
        except Exception as e:
            connected.abort(); armed.abort(); return dict(worker=i,error=type(e).__name__)
    max_waiters=0
    with cf.ThreadPoolExecutor(max_workers=N) as pool, connect('postgres') as monitor:
        monitor.autocommit=True
        fs=[pool.submit(worker,i) for i in range(N)]
        until=time.monotonic()+55
        while not all(f.done() for f in fs) and time.monotonic()<until:
            n=monitor.execute("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND usename IN ('xray_lab_a','xray_lab_b') AND wait_event_type='Lock' AND application_name='xray-ci-ephemeral'").fetchone()[0]
            max_waiters=max(max_waiters,n); time.sleep(.05)
        rows=[f.result(timeout=55) for f in fs]
    verdict=verify(rows,epoch)
    with connect(OWNER) as c:
        stored=c.execute('SELECT principal,fence,state,payload IS NULL,expires_at<=a.deadline,a.deadline FROM xray_fenced_lab.lease l JOIN xray_fenced_lab.admission a USING(epoch) WHERE epoch=%s',(epoch,)).fetchall()
    winner=verdict.get('winner'); expected='principal-a' if winner is not None and winner%2==0 else 'principal-b'
    readback=(len(stored)==1 and stored[0][:5]==(expected,1,'running',True,True) and stored[0][5].isoformat()==verdict.get('deadline'))
    ok=bool(verdict['pass'] and readback and max_waiters>=1)
    print(json.dumps({'pass':ok,'scope':'EPHEMERAL_PG17_CI_ONLY','server_version':version,'max_lock_waiters':max_waiters,'independent_readback':readback,'race':verdict,'rows':rows},indent=2))
    return 0 if ok else 1
if __name__=='__main__':
    try: sys.exit(main())
    except Exception as e: print(json.dumps({'pass':False,'error':type(e).__name__})); sys.exit(2)
