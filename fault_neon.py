"""One synthetic admitted epoch; remote fault/receipt acceptance, not production."""
import concurrent.futures as cf
import hashlib
import json
import os
import re
import subprocess
import sys
import threading
import time
from datetime import datetime
from race_neon import connection_options, KEYS, OBSERVER, DB, ROLES, LabConnectionError, safe_connection_category

A, B = ROLES
BODY = 'synthetic-fault-receipt-v1'
EPOCH = re.compile(r'lab-fenced-race-[a-f0-9]{32}\Z')
CRASH_EXIT = 73

def require(condition, label):
    if not condition:
        raise RuntimeError(label)

def proof_overlap(rows):
    if len(rows)!=2 or {r['worker'] for r in rows}!={0,1} or len({r['pid'] for r in rows})!=2:
        return False,0
    if sorted(r['verdict'] for r in rows)!=['ALREADY_RECORDED','RECORDED_IN_TRANSACTION']:
        return False,0
    starts=[datetime.fromisoformat(r['start']) for r in rows]
    ends=[datetime.fromisoformat(r['end']) for r in rows]
    if any(s.tzinfo is None or e.tzinfo is None or e<s for s,e in zip(starts,ends)):
        return False,0
    overlap=(min(ends)-max(starts)).total_seconds()
    return overlap>0,overlap

def context():
    import psycopg
    require(os.environ.get('GITHUB_ACTIONS')=='true' and os.environ.get('XRAY_REMOTE_LAB')=='1' and os.environ.get('XRAY_MODE')=='fault','LAB_ONLY')
    epoch=os.environ.get('XRAY_TEST_EPOCH','')
    require(bool(EPOCH.fullmatch(epoch)),'BAD_EPOCH')
    require(not any(os.environ.get(k) for k in ('PGSERVICE','PGHOSTADDR','PGOPTIONS','PGPASSWORD')),'ENV_OVERRIDE')
    options={r:connection_options(os.environ.get(KEYS[r],''),r) for r in KEYS}
    def connect(role):
        try:
            c=psycopg.connect(**options[role])
        except psycopg.OperationalError as e:
            raise LabConnectionError(role,'CONNECT',safe_connection_category(e),psycopg.pq.version()) from None
        try:
            db,login,version=c.execute("SELECT current_database(),session_user,current_setting('server_version')").fetchone()
            require(db==DB and login==role and version.startswith('17.') and c.pgconn.ssl_in_use is True,'IDENTITY_TLS')
            c.execute("SET statement_timeout='35s'")
            c.execute("SET lock_timeout='30s'")
            c.commit()
            return c
        except BaseException:
            c.close()
            raise
    return epoch,connect

def claim(c,k,ttl):
    return c.execute('SELECT * FROM xray_fenced_lab.claim(%s,%s)',(k,ttl)).fetchone()

def finish(c,k,tok,attempt,body):
    return c.execute("SELECT xray_fenced_lab.advance(%s,%s,%s,'finish',NULL,%s)",(k,tok,attempt,body)).fetchone()[0]

def crash_child():
    k,connect=context()
    c=connect(A)
    result=claim(c,k,120)
    require(result[0]=='CLAIMED' and result[1]==1 and result[2] is not None,'CHILD_CLAIM')
    pid=c.execute('SELECT pg_backend_pid()').fetchone()[0]
    # Intentional process exit: no commit, no context manager cleanup.
    # The only child output contains non-secret evidence, not an attempt ID.
    print(json.dumps({'pid':pid,'verdict':result[0],'fence':result[1]}),flush=True)
    os._exit(CRASH_EXIT)

def main():
    k,connect=context()
    checks=[]
    def passed(label,**detail):
        checks.append({'test':label,'pass':True,**detail})
        print(json.dumps(checks[-1]),flush=True)
    def observe():
        with connect(OBSERVER) as c:
            return c.execute('SELECT * FROM xray_observer_lab.observe(%s)',(k,)).fetchone()
    def read_receipt():
        with connect(OBSERVER) as c:
            pid=c.execute('SELECT pg_backend_pid()').fetchone()[0]
            rows=c.execute('SELECT * FROM xray_receipt_lab.read_receipt(%s)',(k,)).fetchall()
            return pid,rows
    def record(c):
        return c.execute('SELECT xray_receipt_lab.record_observation(%s)',(k,)).fetchone()[0]

    o=observe()
    require(o[0]=='NOT_OBSERVED' and o[3] is not None and (o[3]-o[2]).total_seconds()>=180,'ADMISSION_NOT_READY')
    require(read_receipt()[1]==[],'EXISTING_RECEIPT')
    passed('fresh_admission')
    # No shell, no arguments containing credentials, no child stderr logging.
    child=subprocess.run([sys.executable,__file__,'--crash-child'],capture_output=True,text=True,timeout=40,check=False)
    require(child.returncode==CRASH_EXIT,'CHILD_DID_NOT_CRASH')
    child_proof=json.loads(child.stdout)
    require(child_proof['verdict']=='CLAIMED' and child_proof['fence']==1,'CHILD_PROOF')
    with connect(B) as c:
        b=claim(c,k,20)
        bpid=c.execute('SELECT pg_backend_pid()').fetchone()[0]
        require(b[0]=='CLAIMED' and b[1]==1 and b[2] is not None and bpid!=child_proof['pid'],'CRASH_ROLLBACK_FAILED')
        c.commit()
    passed('uncommitted_process_crash_rollback',child_pid=child_proof['pid'],new_pid=bpid,fence=b[1])
    with connect(A) as c:
        busy=claim(c,k,120)
        require(busy[0]=='BUSY' and busy[1] is None and busy[2] is None,'EARLY_TAKEOVER')
    passed('lease_busy_before_expiry')
    # Wait on the database clock, not a guessed host clock.
    limit=time.monotonic()+32
    with connect(OBSERVER) as c:
        c.autocommit=True
        while not c.execute('SELECT clock_timestamp()>=%s',(b[3],)).fetchone()[0]:
            require(time.monotonic()<limit,'EXPIRY_WAIT_TIMEOUT')
            time.sleep(.25)
    with connect(A) as c:
        a=claim(c,k,120)
        require(a[0]=='CLAIMED' and a[1]==2 and a[2] is not None,'TAKEOVER_FAILED')
        c.commit()
    passed('expiry_takeover',fence=a[1])
    with connect(B) as c:
        require(finish(c,k,b[1],b[2],BODY)=='STALE','STALE_OWNER_ACCEPTED')
    passed('stale_old_owner_denied')
    with connect(OBSERVER) as c:
        require(record(c)=='NOT_RECORDED','PRECOMMIT_RECEIPT')
    passed('receipt_before_terminal_denied')
    with connect(A) as c:
        require(finish(c,k,a[1],a[2],BODY)=='COMMITTED','TERMINAL_COMMIT_FAILED')
        c.commit()
    with connect(A) as c:
        require(finish(c,k,a[1],a[2],BODY)=='IDEMPOTENT','IDEMPOTENCY_FAILED')
        require(finish(c,k,a[1],a[2],BODY+'-conflict')=='CONFLICT','CONFLICT_NOT_REJECTED')
    passed('terminal_commit_idempotency_conflict')
    o=observe()
    digest=hashlib.sha256(BODY.encode()).hexdigest()
    require(o[0]=='OBSERVED_IN_WINDOW' and o[4]==2 and o[5]==digest and o[2]<o[3],'OBSERVATION_FAILED')
    passed('independent_terminal_observation',fence=o[4],hash=digest)
    # Receipt transaction must not be visible until it commits; roll it back.
    with connect(OBSERVER) as c:
        writer_pid=c.execute('SELECT pg_backend_pid()').fetchone()[0]
        require(record(c)=='RECORDED_IN_TRANSACTION','RECEIPT_FIRST_WRITE')
        reader_pid,rows=read_receipt()
        require(reader_pid!=writer_pid and not rows,'UNCOMMITTED_RECEIPT_VISIBLE')
        c.rollback()
    require(not read_receipt()[1],'ROLLED_BACK_RECEIPT_VISIBLE')
    passed('receipt_isolation_rollback',writer_pid=writer_pid,reader_pid=reader_pid)
    # Two real sessions. Hold the winner transaction open to force contention.
    barrier=threading.Barrier(2,timeout=20)
    pids={}
    lock=threading.Lock()
    def recorder(i):
        try:
            with connect(OBSERVER) as c:
                c.execute("SET LOCAL statement_timeout='25s'")
                pid,start=c.execute('SELECT pg_backend_pid(),clock_timestamp()').fetchone()
                with lock: pids[i]=pid
                barrier.wait()
                v=record(c)
                if v=='RECORDED_IN_TRANSACTION':
                    c.execute('SELECT pg_sleep(3)')
                end=c.execute('SELECT clock_timestamp()').fetchone()[0]
                c.commit()
                return {'worker':i,'pid':pid,'verdict':v,'start':start.isoformat(),'end':end.isoformat()}
        except BaseException:
            barrier.abort()
            raise
    max_waiters=0
    with connect(OBSERVER) as m, cf.ThreadPoolExecutor(max_workers=2) as pool:
        m.autocommit=True
        tasks=[pool.submit(recorder,i) for i in range(2)]
        until=time.monotonic()+40
        while not all(t.done() for t in tasks) and time.monotonic()<until:
            with lock: ids=list(pids.values())
            if ids:
                n=m.execute('SELECT count(DISTINCT pid) FROM pg_locks WHERE NOT granted AND pid=ANY(%s)',(ids,)).fetchone()[0]
                max_waiters=max(max_waiters,n)
            time.sleep(.05)
        rows=[t.result(timeout=30) for t in tasks]
    ok,overlap=proof_overlap(rows)
    require(ok and max_waiters>=1,'RECEIPT_RACE_FAILED')
    passed('real_receipt_race',rows=rows,overlap_seconds=overlap,max_lock_waiters=max_waiters)
    pid,stored=read_receipt()
    require(len(stored)==1,'RECEIPT_COUNT')
    r=stored[0]
    require(r[0]==k and r[1]==2 and r[2]==digest and r[3]<r[4] and r[5]!=pid and r[6]==OBSERVER,'RECEIPT_READBACK_FAILED')
    passed('independent_durable_receipt',reader_pid=pid,recorder_pid=r[5],hash=digest,fence=r[1])
    print(json.dumps({'scope':'REMOTE_NEON_FAULT_LAB_ONLY','pass':True,'epoch':k,'checks':checks,'total':len(checks)},indent=2))
    return 0

if __name__=='__main__':
    try:
        if sys.argv[1:]==['--crash-child']:
            crash_child()
        else:
            sys.exit(main())
    except LabConnectionError as e:
        print(json.dumps({'scope':'REMOTE_NEON_FAULT_LAB_ONLY','pass':False,**e.proof()}))
        sys.exit(2)
    except Exception as e:
        # Only fixed labels authored in this module may be emitted.
        labels={'LAB_ONLY','BAD_EPOCH','ENV_OVERRIDE','IDENTITY_TLS','ADMISSION_NOT_READY','EXISTING_RECEIPT','CHILD_DID_NOT_CRASH','CHILD_PROOF','CHILD_CLAIM','CRASH_ROLLBACK_FAILED','EARLY_TAKEOVER','EXPIRY_WAIT_TIMEOUT','TAKEOVER_FAILED','STALE_OWNER_ACCEPTED','PRECOMMIT_RECEIPT','TERMINAL_COMMIT_FAILED','IDEMPOTENCY_FAILED','CONFLICT_NOT_REJECTED','OBSERVATION_FAILED','RECEIPT_FIRST_WRITE','UNCOMMITTED_RECEIPT_VISIBLE','ROLLED_BACK_RECEIPT_VISIBLE','RECEIPT_RACE_FAILED','RECEIPT_COUNT','RECEIPT_READBACK_FAILED'}
        print(json.dumps({'scope':'REMOTE_NEON_FAULT_LAB_ONLY','pass':False,'error_type':type(e).__name__,'reason':str(e) if type(e) is RuntimeError and str(e) in labels else 'UNCLASSIFIED'}))
        sys.exit(2)
