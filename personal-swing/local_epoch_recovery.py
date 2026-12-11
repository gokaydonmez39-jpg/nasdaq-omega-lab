"""Offline single-writer recovery reference implementation.

Only local SQLite state. No GitHub dispatch, provider, Sheet, order or release
capability. Both primary and recovery must cooperate with the SAME ledger.
Input records are synthetic/normalized evidence, not live identity authority.
No retry/reassignment of an ambiguous claim; a crash sacrifices availability.
"""
from datetime import datetime, timezone
import re
import sqlite3
from pathlib import Path
from contextlib import closing
import schedule_failover as sf
import fallback_source_provenance as fp
import daily_job


class RecoveryHold(RuntimeError):
    pass


def need(ok, reason):
    if not ok:
        raise RecoveryHold(reason)


def utc(value):
    need(isinstance(value, datetime) and value.tzinfo is not None and value.utcoffset() is not None,
         'CLOCK_UNVERIFIED')
    return value.astimezone(timezone.utc)


def in_window(asof, now):
    need(daily_job.current_completed_session(utc(now)) == asof, 'EPOCH_WINDOW_CLOSED')


def identity(run, path, event, asof, now):
    need(isinstance(run, dict), 'RUN_MISSING')
    need(type(run.get('id')) is int and 0 < run['id'] < 2**63 and
         run.get('repository') == {'full_name': fp.REPO} and
         run.get('path') == path and run.get('event') == event and
         run.get('head_branch') == 'main' and type(run.get('run_attempt')) is int and
         run['run_attempt'] == 1 and isinstance(run.get('head_sha'), str) and
         re.fullmatch('[0-9a-f]{40}', run['head_sha']) is not None and
         run.get('status') == 'in_progress', 'RUN_IDENTITY_UNVERIFIED')
    try:
        created = utc(datetime.fromisoformat(run['created_at'].replace('Z', '+00:00')))
    except (ValueError, TypeError, KeyError, AttributeError) as exc:
        raise RecoveryHold('RUN_TIME_UNVERIFIED') from None
    in_window(asof, created)
    need(created <= utc(now), 'RUN_FUTURE')
    return run['id'], run['head_sha'], created.isoformat()


class LocalEpochLedger:
    """Durable local compare-and-set, never a production distributed lease."""
    def __init__(self, path):
        self.path = Path(path).resolve()
        with closing(self.connect()) as c:
            c.executescript('''CREATE TABLE IF NOT EXISTS claims (
                asof TEXT PRIMARY KEY, kind TEXT NOT NULL CHECK(kind IN ('PRIMARY','RECOVERY')),
                parent INTEGER NOT NULL UNIQUE, sha TEXT NOT NULL, parent_created TEXT NOT NULL, reserved_at TEXT NOT NULL,
                child INTEGER UNIQUE, state TEXT NOT NULL CHECK(state IN ('RESERVED','CLAIMED','SEALED')),
                CHECK((kind='PRIMARY' AND child IS NULL AND state!='RESERVED') OR
                      (kind='RECOVERY' AND ((child IS NULL AND state='RESERVED') OR
                        (child IS NOT NULL AND state!='RESERVED')))));
                CREATE TRIGGER IF NOT EXISTS no_claim_delete BEFORE DELETE ON claims
                BEGIN SELECT RAISE(ABORT,'IMMUTABLE_EPOCH'); END;''')

    def connect(self):
        c = sqlite3.connect(self.path, timeout=5, isolation_level=None)
        c.execute('PRAGMA synchronous=FULL')
        return c

    def transaction(self, operation):
        c = self.connect()
        try:
            c.execute('BEGIN IMMEDIATE')
            result = operation(c)
            c.execute('COMMIT')
            return result
        except (sqlite3.IntegrityError, sqlite3.OperationalError):
            if c.in_transaction:
                c.execute('ROLLBACK')
            raise RecoveryHold('EPOCH_COLLISION_OR_STORAGE_UNCERTAIN') from None
        except BaseException:
            if c.in_transaction:
                c.execute('ROLLBACK')
            raise
        finally:
            c.close()

    def read(self, asof):
        c = self.connect()
        try:
            return c.execute('SELECT kind,parent,sha,parent_created,reserved_at,child,state FROM claims WHERE asof=?',(asof,)).fetchone()
        finally:
            c.close()

    def reserve_primary(self, asof, run, *, now):
        in_window(asof, now)
        rid, sha, created = identity(run, fp.CHILD_PATH, 'schedule', asof, now)
        def write(c):
            need(c.execute('SELECT 1 FROM claims WHERE parent=? OR child=?',(rid,rid)).fetchone() is None,'RUN_ALREADY_USED')
            c.execute('INSERT INTO claims VALUES (?,?,?,?,?,?,NULL,?)',(asof,'PRIMARY',rid,sha,created,utc(now).isoformat(),'CLAIMED'))
        self.transaction(write)
        return {'state':'LOCAL_PRIMARY_CLAIMED','asof':asof,'run_id':rid,'production_authority':False}

    def reserve_fallback(self, asof, parent, first, second, *, now):
        in_window(asof, now)
        rid, sha, created = identity(parent, fp.PARENT_PATH, 'schedule', asof, now)
        for payload in (first,second):
            need(isinstance(payload,dict) and isinstance(payload.get('workflow_runs'),list) and
                 type(payload.get('total_count')) is int and payload['total_count']==len(payload['workflow_runs']),
                 'LISTING_INCOMPLETE')
            need(sf.decision(now,payload['workflow_runs'])==('DISPATCH_ONE_MISSING_SCHEDULE',asof),'PRIMARY_ABSENCE_UNPROVEN')
        def write(c):
            need(c.execute('SELECT 1 FROM claims WHERE parent=? OR child=?',(rid,rid)).fetchone() is None,'RUN_ALREADY_USED')
            c.execute('INSERT INTO claims VALUES (?,?,?,?,?,?,NULL,?)',(asof,'RECOVERY',rid,sha,created,utc(now).isoformat(),'RESERVED'))
        self.transaction(write)
        return {'state':'LOCAL_RECOVERY_RESERVED_NO_DISPATCH','asof':asof,'parent_id':rid,'production_authority':False}

    def claim_child(self, asof, parent_id, child, *, now):
        in_window(asof,now)
        need(type(parent_id) is int and parent_id>0,'PARENT_ID_UNVERIFIED')
        rid, sha, created = identity(child,fp.CHILD_PATH,'workflow_dispatch',asof,now)
        need(type(child.get('parent_run_id')) is int and child['parent_run_id']==parent_id and
             child.get('requested_asof_et')==asof,'CHILD_REQUEST_BINDING_UNVERIFIED')
        def write(c):
            row=c.execute('SELECT kind,parent,sha,parent_created,reserved_at,child,state FROM claims WHERE asof=?',(asof,)).fetchone()
            need(row is not None and row[0:3]==('RECOVERY',parent_id,sha) and row[5:] == (None,'RESERVED') and
                 rid!=parent_id and datetime.fromisoformat(created)>=datetime.fromisoformat(row[4]),'PARENT_CHILD_BINDING_UNVERIFIED')
            need(c.execute('SELECT 1 FROM claims WHERE parent=? OR child=?',(rid,rid)).fetchone() is None,'RUN_ALREADY_USED')
            n=c.execute("UPDATE claims SET child=?,state='CLAIMED' WHERE asof=? AND state='RESERVED'",(rid,asof)).rowcount
            need(n==1,'EPOCH_COLLISION')
        self.transaction(write)
        return {'state':'LOCAL_CHILD_CLAIMED','asof':asof,'run_id':rid,'production_authority':False}

    def seal(self,asof,run_id,*,now):
        in_window(asof,now)
        need(type(run_id) is int and run_id>0,'RUN_ID_UNVERIFIED')
        def write(c):
            n=c.execute("UPDATE claims SET state='SEALED' WHERE asof=? AND state='CLAIMED' AND ((kind='PRIMARY' AND parent=?) OR (kind='RECOVERY' AND child=?))",(asof,run_id,run_id)).rowcount
            need(n==1,'OWNER_OR_STATE_UNVERIFIED')
        self.transaction(write)
        return {'state':'LOCAL_SEALED_NOT_EOD','asof':asof,'production_authority':False}
