"""Offline, read-only completion diagnostic. Never a production lease or release.
Checks synthetic normalized run/job/scan witnesses against actual disposable
local Git records. Cannot verify remote actors, data rights or device receipt.
"""
import re
from datetime import datetime
from local_shared_epoch import SharedLocalEpoch, Hold
import fallback_source_provenance as provenance
import local_epoch_recovery as lr


def require(ok, code):
    if not ok:
        raise Hold(code)


def integer(value, expected):
    return type(value) is int and value == expected


def digest(value):
    return isinstance(value, str) and re.fullmatch('[0-9a-f]{64}', value) is not None


def instant(value):
    return lr.utc(datetime.fromisoformat(value.replace('Z', '+00:00')))


def audit(authority, day, evidence, *, cutoff, observed, scope_sha, policy_sha):
    result = {'state': 'LOCAL_COMPLETION_HOLD', 'production_authority': False,
              'source_authority': False, 'dispatch': False, 'sheet_writes': 0,
              'orders': False, 'device_ack': 'UNKNOWN', 'evidence_kind': 'SYNTHETIC_ONLY'}
    try:
        require(type(authority) is SharedLocalEpoch, 'NOT_LOCAL_AUTHORITY')
        require(digest(scope_sha) and digest(policy_sha), 'EXPECTED_PINS_INVALID')
        require(isinstance(evidence, (tuple, list)) and len(evidence) == 7, 'WITNESSES_MISSING')
        parent, parent_witness, child, child_witness, jobs, scan, lock = evidence
        require(all(isinstance(x, dict) for x in (parent, parent_witness, child, child_witness, scan, lock)) and isinstance(jobs, list) and all(isinstance(j, dict) for j in jobs), 'WITNESS_SHAPE_INVALID')
        # Read local records rather than promote caller-supplied lock flags.
        snapshot = tuple(authority.read(day, s) for s in ('owner','child','seal'))
        (po, p), (co, c), (so, s) = snapshot
        require(p.get('kind') == 'RECOVERY' and type(p.get('run_id')) is int and type(c.get('run_id')) is int and p['run_id'] != c['run_id'], 'RECOVERY_OWNER_INVALID')
        pid, cid = p['run_id'], c['run_id']
        require(integer(c.get('parent_id'), pid) and c.get('parent_oid') == po and s.get('owner_oid') == po and s.get('child_oid') == co and integer(s.get('run_id'), cid), 'LOCAL_RECORD_BINDING_INVALID')
        def run_index(rid):
            return authority.git('rev-parse','--verify','refs/omega-offline-lab/run/'+str(rid)).decode().strip()
        require(run_index(pid) == po and run_index(cid) == co, 'RUN_INDEX_BINDING_INVALID')
        require(integer(parent.get('id'), pid) and integer(child.get('id'), cid) and parent.get('head_sha') == child.get('head_sha') == authority.pin, 'SOURCE_RUN_PIN_MISMATCH')
        require(instant(parent['created_at']) == instant(p['created_at']) and instant(child['created_at']) == instant(c['created_at']), 'SOURCE_CREATED_TIME_MISMATCH')
        require(instant(p['created_at']) <= instant(p['observed_at']) <= instant(c['created_at']) <= instant(c['observed_at']) <= instant(child['updated_at']) <= instant(s['observed_at']) <= instant(observed), 'LOCAL_COMPLETION_TIME_INVALID')
        # JSON bools and floats are not integer receipt fields.
        require(all(integer(x.get('run_attempt'), 1) for x in (parent, child, *jobs)), 'RUN_ATTEMPT_TYPE_INVALID')
        require(integer(parent_witness.get('parent_run_id'),pid) and integer(child_witness.get('parent_run_id'),pid) and integer(child_witness.get('child_run_id'),cid) and all(integer(j.get('run_id'),cid) for j in jobs) and integer(scan.get('run_id'),cid) and integer(lock.get('owner_run_id'),cid), 'RUN_ID_TYPE_OR_BINDING_INVALID')
        require(integer(parent_witness.get('writes'),0) and integer(parent_witness.get('orders'),0), 'PARENT_SIDE_EFFECT_COUNT_INVALID')
        require(all(integer(scan.get(k),v) for k,v in {'requested':477,'processed':477,'valid':477,'missing':0,'invalid':0}.items()), 'SCAN_COUNTS_INVALID')
        require(scan.get('scope_sha') == scope_sha and scan.get('policy_sha') == policy_sha, 'SCAN_PINS_MISMATCH')
        # Legacy contract is invoked with supplied synthetic witnesses only.
        old = provenance.attest(*evidence, expected_asof=day, official_cutoff=cutoff, observed_at=observed, expected_scope_sha=scope_sha, expected_policy_sha=policy_sha)
        require(old.get('state') == 'RECOVERY_CHAIN_PROVEN_READ_ONLY' and old.get('parent_child_proven') is True and old.get('ab_release_authorized') is False, 'SOURCE_CONTRACT_'+str(old.get('stage')))
        require(snapshot == tuple(authority.read(day, k) for k in ('owner','child','seal')) and run_index(pid) == po and run_index(cid) == co, 'LOCAL_READBACK_DRIFT')
        return {**result, 'state':'LOCAL_SYNTHETIC_COMPLETION_CONSISTENT','reason':'LOCAL_RECORDS_AND_SYNTHETIC_WITNESSES_MATCH'}
    except Exception as exc:
        return {**result, 'reason':str(exc) if isinstance(exc,Hold) else 'LOCAL_EVIDENCE_UNVERIFIED'}
