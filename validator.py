"""One-shot, synthetic-only race acceptance for the actual xray_fenced_lab engine."""
import concurrent.futures as cf
import json, os, re, sys, threading
from datetime import datetime
N=16
DB='nasdaq_lab'
ROLES=('xray_lab_a','xray_lab_b')
EPOCH_RE=re.compile(r'lab-fenced-race-[a-z0-9-]{1,48}\Z')

def ts(value):
    v=datetime.fromisoformat(value)
    if v.tzinfo is None or v.utcoffset() is None: raise ValueError('NAIVE_CLOCK')
    return v

def verify(rows,epoch):
    def fail(reason): return {'pass':False,'reason':reason}
    if not isinstance(epoch,str) or not EPOCH_RE.fullmatch(epoch): return fail('INVALID_EPOCH')
    try:
        if len(rows)!=N or {r.get('worker') for r in rows}!=set(range(N)) or any(type(r.get('worker')) is not int for r in rows): return fail('INCOMPLETE_OR_DUPLICATE_WORKER')
        if any(r.get('error') for r in rows): return fail('WORKER_ERROR')
        if any(r['role']!=ROLES[r['worker']%2] or r['db']!=DB or r['epoch']!=epoch for r in rows): return fail('IDENTITY_MISMATCH')
        if any(type(r['pid']) is not int or r['pid']<=0 or r['pid_end']!=r['pid'] for r in rows) or len({r['pid'] for r in rows})!=N: return fail('BACKEND_NOT_INDEPENDENT')
        wins=[r for r in rows if r['verdict']=='CLAIMED']
        if len(wins)!=1 or type(wins[0]['token']) is not int or wins[0]['token']!=1 or wins[0]['attempt_present'] is not True: return fail('OWNERSHIP_INVARIANT')
        if any(r['verdict']!='BUSY' or r['token'] is not None or r['attempt_present'] is not False for r in rows if r is not wins[0]): return fail('LOSER_INVARIANT')
        starts=[ts(r['start']) for r in rows]; ends=[ts(r['end']) for r in rows]; deadlines=[ts(r['deadline']) for r in rows]; expiries=[ts(r['expiry']) for r in rows]
        if len(set(deadlines))!=1 or any(not a<=b<d or not b<e<=d for a,b,d,e in zip(starts,ends,deadlines,expiries)): return fail('CLOCK_OR_WINDOW_INVALID')
        overlap=(min(ends)-max(starts)).total_seconds()
        if overlap<=0: return fail('NO_COMMON_OVERLAP')
        return {'pass':True,'scope':'RACE_ONLY_PENDING_INDEPENDENT_READBACK','backends':N,'overlap_seconds':overlap,'claimed':1,'busy':15,'winner':wins[0]['worker'],'deadline':wins[0]['deadline']}
    except (KeyError,TypeError,ValueError,AttributeError): return fail('INVALID_EVIDENCE')
