"""Local integration acceptance only: real candidate scan -> file readback -> synthetic epoch chain.
No live transport, production authority, or historical market replay. Fixtures are fabricated.
"""
import copy, hashlib, io, json, os, shutil, tempfile, unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit
import exchange_calendars as ec
import daily_job, engine, runner
from test_local_quota_recovery import Clock, http429
from test_fallback_source_provenance import fixture, ASOF, CUT, NOW, SHA40
from local_shared_epoch import SharedLocalEpoch
from local_completion_audit import audit

class LocalHold(ValueError): pass

def need(ok, code):
    if not ok: raise LocalHold(code)

def exact(value, expected): return type(value) is int and value == expected

def load(path):
    try:
        raw=path.read_bytes()
        return raw,json.loads(raw,object_pairs_hook=runner._unique_json_object)
    except (OSError,ValueError) as exc: raise LocalHold('LOCAL_FILE_UNVERIFIED') from exc

def read_scan(root, summary, symbols, day):
    """Derive receipt from actual current invocation and matching local file contents.
    Structural checks, not data-source authenticity or independent provider GET.
    """
    scope=runner.sha_symbols(symbols); policy=runner.analysis_fingerprint()
    need(len(symbols)==len(set(symbols))==477,'SCOPE_INVALID')
    need(summary.get('asof_et')==day and summary.get('final_ready') is True and summary.get('no_execution') is True,'INVOCATION_NOT_FINAL')
    for k,v in dict(universe=477,processed=477,valid=477,invalid_or_missing=0,remaining=0).items():
        need(exact(summary.get(k),v),'INVOCATION_COUNTS_INVALID')
    need(summary.get('scope_sha256')==scope and summary.get('analysis_fingerprint_sha256')==policy,'INVOCATION_PIN_DRIFT')
    latest,snap=load(root/'latest.json'); hist,archive=load(root/'snapshots'/f'{day}.json'); cp_raw,cp=load(root/'checkpoint.json')
    need(latest==hist and snap==archive,'SNAPSHOT_READBACK_MISMATCH')
    need(snap.get('schema')==runner.SCHEMA and snap.get('asof_et')==day and snap.get('scope_sha256')==scope and snap.get('analysis_fingerprint_sha256')==policy,'SNAPSHOT_PIN_DRIFT')
    need(cp.get('schema')==runner.CHECKPOINT_SCHEMA and cp.get('asof_et')==day and cp.get('scope_sha256')==scope and cp.get('analysis_fingerprint_sha256')==policy and cp.get('symbols')==symbols and exact(cp.get('scope_count'),477) and cp.get('finished') is True,'CHECKPOINT_PIN_DRIFT')
    need(snap.get('valid_data_coverage_complete') is True and snap.get('coverage_complete') is True and snap.get('partial_scan') is False and snap.get('new_signal_publishable') is True and snap.get('not_broker') is True and snap.get('auto_trading') is False and exact(snap.get('orders_sent'),0),'SNAPSHOT_NOT_FINAL')
    for k,v in dict(requested_symbols=477,processed_symbols=477,valid_data_symbols=477,insufficient_data_symbols=0,remaining_symbols=0).items():
        need(exact(snap.get(k),v),'SNAPSHOT_COUNTS_INVALID')
    need(snap.get('failed_groups')==[] and cp.get('error_groups')==[],'SCAN_ERRORS_PRESENT')
    rows=cp.get('rows'); need(type(rows) is dict and set(rows)==set(symbols),'CHECKPOINT_ROWS_INVALID')
    runner._validate_bound_rows(rows,symbols,day)
    need(all(r['decision'] in ('AL','IZLE','ELE') for r in rows.values()),'ROW_NOT_VALID')
    expected=engine.assemble([rows[s] for s in symbols],day,'local')
    need(snap.get('rows')==expected['rows'] and snap.get('counts')==expected['counts'],'SNAPSHOT_ROW_DRIFT')
    need(all(type(v) is int for v in snap['counts'].values()),'DECISION_COUNTS_TYPE_INVALID')
    need((root/'latest.json').read_bytes()==latest and (root/'snapshots'/f'{day}.json').read_bytes()==hist and (root/'checkpoint.json').read_bytes()==cp_raw,'LOCAL_READBACK_DRIFT')
    return dict(requested=477,processed=len(rows),valid=len(rows),missing=0,invalid=0,final_ready=True,scope_sha=scope,policy_sha=policy,local_snapshot_sha256=hashlib.sha256(latest).hexdigest())

def dt(text):return datetime.fromisoformat(text.replace('Z','+00:00'))

def complete(root,summary,symbols):
    try: witness=read_scan(root,summary,symbols,ASOF)
    except (LocalHold,ValueError,TypeError,KeyError,OSError) as exc:
        return {'state':'LOCAL_INTEGRATION_HOLD','reason':str(exc),'production_authority':False,'source_authority':False}
    # Explicitly synthetic jobs/actor/GET witnesses. Actual local scan counts and pins replace the fixture counts and pins.
    e=fixture(); e[5].update(witness)
    with SharedLocalEpoch.scratch(SHA40) as a:
        parent={**e[0],'status':'in_progress'};child={**e[2],'status':'in_progress','parent_run_id':101,'requested_asof_et':ASOF}
        empty={'total_count':0,'workflow_runs':[]}
        a.reserve(ASOF,parent,'RECOVERY',now=dt('2026-11-24T00:51:00Z'),first=empty,second=empty)
        a.child(ASOF,101,child,now=dt('2026-11-24T00:54:00Z'))
        a.seal(ASOF,102,now=dt('2026-11-24T01:51:00Z'))
        r=audit(a,ASOF,e,cutoff=CUT,observed=NOW,scope_sha=runner.sha_symbols(symbols),policy_sha=runner.analysis_fingerprint())
        # Never claim actual remote job/provider provenance.
        return {**r,'local_scan_sha256':witness['local_snapshot_sha256'],'remote_job_witnesses':'SYNTHETIC_ONLY'}

class Integration(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp=tempfile.TemporaryDirectory();cls.addClassCleanup(cls.tmp.cleanup)
        cls.good=Path(cls.tmp.name)/'good'
        cls.symbols=runner.get_scope(watchlist_file='nasdaq_watchlist_477.json',asof=ASOF)
        days=[str(x.date()) for x in ec.get_calendar('XNAS').sessions_in_range('2026-07-01',ASOF)][-52:]
        cls.bars=[{'t':d+'T05:00:00Z','o':100+i*.1,'h':101+i*.1,'l':99+i*.1,'c':100+i*.1,'v':100000} for i,d in enumerate(days)]
        cls.summary,cls.times,cls.waits=cls.run_scan(cls.good)
    @classmethod
    def run_scan(cls,root,mode='good',max_batches=None):
        clock=Clock(); budget=engine.ProviderReadBudget(clock=clock.now,sleep=clock.sleep,wall_clock=lambda:1700000000+clock.t); times=[]
        def response(req,**kw):
            times.append(clock.t); q=parse_qs(urlsplit(req.full_url).query); group=q['symbols'][0].split(','); page=int(q.get('page_token',['0'])[0])
            if mode=='quota' and len(times)==1:raise http429('121')
            token=str(page+1) if page<4 else None
            if mode=='token' and group[0]==cls.symbols[0] and page==4:token=False
            bars={s:cls.bars[page*11:(page+1)*11] for s in group}
            if mode=='missing' and cls.symbols[0] in bars:bars.pop(cls.symbols[0])
            return io.BytesIO(json.dumps({'bars':bars,'next_page_token':token}).encode())
        with patch.dict(os.environ,{'XRAY_ALPACA_DATA_KEY_ID':'synthetic','XRAY_ALPACA_DATA_SECRET_KEY':'synthetic'},clear=True),patch.object(engine,'_ALPACA_READ_BUDGET',budget),patch.object(engine.urllib.request,'urlopen',side_effect=response):
            summary=daily_job.run_once(asof=ASOF,symbols=cls.symbols,directory=root,max_batches=max_batches)
        return summary,times,clock.waits
    def new(self):
        p=Path(self.tmp.name)/self._testMethodName;shutil.copytree(self.good,p);return p
    def hold(self,p,summary=None):
        r=complete(p,self.summary if summary is None else summary,self.symbols)
        self.assertEqual(r['state'],'LOCAL_INTEGRATION_HOLD');self.assertIs(r['production_authority'],False);return r['reason']
    def test_actual_scan_to_epoch(self):
        r=complete(self.good,self.summary,self.symbols)
        self.assertEqual(r['state'],'LOCAL_SYNTHETIC_COMPLETION_CONSISTENT',r)
        self.assertFalse(r['production_authority']);self.assertFalse(r['source_authority']);self.assertEqual(r['device_ack'],'UNKNOWN')
        self.assertEqual(self.summary['valid'],477); self.assertEqual(len(self.times),240);self.assertEqual(self.times[:180],[0]*180);self.assertEqual(self.times[180:],[60]*60)
        print('INTEGRATED_LOCAL actual_valid=477 mock_http=240 window_peak=180 source_authority=false')
    def test_partial_cannot_use_old_final(self):
        p=self.new();old=(p/'latest.json').read_bytes();(p/'checkpoint.json').rename(p/'prior_checkpoint_fixture.json')
        s,t,w=self.run_scan(p,max_batches=1)
        self.assertEqual(s['processed'],10);self.assertEqual((p/'latest.json').read_bytes(),old)
        self.assertEqual(self.hold(p,s),'INVOCATION_NOT_FINAL')
    def test_actual_partial(self):
        p=Path(self.tmp.name)/'partial';s,t,w=self.run_scan(p,max_batches=1)
        self.assertEqual(s['processed'],10);self.assertFalse((p/'latest.json').exists());self.assertEqual(self.hold(p,s),'INVOCATION_NOT_FINAL')
    def test_resume_to_epoch(self):
        p=Path(self.tmp.name)/'resume';s,t,w=self.run_scan(p,max_batches=1)
        self.assertEqual(len(t),5);self.hold(p,s)
        s2,t2,w2=self.run_scan(p)
        self.assertEqual(len(t2),235);self.assertEqual(s2['valid'],477)
        self.assertEqual(complete(p,s2,self.symbols)['state'],'LOCAL_SYNTHETIC_COMPLETION_CONSISTENT')
        print('INTEGRATED_RESUME mock_http_first=5 mock_http_second=235 valid=477')
    def test_quota_hold(self):
        p=Path(self.tmp.name)/'quota';s,t,w=self.run_scan(p,'quota')
        self.assertEqual(len(t),1);self.assertEqual(s['valid'],0);self.assertFalse((p/'latest.json').exists());self.hold(p,s)
    def test_malformed_token(self):
        p=Path(self.tmp.name)/'token';s,t,w=self.run_scan(p,'token')
        self.assertEqual(s['valid'],467);self.assertFalse((p/'latest.json').exists());self.hold(p,s)
    def test_missing_symbol(self):
        p=Path(self.tmp.name)/'missing';s,t,w=self.run_scan(p,'missing')
        self.assertEqual(s['valid'],476);self.assertFalse((p/'latest.json').exists());self.hold(p,s)
    def test_snapshot_drift(self):
        p=self.new();j=json.loads((p/'latest.json').read_text());j['valid_data_symbols']=476;runner.dump_atomic(p/'latest.json',j)
        self.assertEqual(self.hold(p),'SNAPSHOT_READBACK_MISMATCH')
    def test_checkpoint_row_drift(self):
        p=self.new();j=json.loads((p/'checkpoint.json').read_text());j['rows'].pop(self.symbols[0]);runner.dump_atomic(p/'checkpoint.json',j)
        self.assertEqual(self.hold(p),'CHECKPOINT_ROWS_INVALID')
    def test_pin_drift(self):
        self.assertEqual(self.hold(self.good,{**self.summary,'analysis_fingerprint_sha256':'0'*64}),'INVOCATION_PIN_DRIFT')
    def test_duplicate_json(self):
        p=self.new();raw=(p/'latest.json').read_text();(p/'latest.json').write_text('{"asof_et":"fake",'+raw[1:]);self.assertEqual(self.hold(p),'LOCAL_FILE_UNVERIFIED')
    def test_row_drift_both_snapshots(self):
        p=self.new();j=json.loads((p/'latest.json').read_text());j['rows'][0]['source']='wrong';runner.dump_atomic(p/'latest.json',j);runner.dump_atomic(p/'snapshots'/f'{ASOF}.json',j)
        self.assertEqual(self.hold(p),'SNAPSHOT_ROW_DRIFT')

if __name__=='__main__':unittest.main(verbosity=2)
