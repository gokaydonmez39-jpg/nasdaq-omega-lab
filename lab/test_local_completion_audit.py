from datetime import datetime
from unittest import TestCase, main
from unittest.mock import patch
import fallback_source_provenance as f
from test_fallback_source_provenance import fixture, ASOF, CUT, NOW, SHA40, SHA64
from local_shared_epoch import SharedLocalEpoch, Hold
from local_completion_audit import audit

class Completion(TestCase):
    def setUp(self):
        self.cm=SharedLocalEpoch.scratch(SHA40); self.a=self.cm.__enter__(); self.addCleanup(self.cm.__exit__,None,None,None)
        self.e=fixture(); self.e[5]['invalid']=0
        self.reserve()
    def dt(self,s): return datetime.fromisoformat(s.replace('Z','+00:00'))
    def reserve(self):
        p={**self.e[0],'status':'in_progress'}; c={**self.e[2],'status':'in_progress','parent_run_id':101,'requested_asof_et':ASOF}
        empty={'total_count':0,'workflow_runs':[]}
        self.a.reserve(ASOF,p,'RECOVERY',now=self.dt('2026-11-24T00:51:00Z'),first=empty,second=empty)
        self.a.child(ASOF,101,c,now=self.dt('2026-11-24T00:54:00Z'))
    def seal(self): self.a.seal(ASOF,102,now=self.dt('2026-11-24T01:51:00Z'))
    def check(self,**kw):
        r=audit(self.a,ASOF,self.e,cutoff=CUT,observed=NOW,scope_sha=kw.get('scope',SHA64),policy_sha=kw.get('policy',SHA64))
        self.assertFalse(r['production_authority']); self.assertFalse(r['source_authority']); self.assertFalse(r['dispatch']); self.assertEqual(r['sheet_writes'],0); self.assertFalse(r['orders']); self.assertEqual(r['device_ack'],'UNKNOWN'); return r
    def test_valid_local_chain(self):
        self.seal(); self.assertEqual(self.check()['state'],'LOCAL_SYNTHETIC_COMPLETION_CONSISTENT')
    def test_seal_alone_not_completion(self):
        self.seal(); self.e[5]={}; self.assertEqual(self.check()['state'],'LOCAL_COMPLETION_HOLD')
    def test_no_seal(self): self.assertEqual(self.check()['state'],'LOCAL_COMPLETION_HOLD')
    def test_numeric_counts(self):
        self.seal()
        for key,value in [('requested',477.0),('valid',476),('missing',False),('invalid',1),('invalid',None)]:
            with self.subTest(key=key,value=value):
                old=self.e[5][key]; self.e[5][key]=value; self.assertEqual(self.check()['reason'],'SCAN_COUNTS_INVALID'); self.e[5][key]=old
    def test_scope_and_policy(self):
        self.seal(); self.assertEqual(self.check(scope='c'*64)['reason'],'SCAN_PINS_MISMATCH'); self.assertEqual(self.check(policy='d'*64)['reason'],'SCAN_PINS_MISMATCH')
    def test_wrong_run_id(self):
        self.seal(); self.e[2]['id']=999; self.assertEqual(self.check()['reason'],'SOURCE_RUN_PIN_MISMATCH')
    def test_attempt_bool(self):
        self.seal(); self.e[0]['run_attempt']=True; self.assertEqual(self.check()['reason'],'RUN_ATTEMPT_TYPE_INVALID')
    def test_run_binding_type(self):
        self.seal(); self.e[3]['child_run_id']=102.0; self.assertEqual(self.check()['reason'],'RUN_ID_TYPE_OR_BINDING_INVALID')
    def test_missing_job(self):
        self.seal(); self.e[4].pop(); self.assertEqual(self.check()['reason'],'SOURCE_CONTRACT_EXACT_SIX_JOB_RECEIPT_MISSING')
    def test_seal_before_completion(self):
        self.a.seal(ASOF,102,now=self.dt('2026-11-24T00:55:00Z')); self.assertEqual(self.check()['reason'],'LOCAL_COMPLETION_TIME_INVALID')
    def test_bad_created(self):
        self.seal(); self.e[0]['created_at']='2026-11-24T00:49:00Z'; self.assertEqual(self.check()['reason'],'SOURCE_CREATED_TIME_MISMATCH')
    def test_wrong_pin(self):
        self.seal(); self.e[0]['head_sha']='c'*40; self.assertEqual(self.check()['reason'],'SOURCE_RUN_PIN_MISMATCH')
    def test_index_readback(self):
        self.seal(); original=self.a.git; owner=self.a.read(ASOF,'owner')[0]
        def changed(*args,**kwargs):
            if args==('rev-parse','--verify','refs/omega-offline-lab/run/102'):return (owner+'\n').encode()
            return original(*args,**kwargs)
        with patch.object(self.a,'git',side_effect=changed):self.assertEqual(self.check()['reason'],'RUN_INDEX_BINDING_INVALID')
    def test_readback_drift(self):
        self.seal(); original=self.a.read; n=0
        def changed(*args):
            nonlocal n
            n+=1; oid, record=original(*args)
            if n==6:return oid,{**record,'run_id':999}
            return oid,record
        with patch.object(self.a,'read',side_effect=changed):self.assertEqual(self.check()['reason'],'LOCAL_READBACK_DRIFT')
    def test_direct_contract_counterexamples(self):
        self.seal()
        for section,key,value in [(0,'run_attempt',True),(5,'requested',477.0),(5,'missing',False),(5,'scope_sha','c'*64)]:
            with self.subTest(key=key):
                old=self.e[section][key];self.e[section][key]=value
                self.assertEqual(f.attest(*self.e,expected_asof=ASOF,official_cutoff=CUT,observed_at=NOW,expected_scope_sha=SHA64,expected_policy_sha=SHA64)['state'],'HOLD')
                self.assertEqual(self.check()['state'],'LOCAL_COMPLETION_HOLD');self.e[section][key]=old

if __name__=='__main__':main()
