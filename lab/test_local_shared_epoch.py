import multiprocessing as mp
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
import unittest
from unittest.mock import patch
from local_shared_epoch import SharedLocalEpoch,Hold
from local_epoch_recovery import RecoveryHold
from test_local_quota_recovery import DAY,NOW,EMPTY,run
import schedule_failover as sf

PIN='a'*40

def worker(root,i,start,q,child=False):
    a=SharedLocalEpoch(root,PIN); start.wait(10)
    try:
        if child: a.child(DAY,1,run(i+100,'child'),now=NOW)
        elif i%2: a.reserve(DAY,run(i+100),'PRIMARY',now=NOW)
        else: a.reserve(DAY,run(i+100,'parent'),'RECOVERY',now=NOW,first=EMPTY,second=EMPTY)
        q.put(True)
    except (Hold,RecoveryHold):q.put(False)

class SharedTests(unittest.TestCase):
    def setUp(self):
        cm=SharedLocalEpoch.scratch(PIN);self.a=cm.__enter__();self.addCleanup(cm.__exit__,None,None,None)
    def reserve(self): return self.a.reserve(DAY,run(1,'parent'),'RECOVERY',now=NOW,first=EMPTY,second=EMPTY)
    def race(self,n,child=False):
        ctx=mp.get_context('fork');start=ctx.Event();q=ctx.Queue()
        ps=[ctx.Process(target=worker,args=(self.a.root,i,start,q,child)) for i in range(n)]
        for p in ps:p.start()
        start.set()
        try:
            answers=[q.get(timeout=20) for p in ps]
            for p in ps:p.join(10);self.assertEqual(p.exitcode,0)
            self.assertEqual(sum(answers),1)
        finally:
            for p in ps:
                if p.is_alive():p.terminate();p.join()
            q.close()
    def test_cross_process_owner_race(self):self.race(16);self.a.read(DAY,'owner')
    def test_cross_process_child_race(self):self.reserve();self.race(12,True);self.a.read(DAY,'child')
    def test_restart_and_seal(self):
        self.assertFalse(self.reserve()['production_authority']);b=SharedLocalEpoch(self.a.root,PIN)
        self.assertFalse(b.child(DAY,1,run(2,'child'),now=NOW)['dispatch']);self.assertFalse(b.seal(DAY,2,now=NOW)['production_authority'])
        for op in (self.reserve,lambda:b.child(DAY,1,run(3,'child'),now=NOW),lambda:b.seal(DAY,2,now=NOW)):
            with self.assertRaises(Hold):op()
    def test_primary_blocks_child(self):
        self.a.reserve(DAY,run(1),'PRIMARY',now=NOW)
        with self.assertRaises(Hold):self.a.child(DAY,1,run(2,'child'),now=NOW)
        self.a.seal(DAY,1,now=NOW)
    def test_child_wrong_parent_and_pin(self):
        self.reserve()
        for x in (run(2,'child',parent_run_id=9),run(2,'child',head_sha='b'*40),run(2,'child',requested_asof_et='2026-12-09')):
            with self.assertRaises(Hold):self.a.child(DAY,1,x,now=NOW)
    def test_partial_listing_and_late(self):
        with self.assertRaises(Hold):self.a.reserve(DAY,run(1,'parent'),'RECOVERY',now=NOW,first=EMPTY,second={'total_count':1,'workflow_runs':[]})
        with self.assertRaises(RecoveryHold):self.a.reserve(DAY,run(1),'PRIMARY',now=NOW+timedelta(hours=10))
    def test_lost_ack_is_not_retryable(self):
        git=self.a.git
        def lost(*args,**kwargs):
            result=git(*args,**kwargs)
            if args[0]=='update-ref':raise Hold('SIMULATED_LOST_ACK')
            return result
        with patch.object(self.a,'git',side_effect=lost):
            with self.assertRaisesRegex(Hold,'LOST_ACK'):self.reserve()
        self.a.read(DAY,'owner')
        with self.assertRaises(Hold):self.reserve()
        with self.assertRaises(Hold):self.a.reserve(DAY,run(5),'PRIMARY',now=NOW)
    def test_parent_compare_and_create_atomic(self):
        self.reserve();old,_=self.a.read(DAY,'owner');ref=self.a.ref(DAY,'owner')
        # Simulate a changed parent inside the disposable fixture; never production.
        other=self.a.git('hash-object','-w','--stdin',data=b'{}').decode().strip()
        self.a.git('update-ref',ref,other,old)
        with self.assertRaises(Hold):self.a.create(DAY,'child',self.a.base(DAY,'child',NOW),(('owner',old),))
        with self.assertRaises(Hold):self.a.read(DAY,'child')
    def test_production_policy_unchanged(self):
        self.assertFalse(sf.allow_dispatch_for_event('schedule'));self.assertFalse(sf.allow_dispatch_for_event('workflow_dispatch'))
    def test_future_child(self):
        self.reserve()
        with self.assertRaises(RecoveryHold):self.a.child(DAY,1,run(2,'child',created_at=(NOW+timedelta(seconds=1)).isoformat()),now=NOW)
    def test_different_authority_is_not_global(self):
        self.a.reserve(DAY,run(1),'PRIMARY',now=NOW)
        with SharedLocalEpoch.scratch(PIN) as b:
            r=b.reserve(DAY,run(2,'parent'),'RECOVERY',now=NOW,first=EMPTY,second=EMPTY)
            self.assertFalse(r['production_authority'])
    def test_global_run_id_cannot_claim_two_days(self):
        self.a.reserve(DAY,run(1),'PRIMARY',now=NOW)
        yesterday=NOW-timedelta(days=1);other='2026-12-09'
        with self.assertRaises(Hold):self.a.reserve(other,run(1,created_at=yesterday.isoformat()),'PRIMARY',now=yesterday)
        with self.assertRaises(Hold):self.a.read(other,'owner')
        self.a.reserve(other,run(7,created_at=yesterday.isoformat()),'PRIMARY',now=yesterday)
    def test_child_run_id_cannot_reuse_another_epoch(self):
        yesterday=NOW-timedelta(days=1)
        self.a.reserve('2026-12-09',run(2,created_at=yesterday.isoformat()),'PRIMARY',now=yesterday)
        self.reserve()
        with self.assertRaises(Hold):self.a.child(DAY,1,run(2,'child'),now=NOW)
        with self.assertRaises(Hold):self.a.read(DAY,'child')
        self.a.child(DAY,1,run(3,'child'),now=NOW)
    def test_corrupt_parent_read_fails_closed(self):
        self.reserve();old,_=self.a.read(DAY,'owner');oid=self.a.git('hash-object','-w','--stdin',data=b'not-json').decode().strip();self.a.git('update-ref',self.a.ref(DAY,'owner'),oid,old)
        with self.assertRaises(Hold):self.a.child(DAY,1,run(2,'child'),now=NOW)

if __name__=='__main__':unittest.main()
