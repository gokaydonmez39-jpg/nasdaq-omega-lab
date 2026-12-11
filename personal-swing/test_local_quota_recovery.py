"""Network-free regression for the authorized local quota and epoch models."""
import io
import json
import os
import tempfile
import threading
import multiprocessing
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta
from email.message import Message
from email.utils import formatdate
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlsplit
import engine
import runner
import local_epoch_recovery as lr
import fallback_source_provenance as fp
import schedule_failover as sf
import exchange_calendars as ec


class Clock:
    def __init__(self): self.t=0.; self.waits=[]
    def now(self): return self.t
    def sleep(self,n): self.waits.append(n); self.t+=n


def http429(hint=None):
    h=Message()
    if hint is not None: h['Retry-After']=hint
    return HTTPError('https://data.alpaca.markets/',429,'synthetic',h,None)


class QuotaTests(unittest.TestCase):
    def setUp(self):
        self.c=Clock()
        self.b=engine.ProviderReadBudget(clock=self.c.now,sleep=self.c.sleep,wall_clock=lambda:1700000000+self.c.t)
        self.p=patch.object(engine,'_ALPACA_READ_BUDGET',self.b);self.p.start();self.addCleanup(self.p.stop)
        self.url='https://data.alpaca.markets/v2/stocks/bars'

    def test_rolling_window_240(self):
        times=[]
        for _ in range(240): self.b.acquire();times.append(self.c.t)
        self.assertEqual(times[:180],[0]*180);self.assertEqual(times[180:],[60]*60)
        self.assertLessEqual(max(sum(t-60<x<=t for x in times) for t in times),180)

    def test_429_delay_and_attempts(self):
        with patch.object(engine.urllib.request,'urlopen',side_effect=[http429('60'),io.BytesIO(b'{}')]) as io_mock:
            self.assertEqual(engine.get_json(self.url),{});self.assertEqual(io_mock.call_count,2)
        self.assertEqual(self.c.waits,[60]);self.assertEqual(list(self.b.attempts),[60])

    def test_http_date_delay(self):
        self.b.rate_limited(formatdate(1700000090,usegmt=True));self.b.acquire()
        self.assertEqual(self.c.waits,[90])

    def test_bad_hint_conservative(self):
        for hint in (None,'bad','-5','NaN'):
            with self.subTest(hint=hint):
                self.b.rate_limited(hint); before=self.c.t; self.b.acquire();self.assertEqual(self.c.t-before,60)

    def test_long_hint_stops_before_second_io(self):
        for hint in ('121','9'*400):
            with self.subTest(hint=hint):
                self.b.cooldown=0
                with patch.object(engine.urllib.request,'urlopen',side_effect=http429(hint)) as io_mock:
                    with self.assertRaisesRegex(engine.ProviderBudgetHold,'WAIT_BUDGET'):engine.get_json(self.url)
                    self.assertEqual(io_mock.call_count,1)
                with self.assertRaises(engine.ProviderBudgetHold): self.b.acquire()

    def test_exhausted_429_cooldown_shared(self):
        with patch.object(engine.urllib.request,'urlopen',side_effect=http429('60')) as io_mock:
            with self.assertRaisesRegex(engine.ProviderBudgetHold,'429_RETRIES'):engine.get_json(self.url)
            self.assertEqual(io_mock.call_count,3)
        self.b.acquire();self.assertEqual(self.c.t,180)

    def test_retry_counts_and_other_host(self):
        err=HTTPError(self.url,503,'synthetic',None,None)
        with patch.object(engine.time,'sleep') as sleep,patch.object(engine.urllib.request,'urlopen',side_effect=[err,io.BytesIO(b'{}'),io.BytesIO(b'{}')]):
            engine.get_json(self.url);engine.get_json('https://raw.githubusercontent.com/synthetic')
        self.assertEqual(len(self.b.attempts),2);sleep.assert_called_once_with(1)

    def test_401_no_retry(self):
        with patch.object(engine.urllib.request,'urlopen',side_effect=HTTPError(self.url,401,'synthetic',None,None)) as mock:
            with self.assertRaises(HTTPError):engine.get_json(self.url)
            self.assertEqual(mock.call_count,1)

    def test_concurrent_budget(self):
        def job(_):self.b.acquire()
        with ThreadPoolExecutor(max_workers=16) as ex:list(ex.map(job,range(240)))
        self.assertEqual(self.c.t,60);self.assertEqual(len(self.b.attempts),60)

    def test_477_five_pages_end_to_end(self):
        asof='2026-12-10'; symbols=runner.get_scope(watchlist_file='nasdaq_watchlist_477.json',asof=asof)
        days=[str(x.date()) for x in ec.get_calendar('XNAS').sessions_in_range('2026-08-01',asof)][-52:]
        bars=[{'t':d+'T05:00:00Z','o':100+i*.1,'h':101+i*.1,'l':99+i*.1,'c':100+i*.1,'v':100000} for i,d in enumerate(days)]
        times=[]
        def response(req,**kw):
            times.append(self.c.t);q=parse_qs(urlsplit(req.full_url).query);group=q['symbols'][0].split(',');page=int(q.get('page_token',['0'])[0]);
            return io.BytesIO(json.dumps({'bars':{s:bars[page*11:(page+1)*11] for s in group},'next_page_token':str(page+1) if page<4 else None}).encode())
        with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,{'XRAY_ALPACA_DATA_KEY_ID':'synthetic','XRAY_ALPACA_DATA_SECRET_KEY':'synthetic'},clear=True),patch.object(engine.urllib.request,'urlopen',side_effect=response):
            snap=runner.scan(asof,symbols,d,read_batch=lambda g,a:engine.live_read(g,a,isolate_symbol_errors=True),pause=0)
            self.assertEqual(snap['valid_data_symbols'],477);self.assertTrue(snap['valid_data_coverage_complete']);self.assertTrue((Path(d)/'latest.json').is_file())
        self.assertEqual(len(times),240);self.assertEqual(self.c.t,60);self.assertLessEqual(max(sum(t-60<x<=t for x in times) for t in times),180)


DAY='2026-12-10'; NOW=datetime(2026,12,11,1,tzinfo=timezone.utc)
EMPTY={'total_count':0,'workflow_runs':[]}
def run(rid,kind='primary',**changes):
    x={'id':rid,'repository':{'full_name':fp.REPO},'path':fp.PARENT_PATH if kind=='parent' else fp.CHILD_PATH,'event':'workflow_dispatch' if kind=='child' else 'schedule','head_branch':'main','run_attempt':1,'head_sha':'a'*40,'status':'in_progress','created_at':NOW.isoformat()}
    if kind=='child':x.update(parent_run_id=1,requested_asof_et=DAY)
    x.update(changes);return x

def process_contender(path, index, start, results):
    ledger=lr.LocalEpochLedger(path)
    start.wait(10)
    try:
        if index%2:ledger.reserve_primary(DAY,run(500+index),now=NOW)
        else:ledger.reserve_fallback(DAY,run(500+index,'parent'),EMPTY,EMPTY,now=NOW)
        results.put(True)
    except lr.RecoveryHold:results.put(False)


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup);self.path=Path(self.tmp.name)/'epoch.sqlite';self.l=lr.LocalEpochLedger(self.path)
    def reserve(self):return self.l.reserve_fallback(DAY,run(1,'parent'),EMPTY,EMPTY,now=NOW)
    def test_chain_and_restart(self):
        self.assertFalse(self.reserve()['production_authority']);l=lr.LocalEpochLedger(self.path)
        self.assertFalse(l.claim_child(DAY,1,run(2,'child'),now=NOW)['production_authority']);self.assertEqual(l.read(DAY)[-1],'CLAIMED')
        self.assertEqual(l.seal(DAY,2,now=NOW)['state'],'LOCAL_SEALED_NOT_EOD');self.assertEqual(l.read(DAY)[-1],'SEALED')
        for op in (self.reserve,lambda:l.claim_child(DAY,1,run(3,'child'),now=NOW),lambda:l.seal(DAY,2,now=NOW)):
            with self.assertRaises(lr.RecoveryHold):op()
    def test_primary_blocks_fallback(self):
        self.l.reserve_primary(DAY,run(3),now=NOW)
        with self.assertRaises(lr.RecoveryHold):self.reserve()
    def test_recovery_blocks_late_primary(self):
        self.reserve()
        with self.assertRaises(lr.RecoveryHold):self.l.reserve_primary(DAY,run(3),now=NOW)
    def test_bad_listing_and_present_primary(self):
        for bad in ({'total_count':1,'workflow_runs':[]},{'total_count':True,'workflow_runs':[]},{'total_count':1,'workflow_runs':[run(3)]}):
            with self.subTest(bad=bad):
                with self.assertRaises(lr.RecoveryHold):self.l.reserve_fallback(DAY,run(1,'parent'),EMPTY,bad,now=NOW)
        self.assertIsNone(self.l.read(DAY))
    def test_identity_negatives(self):
        for changes in ({'run_attempt':True},{'event':'workflow_dispatch'},{'head_branch':'wrong'},{'head_sha':'bad'},{'status':'completed'},{'created_at':(NOW+timedelta(seconds=1)).isoformat()}):
            with self.subTest(changes=changes):
                with self.assertRaises(lr.RecoveryHold):self.l.reserve_fallback(DAY,run(1,'parent',**changes),EMPTY,EMPTY,now=NOW)
    def test_child_binding(self):
        self.reserve()
        for changes in ({'parent_run_id':999},{'requested_asof_et':'2026-12-09'},{'head_sha':'b'*40},{'created_at':(NOW-timedelta(seconds=1)).isoformat()}):
            with self.subTest(changes=changes):
                with self.assertRaises(lr.RecoveryHold):self.l.claim_child(DAY,1,run(2,'child',**changes),now=NOW)
        self.assertEqual(self.l.read(DAY)[-1],'RESERVED')
    def test_window_expiry(self):
        with self.assertRaises(lr.RecoveryHold):self.l.reserve_fallback(DAY,run(1,'parent'),EMPTY,EMPTY,now=NOW+timedelta(hours=10))
        self.reserve()
        with self.assertRaises(lr.RecoveryHold):self.l.claim_child(DAY,1,run(2,'child'),now=NOW+timedelta(hours=10))
    def test_concurrent_parent_primary_exact_one(self):
        barrier=threading.Barrier(16)
        def attempt(i):
            l=lr.LocalEpochLedger(self.path);barrier.wait()
            try:
                if i%2:l.reserve_primary(DAY,run(100+i),now=NOW)
                else:l.reserve_fallback(DAY,run(100+i,'parent'),EMPTY,EMPTY,now=NOW)
                return True
            except lr.RecoveryHold:return False
        with ThreadPoolExecutor(max_workers=16) as ex: results=list(ex.map(attempt,range(16)))
        self.assertEqual(sum(results),1);self.assertIsNotNone(self.l.read(DAY))
    def test_concurrent_children_exact_one(self):
        self.reserve();barrier=threading.Barrier(12)
        def attempt(i):
            l=lr.LocalEpochLedger(self.path);barrier.wait()
            try:l.claim_child(DAY,1,run(100+i,'child'),now=NOW);return True
            except lr.RecoveryHold:return False
        with ThreadPoolExecutor(max_workers=12) as ex: results=list(ex.map(attempt,range(12)))
        self.assertEqual(sum(results),1);self.assertEqual(self.l.read(DAY)[-1],'CLAIMED')
    def test_cross_process_race(self):
        ctx=multiprocessing.get_context('spawn'); start=ctx.Event();results=ctx.Queue()
        procs=[ctx.Process(target=process_contender,args=(self.path,i,start,results)) for i in range(8)]
        try:
            for p in procs:p.start()
            start.set(); got=[results.get(timeout=15) for _ in procs]
            for p in procs:p.join(10);self.assertEqual(p.exitcode,0)
            self.assertEqual(sum(got),1);self.assertIsNotNone(self.l.read(DAY))
        finally:
            for p in procs:
                if p.is_alive():p.terminate();p.join()
            results.close()
    def test_unsealed_restart_does_not_reassign(self):
        self.reserve(); self.l.claim_child(DAY,1,run(2,'child'),now=NOW)
        other=lr.LocalEpochLedger(self.path)
        with self.assertRaises(lr.RecoveryHold):other.claim_child(DAY,1,run(3,'child'),now=NOW)
        with self.assertRaises(lr.RecoveryHold):other.reserve_primary(DAY,run(4),now=NOW)
        self.assertEqual(other.read(DAY)[-1],'CLAIMED')
    def test_live_policy_unmodified(self):
        self.assertFalse(sf.allow_dispatch_for_event('schedule'));self.assertFalse(sf.allow_dispatch_for_event('workflow_dispatch'))

if __name__=='__main__':unittest.main()
