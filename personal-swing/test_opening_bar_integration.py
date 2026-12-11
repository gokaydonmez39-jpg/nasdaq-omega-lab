import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlsplit,parse_qs
import exchange_calendars as ec
import engine,daily_job

DAY='2026-12-10'  # synthetic, not a live replay
SYMS=['SYNTH%03d'%i for i in range(477)]
DAYS=ec.get_calendar('XNAS').sessions_in_range('2026-09-01',DAY)[-52:]
def bars():
    return [{'t':d.date().isoformat()+'T05:00:00Z','o':10.,'h':11.,'l':9.,'c':10.,'v':100000} for d in DAYS]

class Fixture:
    def __init__(self,corrupt=None,late_schema=False):
        self.corrupt=corrupt or {}; self.late_schema=late_schema; self.calls=[]
    def __call__(self,url,headers=None):
        q=parse_qs(urlsplit(url).query); group=q['symbols'][0].split(','); self.calls.append(tuple(group))
        data={s:bars() for s in group}
        for s,kind in self.corrupt.items():
            if s not in data:continue
            if kind=='volume':data[s][-1]['v']=0
            elif kind=='timestamp':data[s][-1]['t']='2026-12-10T05:00:00'
            elif kind=='missing':data[s][-1].pop('c')
            elif kind=='range':data[s][-1]['h']=1
        return {'bars':data,'next_page_token':None}

class TestOpeningDelta(unittest.TestCase):
    def run_local(self,fixture,syms=SYMS):
        with tempfile.TemporaryDirectory() as d, patch.dict(os.environ,{'XRAY_ALPACA_DATA_KEY_ID':'SYNTHETIC','XRAY_ALPACA_DATA_SECRET_KEY':'SYNTHETIC'}), patch.object(engine,'get_json',side_effect=fixture),patch('urllib.request.urlopen',side_effect=AssertionError('NETWORK_FORBIDDEN')),patch.object(daily_job.tracker,'process_snapshot',return_value={'new_signals':[],'closed_signals':[],'followup_errors':[]}) as tracker:
            result=daily_job.run_once(asof=DAY,symbols=syms,directory=d)
            return result,(Path(d)/'latest.json').exists(),tracker.call_count
    def test_477_single_corrupt_bar_isolated_and_typed(self):
        f=Fixture({SYMS[182]:'volume'}); result,latest,tracked=self.run_local(f)
        self.assertEqual((result['processed'],result['valid'],result['invalid_or_missing'],result['remaining']),(477,476,1,0))
        self.assertFalse(result['final_ready']);self.assertFalse(latest);self.assertEqual(tracked,0)
        self.assertEqual(len(f.calls),48)
        iso=result['source_diagnostics_v1']['symbol_isolation_v1']
        self.assertEqual(iso['failure_codes'],{'ALPACA_BAR_CONTRACT':1})
        self.assertEqual(iso['bar_contract_subreasons'],{'INVALID_VOLUME':1})
        self.assertNotIn(SYMS[182],json.dumps(result))
    def test_distinct_fixed_subreasons(self):
        f=Fixture({SYMS[0]:'timestamp',SYMS[1]:'missing',SYMS[2]:'range',SYMS[3]:'volume'})
        r,latest,tracked=self.run_local(f,SYMS[:10]);self.assertEqual(r['valid'],6);self.assertFalse(latest);self.assertEqual(tracked,0)
        self.assertEqual(r['source_diagnostics_v1']['symbol_isolation_v1']['bar_contract_subreasons'],{'TIMESTAMP_WITHOUT_TZ':1,'MISSING_CLOSE':1,'BAD_RANGE':1,'INVALID_VOLUME':1})
    def test_clean_full_scope_no_new_gate(self):
        f=Fixture();r,latest,tracked=self.run_local(f,SYMS[:10]);self.assertEqual(r['valid'],10);self.assertTrue(r['final_ready']);self.assertTrue(latest);self.assertEqual(tracked,1);self.assertNotIn('symbol_isolation_v1',r['source_diagnostics_v1'])
    def test_group_failure_not_promoted(self):
        f=lambda *a,**k:{'bars':{'OUTSIDE':bars()},'next_page_token':None}
        r,latest,tracked=self.run_local(f,SYMS[:10]);self.assertEqual(r['valid'],0);self.assertFalse(r['final_ready']);self.assertFalse(latest);self.assertEqual(tracked,0)
    def test_strict_read_group_abort_and_legacy_callback(self):
        f=Fixture({SYMS[0]:'volume'});events=[]
        with patch.dict(os.environ,{'XRAY_ALPACA_DATA_KEY_ID':'SYNTHETIC','XRAY_ALPACA_DATA_SECRET_KEY':'SYNTHETIC'}),patch.object(engine,'get_json',side_effect=f),patch('urllib.request.urlopen',side_effect=AssertionError('NETWORK_FORBIDDEN')):
            with self.assertRaisesRegex(ValueError,'ALPACA_INVALID_volume_'):
                engine.live_read(SYMS[:10],DAY)
            r=engine.live_read(SYMS[:10],DAY,isolate_symbol_errors=True,on_bar_contract_error=lambda:events.append(1))
            self.assertEqual(len(r),9);self.assertEqual(events,[1]);self.assertNotIn(SYMS[0],r)
if __name__=='__main__':unittest.main(verbosity=2)
