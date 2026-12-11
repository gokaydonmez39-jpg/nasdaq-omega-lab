"""Actual pinned NEON module, synthetic provider and synthetic clock; no live IO."""
import json, os, tempfile, unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch
import daily_job, engine, neon_shadow_v3
from test_opening_bar_integration import DAY, SYMS, Fixture

class Clock(datetime):
    instant = datetime(2026,12,11,2,tzinfo=timezone.utc)
    @classmethod
    def now(cls,tz=None): return cls.instant.astimezone(tz)

class RealNeon(unittest.TestCase):
    def scan(self,d,f,instant=None):
        Clock.instant=instant or datetime(2026,12,11,2,tzinfo=timezone.utc)
        with patch.object(daily_job,'datetime',Clock), patch.dict(os.environ,{'GITHUB_EVENT_NAME':'schedule','XRAY_ALPACA_DATA_KEY_ID':'SYNTHETIC','XRAY_ALPACA_DATA_SECRET_KEY':'SYNTHETIC'}), patch.object(engine,'get_json',side_effect=f), patch('urllib.request.urlopen',side_effect=AssertionError('NETWORK_FORBIDDEN')):
            return daily_job.run_once(asof=DAY,symbols=SYMS,directory=d,neon_shadow=True)
    def path(self,d):return Path(d)/('neon_shadow_v3_'+DAY+'.json')
    def test_full_real_module_score_and_readback(self):
        with tempfile.TemporaryDirectory() as d:
            f=Fixture();r=self.scan(d,f);self.assertEqual((r['valid'],len(f.calls),r['neon_shadow']['scored']),(477,48,477))
            self.assertTrue(r['final_ready']);self.assertFalse(r['neon_shadow']['notification_sent'])
            p=self.path(d); x=json.loads(p.read_text());s=json.loads((Path(d)/'latest.json').read_text())
            self.assertEqual(x['scope_sha256'],s['scope_sha256']);self.assertEqual(x['policy_sha256'],s['analysis_fingerprint_sha256']);self.assertEqual(x['asof_et'],DAY)
            self.assertEqual({row['symbol'] for row in x['rows']},set(SYMS));self.assertEqual([row['rank'] for row in x['rows']],list(range(1,478)))
            self.assertEqual(x['counts']['scored'],477);self.assertFalse(x['empirical_oos_verified']);self.assertEqual(x['orders_sent'],0);self.assertFalse(x['notification_sent']);self.assertEqual(x['iphone_ack'],'UNKNOWN');self.assertFalse(Path(str(p)+'.tmp').exists());self.assertEqual(r['neon_shadow']['risk_shadow']['extra_market_requests'],0)
    def test_real_resume_does_not_create_neon_file(self):
        with tempfile.TemporaryDirectory() as d:
            f=Fixture({SYMS[182]:'volume'});a=self.scan(d,f);self.assertEqual((a['valid'],len(f.calls)),(476,48));self.assertFalse(self.path(d).exists())
            g=Fixture();b=self.scan(d,g);self.assertEqual((b['valid'],len(g.calls),b['neon_shadow']['capture_scope_count']),(477,1,1));self.assertEqual(b['neon_shadow']['reason'],'RAW_BAR_UNIVERSE_INCOMPLETE');self.assertFalse(self.path(d).exists());self.assertTrue(b['final_ready']);self.assertEqual(b['neon_shadow']['scored'],0)
    def test_actual_neon_window_rejects_stale_clock(self):
        with tempfile.TemporaryDirectory() as d:
            f=Fixture();r=self.scan(d,f,datetime(2026,12,11,12,tzinfo=timezone.utc));self.assertEqual((r['valid'],len(f.calls)),(477,48));self.assertEqual(r['neon_shadow']['reason'],'NEON_FINISH_UNVERIFIED');self.assertFalse(self.path(d).exists());self.assertEqual(r['neon_shadow']['scored'],0)
    def test_failed_neon_atomic_replace_does_not_publish(self):
        with tempfile.TemporaryDirectory() as d:
            real=os.replace
            def failure(src,dst,*a,**kw):
                if Path(dst)==self.path(d):raise OSError('SYNTHETIC_REPLACE_FAILURE')
                return real(src,dst,*a,**kw)
            with patch.object(neon_shadow_v3.os,'replace',side_effect=failure):
                f=Fixture();r=self.scan(d,f)
            self.assertTrue(r['final_ready']);self.assertEqual(len(f.calls),48);self.assertEqual(r['neon_shadow']['reason'],'NEON_FINISH_UNVERIFIED');self.assertFalse(self.path(d).exists());self.assertTrue((Path(d)/'latest.json').exists());self.assertTrue(Path(str(self.path(d))+'.tmp').exists())
    def test_full_checkpoint_restart_no_extra_calls_and_no_new_acceptance(self):
        with tempfile.TemporaryDirectory() as d:
            f=Fixture();a=self.scan(d,f);self.assertEqual(a['neon_shadow']['scored'],477);old=self.path(d).read_bytes()
            g=Fixture();b=self.scan(d,g);self.assertTrue(b['final_ready']);self.assertEqual(len(g.calls),0);self.assertEqual(b['neon_shadow']['reason'],'RAW_BAR_UNIVERSE_INCOMPLETE');self.assertEqual(b['neon_shadow']['capture_scope_count'],0);self.assertEqual(b['neon_shadow']['scored'],0);self.assertEqual(self.path(d).read_bytes(),old)
if __name__=='__main__':unittest.main(verbosity=2)
