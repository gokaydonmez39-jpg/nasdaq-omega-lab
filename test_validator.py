import copy, unittest
from validator import verify, N, DB, ROLES
E='lab-fenced-race-fixture'
def fixture():
    return [dict(worker=i,epoch=E,db=DB,role=ROLES[i%2],pid=100+i,pid_end=100+i,verdict='CLAIMED' if i==0 else 'BUSY',token=1 if i==0 else None,attempt_present=i==0,start='2026-12-02T08:00:00+00:00',end='2026-12-02T08:00:02+00:00',expiry='2026-12-02T08:02:00+00:00',deadline='2026-12-02T08:03:00+00:00') for i in range(N)]
class Acceptance(unittest.TestCase):
    def test_valid(self): self.assertTrue(verify(fixture(),E)['pass'])
    def test_invalid(self):
        cases=[('missing',lambda r:r.pop()),('duplicate_worker',lambda r:r[1].update(worker=0)),('wrong_role',lambda r:r[1].update(role=ROLES[0])),('wrong_epoch',lambda r:r[0].update(epoch='lab-fenced-race-wrong')),('same_pid',lambda r:r[1].update(pid=100,pid_end=100)),('pid_changed',lambda r:r[0].update(pid_end=300)),('two_winners',lambda r:r[1].update(verdict='CLAIMED',token=1,attempt_present=True)),('winner_no_attempt',lambda r:r[0].update(attempt_present=False)),('loser_has_attempt',lambda r:r[1].update(attempt_present=True)),('loser_token',lambda r:r[1].update(token=1)),('naive',lambda r:r[1].update(start='2026-12-02T08:00:00')),('no_overlap',lambda r:r[1].update(start='2026-12-02T08:00:02+00:00')),('different_deadline',lambda r:r[1].update(deadline='2026-12-02T08:04:00+00:00')),('deadline_equal',lambda r:r[1].update(end=r[1]['deadline'])),('expired',lambda r:r[1].update(expiry=r[1]['end'])),('error',lambda r:r[1].update(error='TestError')),('boolean_token',lambda r:r[0].update(token=True))]
        for name,mutate in cases:
            with self.subTest(name=name):
                r=fixture(); mutate(r); self.assertFalse(verify(r,E)['pass'])
    def test_scope(self): self.assertFalse(verify(fixture(),'production')['pass'])
if __name__=='__main__': unittest.main()
