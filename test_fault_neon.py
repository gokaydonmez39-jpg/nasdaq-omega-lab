import copy
import unittest
from fault_neon import proof_overlap

class FaultProofTests(unittest.TestCase):
    def fixture(self):
        return [
            dict(worker=0,pid=100,verdict='RECORDED_IN_TRANSACTION',start='2026-12-02T10:00:00+00:00',end='2026-12-02T10:00:04+00:00'),
            dict(worker=1,pid=101,verdict='ALREADY_RECORDED',start='2026-12-02T10:00:01+00:00',end='2026-12-02T10:00:05+00:00')]
    def test_positive(self):
        self.assertEqual(proof_overlap(self.fixture()),(True,3.0))
    def test_negative(self):
        for change in ({'pid':100},{'worker':0},{'verdict':'RECORDED_IN_TRANSACTION'},{'start':'2026-12-02T10:00:04+00:00'},{'start':'2026-12-02T10:00:01'},{'end':'2026-12-02T09:59:59+00:00'}):
            rows=self.fixture()
            rows[1].update(change)
            self.assertFalse(proof_overlap(rows)[0])
        self.assertFalse(proof_overlap(self.fixture()[:1])[0])
