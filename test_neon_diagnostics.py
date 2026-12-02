import hashlib
import unittest
from unittest.mock import patch
from neon_diagnostics import validate_target,safe_connection_category,LabConnectionError

class DiagnosticsTests(unittest.TestCase):
    def test_fixed_classification(self):
        cases=(('password authentication failed for user sentinel','AUTHENTICATION'),('certificate verify failed sentinel','TLS_CERTIFICATE'),('could not translate host name sentinel','DNS'),('channel binding required sentinel','CHANNEL_BINDING'),('connection timed out sentinel','TIMEOUT'),('connection refused sentinel','NETWORK'),('invalid connection option sentinel','CLIENT_OPTION'),('secret sentinel','UNCLASSIFIED'),('MASKED_PASSWORD','MASKED_PASSWORD'))
        for msg,expected in cases:
            with self.subTest(expected=expected):
                actual=safe_connection_category(RuntimeError(msg))
                self.assertEqual(actual,expected)
                self.assertNotIn('sentinel',actual)
    def test_target_and_binding(self):
        host='ep-synthetic.example.neon.tech'
        with patch('neon_diagnostics.ENDPOINT_SHA256',hashlib.sha256(host.encode()).hexdigest()):
            self.assertEqual(validate_target(host,'synthetic-only','require'),'require')
            self.assertEqual(validate_target(host,'synthetic-only','prefer'),'prefer')
            for h,p,c in ((host,'******','require'),(host,'<password>','prefer'),(host,'synthetic-only','disable'),('other.example.neon.tech','synthetic-only','prefer')):
                with self.subTest(host=h,channel=c):
                    with self.assertRaises(ValueError): validate_target(h,p,c)
    def test_public_proof(self):
        self.assertEqual(LabConnectionError('xray_lab_a','CONNECT','DNS',170000).proof(),{'role':'xray_lab_a','stage':'CONNECT','category':'DNS','libpq_version':170000})
