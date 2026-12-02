import hashlib
import unittest
from unittest.mock import patch
from neon_diagnostics import validate_target,safe_connection_category,LabConnectionError,trusted_ca_bundle

class DiagnosticsTests(unittest.TestCase):
    def test_fixed_classification(self):
        cases=(('password authentication failed for user sentinel','AUTHENTICATION'),('certificate verify failed sentinel','TLS_CHAIN'),('root certificate file missing sentinel','TLS_TRUST_STORE'),('does not match host name sentinel','TLS_HOSTNAME'),('could not translate host name sentinel','DNS'),('channel binding required sentinel','CHANNEL_BINDING'),('connection timed out sentinel','TIMEOUT'),('connection refused sentinel','NETWORK'),('invalid connection option sentinel','CLIENT_OPTION'),('secret sentinel','UNCLASSIFIED'),('MASKED_PASSWORD','MASKED_PASSWORD'))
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

    def test_trust_store_fail_closed(self):
        with patch('neon_diagnostics.Path') as path:
            path.return_value.is_file.return_value=False
            with self.assertRaisesRegex(ValueError,'TRUST_STORE_UNAVAILABLE'):
                trusted_ca_bundle()
    def test_trust_store_explicit(self):
        with patch('neon_diagnostics.Path') as path, patch('neon_diagnostics.ssl.create_default_context') as ctx:
            path.return_value.is_file.return_value=True
            path.return_value.stat.return_value.st_size=123
            path.return_value.__str__.return_value='/etc/ssl/certs/ca-certificates.crt'
            ctx.return_value.cert_store_stats.return_value={'x509_ca':1}
            self.assertEqual(trusted_ca_bundle(),'/etc/ssl/certs/ca-certificates.crt')
            ctx.assert_called_once_with(cafile='/etc/ssl/certs/ca-certificates.crt')
            ctx.return_value.cert_store_stats.return_value={'x509_ca':0}
            with self.assertRaisesRegex(ValueError,'TRUST_STORE_UNAVAILABLE'):
                trusted_ca_bundle()
