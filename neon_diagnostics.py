"""Fixed-label, secret-free diagnostics for the approved isolated Neon endpoint."""
import hashlib
import re

# SHA-256 of the verified lab endpoint; do not disclose its hostname in logs.
ENDPOINT_SHA256='6aeac11ceb973c98ad7bf0f5a9ec76e200d0cf149ff9c0babeb99ef1a9a1c016'
INPUT_CODES=frozenset(('MISSING_LAB_SECRET','RAW_POSTGRES_URI_REQUIRED','UNEXPECTED_CONNECTION_OPTION','DIRECT_NEON_ENDPOINT_REQUIRED','WRONG_LAB_IDENTITY','WRONG_APPROVED_ENDPOINT','MASKED_PASSWORD','UNSUPPORTED_CHANNEL_BINDING'))

class LabConnectionError(RuntimeError):
    def __init__(self,role,stage,category,libpq_version):
        super().__init__(category)
        self.role=role
        self.stage=stage
        self.category=category
        self.libpq_version=libpq_version

    def proof(self):
        return {'role':self.role,'stage':self.stage,'category':self.category,'libpq_version':self.libpq_version}

def validate_target(host,password,channel):
    if hashlib.sha256(host.encode('ascii')).hexdigest()!=ENDPOINT_SHA256:
        raise ValueError('WRONG_APPROVED_ENDPOINT')
    if re.fullmatch(r'\*+',password) or password.lower() in ('<password>','[password]','your_password','password_here'):
        raise ValueError('MASKED_PASSWORD')
    if channel not in ('prefer','require'):
        raise ValueError('UNSUPPORTED_CHANNEL_BINDING')
    return channel

def safe_connection_category(error):
    state=getattr(error,'sqlstate',None)
    if state in ('28P01','28000'): return 'AUTHENTICATION'
    if state=='42501': return 'PERMISSION'
    if state=='3D000': return 'DATABASE_OR_ROLE'
    message=str(error)
    if message in INPUT_CODES: return message
    message=message.lower()
    categories=(
        ('CHANNEL_BINDING',('channel binding',)),
        ('TLS_CERTIFICATE',('certificate verify failed','certificate verification','root certificate','does not match host name','ssl error','ssl connection is required')),
        ('AUTHENTICATION',('password authentication failed','no password supplied','authentication failed')),
        ('DATABASE_OR_ROLE',('database does not exist','role does not exist','endpoint is disabled','endpoint id is not specified')),
        ('DNS',('could not translate host name','name or service not known','temporary failure in name resolution')),
        ('TIMEOUT',('timeout expired','connection timed out')),
        ('NETWORK',('connection refused','network is unreachable','server closed the connection unexpectedly')),
        ('CLIENT_OPTION',('invalid connection option','invalid sslmode value','invalid connection string','invalid dsn','missing "="')),
    )
    for category,patterns in categories:
        if any(pattern in message for pattern in patterns): return category
    return 'UNCLASSIFIED'
