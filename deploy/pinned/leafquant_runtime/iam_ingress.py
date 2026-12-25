"""Collector IAM possession proof. Reuses Monitor's explicit IAM dictionary.

No default credential chain, STS call, file token, secret transmission or logging.
A challenge is signed locally and delivered only to Vantage over TLS. Reconnect
fetches a fresh challenge; never retry a consumed proof. v1 accepts registered long-lived IAM user keys.
"""
import base64
from contextlib import asynccontextmanager
import datetime as dt
import hashlib
import hmac
import http.client
import json
import re
from urllib.parse import urlencode, urlsplit

PROTOCOL = 'leafquant.sts.v1'
WIRE_PROTOCOL = 'leafquant.market-view.v2'
# Vantage is served under /vantage of the Sentinel origin (2026-12-25). The stream address comes from the configuration
# (collector_configuration.vantage_origin + optional stream_path); these are only the defaults when stream_path is absent.
DEFAULT_STREAM_PATH = '/vantage/api/cfd/stream'
HOST = 'sts.ap-southeast-1.amazonaws.com'
BODY = 'Action=GetCallerIdentity&Version=2011-06-15'


class WireProtocolUnsupportedError(RuntimeError):
    """Raised when the Vantage relay rejects Collector's wire_protocol (426 / 4001)."""

    def __init__(self, message, *, required=None, actual=None):
        super().__init__(message)
        self.required = required
        self.actual = actual


def _deny():
    raise ValueError('IAM ingress configuration denied')


def _https_host(value, *, expected_path=''):
    if not isinstance(value, str) or not value or any(ord(c) < 33 or ord(c) == 127 for c in value):
        _deny()
    parsed = urlsplit(value)
    if (parsed.scheme != 'https' or not parsed.netloc or '@' in parsed.netloc
            or parsed.path != expected_path or parsed.query or parsed.fragment):
        _deny()
    return parsed.netloc


def _stream_path(value=None):
    """The configured stream path (default DEFAULT_STREAM_PATH): a plain absolute path ending in /api/cfd/stream."""
    if value is None:
        return DEFAULT_STREAM_PATH
    if not isinstance(value, str) or not re.fullmatch(r'/(?:[a-z0-9-]+/)*api/cfd/stream', value):
        _deny()
    return value


def _scope(binding_id, generation, role):
    if (not isinstance(binding_id,str) or not 1<=len(binding_id)<=256
        or any(ord(c)<33 or ord(c)==127 for c in binding_id)
        or isinstance(generation,bool) or not re.fullmatch(r'[1-9][0-9]{0,15}',str(generation))
        or role not in ('account','market')):
        _deny()
    return dict(audience='vantage-collector',binding_id=binding_id,generation=str(generation),role=role)

def validate_credentials(credentials):
    """Validate and return the same explicit object; never discover/copy keys."""
    if (not isinstance(credentials,dict) or set(credentials)-{'access_key_id','secret_access_key','session_token'}
        or set(credentials)!={'access_key_id','secret_access_key'}
        or any(not isinstance(v,str) or not v or len(v)>8192 or re.search(r'[\x00-\x20\x7f]',v) for v in credentials.values())
        or not re.fullmatch(r'AKIA[A-Z0-9]{16}',credentials['access_key_id'])):
        _deny()
    return credentials

def sign_challenge(credentials, challenge, *, now=None):
    """Return only challenge ID and signed headers; no key secret in output."""
    validate_credentials(credentials)
    if (not isinstance(challenge,dict) or set(challenge)!={'protocol','challenge_id','expires_in','method','url','body','region','headers'}
        or challenge['protocol']!=PROTOCOL or challenge['expires_in']!=60
        or not re.fullmatch(r'[a-f0-9]{8}-[a-f0-9]{4}-[1-5][a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}',str(challenge['challenge_id']))
        or challenge['method']!='POST' or challenge['url']!='https://'+HOST+'/'
        or challenge['body']!=BODY or challenge['region']!='ap-southeast-1'):
        _deny()
    headers=challenge['headers']
    if (not isinstance(headers,dict) or set(headers)!={'host','content-type','x-leafquant-context'}
        or headers['host']!=HOST or headers['content-type']!='application/x-www-form-urlencoded; charset=utf-8'
        or not re.fullmatch('[a-f0-9]{64}',str(headers['x-leafquant-context']))):
        _deny()
    stamp=now or dt.datetime.now(dt.timezone.utc)
    if stamp.tzinfo is None: _deny()
    date=stamp.astimezone(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    headers={**headers,'x-amz-date':date}
    names=sorted(headers);signed=';'.join(names)
    canonical='POST\n/\n\n'+''.join(k+':'+headers[k]+'\n' for k in names)+'\n'+signed+'\n'+hashlib.sha256(BODY.encode()).hexdigest()
    scope=date[:8]+'/ap-southeast-1/sts/aws4_request'
    to_sign='AWS4-HMAC-SHA256\n'+date+'\n'+scope+'\n'+hashlib.sha256(canonical.encode()).hexdigest()
    key=('AWS4'+credentials['secret_access_key']).encode()
    for part in (date[:8],'ap-southeast-1','sts','aws4_request'):key=hmac.new(key,part.encode(),hashlib.sha256).digest()
    signature=hmac.new(key,to_sign.encode(),hashlib.sha256).hexdigest()
    headers['authorization']='AWS4-HMAC-SHA256 Credential='+credentials['access_key_id']+'/'+scope+', SignedHeaders='+signed+', Signature='+signature
    return dict(challenge_id=challenge['challenge_id'],headers=headers)

def collector_header(credentials, challenge, *, binding_id, generation, role):
    scope=_scope(binding_id,generation,role)
    value=dict(proof=sign_challenge(credentials,challenge),scope=scope)
    raw=json.dumps(value,separators=(',',':')).encode()
    if len(raw)>20000:_deny()
    return 'LeafQuant-IAM '+base64.urlsafe_b64encode(raw).decode().rstrip('=')

def connection_header(credentials, *, binding_id, generation, role, challenge_host, connection_for=None):
    """Fetch a fresh challenge at the configured authority and return WSS auth header.

    Pass this result in Authorization on the existing Collector WSS connection.
    Do not persist it or place it in a URL. Consumers reconnect within 60 seconds.
    """
    scope=_scope(binding_id,generation,role)
    conn=(connection_for or http.client.HTTPSConnection)(challenge_host,timeout=3)
    try:
        conn.request('POST','/api/collector/challenge',body=json.dumps(scope),headers={'Content-Type':'application/json'})
        response=conn.getresponse();body=response.read(24577)
        if response.status!=200 or len(body)>24576:_deny()
        return collector_header(credentials,json.loads(body),binding_id=binding_id,generation=generation,role=role)
    except Exception:
        raise ValueError('IAM ingress authority unavailable') from None
    finally:conn.close()


def _upgrade_rejection(error):
    response = getattr(error, 'response', None)
    status = getattr(response, 'status_code', None)
    if status != 426:
        return None
    raw = getattr(response, 'body', b'') or b''
    try:
        payload = json.loads(raw.decode('utf-8', errors='replace')) if isinstance(raw, (bytes, bytearray)) else {}
    except ValueError:
        payload = {}
    required = payload.get('required') if isinstance(payload, dict) else None
    actual = payload.get('actual') if isinstance(payload, dict) else None
    message = payload.get('message') if isinstance(payload, dict) else None
    if not isinstance(message, str) or not message:
        message = f'Collector wire_protocol {WIRE_PROTOCOL} unsupported; upgrade to {required or "latest"}'
    return WireProtocolUnsupportedError(message, required=required, actual=actual)


@asynccontextmanager
async def collector_connection(credentials, *, binding_id, generation, role, challenge_host, vantage_host, stream_path=DEFAULT_STREAM_PATH, symbol=None, connect_for=None, wire_protocol=WIRE_PROTOCOL):
    """One read-only Collector WSS connection; caller owns bounded retry/outbox.

    Each invocation obtains a fresh challenge. websockets is loaded only when
    connecting, not when signing or constructing configuration. No old Bearer or
    alternate host fallback. Server closes expired/revoked connections.
    """
    import asyncio
    _scope(binding_id,generation,role)
    if symbol is not None and (role!='market' or not isinstance(symbol,str) or not symbol or len(symbol)>64):_deny()
    if connect_for is None:
        from websockets.asyncio.client import connect
        connect_for=connect
    header=await asyncio.to_thread(connection_header,credentials,binding_id=binding_id,generation=generation,role=role,challenge_host=challenge_host)
    target=f'wss://{vantage_host}{stream_path}?'+urlencode(dict(binding_id=binding_id,role=role,**({'symbol':symbol} if symbol is not None else {})))
    headers={'Authorization':header,'X-LeafQuant-Wire-Protocol':wire_protocol}
    try:
        async with connect_for(target,additional_headers=headers,proxy=None,compression=None,
                               ping_interval=10,ping_timeout=20,max_size=8388608,open_timeout=5) as socket:
            yield socket
    except Exception as error:
        rejection=_upgrade_rejection(error)
        if rejection is not None:
            raise rejection from None
        raise


class CollectorIngress:
    """Inert v1 adapter to the signed-in configuration; holds the original dict.

    Constructing this object performs no IO and never provisions IAM. The same
    dictionary may be passed to MonitorConnection or an independent SQS adapter.
    """
    protocol=PROTOCOL

    def __init__(self,credentials,*,binding_id,generation,role,challenge_host,vantage_host,stream_path=DEFAULT_STREAM_PATH):
        scope=_scope(binding_id,generation,role)
        self.credentials=validate_credentials(credentials)
        self.binding_id,self.generation,self.role=scope['binding_id'],scope['generation'],scope['role']
        self.challenge_host=challenge_host
        self.vantage_host=vantage_host
        self.stream_path=stream_path

    @classmethod
    def from_configuration(cls,value,*,binding_id,role,fixed_authority=None):
        """fixed_authority=(challenge_host, vantage_host): a host-side gate pins its trusted authority; None accepts the configured https hosts."""
        if not isinstance(value,dict):_deny()
        c=value.get('collector_configuration');sender=value.get('sender_configuration')
        if (not isinstance(c,dict) or not isinstance(sender,dict) or c.get('available') is not True
            or c.get('protocol')!=cls.protocol or c.get('credential_source')!='sender_configuration.credentials'
            or not isinstance(c.get('roles'),list) or not c['roles'] or any(not isinstance(x,str) for x in c['roles']) or len(c['roles'])!=len(set(c['roles']))
            or any(x not in ('account','market') for x in c['roles']) or role not in c['roles']
            or not isinstance(c.get('bindings'),list) or not 1<=len(c['bindings'])<=256):_deny()
        challenge_host=_https_host(c.get('challenge_url'),expected_path='/api/collector/challenge')
        vantage_host=_https_host(c.get('vantage_origin'),expected_path='')
        path=_stream_path(c.get('stream_path'))
        if fixed_authority is not None and (challenge_host,vantage_host)!=tuple(fixed_authority):_deny()
        found=[];seen=set()
        for row in c['bindings']:
            if not isinstance(row,dict) or set(row)!={'binding_id','generation'}:_deny()
            scope=_scope(row['binding_id'],row['generation'],role)
            if scope['binding_id'] in seen:_deny()
            seen.add(scope['binding_id'])
            if scope['binding_id']==binding_id:found.append(scope)
        if len(found)!=1:_deny()
        return cls(sender.get('credentials'),binding_id=binding_id,generation=found[0]['generation'],role=role,
                   challenge_host=challenge_host,vantage_host=vantage_host,stream_path=path)

    def connect(self, *, symbol=None):
        return collector_connection(self.credentials,binding_id=self.binding_id,generation=self.generation,role=self.role,
                                    challenge_host=self.challenge_host,vantage_host=self.vantage_host,stream_path=self.stream_path,symbol=symbol)
