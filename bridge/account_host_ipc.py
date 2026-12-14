"""Host-only account selection over a peer-authenticated local Unix socket."""
import json,os,re,socket,stat,struct
from pathlib import Path

SCHEMA='leafquant.host-account-view.v1'
try:
    from leafquant_runtime.host_collector_authorization import COLLECTION_SCHEMA, build_collection_request
except ImportError:
    from host_collector_authorization import COLLECTION_SCHEMA, build_collection_request

def opaque_account_id(value):
    import hashlib
    if not isinstance(value,str) or not value or len(value)>4096 or any(ord(c)<32 for c in value):raise ValueError('registered account id required')
    return hashlib.sha256(('leafquant-host-account-v1\0'+value).encode()).hexdigest()

def peer_uid(connection):
    if not hasattr(socket,'SO_PEERCRED'):raise ValueError('Unix peer credentials unavailable')
    return struct.unpack('3i',connection.getsockopt(socket.SOL_SOCKET,socket.SO_PEERCRED,12))[1]

def _frame(conn):
    body=b''
    while not body.endswith(b'\n'):
        part=conn.recv(4096)
        if not part or len(body)+len(part)>65536:raise ValueError('invalid bounded host frame')
        body+=part
    def unique(pairs):
        out={}
        for key,value in pairs:
            if key in out:raise ValueError('duplicate host frame key')
            out[key]=value
        return out
    return json.loads(body,object_pairs_hook=unique)

def respond_observation(conn,observer,*,allowed_uid):
    """Respond to one authenticated local request; never echo configs or credentials."""
    if peer_uid(conn)!=allowed_uid:raise ValueError('untrusted local client')
    request=_frame(conn)
    if request!={'schema':SCHEMA,'op':'observe'}:raise ValueError('invalid host observation request')
    try:
        result=observer()
        if result is None:response={'schema':SCHEMA,'status':'unknown'}
        elif isinstance(result,(set,frozenset)):response={'schema':SCHEMA,'status':'ok','accounts':sorted(opaque_account_id(x) for x in result)}
        else:raise ValueError('invalid account observation')
    except Exception:response={'schema':SCHEMA,'status':'unknown'}
    conn.sendall(json.dumps(response,separators=(',',':')).encode()+b'\n')

def read_accounts(path,*,expected_uid,registered_ids,timeout=5):
    """Read only current account IDs; unknown/error never means an empty set."""
    return _read_accounts(path,expected_uid=expected_uid,registered_ids=registered_ids,timeout=timeout,schema=SCHEMA,operation='observe')

def read_collection_authorization(path,*,expected_uid,registered_ids,timeout=5):
    """Independent permission, never a reinterpretation of strategy activity."""
    return _read_accounts(path,expected_uid=expected_uid,registered_ids=registered_ids,timeout=timeout,schema=COLLECTION_SCHEMA,operation='authorize_collection')

def _read_accounts(path,*,expected_uid,registered_ids,timeout,schema,operation,running_only=False):
    path=Path(path)
    if (not path.is_absolute() or path.parent.resolve()!=path.parent or type(expected_uid) is not int or expected_uid<0
            or not isinstance(registered_ids,set) or not registered_ids or not 0<timeout<=30):raise ValueError('trusted local source required')
    before=path.lstat()
    if not stat.S_ISSOCK(before.st_mode) or before.st_uid!=expected_uid or stat.S_IMODE(before.st_mode)!=0o600:raise ValueError('private host socket required')
    with socket.socket(socket.AF_UNIX,socket.SOCK_STREAM) as conn:
        conn.settimeout(timeout);conn.connect(str(path));after=path.lstat()
        if (before.st_dev,before.st_ino)!=(after.st_dev,after.st_ino) or peer_uid(conn)!=expected_uid:raise ValueError('host peer changed')
        request=build_collection_request(operation,running_only=running_only)
        if request['schema']!=schema:raise ValueError('collection schema mismatch')
        conn.sendall(json.dumps(request,separators=(',',':')).encode()+b'\n');value=_frame(conn)
    if value=={'schema':schema,'status':'unknown'}:return None
    mapping={opaque_account_id(x):x for x in registered_ids}
    if len(mapping)!=len(registered_ids):raise ValueError('account projection collision')
    if not isinstance(value,dict) or set(value)!={'schema','status','accounts'} or value['schema']!=schema or value['status']!='ok' or not isinstance(value['accounts'],list) or any(not isinstance(x,str) for x in value['accounts']) or len(set(value['accounts']))!=len(value['accounts']) or not set(value['accounts'])<=set(mapping):raise ValueError('invalid host account response')
    return {mapping[x] for x in value['accounts']}


class HostSocketAdapter:
    def __init__(self,path,*,expected_uid,registered_ids,timeout=5):
        self.path=path;self.uid=expected_uid;self.registered_ids=set(registered_ids);self.timeout=timeout
    async def read(self):
        import asyncio
        return await asyncio.to_thread(read_accounts,self.path,expected_uid=self.uid,registered_ids=self.registered_ids,timeout=self.timeout)


class HostCollectionAuthorizationAdapter(HostSocketAdapter):
    async def read(self):
        import asyncio
        return await asyncio.to_thread(_read_accounts,self.path,expected_uid=self.uid,registered_ids=self.registered_ids,
                timeout=self.timeout,schema=COLLECTION_SCHEMA,operation='authorize_collection',running_only=True)
