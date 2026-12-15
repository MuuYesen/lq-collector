"""Private current Collector health and durable ownership fencing."""

import json
import os
from pathlib import Path
import tempfile
import time


def mark_uncertain(root,source_id):
    """Persist ownership uncertainty across restarts until a definitive host reply clears it."""
    path=Path(root)/'generic-source-uncertain.json'
    try:fd=os.open(path,os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600)
    except FileExistsError:return
    with os.fdopen(fd,'w')as stream:
        json.dump(dict(schema='leafquant.collector-ownership-uncertain.v1',source_id=source_id,
            observed_at_ns=time.time_ns(),status='unknown'),stream,separators=(',',':'))
        stream.flush();os.fsync(stream.fileno())
    parent=os.open(path.parent,os.O_RDONLY|os.O_DIRECTORY)
    try:os.fsync(parent)
    finally:os.close(parent)


def clear_uncertain(root):
    """Remove the ownership-uncertain marker once a definitive host reply arrives."""
    path=Path(root)/'generic-source-uncertain.json'
    try:os.unlink(path)
    except FileNotFoundError:return
    parent=os.open(path.parent,os.O_RDONLY|os.O_DIRECTORY)
    try:os.fsync(parent)
    finally:os.close(parent)


class Health:
    """Small current diagnostics only; no tick history, credentials or raw responses."""
    def __init__(self,root,source_id):
        self.root=Path(root);self.source_id=source_id
        self.current={'schema':'leafquant.collector-health.v1','source_id':source_id,
                      'strategy_activity':'unknown','collection_authorization':'unknown','symbols':{},'account':{}}
        self.last=0
        self.diagnostics=[]

    def record_diagnostic(self,value):
        if (not isinstance(value,dict)or set(value)not in ({'phase','chain'},{'phase','chain','depth_frames'})
                or ('depth_frames'in value and(type(value['depth_frames'])is not list or len(value['depth_frames'])>3))):
            raise ValueError('Safe source diagnostic required')
        self.diagnostics.append(dict(value,observed_utc_ns=time.time_ns()))
        while len(self.diagnostics)>4 or len(json.dumps(self.diagnostics,separators=(',',':')).encode())>4096:
            self.diagnostics.pop(0)
        self.update(source_diagnostics=list(self.diagnostics))

    def update(self,role=None,**fields):
        if role=='market':
            symbol=fields.pop('symbol');target=self.current['symbols'].setdefault(symbol,{})
        elif role=='account':target=self.current['account']
        else:target=self.current
        target.update(fields)
        if fields.get('websocket')is True:target['applied_observed_at_ns']=time.time_ns()
        if time.monotonic()-self.last<1:return
        self.current['observed_at_ns']=time.time_ns()
        descriptor,temporary=tempfile.mkstemp(prefix='.generic-health-',dir=self.root)
        try:
            with os.fdopen(descriptor,'w')as stream:
                os.fchmod(stream.fileno(),0o600);json.dump(self.current,stream,separators=(',',':'));stream.flush();os.fsync(stream.fileno())
            os.replace(temporary,self.root/'generic-health.json');self.last=time.monotonic()
        finally:
            try:os.unlink(temporary)
            except FileNotFoundError:pass
