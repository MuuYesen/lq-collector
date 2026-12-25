"""One collection lifecycle for all registered adapters; authorization is separate from activity."""
import asyncio
import hashlib,json,re
from pathlib import PurePath
from account_worker_gate import SourceOwnershipUncertain
from leafquant_runtime.iam_ingress import WireProtocolUnsupportedError


async def _ignore_report(value): pass


def safe_depth_frame(payload):
    """One frame's structure only; no IDs, values or accumulated book state."""
    wire=json.dumps(payload,separators=(',',':'),allow_nan=False).encode()
    if len(wire)>2*1024*1024:raise ValueError('Diagnostic frame exceeds bound')
    new=payload.get('newQuotes');deleted=payload.get('deletedQuotes')
    fields={key:dict(types=[],missing=0,invalid_u64=0,digits=[0,0])for key in ('id','bid','ask','size')}
    fields['size']['invalid_u64_classes']=dict(zero=0,negative=0,u64_overflow=0,other=0)
    def positive(value):
        if type(value)is int:return value if 0<value<2**64 else None
        if type(value)is str and re.fullmatch(r'[0-9]{1,20}',value):
            number=int(value);return number if 0<number<2**64 else None
        return None
    ids=set();duplicate=False;masks=set()
    for quote in new[:10000]if type(new)is list else ():
        if type(quote)is not dict:continue
        masks.add(int('bid'in quote)+2*int('ask'in quote))
        for key,summary in fields.items():
            if key not in quote:summary['missing']+=1;continue
            value=quote[key];kind=type(value).__name__
            kind=kind if kind in ('str','int','float','bool','list','dict','NoneType')else'other'
            if kind not in summary['types']:summary['types'].append(kind);summary['types'].sort()
            number=positive(value)
            if number is None:
                summary['invalid_u64']+=1
                if key=='size':
                    integer=value if type(value)is int else int(value)if type(value)is str and re.fullmatch(r'-?[0-9]{1,64}',value)else None
                    category='zero'if integer==0 else'negative'if integer is not None and integer<0 else'u64_overflow'if integer is not None and integer>=2**64 else'other'
                    summary['invalid_u64_classes'][category]+=1
                continue
            digits=len(str(value));lo,hi=summary['digits'];summary['digits']=[min(lo or digits,digits),max(hi,digits)]
            if key=='id':duplicate=duplicate or number in ids;ids.add(number)
    overlap=False;invalid_deleted=0
    for value in deleted[:10000]if type(deleted)is list else ():
        number=positive(value)
        if number is None:invalid_deleted+=1
        else:overlap=overlap or number in ids
    return dict(payload_sha256=hashlib.sha256(wire).hexdigest(),payload_bytes=len(wire),
        new_count=min(len(new),10000)if type(new)is list else None,
        delete_count=min(len(deleted),10000)if type(deleted)is list else None,
        arrays_valid=type(new)is list and type(deleted)is list,
        truncated=(type(new)is list and len(new)>10000)or(type(deleted)is list and len(deleted)>10000),
        fields=fields,side_masks=sorted(masks),duplicate_new_ids=duplicate,
        new_delete_overlap=overlap,invalid_deleted=invalid_deleted)


def safe_exception(error,phase):
    """Bounded code locations and fixed reason codes; never args, messages or locals."""
    if not isinstance(error,BaseException)or phase not in ('authority','factory','adapter','data_output'):
        raise ValueError('Fixed diagnostic phase and exception required')
    reasons={'Depth size loses instrument precision':'depth_size_precision',
             'Broker price loses instrument precision':'depth_price_precision',
             'Standard book lacks current native epoch/clock evidence':'depth_clock_evidence',
             'Depth connection epoch changed; reconnect explicitly':'depth_epoch_changed',
             'Crossed depth':'depth_crossed',
             'Depth levels are duplicated or out of order':'depth_level_order'}
    native_depth=('invalid depth integer','missing depth field','depth account or symbol mismatch',
        'invalid depth array','depth quote requires exactly one side','depth symbol or event capacity mismatch',
        'invalid depth deletion','invalid or duplicate depth quote','depth capacity exceeded',
        'depth size overflow','crossed depth book','Depth connection epoch mismatch','Depth event exceeds wire bound')
    depth_codes=('invalid_integer','missing_field','scope_mismatch','invalid_array','invalid_side',
        'capacity_mismatch','invalid_deletion','invalid_quote','capacity_exceeded','size_overflow',
        'crossed_book','epoch_mismatch','wire_bound')
    reasons.update(zip(native_depth,('native_depth_'+code for code in depth_codes)))
    acquire=('Account processing epoch failed; recreate session','OAuth session source lock unavailable',
        'OAuth session watcher lock unavailable','OAuth generation changed or grant is unavailable before authentication',
        'OAuth generation changed during authentication','Isolated Open API session already leased',
        'Open API failed during authentication','Open API session epoch exhausted','Open API connection timed out',
        'Open API connection failed','Open API granted account identity is absent or ambiguous',
        'Open API account authorization identity mismatch','Open API trader identity mismatch',
        'Open API token response identity mismatch','Open API token permission scope is absent or unsupported',
        'Open API events closed','Open API session unavailable')
    acquire_codes=('epoch_failed','source_lock','watcher_lock','generation_before_auth','generation_during_auth',
        'already_leased','authentication_failed','epoch_exhausted','connection_timeout','connection_failed',
        'ambiguous_identity','account_mismatch','trader_mismatch','token_identity_mismatch','token_scope',
        'events_closed','session_unavailable')
    reasons.update(zip(acquire,('native_acquire_'+code for code in acquire_codes)))
    reasons['Open API account is not authenticated']='native_account_not_authenticated'
    chain=[];seen=set()
    while error is not None and id(error)not in seen and len(chain)<3:
        seen.add(id(error));frames=[];tb=error.__traceback__;steps=0
        while tb is not None and steps<32:
            code=tb.tb_frame.f_code;module=PurePath(code.co_filename).name;name=code.co_name
            frames.append(dict(module=module if re.fullmatch(r'[A-Za-z0-9_.-]{1,48}',module)else'unknown',
                function=name if re.fullmatch(r'[A-Za-z0-9_.<>]{1,48}',name)else'unknown',line=tb.tb_lineno))
            frames=frames[-4:];tb=tb.tb_next;steps+=1
        name=type(error).__name__;args=error.args
        reason=reasons.get(args[0])if len(args)==1 and type(args[0])is str and len(args[0])<=96 else None
        if reason is None and len(args)>=1 and type(args[0])is str and re.fullmatch(r'[A-Z_]{1,40}',args[0]):
            reason=args[0].lower()
        code=getattr(error,'code',None)  # gateway errors carry a stable machine code (e.g. QUOTE_GAP) next to the message
        if reason is None and type(code)is str and re.fullmatch(r'[A-Z_]{1,40}',code):
            reason=code.lower()
        if reason=='depth_price_precision'and not any(f['module']=='depth.py'for f in frames):
            reason='instrument_price_precision'
        item=dict(error_class=name if re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]{0,63}',name)else'Exception',frames=frames,reason=reason)
        detail=getattr(error,'diagnostic',None)  # bounded evidence an error chooses to expose: identifiers and counters only
        if type(detail)is dict and len(detail)<=8:
            safe={k:v for k,v in detail.items()if type(k)is str and re.fullmatch(r'[a-z_]{1,32}',k)
                  and (v is None or type(v)is int or (type(v)is str and re.fullmatch(r'[A-Za-z0-9_-]{1,128}',v)))}
            if safe:item['detail']=safe
        chain.append(item)
        error=error.__cause__ or(None if error.__suppress_context__ else error.__context__)
    return dict(phase=phase,chain=chain)


async def run_source(factory, authorize, publish, stop, *, report=_ignore_report,
                     on_error=_ignore_report,poll_seconds=1, retry_seconds=1, revoked_seconds=10, max_records=16, max_bytes=2*1024*1024):
    if (not 0 < poll_seconds <= 30 or not 0 < retry_seconds <= 30 or not 0 < revoked_seconds <= 60
            or type(max_records) is not int or not 1 <= max_records <= 128
            or type(max_bytes) is not int or not 1024 <= max_bytes <= 2*1024*1024):
        raise ValueError('Bounded collection runtime required')
    failures=0
    async def diagnose(error,phase):
        try:await asyncio.wait_for(on_error(safe_exception(error,phase)),.1)
        except Exception:pass  # Diagnostics never replace authority or release evidence.

    async def qualification():
        try:
            status=await asyncio.wait_for(authorize(),10)
            if status not in ('authorized','revoked','unknown'): return 'unknown'
            return status
        except Exception as error:
            await diagnose(error,'authority');return 'unknown'

    async def delay(seconds):
        try: await asyncio.wait_for(stop.wait(),seconds)
        except TimeoutError: pass

    while not stop.is_set():
        status=await qualification()
        await report(status)
        if status!='authorized':
            # An explicitly revoked source (e.g. a stopped strategy) asks again slowly: every host-gate answer costs a
            # full docker inventory scan on the source host, which is a single saturated CPU.
            await delay(max(poll_seconds,revoked_seconds) if status=='revoked' else poll_seconds)
            continue
        try:adapter=factory()
        except Exception as error:
            # Factories are inert: no broker lease is acquired before run.
            # A missing protected reference does not fence unrelated sources.
            failures+=1;await diagnose(error,'factory');await report('source_'+type(error).__name__)
            await delay(min(30,retry_seconds*2**min(failures-1,5)))
            continue
        local=asyncio.Event();queue=asyncio.Queue(maxsize=max_records);bytes_pending=0
        overflow=asyncio.get_running_loop().create_future();tasks=[];owner_task=None
        def emit(event):
            nonlocal bytes_pending
            if not isinstance(event,dict): raise ValueError('Standard adapter event required')
            size=len(json.dumps(event,separators=(',',':'),allow_nan=False).encode())
            if queue.full() or bytes_pending+size>max_bytes:
                if not overflow.done(): overflow.set_result(True)
                return
            bytes_pending+=size
            queue.put_nowait((event,size))
        async def consume():
            nonlocal bytes_pending
            while not local.is_set():
                event,size=await queue.get();bytes_pending-=size
                await publish(event)
        async def guard():
            while not local.is_set():
                current=await qualification()
                if current!='authorized':
                    await report(current)
                    return
                try: await asyncio.wait_for(local.wait(),poll_seconds)
                except TimeoutError: pass
        try:
            # Resolving a protected reference can take time. Recheck the current
            # authority after construction and before any broker/session task.
            current=await qualification()
            if current!='authorized':
                await report(current)
                continue
            owner_task=asyncio.create_task(adapter.run(emit,local))
            tasks=[asyncio.create_task(consume()),asyncio.create_task(guard()),asyncio.create_task(stop.wait())]
            done,_=await asyncio.wait([owner_task,overflow,*tasks],return_when=asyncio.FIRST_COMPLETED)
            for task in done: task.result()
            if overflow in done: raise BufferError('Collector event budget exhausted')
            if owner_task in done and not stop.is_set(): raise ConnectionError('Adapter ended')
            failures=0
        except (asyncio.CancelledError, WireProtocolUnsupportedError): raise
        except Exception as error:
            failures+=1
            await diagnose(error,'adapter')
            await report('source_'+type(error).__name__)
        finally:
            local.set()
            for task in tasks: task.cancel()
            await asyncio.gather(*tasks,return_exceptions=True)
            if owner_task is not None:
                try:
                    _,pending=await asyncio.wait({owner_task},timeout=40)
                except asyncio.CancelledError:
                    if not owner_task.done():
                        raise SourceOwnershipUncertain('Adapter release interrupted before exit') from None
                else:
                    if pending:
                        owner_task.cancel()
                        raise SourceOwnershipUncertain('Adapter shutdown deadline exceeded') from None
                # A finished task may itself have raised TimeoutError. The
                # independent close proof determines whether it can be retried.
                if not owner_task.cancelled():
                    owner_task.exception()
            try:
                proof=await asyncio.wait_for(adapter.close(),40)
                if (not isinstance(proof,dict) or set(proof)!={'worker_exited','inflight_drained','writer_released'}
                        or any(value is not True for value in proof.values())):
                    raise ValueError('Source drain is not confirmed')
            except BaseException:
                raise SourceOwnershipUncertain('Collector source ownership uncertain') from None
            if not overflow.done(): overflow.cancel()
        if not stop.is_set(): await delay(min(30,retry_seconds*2**min(max(0,failures-1),5)))
