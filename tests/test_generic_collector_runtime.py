import asyncio
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/'bridge'))


class RuntimeTests(unittest.IsolatedAsyncioTestCase):
    async def test_a_revoked_source_polls_slowly_but_an_unknown_one_keeps_the_fast_poll(self):
        from generic_collector.runtime import run_source

        async def count(status,seconds=.4):
            calls=[];stop=asyncio.Event()
            async def authorize():
                calls.append(status);return status
            async def publish(*args,**kwargs):pass
            task=asyncio.create_task(run_source(lambda:None,authorize,publish,stop,poll_seconds=.02,revoked_seconds=.2))
            await asyncio.sleep(seconds);stop.set();await task
            return len(calls)
        self.assertLessEqual(await count('revoked'),4)    # about one answer per revoked_seconds
        self.assertGreaterEqual(await count('unknown'),10)  # errors and unknown answers still retry quickly

    async def test_cancelled_adapter_still_requires_independent_release_evidence(self):
        from generic_collector.runtime import run_source
        calls=[]
        class Adapter:
            async def run(self,emit,local):raise asyncio.CancelledError()
            async def close(self):calls.append('released');return dict(worker_exited=True,inflight_drained=True,writer_released=True)
        async def authorize():return 'authorized'
        async def publish(event):pass
        with self.assertRaises(asyncio.CancelledError):
            await run_source(Adapter,authorize,publish,asyncio.Event(),poll_seconds=.01)
        self.assertEqual(calls,['released'])

    async def test_inert_factory_failure_retries_after_fresh_authorization(self):
        from generic_collector.runtime import run_source
        stop=asyncio.Event();attempts=[]
        class Adapter:
            async def run(self,emit,local):stop.set();await local.wait()
            async def close(self):return dict(worker_exited=True,inflight_drained=True,writer_released=True)
        def factory():
            attempts.append(1)
            if len(attempts)==1:raise ValueError('Synthetic credential reference unavailable')
            return Adapter()
        async def authorize():return 'authorized'
        async def publish(event):pass
        await asyncio.wait_for(run_source(factory,authorize,publish,stop,poll_seconds=.01,retry_seconds=.01),1)
        self.assertEqual(len(attempts),2)

    async def test_revocation_during_secret_resolution_prevents_first_broker_connection(self):
        from generic_collector.runtime import run_source
        stop=asyncio.Event();state=['authorized'];calls=[]
        class Adapter:
            async def run(self,emit,local):calls.append('broker_connect');await local.wait()
            async def close(self):calls.append('close');return dict(worker_exited=True,inflight_drained=True,writer_released=True)
        def factory():state[0]='revoked';return Adapter()
        async def authorize():return state[0]
        async def publish(event):raise AssertionError('Revoked source must not publish')
        async def report(status):
            if status=='revoked':stop.set()
        await asyncio.wait_for(run_source(factory,authorize,publish,stop,report=report,poll_seconds=.01),1)
        self.assertEqual(calls,['close'])

    async def exercise(self, *, initial='authorized', fail_close=False):
        from generic_collector.runtime import run_source
        stop=asyncio.Event(); log=[]; state=[initial]; count=[0]
        class Adapter:
            async def run(self, emit, halted):
                log.append('connect'); count[0]+=1
                emit({'kind':'quote','source_id':'a'})
                await halted.wait()
            async def close(self):
                log.append('close')
                return dict(worker_exited=True,inflight_drained=not fail_close,writer_released=True)
        async def authorize(): return state[0]
        async def publish(event): log.append(event); state[0]='revoked'
        async def report(value):
            log.append(value)
            if value=='revoked': stop.set()
            if initial=='unknown' and value=='unknown': stop.set()
        await asyncio.wait_for(run_source(Adapter, authorize, publish, stop,
            report=report, poll_seconds=.01, retry_seconds=.01), 1)
        return log, count[0]

    async def test_explicit_authorization_collects_without_strategy_activity_and_revoke_drains(self):
        log,count=await self.exercise()
        self.assertEqual(count,1)
        self.assertIn({'kind':'quote','source_id':'a'},log)
        self.assertIn('close',log)

    async def test_unknown_authorization_never_opens_session_or_becomes_active(self):
        log,count=await self.exercise(initial='unknown')
        self.assertEqual(count,0)
        self.assertIn('unknown',log)
        self.assertNotIn('active',log)

    async def test_unknown_drain_is_terminal_and_does_not_retry(self):
        from account_worker_gate import SourceOwnershipUncertain
        with self.assertRaises(SourceOwnershipUncertain): await self.exercise(fail_close=True)

    async def test_native_request_timeout_retries_only_after_release_and_reauthorization(self):
        from generic_collector.runtime import run_source
        stop = asyncio.Event()
        calls = []

        class Adapter:
            async def run(self, emit, halted):
                calls.append("connect")
                if calls.count("connect") == 1:
                    raise TimeoutError("Native read deadline exceeded")
                emit({"kind": "snapshot"})
                await halted.wait()

            async def close(self):
                calls.append("release")
                return dict(worker_exited=True, inflight_drained=True, writer_released=True)

        async def authorize():
            calls.append("authorize")
            return "authorized"

        async def publish(event):
            calls.append("snapshot")
            stop.set()

        await asyncio.wait_for(run_source(
            Adapter, authorize, publish, stop, poll_seconds=.01, retry_seconds=.01,
        ), 1)
        self.assertEqual(calls.count("release"), 2)
        first_release = calls.index("release")
        second_connect = calls.index("connect", first_release)
        self.assertIn("authorize", calls[first_release + 1:second_connect])
        self.assertIn("snapshot", calls[second_connect + 1:])

    async def test_worker_still_pending_at_shutdown_deadline_fences_source(self):
        from unittest.mock import patch
        from account_worker_gate import SourceOwnershipUncertain
        from generic_collector.runtime import run_source
        stop = asyncio.Event()
        started = []
        released = []
        wait = asyncio.wait

        class Adapter:
            async def run(self, emit, halted):
                started.append(True)
                stop.set()
                await asyncio.Event().wait()

            async def close(self):
                released.append(True)
                return dict(worker_exited=True, inflight_drained=True, writer_released=True)

        async def authorize():
            return "authorized"

        async def publish(event):
            pass

        async def short_shutdown_wait(tasks, *, timeout=None, **kwargs):
            return await wait(tasks, timeout=.01 if timeout == 40 else timeout, **kwargs)

        with patch("generic_collector.runtime.asyncio.wait", side_effect=short_shutdown_wait):
            with self.assertRaisesRegex(SourceOwnershipUncertain, "shutdown deadline exceeded"):
                await asyncio.wait_for(run_source(Adapter, authorize, publish, stop), 1)
        self.assertEqual(started, [True])
        self.assertEqual(released, [])

    async def test_retry_rechecks_authorization_and_uses_new_adapter_after_clean_close(self):
        from generic_collector.runtime import run_source
        stop=asyncio.Event(); calls=[]; attempts=[0]
        class Adapter:
            async def run(self,emit,halted):
                attempts[0]+=1; calls.append('connect')
                if attempts[0]==1: raise ConnectionError()
                emit({'kind':'snapshot'}); await halted.wait()
            async def close(self):
                calls.append('close')
                return dict(worker_exited=True,inflight_drained=True,writer_released=True)
        async def authorize(): calls.append('authorize'); return 'authorized'
        async def publish(value): stop.set()
        await asyncio.wait_for(run_source(Adapter,authorize,publish,stop,poll_seconds=.01,retry_seconds=.01),1)
        self.assertEqual(attempts[0],2)
        self.assertEqual(calls.count('close'),2)
        self.assertGreaterEqual(calls.count('authorize'),2)


class StrategyCollectionTests(unittest.IsolatedAsyncioTestCase):
    async def test_collection_adapter_requests_running_strategy_gate(self):
        from unittest.mock import patch
        from account_host_ipc import HostCollectionAuthorizationAdapter

        with patch('account_host_ipc._read_accounts', return_value={'fixture'}) as read:
            result = await HostCollectionAuthorizationAdapter('/gate', expected_uid=0, registered_ids={'fixture'}).read()
        self.assertEqual(result, {'fixture'})
        self.assertEqual(read.call_args.kwargs['operation'], 'authorize_collection')
        self.assertTrue(read.call_args.kwargs['running_only'])

    async def test_confirmed_stop_drains_only_one_source_and_restart_reopens_it(self):
        from generic_collector.runtime import run_source

        active={'ctrader':True,'mt5':True}
        opened={'ctrader':0,'mt5':0}
        released={'ctrader':0,'mt5':0}
        stop=asyncio.Event()

        async def run(name):
            class Adapter:
                async def run(self,emit,halted):
                    opened[name]+=1
                    await halted.wait()

                async def close(self):
                    released[name]+=1
                    return dict(worker_exited=True,inflight_drained=True,writer_released=True)

            async def authorize():
                return 'authorized' if active[name] else 'revoked'

            async def publish(_):
                raise AssertionError('Fixture emits no data')

            await run_source(Adapter,authorize,publish,stop,poll_seconds=.01,retry_seconds=.01,revoked_seconds=.01)

        async def until(condition):
            async with asyncio.timeout(1):
                while not condition():
                    await asyncio.sleep(.005)

        tasks=[asyncio.create_task(run(name)) for name in active]
        try:
            await until(lambda: opened=={'ctrader':1,'mt5':1})
            active['ctrader']=False
            await until(lambda: released['ctrader']==1)
            await asyncio.sleep(.03)
            self.assertEqual(opened,{'ctrader':1,'mt5':1})
            self.assertEqual(released,{'ctrader':1,'mt5':0})
            active['ctrader']=True
            await until(lambda: opened=={'ctrader':2,'mt5':1})
            self.assertEqual(released['mt5'],0)
        finally:
            stop.set()
            await asyncio.gather(*tasks)


class MakeBeforeBreakRenewalTests(unittest.IsolatedAsyncioTestCase):
    async def test_send_opens_replacement_before_closing_old_and_closes_old_on_auth_error(self):
        import sys
        from pathlib import Path
        sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bridge"))
        from generic_collector.nautilus_capture import NautilusCapture

        events = []

        class FakeConn:
            def __init__(self, idx):
                self.idx = idx

            async def __aenter__(self):
                events.append(("open", self.idx))
                return self

            async def __aexit__(self, *args):
                events.append(("close", self.idx))

            async def recv(self):
                await asyncio.sleep(10)

            async def send(self, _):
                pass

            async def close(self):
                pass

        class FakeSocket:
            def __init__(self, conn):
                self.conn = conn

            def start(self):
                return self

            async def close(self):
                events.append(("socket_close", self.conn.idx))

        conn_count = 0
        auth_ok = True

        class FakeIngress:
            def connect(self):
                nonlocal conn_count, auth_ok
                conn_count += 1
                if conn_count >= 2:
                    auth_ok = False
                return FakeConn(conn_count)

        class FakeChannel:
            role = "account"
            ingress = FakeIngress()

        class FakeOutbox:
            last_batch = {"frames": 1, "pending": 0}

            async def deliver_batch(self, socket, authorization, limit=32, timeout=30):
                events.append(("deliver", socket.conn.idx))
                await asyncio.sleep(0.005)
                return False

        async def auth():
            if not auth_ok:
                raise PermissionError("revoked")

        history_states = []

        async def serve_history(*args, **kwargs):
            history_states.append(kwargs.get("history_state"))
            await asyncio.sleep(10)

        stop = asyncio.Event()
        diag_errors = []

        async def record_diag(err):
            diag_errors.append(type(err).__name__)
            if len(diag_errors) >= 1:
                stop.set()

        cap = NautilusCapture(state=Path("."), channels=(), create_session=None, authorization=auth, diagnostics=record_diag)

        import generic_collector.nautilus_capture as nc
        orig_vs, orig_sh, orig_renew = nc.ViewSocket, nc._serve_history, nc.RENEW_SECONDS
        nc.ViewSocket, nc._serve_history, nc.RENEW_SECONDS = FakeSocket, serve_history, 0.02
        try:
            await asyncio.wait_for(cap._send(FakeChannel(), FakeOutbox(), None, stop), timeout=2)
        finally:
            nc.ViewSocket, nc._serve_history, nc.RENEW_SECONDS = orig_vs, orig_sh, orig_renew

        self.assertIn("PermissionError", diag_errors)
        open2_idx = events.index(("open", 2))
        close1_idx = events.index(("socket_close", 1))
        self.assertLess(open2_idx, close1_idx, f"Expected make-before-break (open 2 before close 1): {events}")
        self.assertIn(("socket_close", 2), events)
        self.assertEqual(len(history_states), 2)
        self.assertIsNotNone(history_states[0])
        self.assertIs(history_states[0], history_states[1])

    async def test_market_channel_error_reconnects_only_market_without_interrupting_account(self):
        from generic_collector.nautilus_capture import NautilusCapture

        reconnected = []
        published = []
        market_checks = 0
        stop = asyncio.Event()

        class FakeSession:
            class _Out:
                instruments = {}
                quotes = {}

            output = _Out()
            closed = False

            def __init__(self):
                self.view = type("V", (), {"symbols": {"BTCUSD.IC": "BTCUSD"}, "capabilities": lambda *a, **kw: {"schema": "cap"}})()

            def check_role(self, role):
                nonlocal market_checks
                if role == "market":
                    market_checks += 1
                    if market_checks == 1:
                        raise RuntimeError("simulated market gateway error")

            async def reconnect_role(self, role):
                reconnected.append(role)

            async def snapshot(self, with_history=False):
                return (type("S", (), {"ts_event": 1, "ts_init": 1})(), [], [], [], [])

        class FakeChannel:
            def __init__(self, role):
                self.role = role
                self.snapshot_history = False

        class FakeOutbox:
            def __init__(self, role):
                self.role = role

            def pending(self):
                return 0

            def publish(self, frame):
                published.append(self.role)
                if reconnected == ["market"] and published.count("account") >= 2:
                    stop.set()
                return True

        import generic_collector.nautilus_capture as nc
        orig_obs, orig_cap, orig_pause = nc._observations, nc._capabilities, nc._pause

        async def fast_pause(ev, _sec):
            await asyncio.sleep(0.01)

        nc._observations = lambda *a, **kw: {"kind": "account"}
        nc._capabilities = lambda ch, _s: {"kind": "cap", "role": ch.role}
        nc._pause = fast_pause
        try:
            diagnostics_errors = []

            async def diag(err):
                diagnostics_errors.append(str(err))

            async def auth():
                return None

            cap = NautilusCapture(state=Path("."), channels=(), create_session=None, authorization=auth, diagnostics=diag)
            session = FakeSession()
            outboxes = {"market": FakeOutbox("market"), "account": FakeOutbox("account")}
            await asyncio.gather(
                cap._collect_channel(FakeChannel("market"), outboxes["market"], session, stop),
                cap._collect_channel(FakeChannel("account"), outboxes["account"], session, stop),
            )
        finally:
            nc._observations, nc._capabilities, nc._pause = orig_obs, orig_cap, orig_pause

        self.assertEqual(reconnected, ["market"])
        self.assertIn("account", published)
        self.assertGreaterEqual(published.count("account"), 2)
        self.assertEqual(diagnostics_errors, ["simulated market gateway error"])

    async def test_wire_protocol_426_and_4001_propagate_without_retry(self):
        from leafquant_runtime.iam_ingress import WireProtocolUnsupportedError, collector_connection
        from generic_collector.view_socket import ViewSocket

        class FakeResponse:
            status_code = 426
            body = b'{"error":"collector_wire_protocol_unsupported","required":"leafquant.market-view.v3","actual":"leafquant.market-view.v2","message":"Upgrade collector to leafquant.market-view.v3"}'

        class FakeInvalidStatus(Exception):
            def __init__(self):
                self.response = FakeResponse()

        def bad_connect(*args, **kwargs):
            class Ctx:
                async def __aenter__(self):
                    raise FakeInvalidStatus()
                async def __aexit__(self, *a):
                    return False
            return Ctx()

        creds = {"access_key_id": "AKIA" + "A" * 16, "secret_access_key": "secret"}
        import leafquant_runtime.iam_ingress as ii
        orig_header = ii.connection_header
        ii.connection_header = lambda *a, **kw: "LeafQuant-IAM test"
        try:
            with self.assertRaises(WireProtocolUnsupportedError) as ctx:
                async with collector_connection(
                    creds, binding_id="b1", generation="1", role="account",
                    challenge_host="sentinel.example.invalid", vantage_host="vantage.example.invalid",
                    connect_for=bad_connect,
                ):
                    pass
            self.assertEqual(ctx.exception.required, "leafquant.market-view.v3")
            self.assertIn("leafquant.market-view.v3", str(ctx.exception))
        finally:
            ii.connection_header = orig_header

        from websockets.exceptions import ConnectionClosed
        from websockets.frames import Close

        class ClosingSocket:
            async def recv(self):
                raise ConnectionClosed(Close(4001, "Upgrade to leafquant.market-view.v3"), None)

        vs = ViewSocket(ClosingSocket()).start()
        with self.assertRaises(WireProtocolUnsupportedError) as ctx2:
            await vs.recv()
        self.assertIn("leafquant.market-view.v3", str(ctx2.exception))
        await vs.close()

    async def test_no_gate_mode_authorizes_from_iam_documents_without_socket(self):
        import json, tempfile
        from types import SimpleNamespace
        from generic_collector.nautilus_application import Authority

        with tempfile.TemporaryDirectory() as d:
            p = Path(d)
            manifest = p / "m.json"
            conn = p / "c.json"
            iam = p / "i.json"
            for f in (manifest, conn, iam):
                f.write_text("{}")
                f.chmod(0o600)
            import hashlib
            h = lambda path: hashlib.sha256(path.read_bytes()).hexdigest()
            src = SimpleNamespace(
                state=p,
                connection={"path": str(conn), "sha256": h(conn)},
                roles={"account": {"iam": {"path": str(iam), "sha256": h(iam)}, "authorization": "authorize_account"}},
                authority_id="acct-1",
            )
            auth = Authority(src, {}, None, None, {"path": str(manifest), "sha256": h(manifest)})
            self.assertEqual(await auth.authorize(), "authorized")


if __name__=='__main__': unittest.main()
