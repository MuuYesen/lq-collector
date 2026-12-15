import asyncio
import sys
import types
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase
from unittest.mock import patch


def _ensure_stub_deps():
    if "nautilus_trader" not in sys.modules:
        nt = types.ModuleType("nautilus_trader")
        nt_model = types.ModuleType("nautilus_trader.model")
        nt_model.Price = object
        nt.model = nt_model
        sys.modules["nautilus_trader"] = nt
        sys.modules["nautilus_trader.model"] = nt_model
    if "tl_store" not in sys.modules:
        ts = types.ModuleType("tl_store")
        ts_obs = types.ModuleType("tl_store.observation_metadata")
        ts_obs.ObservationMetadata = object
        ts.observation_metadata = ts_obs
        sys.modules["tl_store"] = ts
        sys.modules["tl_store.observation_metadata"] = ts_obs


_ensure_stub_deps()

from generic_collector import nautilus_capture  # noqa: E402
from leafquant_runtime.iam_ingress import WireProtocolUnsupportedError  # noqa: E402


class NautilusCaptureAuthRetryTests(IsolatedAsyncioTestCase):
    async def test_send_waits_for_next_authorization_on_temporary_permission_error(self):
        attempts = 0
        delivered = asyncio.Event()

        async def auth():
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise PermissionError("Current collection authorization required")

        async def fast_pause(stop, seconds):
            await asyncio.sleep(0)

        class FakeOutbox:
            last_batch = {}

            async def deliver_batch(self, socket, authorization, *, limit, timeout):
                delivered.set()
                return True

        capture = nautilus_capture.NautilusCapture(
            state="/tmp",
            channels=[],
            authorization=auth,
            create_session=lambda **k: None,
            diagnostics=lambda err: asyncio.sleep(0),
        )
        stop = asyncio.Event()

        async def fake_open(channel, session, *, delivery_ready=None, history_state=None):
            await auth()
            return SimpleNamespace(aclose=lambda: asyncio.sleep(0)), SimpleNamespace(close=lambda: asyncio.sleep(0)), asyncio.create_task(asyncio.sleep(0))

        capture._open_session = fake_open
        channel = SimpleNamespace(role="market")
        with patch.object(nautilus_capture, "_pause", side_effect=fast_pause):
            task = asyncio.create_task(capture._send(channel, FakeOutbox(), None, stop))
            await asyncio.wait_for(delivered.wait(), timeout=2)
            stop.set()
            await asyncio.wait_for(task, timeout=2)
        self.assertGreaterEqual(attempts, 2)

    async def test_send_still_raises_wire_protocol_unsupported_error(self):
        async def open_bad(channel, session, *, delivery_ready=None, history_state=None):
            raise WireProtocolUnsupportedError("upgrade required")

        capture = nautilus_capture.NautilusCapture(
            state="/tmp",
            channels=[],
            authorization=lambda: asyncio.sleep(0),
            create_session=lambda **k: None,
            diagnostics=lambda err: asyncio.sleep(0),
        )
        capture._open_session = open_bad
        stop = asyncio.Event()
        with self.assertRaises(WireProtocolUnsupportedError):
            await capture._send(SimpleNamespace(role="market"), None, None, stop)

    async def test_collect_channel_waits_on_temporary_permission_error(self):
        attempts = 0
        recovered = asyncio.Event()

        async def auth():
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise PermissionError("Current collection authorization required")
            recovered.set()

        async def fast_pause(stop, seconds):
            await asyncio.sleep(0)

        class FakeSession:
            def __init__(self):
                self.view = SimpleNamespace(adapter="mt5", source_id="s1", binding_id="b1", symbol="BTCUSD", currency="USD", environment="demo", symbols={"BTCUSD.MT5": "BTCUSD"})
                self.output = SimpleNamespace(instruments={}, quotes={})

            def check_role(self, role):
                return None

        class FakeOutbox:
            def pending(self):
                return 1

            def publish(self, frame):
                return True

        capture = nautilus_capture.NautilusCapture(
            state="/tmp",
            channels=[],
            authorization=auth,
            create_session=lambda **k: None,
            diagnostics=lambda err: asyncio.sleep(0),
        )
        stop = asyncio.Event()
        channel = SimpleNamespace(role="account", snapshot_history=False)
        with patch.object(nautilus_capture, "_pause", side_effect=fast_pause):
            task = asyncio.create_task(capture._collect_channel(channel, FakeOutbox(), FakeSession(), stop))
            await asyncio.wait_for(recovered.wait(), timeout=2)
            stop.set()
            await asyncio.wait_for(task, timeout=2)
        self.assertGreaterEqual(attempts, 2)

    async def test_collect_channel_uses_tiered_poll_intervals(self):
        pauses = []

        async def record_pause(stop, seconds):
            pauses.append(seconds)
            stop.set()

        class FakeSession:
            def __init__(self):
                self.view = SimpleNamespace(adapter="mt5", source_id="s1", binding_id="b1", symbol="BTCUSD", currency="USD", environment="demo", symbols={"BTCUSD.MT5": "BTCUSD"})
                self.output = SimpleNamespace(instruments={}, quotes={})
                self.history_types = {}
                self.depth = False

            def check_role(self, role):
                return None

            async def snapshot(self, **kwargs):
                return (SimpleNamespace(), [], [], [], [])

        class FakeOutbox:
            def pending(self):
                return 0

            def publish(self, frame):
                return True

        capture = nautilus_capture.NautilusCapture(
            state="/tmp",
            channels=[],
            authorization=lambda: asyncio.sleep(0),
            create_session=lambda **k: None,
            diagnostics=lambda err: asyncio.sleep(0),
        )
        for role, expected in (("account", 12), ("market", 10)):
            pauses.clear()
            stop = asyncio.Event()
            channel = SimpleNamespace(role=role, binding_id="b1", volume_unit="lots", symbols=("BTCUSD",), snapshot_history=False)
            with patch.object(nautilus_capture, "_pause", side_effect=record_pause), \
                    patch.object(nautilus_capture, "_observations", return_value={}):
                await capture._collect_channel(channel, FakeOutbox(), FakeSession(), stop)
            self.assertEqual(pauses, [expected])
        self.assertEqual(nautilus_capture.RENEW_SECONDS, 35)
