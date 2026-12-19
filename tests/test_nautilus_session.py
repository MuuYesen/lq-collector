import asyncio
from decimal import Decimal

import pytest

pytest.importorskip("nautilus_trader")
pytest.importorskip("tl_store.observation_metadata")

from nautilus_trader import model as m
from nautilus_trader.live import DataClientConfig, ExecutionClientConfig
from nautilus_trader.live.clients import DataClientFactory, ExecutionClient, ExecutionClientFactory, MarketDataClient

from generic_collector.nautilus_session import ObservationSession
from generic_collector.nautilus_view import NautilusView


class ReplayMarketClient(MarketDataClient):
    async def _connect(self):
        pass

    async def _disconnect(self):
        pass

    async def _subscribe_quotes(self, command):
        values = tuple(m.Price.from_str(price) for price in ("42.00", "42.25"))
        size = m.Quantity.from_str("1")
        self._handle_data(m.QuoteTick(command.instrument_id, *values, size, size, 100, 101))


class ReplayMarketFactory(DataClientFactory):
    def create(self, **kwargs):
        return ReplayMarketClient(**kwargs, venue=m.Venue("REPLAY"))


class ReplayExecutionClient(ExecutionClient):
    async def _connect(self):
        pass

    async def _disconnect(self):
        pass

    async def _query_account(self, command):
        assert command.account_id == self.account_id
        self.generate_account_state(
            [m.AccountBalance(*(m.Money.from_str(value) for value in ("100.00 USD", "0.00 USD", "100.00 USD")))],
            [], True, 200,
        )

    async def _generate_position_status_reports(self, command):
        return [m.PositionStatusReport(
            self.account_id, m.InstrumentId.from_str("ACME.REPLAY"), m.PositionSide.LONG,
            m.Quantity.from_str("2"), 201, 203, avg_px_open=Decimal("40"),
        )]


class ReplayExecutionFactory(ExecutionClientFactory):
    def create(self, **kwargs):
        return ReplayExecutionClient(
            **kwargs, venue=m.Venue("REPLAY"), account_id=m.AccountId("REPLAY-123"), account_type=m.AccountType.CASH,
            oms_type=m.OmsType.NETTING, base_currency=m.Currency.from_str("USD"),
        )


def test_replay_adapter_runs_through_standard_hooks_without_any_extensions():
    async def scenario():
        view = NautilusView("binding", {"ACME.REPLAY": "ACME"})
        published = []
        async with ObservationSession(
            "REPLAY", view=view, market_factory=ReplayMarketFactory(), market_config=DataClientConfig(),
            execution_factory=ReplayExecutionFactory(), execution_config=ExecutionClientConfig(),
            publish=lambda frame, **cursor: published.append(frame),
        ) as session:
            state, positions, current, orders, fills = await session.snapshot()
            assert published[0]["kind"] == "quote" and published[0]["bid"] == "42"
            assert state.account_id == m.AccountId("REPLAY-123")
            assert (current, orders, fills) == (None, None, None)
            position = view.position(positions[0])
            assert position["volume"] == "2" and position["price_open"] == "40"
            assert position["pnl"] is None and position["missing"]["pnl"] == "not provided by the source"
            account = view.account(
                state, identity="REPLAY:demo:123", environment="demo",
                positions=[position], orders=None, order_history=None, fills=None,
            )
            assert account["currency"] == "USD"

    asyncio.run(scenario())


def test_official_sandbox_account_state_projects_from_the_live_node_cache():
    from nautilus_trader.adapters.sandbox import SandboxExecutionClientConfig, SandboxExecutionClientFactory
    from nautilus_trader.common import Environment, LoggerConfig
    from nautilus_trader.execution import FixedFeeModel
    from nautilus_trader.live import LiveNode

    async def scenario():
        venue = m.Venue("REPLAY")
        account_id = m.AccountId("REPLAY-123")
        config = SandboxExecutionClientConfig(
            venue, [m.Money.from_str("100 USD")], account_id=account_id,
            base_currency=m.Currency.from_str("USD"), fee_model=FixedFeeModel(m.Money.from_str("0 USD")),
        )
        builder = LiveNode.builder("Collector sandbox qualification", m.TraderId("OBSERVATION-001"), Environment.SANDBOX)
        builder.with_logging(LoggerConfig(bypass_logging=True)).with_reconciliation(False).with_delay_post_stop_secs(0)
        builder.add_simulated_exec_client(str(venue), SandboxExecutionClientFactory(), config)
        node = builder.build()
        cache, handle = node.cache, node.handle()
        task = asyncio.create_task(node.run_async())
        try:
            async with asyncio.timeout(5):
                account = cache.account(account_id)
                while account is None:
                    if task.done():
                        await task
                        raise AssertionError("Sandbox stopped before publishing its account state")
                    await asyncio.sleep(.02)
                    account = cache.account(account_id)
            frame = NautilusView("binding", {"ACME.REPLAY": "ACME"}).account(
                account.last_event, identity="REPLAY:demo:123", environment="demo",
                positions=[], orders=None, order_history=None, fills=None,
            )
            assert frame["kind"] == "account_snapshot"
            assert frame["currency"] == "USD" and frame["balance"] == "100"
            assert frame["deals"] is None and frame["missing"]["deals"] == "not provided by the source"
        finally:
            handle.stop()
            await task
            node.dispose()

    asyncio.run(scenario())


def test_collector_sends_replay_factory_observations_and_consumes_exact_receipts(tmp_path):
    from contextlib import asynccontextmanager
    import json

    from generic_collector import view_v2
    from generic_collector.nautilus_capture import NautilusCapture, ViewChannel

    class Relay:
        def __init__(self):
            self.incoming = asyncio.Queue()
            self.frames = []

        async def send(self, wire):
            frame = view_v2.validate_frame(json.loads(wire))
            self.frames.append(frame)
            self.incoming.put_nowait(json.dumps(view_v2.expected_ack(frame, wire.encode("ascii"))))

        async def recv(self):
            return await self.incoming.get()

        @asynccontextmanager
        async def connect(self):
            yield self

    async def scenario():
        view = NautilusView("binding", {"ACME.REPLAY": "ACME"})
        market, account = Relay(), Relay()
        channels = tuple(
            ViewChannel("binding", "archive", "REPLAY:demo:123", "demo", "USD", "units",
                        role, ("ACME",), relay)
            for role, relay in (("market", market), ("account", account))
        )
        applied = {}

        def session(**kwargs):
            return ObservationSession(
                "REPLAY", view=view, market_factory=ReplayMarketFactory(), market_config=DataClientConfig(),
                execution_factory=ReplayExecutionFactory(), execution_config=ExecutionClientConfig(), **kwargs,
            )

        async def authorized():
            return None

        async def diagnose(error):
            raise AssertionError("The relay should accept application frames") from error

        market_delivery = asyncio.Event()
        account_delivery = asyncio.Event()
        capture = NautilusCapture(
            state=tmp_path, channels=channels, create_session=session,
            authorization=authorized, diagnostics=diagnose, applied=applied.update,
            market_delivery_ready=market_delivery, account_delivery_ready=account_delivery,
        )
        stop = asyncio.Event()
        task = asyncio.create_task(capture.run(lambda _: None, stop))
        try:
            async with asyncio.timeout(5):
                while applied.keys() != {"market_delivery", "account_delivery"}:
                    if task.done():
                        await task
                        raise AssertionError("Collector stopped before acknowledging both channels")
                    await asyncio.sleep(.01)
        finally:
            stop.set()
            await task
        assert any(frame["kind"] == "quote" for frame in market.frames)
        assert any(frame["kind"] == "account_snapshot" for frame in account.frames)
        assert all(frame["schema"] == view_v2.SCHEMA for frame in market.frames + account.frames)
        assert await capture.close() == {
            "worker_exited": True, "inflight_drained": True, "writer_released": True,
        }

    asyncio.run(scenario())


def test_collector_account_relay_late_ready_still_delivers_both_channels(tmp_path):
    from contextlib import asynccontextmanager
    import json

    from generic_collector import view_v2
    from generic_collector.nautilus_capture import NautilusCapture, ViewChannel

    class Relay:
        def __init__(self, *, connect_delay=0):
            self.incoming = asyncio.Queue()
            self.frames = []
            self.connect_delay = connect_delay

        async def send(self, wire):
            frame = view_v2.validate_frame(json.loads(wire))
            self.frames.append(frame)
            self.incoming.put_nowait(json.dumps(view_v2.expected_ack(frame, wire.encode("ascii"))))

        async def recv(self):
            return await self.incoming.get()

        @asynccontextmanager
        async def connect(self):
            if self.connect_delay:
                await asyncio.sleep(self.connect_delay)
            yield self

    async def scenario():
        view = NautilusView("binding", {"ACME.REPLAY": "ACME"})
        market, account = Relay(), Relay(connect_delay=0.4)
        channels = tuple(
            ViewChannel("binding", "archive", "REPLAY:demo:123", "demo", "USD", "units",
                        role, ("ACME",), relay)
            for role, relay in (("market", market), ("account", account))
        )
        applied = {}

        def session(**kwargs):
            return ObservationSession(
                "REPLAY", view=view, market_factory=ReplayMarketFactory(), market_config=DataClientConfig(),
                execution_factory=ReplayExecutionFactory(), execution_config=ExecutionClientConfig(), **kwargs,
            )

        async def authorized():
            return None

        capture = NautilusCapture(
            state=tmp_path, channels=channels, create_session=session,
            authorization=authorized, diagnostics=lambda e: (_ for _ in ()).throw(e), applied=applied.update,
            market_delivery_ready=asyncio.Event(), account_delivery_ready=asyncio.Event(),
        )
        stop = asyncio.Event()
        task = asyncio.create_task(capture.run(lambda _: None, stop))
        try:
            async with asyncio.timeout(8):
                while applied.keys() != {"market_delivery", "account_delivery"}:
                    if task.done():
                        await task
                        raise AssertionError("Collector stopped before acknowledging both channels")
                    await asyncio.sleep(0.02)
        finally:
            stop.set()
            await task
        assert any(frame["kind"] == "account_snapshot" for frame in account.frames)

    asyncio.run(scenario())


def test_collector_market_relay_disconnect_then_recovery_keeps_publishing(tmp_path):
    from contextlib import asynccontextmanager
    import json

    from generic_collector import view_v2
    from generic_collector.nautilus_capture import NautilusCapture, ViewChannel
    from websockets.exceptions import ConnectionClosedError

    class FlakyRelay:
        def __init__(self):
            self.incoming = asyncio.Queue()
            self.frames = []
            self._failures = 1

        async def send(self, wire):
            frame = view_v2.validate_frame(json.loads(wire))
            self.frames.append(frame)
            self.incoming.put_nowait(json.dumps(view_v2.expected_ack(frame, wire.encode("ascii"))))

        async def recv(self):
            if self._failures:
                self._failures -= 1
                raise ConnectionClosedError(None, None)
            return await self.incoming.get()

        @asynccontextmanager
        async def connect(self):
            yield self

    class Relay:
        def __init__(self):
            self.incoming = asyncio.Queue()
            self.frames = []

        async def send(self, wire):
            frame = view_v2.validate_frame(json.loads(wire))
            self.frames.append(frame)
            self.incoming.put_nowait(json.dumps(view_v2.expected_ack(frame, wire.encode("ascii"))))

        async def recv(self):
            return await self.incoming.get()

        @asynccontextmanager
        async def connect(self):
            yield self

    async def scenario():
        view = NautilusView("binding", {"ACME.REPLAY": "ACME"})
        market, account = FlakyRelay(), Relay()
        channels = (
            ViewChannel("binding", "archive", "REPLAY:demo:123", "demo", "USD", "units",
                        "market", ("ACME",), market),
            ViewChannel("binding", "archive", "REPLAY:demo:123", "demo", "USD", "units",
                        "account", ("ACME",), account),
        )
        applied = {}

        def session(**kwargs):
            return ObservationSession(
                "REPLAY", view=view, market_factory=ReplayMarketFactory(), market_config=DataClientConfig(),
                execution_factory=ReplayExecutionFactory(), execution_config=ExecutionClientConfig(), **kwargs,
            )

        async def diagnose(error):
            if not isinstance(error, ConnectionClosedError):
                raise AssertionError("Expected relay reconnect after disconnect") from error

        async def authorized():
            return None

        capture = NautilusCapture(
            state=tmp_path, channels=channels, create_session=session,
            authorization=authorized, diagnostics=diagnose, applied=applied.update,
            market_delivery_ready=asyncio.Event(), account_delivery_ready=asyncio.Event(),
        )
        stop = asyncio.Event()
        task = asyncio.create_task(capture.run(lambda _: None, stop))
        try:
            async with asyncio.timeout(8):
                while "market_delivery" not in applied:
                    if task.done():
                        await task
                        raise AssertionError("Collector stopped before market delivery recovered")
                    await asyncio.sleep(0.02)
        finally:
            stop.set()
            await task
        assert any(frame["kind"] == "quote" for frame in market.frames)

    asyncio.run(scenario())


def test_collector_account_relay_disconnect_then_recovery_delivers_account(tmp_path):
    from contextlib import asynccontextmanager
    import json

    from generic_collector import view_v2
    from generic_collector.nautilus_capture import NautilusCapture, ViewChannel
    from websockets.exceptions import ConnectionClosedError

    class FlakyAccountRelay:
        def __init__(self):
            self.incoming = asyncio.Queue()
            self.frames = []
            self._failures = 1

        async def send(self, wire):
            frame = view_v2.validate_frame(json.loads(wire))
            self.frames.append(frame)
            self.incoming.put_nowait(json.dumps(view_v2.expected_ack(frame, wire.encode("ascii"))))

        async def recv(self):
            if self._failures:
                self._failures -= 1
                raise ConnectionClosedError(None, None)
            return await self.incoming.get()

        @asynccontextmanager
        async def connect(self):
            yield self

    class Relay:
        def __init__(self):
            self.incoming = asyncio.Queue()
            self.frames = []

        async def send(self, wire):
            frame = view_v2.validate_frame(json.loads(wire))
            self.frames.append(frame)
            self.incoming.put_nowait(json.dumps(view_v2.expected_ack(frame, wire.encode("ascii"))))

        async def recv(self):
            return await self.incoming.get()

        @asynccontextmanager
        async def connect(self):
            yield self

    async def scenario():
        view = NautilusView("binding", {"ACME.REPLAY": "ACME"})
        market, account = Relay(), FlakyAccountRelay()
        channels = (
            ViewChannel("binding", "archive", "REPLAY:demo:123", "demo", "USD", "units",
                        "market", ("ACME",), market),
            ViewChannel("binding", "archive", "REPLAY:demo:123", "demo", "USD", "units",
                        "account", ("ACME",), account),
        )
        applied = {}

        def session(**kwargs):
            return ObservationSession(
                "REPLAY", view=view, market_factory=ReplayMarketFactory(), market_config=DataClientConfig(),
                execution_factory=ReplayExecutionFactory(), execution_config=ExecutionClientConfig(), **kwargs,
            )

        async def authorized():
            return None

        async def diagnose(error):
            if not isinstance(error, ConnectionClosedError):
                raise AssertionError("Expected account relay reconnect after disconnect") from error

        capture = NautilusCapture(
            state=tmp_path, channels=channels, create_session=session,
            authorization=authorized, diagnostics=diagnose, applied=applied.update,
            market_delivery_ready=asyncio.Event(), account_delivery_ready=asyncio.Event(),
        )
        stop = asyncio.Event()
        task = asyncio.create_task(capture.run(lambda _: None, stop))
        try:
            async with asyncio.timeout(10):
                while "account_delivery" not in applied:
                    if task.done():
                        await task
                        raise AssertionError("Collector stopped before account delivery recovered")
                    await asyncio.sleep(0.02)
        finally:
            stop.set()
            await task
        assert any(frame["kind"] == "account_snapshot" for frame in account.frames)

    asyncio.run(scenario())




def test_failed_market_reconnect_is_reported_unhealthy_until_subscription_completes():
    """Gateway restart: quotes resubscribed before the source EA is ready must keep retrying, never look healthy."""
    class LateReadyMarketClient(ReplayMarketClient):
        fail = False

        async def _subscribe_quotes(self, command):
            if LateReadyMarketClient.fail:
                raise RuntimeError("EA_UNAVAILABLE")
            await super()._subscribe_quotes(command)

    class LateReadyMarketFactory(DataClientFactory):
        def create(self, **kwargs):
            return LateReadyMarketClient(**kwargs, venue=m.Venue("REPLAY"))

    async def scenario():
        view = NautilusView("binding", {"ACME.REPLAY": "ACME"})
        published = []
        async with ObservationSession(
            "REPLAY", view=view, market_factory=LateReadyMarketFactory(), market_config=DataClientConfig(),
            publish=lambda frame, **cursor: published.append(frame),
        ) as session:
            session.check_role("market")
            LateReadyMarketClient.fail = True
            with pytest.raises(RuntimeError):
                await session.reconnect_role("market")
            with pytest.raises(ConnectionError):
                session.check_role("market")
            with pytest.raises(RuntimeError):
                await session.reconnect_role("market")
            with pytest.raises(ConnectionError):
                session.check_role("market")
            LateReadyMarketClient.fail = False
            before = len(published)
            await session.reconnect_role("market")
            session.check_role("market")
            assert len(published) > before

    asyncio.run(scenario())
