"""Host standard Python Nautilus factories and expose only observation commands."""

import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
import time

from nautilus_trader import model as m
from nautilus_trader.common import Cache, CacheConfig
from nautilus_trader.core import UUID4
from nautilus_trader.live.clients import ExecutionClient, MarketDataClient

from tl_store.observation_metadata import ObservationMetadata


class ObservationClock:
    @staticmethod
    def timestamp_ns():
        return time.time_ns()


class MarketOutput:
    def __init__(self, view, publish):
        self.view = view
        self.publish = publish
        self.instruments = {}
        self.quotes = {}
        self.books = {}
        self.statuses = {}
        self.calendars = {}
        self.supplements = {}
        self.responses = {}

    def instrument(self, instrument):
        key = str(instrument.id)
        if key in self.view.symbols:
            self.instruments[key] = instrument

    def _supplement(self, event):
        try:
            return ObservationMetadata.from_nautilus_data(event)
        except ValueError:
            return None

    def _publish(self, frame, metadata=None):
        fields = {} if metadata is None else metadata.fields
        self.publish(frame, source_session=fields.get("source_session"), source_sequence=fields.get("source_sequence"))

    def data(self, event):
        if isinstance(event, m.CustomData):
            supplemental = self._supplement(event)
            if supplemental is not None:
                self._metadata(supplemental)
            return
        if isinstance(event, m.Bar):
            instrument = str(event.bar_type.instrument_id)
        elif isinstance(event, (m.QuoteTick, m.OrderBookDepth, m.OrderBookDeltas, m.InstrumentStatus)):
            instrument = str(event.instrument_id)
        else:
            return
        if instrument not in self.view.symbols:
            return
        if isinstance(event, m.InstrumentStatus):
            self.statuses[instrument] = event
        elif isinstance(event, m.QuoteTick):
            self.quotes[instrument] = event
            metadata = self._take("quote", instrument, event.ts_init)
            self._publish(self.view.quote(event, metadata=metadata), metadata)
        elif isinstance(event, m.OrderBookDepth):
            metadata = self._take("depth", instrument, event.ts_init)
            self._publish(self.view.depth(event, metadata=metadata), metadata)
        elif isinstance(event, m.OrderBookDeltas):
            book = self.books.get(instrument)
            if book is None:
                book = self.books[instrument] = m.OrderBook(event.instrument_id, m.BookType.L2_MBP)
            book.apply_deltas(event)
            metadata = self._take("depth", instrument, event.ts_init)
            self._publish(self.view.depth_levels(event.instrument_id, book.bids(), book.asks(), event.ts_init, metadata=metadata), metadata)
        elif isinstance(event, m.Bar):
            metadata = self._take("bar", instrument, event.ts_init)
            self._publish(self.view.bar(event, metadata=metadata, calendar=self.calendars.get(instrument)), metadata)

    def _take(self, kind, instrument, ts_init):
        metadata = self.supplements.pop((kind, instrument), None)
        return metadata if metadata is not None and metadata.ts_init == ts_init else None

    def _metadata(self, metadata):
        instrument = metadata.reference[0]
        if instrument not in self.view.symbols:
            return
        if metadata.kind == "session":
            calendar = self.view.session_calendar(metadata)
            self.calendars[instrument] = calendar
            self._publish(calendar)
        elif metadata.kind == "depth" and metadata.fields.get("source_sequence") is None and metadata.fields.get("status") in {"unavailable", "stale"}:
            self._publish(self.view._frame(
                "depth", "market", metadata.ts_init, symbol=self.view.symbols[instrument],
                status=metadata.fields["status"], reason=metadata.fields["reason"], bids=[], asks=[],
            ))
        elif metadata.kind in {"quote", "depth", "bar"}:
            self.supplements[metadata.kind, instrument] = metadata
        elif metadata.kind in {"gap", "disconnected"}:
            # The durable writer assigns consistent view sequence numbers on transition.
            # The adapter's next quote or depth cursor supplies the new source watermark.
            if metadata.kind == "disconnected":
                self._publish(self.view._frame("disconnected", "market", metadata.ts_init,
                                               reason=metadata.fields["reason"]))

    def response(self, response):
        waiter = self.responses.get(response.correlation_id)
        if waiter is not None and not waiter.done():
            waiter.set_result(response)


class AccountOutput:
    def __init__(self, client):
        self.client = client
        self.state = None

    def event(self, event):
        if not isinstance(event, m.AccountState) or event.account_id != self.client.account_id:
            raise PermissionError("The read-only client attempted to emit a non-account event")
        self.state = event

    def account_state(self, balances, margins, reported, ts_event, ts_init, info):
        self.event(m.AccountState(
            self.client.account_id, self.client.account_type, balances, margins, reported, UUID4(),
            ts_event, ts_init, base_currency=self.client.base_currency, info=info,
        ))

    def instrument(self, instrument):
        pass


def _utc(ns):
    return datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=ns // 1000)


def _supports(client, cls, name):
    return getattr(type(client), name, None) is not getattr(cls, name, None)


class ObservationSession:
    def __init__(self, venue, *, view, market_factory=None, market_config=None, execution_factory=None,
                 execution_config=None, publish, depth=False, bar_types=(), history_types=None,
                 cursor=lambda instrument: None, expected_account_id=None):
        self.venue = venue
        self.view = view
        self.output = MarketOutput(view, publish)
        self.market_factory, self.market_config = market_factory, market_config
        self.execution_factory, self.execution_config = execution_factory, execution_config
        self.depth, self.bar_types = depth, tuple(bar_types)
        self.history_types = dict(history_types or {})
        self.cursor = cursor
        self.expected_account_id = expected_account_id
        self.market = self.execution = self.account_output = None
        # A role whose (re)connect did not finish stays unhealthy until a full connect succeeds.
        self._incomplete = set()
        self.closed = True
        self._cache = self._trader = self._clock = None
        self._report_lock = asyncio.Lock()
        self._history_lock = asyncio.Lock()
        self._market_lock = asyncio.Lock()
        self._execution_lock = asyncio.Lock()

    async def _hook(self, client, name, command):
        return await getattr(client, name)(command)

    async def _connect_market(self):
        if self.market_factory is None:
            return
        self._incomplete.add("market")
        self.market = self.market_factory.create(
            name=self.venue, config=self.market_config, cache=self._cache, clock=self._clock,
        )
        self.market._output = self.output
        self.market._runtime.bind(asyncio.get_running_loop())
        await self.market._runtime.connect()
        for value, symbol in self.view.symbols.items():
            instrument = m.InstrumentId.from_str(value)
            previous = self.cursor(symbol)
            params = {} if previous is None else {"resume_after": {"session": previous[0], "sequence": previous[1]}}
            command = SimpleNamespace(instrument_id=instrument, params=params)
            await self._hook(self.market, "_subscribe_quotes", command)
            depth_hook = next((name for name in ("_subscribe_book_depth", "_subscribe_book_deltas")
                               if _supports(self.market, MarketDataClient, name)), None)
            if self.depth and depth_hook is not None:
                with_depth = SimpleNamespace(instrument_id=instrument, book_type=m.BookType.L2_MBP,
                                             depth=10, managed=False, params={})
                await self._hook(self.market, depth_hook, with_depth)
            if _supports(self.market, MarketDataClient, "_subscribe_instrument_status"):
                await self._hook(self.market, "_subscribe_instrument_status", command)
        for bar_type in self.bar_types:
            if _supports(self.market, MarketDataClient, "_subscribe_bars"):
                await self._hook(self.market, "_subscribe_bars", SimpleNamespace(bar_type=bar_type, params={}))
        self._incomplete.discard("market")

    async def _disconnect_market(self):
        client, self.market = self.market, None
        if client is not None:
            await client._runtime.lifecycle("disconnect")

    async def _connect_execution(self):
        if self.execution_factory is None:
            return
        self._incomplete.add("account")
        self.execution = self.execution_factory.create(
            name=self.venue, config=self.execution_config, cache=self._cache, clock=self._clock, trader_id=self._trader,
        )
        if self.expected_account_id is not None and str(self.execution.account_id) != self.expected_account_id:
            raise PermissionError("Nautilus execution factory selected a different registered account")
        self.account_output = AccountOutput(self.execution)
        self.execution._output = self.account_output
        self.execution._runtime.bind(asyncio.get_running_loop())
        await self.execution._runtime.connect()
        self._incomplete.discard("account")

    async def _disconnect_execution(self):
        client, self.execution, self.account_output = self.execution, None, None
        if client is not None:
            await client._runtime.lifecycle("disconnect")

    async def __aenter__(self):
        self._cache = Cache(CacheConfig(tick_capacity=1, bar_capacity=1, save_market_data=False, persist_account_events=False))
        self._trader = m.TraderId("OBSERVATION-001")
        self._clock = ObservationClock()
        self.closed = False
        try:
            await self._connect_market()
            await self._connect_execution()
            return self
        except BaseException:
            await self.__aexit__(None, None, None)
            raise

    async def __aexit__(self, *error):
        try:
            await self._disconnect_execution()
        finally:
            await self._disconnect_market()
            self.closed = True

    def check_role(self, role):
        client = self.market if role == "market" else self.execution
        # A connect that raised after creating the client (for example quotes subscribed before the source's
        # collector endpoint was ready) leaves a connected but empty client; it must not pass as healthy.
        if role in self._incomplete:
            raise ConnectionError("Nautilus observation client connect did not complete")
        if client is None:
            return
        if not client.is_connected:
            raise ConnectionError("Nautilus observation client disconnected")
        reader = getattr(client, "_reader", None)
        if reader is not None and reader.done():
            reader.result()
            raise ConnectionError("Nautilus observation reader ended")

    def check(self):
        self.check_role("market")
        self.check_role("account")

    async def reconnect_role(self, role):
        if role == "market":
            async with self._market_lock:
                try:
                    await self._disconnect_market()
                except Exception:
                    pass
                await self._connect_market()
        elif role == "account":
            async with self._execution_lock:
                try:
                    await self._disconnect_execution()
                except Exception:
                    pass
                await self._connect_execution()

    async def bars(self, symbol, interval, *, end, before, limit):
        if self.market is None or not _supports(self.market, MarketDataClient, "_request_bars"):
            raise NotImplementedError("source does not provide historical bars")
        bar_type = self.history_types.get((symbol, interval))
        if bar_type is None:
            raise NotImplementedError("source does not provide this interval")
        upper = min(end or time.time_ns(), before - 1) if before is not None else end or time.time_ns()
        if upper < 0:
            raise ValueError("invalid history upper bound")
        # The source may page with its calendar. Do not pre-invent a daily session boundary.
        key = UUID4()
        pending = asyncio.get_running_loop().create_future()
        command = SimpleNamespace(
            bar_type=bar_type, request_id=key, limit=limit, client_id=m.ClientId(self.venue),
            start=None, end=_utc(upper), start_ns=None, end_ns=upper, ts_init=time.time_ns(), params={},
        )
        async with self._history_lock, asyncio.timeout(25):
            self.output.responses[key] = pending
            try:
                await self._hook(self.market, "_request_bars", command)
                return await pending
            finally:
                self.output.responses.pop(key, None)

    async def _report(self, name, command):
        if not _supports(self.execution, ExecutionClient, name):
            return None
        return await self._hook(self.execution, name, command)

    async def snapshot(self, *, start=None, end=None, with_history=True):
        async with self._report_lock, asyncio.timeout(25):
            if self.execution is None:
                raise NotImplementedError("source does not provide an execution observation client")
            command = SimpleNamespace(
                account_id=self.execution.account_id, trader_id=self.execution.trader_id,
                client_id=m.ClientId(self.venue), start=start, end=end,
                instrument_id=None, venue_order_id=None, params={},
            )
            self.account_output.state = None
            await self._hook(self.execution, "_query_account", command)
            state = self.account_output.state
            if state is None:
                raise ConnectionError("Nautilus account query did not return an account state")
            positions = await self._report("_generate_position_status_reports", command)
            current = await self._report("_generate_order_status_reports", SimpleNamespace(
                **vars(command), open_only=True,
            ))
            orders = fills = None
            if with_history:
                orders = await self._report("_generate_order_status_reports", SimpleNamespace(
                    **vars(command), open_only=False,
                ))
                fills = await self._report("_generate_fill_reports", command)
            refreshed = self.account_output.state
            if refreshed.ts_event == state.ts_event and refreshed.ts_init == state.ts_init:
                state = refreshed
            for section in (positions, current, orders, fills):
                if section is not None and any(row.account_id != state.account_id for row in section):
                    raise PermissionError("Nautilus report belongs to a different account")
            return state, positions, current, orders, fills
