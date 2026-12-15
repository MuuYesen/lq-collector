"""Capture a registered Nautilus source and forward only market-view.v2 frames."""

import asyncio
from collections import deque
from contextlib import AsyncExitStack, ExitStack
from dataclasses import dataclass
from decimal import Decimal
import json
import time
from uuid import uuid4

from websockets.exceptions import WebSocketException

from leafquant_runtime.iam_ingress import WireProtocolUnsupportedError
from nautilus_trader.model import Price

from tl_store.observation_metadata import ObservationMetadata

from . import view_v2
from .durable_view import DurableViewOutbox
from .position_facts import opening_and_gross_pnl
from .view_socket import ViewSocket

RENEW_SECONDS = 35
# Vantage account freshness is 30s (ACCOUNT_FRESHNESS_MS=30000); 12s gives >2x margin while cutting MT5 snapshot RPCs by 58%.
ACCOUNT_POLL_SECONDS = 12
# Vantage link timeout is 15s (linkMs=15000) and live quotes already refresh the link; 10s halves idle capabilities writes.
MARKET_CAPABILITIES_SECONDS = 10


@dataclass(frozen=True)
class ViewChannel:
    binding_id: str
    archive_binding_id: str
    account_identity: str
    environment: str
    currency: str
    volume_unit: str
    role: str
    symbols: tuple[str, ...]
    ingress: object
    snapshot_history: bool = False


def _metadata(state):
    indexed = {}
    for item in (state.info or {}).get("observation_metadata", ()):
        value = ObservationMetadata.from_dict(item)
        indexed[value.kind, value.reference, value.ts_init, value.ts_event] = value
    return indexed


def _observations(view, channel, state, positions, current, orders, fills, *, instruments=None, quotes=None):
    if state.base_currency is not None and state.base_currency.code != channel.currency:
        raise PermissionError("Nautilus account currency differs from registration")
    supplements = _metadata(state)
    account = str(state.account_id)
    metadata = supplements.get(("account", (account,), state.ts_init, state.ts_event))
    facts = {} if metadata is None else metadata.fields
    if positions is None or facts.get("positions_complete") is False:
        raise ValueError("A confirmed positions report is required for the account snapshot")
    current_ids = {str(row.venue_order_id) for row in current or ()}
    openings, realized = opening_and_gross_pnl(
        instruments or {}, orders, fills, positions,
        coverage_start=facts.get("coverage_from_utc_ns") if facts.get("deals_complete") is True else None,
    )

    def rows(values, kind, convert, identifier, section):
        if values is None or facts.get(section) is False:
            return None
        result = []
        for row in values:
            position_or_order = identifier(row)
            seen = row.ts_last if kind in {"position", "order"} else row.ts_event
            value = supplements.get((kind, (account, position_or_order), row.ts_init, seen))
            derived = {}
            if kind == "position":
                derived["opened_utc_ns"] = openings.get(position_or_order)
                instrument = (instruments or {}).get(str(row.instrument_id))
                quote = (quotes or {}).get(str(row.instrument_id))
                if quote is not None:
                    mark_px = quote.bid_price if row.is_long else quote.ask_price
                    derived["price_current"] = mark_px
                    if (instrument is not None and not instrument.is_inverse and row.avg_px_open is not None
                            and instrument.quote_currency.code == channel.currency):
                        sign = Decimal(1) if row.is_long else Decimal(-1)
                        derived["unrealized_pnl"] = (
                            (mark_px.as_decimal() - row.avg_px_open)
                            * row.quantity.as_decimal()
                            * instrument.multiplier.as_decimal()
                            * sign
                        )
                if instrument is not None:
                    derived["contract_size"] = instrument.multiplier.as_decimal()
                    broker_mark = value.fields.get("price_current") if value is not None else None
                    price = Price.from_str(str(broker_mark)) if broker_mark is not None else derived.get("price_current")
                    if price is not None:
                        exposure = instrument.notional_value(row.quantity, price)
                        if exposure.currency.code == channel.currency:
                            derived["notional"] = exposure
            elif kind == "fill":
                derived["realized_pnl"] = realized.get(position_or_order)
            result.append(convert(row, metadata=value, **derived))
        return result

    return view.account(
        state, identity=channel.account_identity, environment=channel.environment, metadata=metadata,
        positions=rows(positions, "position", view.position, lambda row: str(row.venue_position_id or row.instrument_id),
                       "positions_complete") or [],
        orders=rows(current, "order", view.order, lambda row: str(row.venue_order_id), "orders_complete"),
        order_history=rows(
            None if orders is None else (row for row in orders if str(row.venue_order_id) not in current_ids),
            "order", view.order, lambda row: str(row.venue_order_id), "order_history_complete",
        ),
        fills=rows(fills, "fill", view.fill, lambda row: str(row.trade_id), "deals_complete"),
    )


def _capabilities(channel, session):
    market = channel.role == "market"
    account = channel.role == "account"
    native_history = market and bool(session.history_types)
    return view_v2.template(
        "capabilities", channel.role, channel.binding_id, time.time_ns(),
        symbols=list(channel.symbols), volume_unit=channel.volume_unit,
        capabilities=dict(
            quotes=market, depth=market and session.depth, account=account,
            history=native_history or (account and channel.snapshot_history),
            orders=account, deals=account,
            bars_native=native_history, sessions=market,
        ),
    )


def _history_end(channel, request, status, *, reason=None, complete=False, next_before=None):
    body = dict(request_id=request["request_id"], status=status, complete=complete,
                next_before_utc_ns=None if next_before is None else str(next_before))
    if status != "ok":
        body["reason"] = reason
    return view_v2.template("history_end", channel.role, channel.binding_id, time.time_ns(), **body)


async def _bar_frames(session, channel, request):
    try:
        response = await session.bars(
            request["symbol"], request["interval"],
            end=None if request["end_utc_ns"] is None else int(request["end_utc_ns"]),
            before=None if request["before_utc_ns"] is None else int(request["before_utc_ns"]),
            limit=request["limit"],
        )
    except NotImplementedError:
        return [_history_end(channel, request, "unsupported", reason="source does not provide this history")]
    except (OSError, TimeoutError, ConnectionError, ValueError):
        return [_history_end(channel, request, "error", reason="source history read failed")]

    metadata = {}
    history = {}
    for raw in (response.params or {}).get("observation_metadata", ()):
        item = ObservationMetadata.from_dict(raw)
        if item.kind == "history":
            history = item.fields
        elif item.kind == "bar":
            metadata[item.ts_init, item.ts_event] = item
    frames = [
        session.view.bar(bar, metadata=metadata.get((bar.ts_init, bar.ts_event)),
                         request_id=request["request_id"], role=channel.role,
                         calendar=session.output.calendars.get(str(bar.bar_type.instrument_id)))
        for bar in response.data[:request["limit"]]
    ]
    if frames:
        limited = len(frames) >= request["limit"]
        frames.append(_history_end(
            channel, request, "ok", complete=history.get("complete", not limited),
            next_before=history.get("next_before_utc_ns", min(int(row["open_utc_ns"]) for row in frames) if limited else None),
        ))
    else:
        frames.append(_history_end(channel, request, history.get("status", "empty"),
                                   reason=history.get("reason", "no bars in the requested range")))
    return frames


# Frames sent before waiting for their receipts. Every acknowledged page costs one relay round trip with central
# authorization checks, so a page is as large as one relay POST; a short request still waits for at most one page.
HISTORY_PAGE_FRAMES = 512


async def _serve_history(socket, channel, session, check, history_state=None):
    if history_state is None:
        history_state = {"epoch": view_v2.HISTORY_SESSION + uuid4().hex, "sequence": 0, "idle": asyncio.Event()}
        history_state["idle"].set()
    epoch = history_state["epoch"]
    pages = deque()
    try:
        while True:
            if not pages or socket.command_ready():
                if not pages:
                    history_state["idle"].set()
                request = await socket.next_command()
                history_state["idle"].clear()
                await check()
                if request["kind"] == "bars":
                    frames = await _bar_frames(session, channel, request)
                else:
                    frames = [_history_end(channel, request, "unsupported",
                                           reason="source does not provide this history")]
                pages.append((request["request_id"], frames, 0))

            history_state["idle"].clear()
            request_id, frames, offset = pages.popleft()
            expected = []
            next_offset = offset + HISTORY_PAGE_FRAMES
            async with asyncio.timeout(10):
                await check()
                for frame in frames[offset:next_offset]:
                    history_state["sequence"] += 1
                    frame = view_v2.validate_frame(dict(
                        frame, stream="history", source_session=epoch, sequence=str(history_state["sequence"]),
                    ))
                    wire = view_v2.encode(frame)
                    if len(wire) > (65536 if channel.role == "market" else 262144):
                        raise ValueError("History frame exceeds role transport budget")
                    expected.append(view_v2.expected_ack(frame, wire))
                    await socket.send(wire.decode("ascii"))
                for receipt in expected:
                    raw = await socket.history_receipt()
                    if len(raw) > 4096 or json.loads(raw) != receipt:
                        raise ValueError("History receipt differs from the transmitted frame")
                await check()
            if next_offset < len(frames):
                # Let another request use the socket between acknowledged chunks.
                pages.append((request_id, frames, next_offset))
            else:
                socket.done(request_id)
                if not pages:
                    history_state["idle"].set()
    finally:
        history_state["idle"].set()


async def _pause(stop, seconds):
    try:
        await asyncio.wait_for(stop.wait(), seconds)
    except TimeoutError:
        pass


class NautilusCapture:
    def __init__(self, *, state, channels, create_session, authorization, diagnostics, applied=lambda **fields: None,
                 market_delivery_ready=None, account_delivery_ready=None):
        self.state = state
        self.channels = tuple(channels)
        self.create_session = create_session
        self.authorization = authorization
        self.diagnostics = diagnostics
        self.applied = applied
        self.market_delivery_ready = market_delivery_ready
        self.account_delivery_ready = account_delivery_ready
        self.released = True

    async def _open_session(self, channel, session, *, delivery_ready=None, history_state=None):
        await self.authorization()
        stack = AsyncExitStack()
        try:
            connection = await stack.enter_async_context(channel.ingress.connect())
            socket = ViewSocket(connection).start()
            if delivery_ready is not None and not delivery_ready.is_set():
                delivery_ready.set()
            history = asyncio.create_task(_serve_history(
                socket, channel, session, self.authorization, history_state=history_state,
            ))
            return stack, socket, history
        except BaseException:
            await stack.aclose()
            raise

    async def _close_session(self, stack, socket, history):
        history.cancel()
        await asyncio.gather(history, return_exceptions=True)
        try:
            await socket.close()
        finally:
            await stack.aclose()

    async def _send(self, channel, outbox, session, stop, *, delivery_ready=None):
        failures = 0
        history_state = {"epoch": view_v2.HISTORY_SESSION + uuid4().hex, "sequence": 0, "idle": asyncio.Event()}
        history_state["idle"].set()
        while not stop.is_set():
            stack = socket = history = None
            try:
                stack, socket, history = await self._open_session(
                    channel, session, delivery_ready=delivery_ready, history_state=history_state,
                )
                while not stop.is_set():
                    renew_at = time.monotonic() + RENEW_SECONDS
                    while not stop.is_set() and time.monotonic() < renew_at:
                        if history.done():
                            history.result()
                        batch_limit = 32 if channel.role == "account" else 512
                        batch_timeout = 30 if channel.role == "account" else 15
                        sent = await outbox.deliver_batch(
                            socket, self.authorization, limit=batch_limit, timeout=batch_timeout,
                        )
                        if sent:
                            failures = 0
                            self.applied(**{f"{channel.role}_delivery": outbox.last_batch})
                        else:
                            await _pause(stop, .1)
                    if stop.is_set():
                        break
                    # Wait for any in-flight history page to finish receipts before replacing the session,
                    # so history stream source_session and sequence stay contiguous across renewals.
                    try:
                        await asyncio.wait_for(history_state["idle"].wait(), 5)
                    except TimeoutError:
                        pass
                    history.cancel()
                    await asyncio.gather(history, return_exceptions=True)
                    # Make-before-break renewal: authorize and open replacement session before closing old one.
                    next_stack, next_socket, next_history = await self._open_session(
                        channel, session, delivery_ready=delivery_ready, history_state=history_state,
                    )
                    old_stack, old_socket, old_history = stack, socket, history
                    stack, socket, history = next_stack, next_socket, next_history
                    try:
                        await self._close_session(old_stack, old_socket, old_history)
                    except (OSError, TimeoutError, ValueError, WebSocketException):
                        pass
            except WireProtocolUnsupportedError:
                raise
            except (PermissionError, OSError, TimeoutError, ValueError, WebSocketException) as error:
                await self.diagnostics(error)
                failures = min(6, failures + 1)
                await _pause(stop, min(30, 2**failures))
            finally:
                if stack is not None:
                    try:
                        await self._close_session(stack, socket, history)
                    except (OSError, TimeoutError, ValueError, WebSocketException):
                        pass

    async def _collect_channel(self, channel, outbox, session, stop):
        if self.account_delivery_ready is not None:
            await asyncio.wait_for(self.account_delivery_ready.wait(), 60)
        failures = 0
        while not stop.is_set():
            try:
                await self.authorization()
                session.check_role(channel.role)
                if channel.role == "account":
                    if outbox.pending() > 0:
                        await _pause(stop, 1)
                        continue
                    snapshot = await session.snapshot(with_history=channel.snapshot_history)
                    frame = _observations(
                        session.view, channel, *snapshot,
                        instruments=session.output.instruments, quotes=session.output.quotes,
                    )
                    try:
                        outbox.publish(frame)
                    except OSError as error:
                        if "capacity" in str(error).lower():
                            await _pause(stop, 1)
                            continue
                        raise
                try:
                    outbox.publish(_capabilities(channel, session))
                except OSError as error:
                    if channel.role == "account" and "capacity" in str(error).lower():
                        await _pause(stop, 1)
                        continue
                    raise
                failures = 0
            except WireProtocolUnsupportedError:
                raise
            except (PermissionError, OSError, TimeoutError, ConnectionError, RuntimeError, ValueError) as error:
                await self.diagnostics(error)
                failures = min(6, failures + 1)
                await _pause(stop, min(30, 2**(failures - 1)))
                if not stop.is_set() and not isinstance(error, PermissionError):
                    try:
                        await session.reconnect_role(channel.role)
                    except (PermissionError, OSError, TimeoutError, ConnectionError, RuntimeError, ValueError) as reconnect_error:
                        await self.diagnostics(reconnect_error)
                continue
            await _pause(
                stop,
                ACCOUNT_POLL_SECONDS if channel.role == "account" else MARKET_CAPABILITIES_SECONDS,
            )

    async def run(self, emit, stop):
        self.released = False
        session = None
        try:
            with ExitStack() as stack:
                outboxes = {}
                for channel in self.channels:
                    outboxes[channel.role] = stack.enter_context(DurableViewOutbox(
                        self.state / f"{channel.role}.view.sqlite",
                        binding_id=channel.binding_id, archive_binding_id=channel.archive_binding_id,
                        account_identity=channel.account_identity, role=channel.role,
                    ))
                market = outboxes.get("market")

                def publish(frame, **source):
                    if market is None:
                        return
                    if not market.publish(frame, **source):
                        return

                session = self.create_session(
                    publish=publish,
                    cursor=(lambda symbol: market.cursor(f"quote:{symbol}")) if market is not None else (lambda symbol: None),
                )
                delivery_ready = {
                    "market": self.market_delivery_ready,
                    "account": self.account_delivery_ready,
                }
                send_tasks = [
                    asyncio.create_task(self._send(
                        channel, outboxes[channel.role], session, stop,
                        delivery_ready=delivery_ready.get(channel.role),
                    ))
                    for channel in self.channels
                ]
                await asyncio.sleep(0)
                if self.market_delivery_ready is not None:
                    await asyncio.wait_for(self.market_delivery_ready.wait(), 60)
                try:
                    async with session:
                        tasks = [
                            *[
                                asyncio.create_task(self._collect_channel(channel, outboxes[channel.role], session, stop))
                                for channel in self.channels
                            ],
                            asyncio.create_task(stop.wait()),
                            *send_tasks,
                        ]
                        try:
                            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                            for task in done:
                                task.result()
                        finally:
                            for task in tasks:
                                task.cancel()
                            await asyncio.gather(*tasks, return_exceptions=True)
                finally:
                    for task in send_tasks:
                        if not task.done():
                            task.cancel()
                    await asyncio.gather(*send_tasks, return_exceptions=True)
        finally:
            # A failing adapter disconnect cannot prove that its worker or writer was released.
            self.released = session is None or session.closed

    async def close(self):
        return dict(worker_exited=self.released, inflight_drained=self.released, writer_released=self.released)
