"""Project Nautilus data and reports into the market-view.v2 wire contract."""

from decimal import Decimal
import time

from nautilus_trader import model as m

from .view_v2 import account_ref, template, validate_frame


UNAVAILABLE = "not provided by the source"
SIDE = {"BUY": "buy", "SELL": "sell", "LONG": "buy", "SHORT": "sell"}
ORDER_TYPE = {
    "MARKET": "market", "LIMIT": "limit", "STOP_MARKET": "stop", "STOP_LIMIT": "stop_limit",
}
ORDER_STATE = {
    "INITIALIZED": "pending", "EMULATED": "pending", "RELEASED": "pending",
    "SUBMITTED": "pending", "ACCEPTED": "pending", "TRIGGERED": "pending",
    "PENDING_UPDATE": "pending", "PENDING_CANCEL": "pending", "PARTIALLY_FILLED": "partially_filled",
    "FILLED": "filled", "CANCELED": "cancelled", "DENIED": "rejected", "REJECTED": "rejected",
    "EXPIRED": "expired",
}
INTERVAL_UNIT = {"SECOND": "s", "MINUTE": "m", "HOUR": "h", "DAY": "d"}


def _decimal(value):
    if value is None:
        return None
    if not isinstance(value, Decimal):
        value = value.as_decimal()
    text = format(value, "f")
    return text.rstrip("0").rstrip(".") if "." in text else text


def _stamp(value):
    return str(value) if value else None


def _with_reason(value, field, missing, reason=UNAVAILABLE):
    if value is None:
        missing[field] = reason
    return value


def _fields(metadata, kind, reference, ts_init):
    if metadata is None:
        return {}, {}
    if (metadata.kind, metadata.reference, metadata.ts_init) != (kind, reference, ts_init):
        raise ValueError("Supplemental observation does not match the Nautilus data or report")
    return metadata.fields, metadata.missing


class NautilusView:
    def __init__(self, binding_id, symbols, *, volume_divisors=None):
        self.binding_id = binding_id
        self.symbols = dict(symbols)
        self.volume_divisors = dict(volume_divisors or {})

    def _frame(self, kind, role, received_ns, **body):
        return validate_frame(template(kind, role, self.binding_id, received_ns, **body))

    def _quantity(self, value, instrument):
        factor = self.volume_divisors.get(str(instrument))
        return _decimal(value if factor is None else value.as_decimal() / factor)

    def _reported_symbol(self, instrument):
        return self.symbols.get(str(instrument), instrument.symbol.value)

    def quote(self, tick, *, metadata=None):
        instrument = str(tick.instrument_id)
        values, missing = _fields(metadata, "quote", (instrument,), tick.ts_init)
        source_ns = values.get("source_utc_ns", tick.ts_event)
        body = dict(symbol=self.symbols[instrument], bid=_decimal(tick.bid_price), ask=_decimal(tick.ask_price),
                    source_utc_ns=_stamp(source_ns), decision_ready=values.get("decision_ready", bool(source_ns)))
        if not source_ns:
            body["source_utc_missing"] = missing.get("source_utc_ns", UNAVAILABLE)
        return self._frame("quote", "market", tick.ts_init, **body)

    def depth_levels(self, instrument_id, bids, asks, ts_init, *, metadata=None):
        instrument = str(instrument_id)
        values, _ = _fields(metadata, "depth", (instrument,), ts_init)

        def levels(rows, *, reverse):
            quantities = [
                (row.price.as_decimal(), sum((order.size.as_decimal() for order in row.get_orders()), Decimal(0))
                 if isinstance(row, m.BookLevel) else row.size.as_decimal())
                for row in rows
            ]
            quantities.sort(key=lambda row: row[0], reverse=reverse)
            active = [(price, size) for price, size in quantities if size > 0]
            return [{"price": _decimal(price), "volume": _decimal(size)} for price, size in active[:10]]

        bid_rows, ask_rows = levels(bids, reverse=True), levels(asks, reverse=False)
        status = values.get("status", "ok" if bid_rows and ask_rows else "empty")
        body = dict(symbol=self.symbols[instrument], status=status, bids=bid_rows, asks=ask_rows)
        if status != "ok":
            body["reason"] = values.get("reason", "no resting depth levels on one or both sides")
        return self._frame("depth", "market", ts_init, **body)

    def depth(self, depth, *, metadata=None):
        return self.depth_levels(depth.instrument_id, depth.bids, depth.asks, depth.ts_init, metadata=metadata)

    def bar(self, bar, *, metadata=None, request_id=None, role="market", calendar=None):
        bar_type = bar.bar_type
        instrument = str(bar_type.instrument_id)
        values, _ = _fields(metadata, "bar", (instrument, str(bar_type)), bar.ts_init)
        spec = bar_type.spec
        open_ns = values.get("open_utc_ns", bar.ts_event - spec.get_interval_ns())
        if open_ns < 0:
            raise ValueError("A bar's standard close time must follow its interval")
        volume_kind = values.get("volume_kind", "traded" if spec.price_type.name == "LAST" else "none")
        trading_day = values.get("trading_day")
        if trading_day is None and calendar is not None:
            if int(calendar["daily_open_utc_ns"]) <= open_ns < int(calendar["daily_close_utc_ns"]):
                trading_day = calendar["trading_day"]
        body = dict(
            symbol=self.symbols[instrument], interval=f"{spec.step}{INTERVAL_UNIT[spec.aggregation.name]}",
            open_utc_ns=str(open_ns), o=_decimal(bar.open), h=_decimal(bar.high),
            l=_decimal(bar.low), c=_decimal(bar.close),
            volume=None if volume_kind == "none" else _decimal(bar.volume),
            volume_kind=volume_kind, closed=values.get("closed", True), trading_day=trading_day,
        )
        if request_id is not None:
            body["request_id"] = request_id
        return self._frame("bar", role, bar.ts_init, **body)

    def session_calendar(self, metadata):
        instrument, = metadata.reference
        fields, _ = _fields(metadata, "session", (instrument,), metadata.ts_init)
        return self._frame(
            "session_calendar", "market", metadata.ts_init,
            symbol=self.symbols[instrument], trading_day=fields["trading_day"], timezone=fields["timezone"],
            day_boundary_rule=fields["day_boundary_rule"], daily_open_utc_ns=str(fields["daily_open_utc_ns"]),
            daily_close_utc_ns=str(fields["daily_close_utc_ns"]), bar_anchor=fields["bar_anchor"],
        )

    def position(self, report, *, metadata=None, opened_utc_ns=None, price_current=None, unrealized_pnl=None,
                 contract_size=None, notional=None):
        position_id = str(report.venue_position_id or report.instrument_id)
        reference = (str(report.account_id), position_id)
        values, reasons = _fields(metadata, "position", reference, report.ts_init)
        missing = {}
        fields = {}
        derived = {
            "price_current": price_current,
            "unrealized_pnl": unrealized_pnl,
            "opened_utc_ns": opened_utc_ns,
        }
        for name, key, encode in (
            ("price_current", "price_current", _decimal), ("pnl", "unrealized_pnl", _decimal),
            ("sl", "stop_loss", _decimal), ("tp", "take_profit", _decimal),
            ("opened_utc_ns", "opened_utc_ns", _stamp),
        ):
            raw = derived.get(key) if key == "opened_utc_ns" else None
            if raw is None:
                raw = values.get(key, derived.get(key))
            if name in {"sl", "tp"} and raw == 0:
                fields[name] = None
            else:
                fields[name] = _with_reason(encode(raw), name, missing, reasons.get(key, UNAVAILABLE))
        size = values.get("contract_size") if "contract_size" in values else contract_size
        fields["notional"] = _with_reason(_decimal(notional), "notional", missing)
        return dict(
            position_id=position_id, symbol=self._reported_symbol(report.instrument_id), side=SIDE[report.position_side.name],
            volume=self._quantity(report.quantity, report.instrument_id), price_open=_decimal(report.avg_px_open),
            updated_utc_ns=_stamp(report.ts_last), contract_size=_decimal(size),
            missing=missing, **fields,
        )

    def order(self, report, *, metadata=None):
        order_id = str(report.venue_order_id)
        values, reasons = _fields(metadata, "order", (str(report.account_id), order_id), report.ts_init)
        order_type = values.get("order_type") or ORDER_TYPE[report.order_type.name]
        missing = {}
        side = None if report.order_side is None else SIDE[report.order_side.name]
        price = _with_reason(_decimal(report.price), "price", missing, "no limit price")
        for field, value in (("sl", "stop_loss"), ("tp", "take_profit"), ("volume_remaining", "volume_remaining")):
            if value in reasons:
                missing[field] = reasons[value]
        remaining = values.get("volume_remaining")
        if "volume_remaining" not in values:
            remaining = report.quantity.as_decimal() - report.filled_qty.as_decimal()
            remaining /= self.volume_divisors.get(str(report.instrument_id), Decimal(1))
        return dict(
            order_id=order_id, symbol=self._reported_symbol(report.instrument_id),
            side=_with_reason(side, "side", missing, "close-by orders have no side" if order_type == "close_by" else UNAVAILABLE),
            type=order_type, volume=self._quantity(report.quantity, report.instrument_id),
            volume_remaining=_decimal(remaining),
            price=price, sl=_decimal(values.get("stop_loss")), tp=_decimal(values.get("take_profit")),
            state=ORDER_STATE[report.order_status.name],
            created_utc_ns=_with_reason(_stamp(report.ts_accepted), "created_utc_ns", missing),
            updated_utc_ns=_with_reason(_stamp(report.ts_last), "updated_utc_ns", missing), missing=missing,
        )

    def fill(self, report, *, metadata=None, realized_pnl=None):
        deal_id = str(report.trade_id)
        values, reasons = _fields(metadata, "fill", (str(report.account_id), deal_id), report.ts_init)
        missing = {}
        body = dict(
            deal_id=deal_id, order_id=str(report.venue_order_id),
            position_id=str(report.venue_position_id) if report.venue_position_id is not None else None,
            symbol=self._reported_symbol(report.instrument_id), side=SIDE[report.order_side.name],
            volume=self._quantity(report.last_qty, report.instrument_id), price=_decimal(report.last_px),
            utc_ns=str(report.ts_event), missing=missing,
        )
        for name, key in (("fee", "fee"), ("pnl", "realized_pnl"), ("swap", "swap"), ("contract_size", "contract_size")):
            value = realized_pnl if key == "realized_pnl" and realized_pnl is not None else values.get(key)
            body[name] = _with_reason(_decimal(value), name, missing, reasons.get(key, UNAVAILABLE))
        body["commission"] = _decimal(values.get("commission", report.commission))
        if body["commission"] is None:
            missing["commission"] = reasons.get("commission", UNAVAILABLE)
        if values.get("entry") is not None:
            body["entry"] = values["entry"]
        elif "entry" in reasons:
            missing["entry"] = reasons["entry"]
        if not report.ts_event:
            missing["utc_ns"] = UNAVAILABLE
        return body

    def account(self, state, *, identity, environment, positions, orders, order_history, fills, metadata=None):
        """Project one complete account read. Sections are None when their read did not complete."""
        values, reasons = _fields(metadata, "account", (str(state.account_id),), state.ts_init)
        currency = state.base_currency
        if currency is None and len(state.balances) == 1:
            currency = state.balances[0].currency
        if currency is None:
            raise ValueError("Account snapshot needs an unambiguous currency")
        missing = {}
        bal = next((b for b in state.balances if b.currency == currency), None)
        margins = [row for row in state.margins if row.currency == currency]
        derived_balance = values.get("balance") if "balance" in values else (bal.total.as_decimal() if bal else None)
        derived_free = values.get("margin_free") if "margin_free" in values else (bal.free.as_decimal() if bal else None)
        if "margin_used" in values:
            derived_margin = values.get("margin_used")
        elif margins:
            derived_margin = sum((row.initial.as_decimal() for row in margins), Decimal(0))
        else:
            derived_margin = bal.locked.as_decimal() if bal else None
        if "unrealized_pnl" in values:
            derived_upnl = values.get("unrealized_pnl")
        elif positions == []:
            derived_upnl = Decimal(0)
        elif positions and all(row.get("pnl") is not None for row in positions):
            derived_upnl = sum((Decimal(row["pnl"]) for row in positions), Decimal(0))
        else:
            derived_upnl = None
        if "equity" in values:
            derived_equity = values.get("equity")
        elif derived_balance is not None and derived_upnl is not None:
            derived_equity = Decimal(derived_balance) + Decimal(derived_upnl)
        else:
            derived_equity = None
        derived_wallet = {
            "balance": derived_balance,
            "equity": derived_equity,
            "margin_used": derived_margin,
            "margin_free": derived_free,
            "unrealized_pnl": derived_upnl,
            "leverage": values.get("leverage"),
        }
        wallet = {key: _with_reason(_decimal(derived_wallet[key]), key, missing, reasons.get(key, UNAVAILABLE))
                  for key in ("balance", "equity", "margin_used", "margin_free", "unrealized_pnl", "leverage")}
        for key, section in (("orders", orders), ("order_history", order_history), ("deals", fills)):
            if section is None:
                missing[key] = values.get(f"{key}_unavailable", UNAVAILABLE)
        first, last = values.get("coverage_from_utc_ns"), values.get("coverage_to_utc_ns")
        coverage = dict(from_utc_ns=str(first), to_utc_ns=str(last)) if first is not None and last is not None else None
        captured_ns = time.time_ns()
        return self._frame(
            "account_snapshot", "account", captured_ns,
            account_ref=account_ref(identity), environment=environment, currency=currency.code,
            scope=values.get("scope", "full" if None not in (orders, order_history, fills) else "wallet_positions"),
            observed_utc_ns=str(captured_ns), positions=positions, orders=orders, order_history=order_history,
            deals=fills, coverage=coverage,
            more={key: values.get(f"more_{key}", False) for key in ("orders", "order_history", "deals")},
            missing=missing, **wallet,
        )
