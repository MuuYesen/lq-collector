"""Derive position facts with Nautilus only when their standard evidence qualifies."""

from collections import defaultdict
from decimal import Decimal

from nautilus_trader import model as m


def opening_and_gross_pnl(instruments, orders, fills, positions, *, coverage_start):
    """Return opening timestamps and gross per-fill PnL for provable position histories.

    Require an enclosing standard opening order and an admitted history range,
    plus a matching current position report for the end of the observed range.
    Incomplete/missing source history is deliberately omitted.
    """
    if coverage_start is None or orders is None or fills is None or positions is None:
        return {}, {}
    by_order = {row.venue_order_id: row for row in orders}
    open_reports = {row.venue_position_id: row for row in positions if row.venue_position_id is not None}
    by_position = defaultdict(list)
    for fill in fills:
        if fill.venue_position_id is not None:
            by_position[fill.venue_position_id].append(fill)
    openings, realized = {}, {}
    for identifier, history in by_position.items():
        history.sort(key=lambda row: (row.ts_event, str(row.trade_id)))
        first = history[0]
        instrument = instruments.get(str(first.instrument_id))
        first_order = by_order.get(first.venue_order_id)
        if (instrument is None or first_order is None or first_order.venue_position_id != identifier
                or first_order.instrument_id != first.instrument_id or first_order.order_side != first.order_side
                or first_order.reduce_only or not coverage_start <= first_order.ts_accepted <= first.ts_event):
            continue
        if len({row.trade_id for row in history}) != len(history):
            continue
        ending = open_reports.get(identifier)
        if ending is None:
            # Without an observed opening and a distinct observed closing position
            # there is no proof that an apparent closed cycle starts at flat.
            continue
        if ending.account_id != first.account_id or ending.instrument_id != first.instrument_id:
            continue
        sign = Decimal(1) if first.order_side == m.OrderSide.BUY else Decimal(-1)
        expected = ending.quantity.as_decimal() * (1 if ending.is_long else -1)
        position = None
        series = {}
        valid = True
        for fill in history:
            order = by_order.get(fill.venue_order_id)
            if (order is None or order.account_id != first.account_id or fill.account_id != first.account_id
                    or fill.instrument_id != first.instrument_id or fill.ts_event == 0
                    or fill.commission.currency != instrument.quote_currency):
                valid = False
                break
            event = m.OrderFilled(
                m.TraderId("OBSERVATION-001"), m.StrategyId("Observation-001"), fill.instrument_id,
                order.client_order_id or m.ClientOrderId(str(fill.venue_order_id)), fill.venue_order_id,
                fill.account_id, fill.trade_id, fill.order_side, order.order_type, fill.last_qty, fill.last_px,
                instrument.quote_currency, fill.liquidity_side, fill.report_id, fill.ts_event, fill.ts_init,
                False, position_id=identifier, commission=fill.commission,
            )
            if position is None:
                position = m.Position(instrument, event)
                continue
            if fill.order_side != first.order_side:
                # Maintain a single stable position cycle. A reversal would need
                # separate opening/cost-basis evidence for the newly opened side.
                quantity = fill.last_qty.as_decimal()
                if quantity >= position.quantity.as_decimal():
                    valid = False
                    break
                series[str(fill.trade_id)] = position.calculate_pnl(
                    position.avg_px_open, fill.last_px.as_double(), quantity,
                ).as_decimal()
            position.apply(event)
        if (valid and position is not None and ending.avg_px_open is not None
                and position.quantity.as_decimal() * sign == expected
                and Decimal(str(position.avg_px_open)) == ending.avg_px_open):
            openings[str(identifier)] = position.ts_opened
            realized.update(series)
    return openings, realized
