from decimal import Decimal
from pathlib import Path
import json
import os

import pytest

from nautilus_trader import model as m

from generic_collector.nautilus_view import NautilusView
from tl_store.observation_metadata import ObservationMetadata


def test_recorded_quotes_project_through_the_same_standard_type():
    recording = os.environ.get("LEAFQUANT_VIEW_RECORDING")
    if recording is None:
        pytest.skip("private recorded source fixture unavailable")
    fixture = Path(recording)
    with fixture.open() as source:
        frames = [row for row in map(json.loads, source) if row["kind"] == "quote"]
    assert frames
    instrument = m.InstrumentId.from_str("BTCUSD.a.MT5")
    for frame in frames:
        view = NautilusView(frame["binding_id"], {str(instrument): frame["symbol"]})
        ingress_ns = int(frame["received_ns"])
        event_ns = int(frame["source_utc_ns"] or "0")
        quote = m.QuoteTick(
            instrument, m.Price.from_str(frame["bid"]), m.Price.from_str(frame["ask"]),
            m.Quantity.from_str("0"), m.Quantity.from_str("0"), event_ns, ingress_ns,
        )
        fields = {"source_utc_ns": event_ns or None, "decision_ready": frame["decision_ready"]}
        missing = {} if event_ns else {"source_utc_ns": frame["source_utc_missing"]}
        metadata = ObservationMetadata("quote", (str(instrument),), event_ns, ingress_ns, fields, missing)
        projected = view.quote(quote, metadata=ObservationMetadata.from_nautilus_data(metadata.as_nautilus_data()))
        for field in ("symbol", "bid", "ask", "source_utc_ns", "decision_ready", "source_utc_missing", "received_ns"):
            assert projected.get(field) == frame.get(field)


def test_daily_bar_uses_adapter_evidence_without_recomputing_the_trading_day():
    instrument = m.InstrumentId.from_str("BTCUSD.a.MT5")
    view = NautilusView("binding-test", {str(instrument): "BTCUSD"})
    bar_type = m.BarType.from_str(f"{instrument}-1-DAY-LAST-EXTERNAL")
    opened, closed = 1797026400000000000, 1797112800000000000
    bar = m.Bar(
        bar_type, *(m.Price.from_str(value) for value in ("100.12", "103.25", "98.75", "101.25")),
        m.Quantity.from_str("250"), closed, closed,
    )
    metadata = ObservationMetadata(
        "bar", (str(instrument), str(bar_type)), closed, closed,
        {"open_utc_ns": opened, "closed": True, "volume_kind": "ticks", "trading_day": "2026-12-12"}, {},
    )
    frame = view.bar(bar, metadata=metadata)
    assert frame["trading_day"] == "2026-12-12"
    assert frame["open_utc_ns"] == str(opened)
    assert (frame["interval"], frame["volume"], frame["volume_kind"]) == ("1d", "250", "ticks")


def test_fill_keeps_independent_exact_financial_facts_and_unknown_zero_distinct():
    instrument = m.InstrumentId.from_str("ABC.IB")
    account = m.AccountId("IB-123")
    view = NautilusView("binding-test", {str(instrument): "ABC"})
    trade_id = m.TradeId("deal-123")
    fill = m.FillReport(
        account, instrument, m.VenueOrderId("order-123"), trade_id,
        m.OrderSide.BUY, m.Quantity.from_str("2"), m.Price.from_str("12.34"),
        m.Money.from_str("0.01 USD"), m.LiquiditySide.NO_LIQUIDITY_SIDE,
        12, 13,
    )
    metadata = ObservationMetadata(
        "fill", (str(account), str(trade_id)), 12, 13,
        {"fee": None, "commission": Decimal("0.0123"), "swap": Decimal("0"), "realized_pnl": Decimal("-1.2345")},
        {"fee": "not provided by the source"},
    )
    row = view.fill(fill, metadata=metadata)
    assert (row["fee"], row["commission"], row["swap"], row["pnl"]) == (None, "0.0123", "0", "-1.2345")
    assert row["missing"]["fee"] == "not provided by the source"



def test_standard_objects_work_without_any_supplemental_data():
    instrument = m.InstrumentId.from_str("ABC.IB")
    view = NautilusView("binding-test", {str(instrument): "ABC"})
    bar_type = m.BarType.from_str(f"{instrument}-1-MINUTE-LAST-EXTERNAL")
    opened, closed = 60000000000, 120000000000
    quantity = m.Quantity.from_str("10")
    bar = m.Bar(bar_type, *(m.Price.from_str("10.00") for _ in range(4)), quantity, closed, closed)
    frame = view.bar(bar)
    assert frame["open_utc_ns"] == str(opened)
    assert frame["volume"] == "10"
    assert frame["trading_day"] is None
    position = m.PositionStatusReport(
        m.AccountId("IB-123"), instrument, m.PositionSide.LONG, quantity,
        closed, closed, avg_px_open=Decimal("10.00"),
    )
    row = view.position(position)
    assert row["volume"] == "10" and row["price_open"] == "10"
    assert row["opened_utc_ns"] is None
    assert row["missing"]["opened_utc_ns"] == "not provided by the source"


def test_trading_status_without_a_session_does_not_assign_a_calendar_date():
    from generic_collector.nautilus_session import MarketOutput

    instrument = m.InstrumentId.from_str("ACME.REPLAY")
    view = NautilusView("binding-test", {str(instrument): "ACME"})
    published = []
    output = MarketOutput(view, lambda frame, **cursor: published.append(frame))
    output.data(m.InstrumentStatus(instrument, m.MarketStatusAction.TRADING, 1, 1))
    bar_type = m.BarType.from_str(f"{instrument}-1-MINUTE-LAST-EXTERNAL")
    price = m.Price.from_str("10")
    output.data(m.Bar(bar_type, price, price, price, price, m.Quantity.from_str("2"),
                      120_000_000_000, 120_000_000_001))
    assert published[-1]["trading_day"] is None


def test_recorded_session_and_depth_status_project_through_custom_data():
    from generic_collector.nautilus_session import MarketOutput

    recording = os.environ.get("LEAFQUANT_VIEW_RECORDING")
    if recording is None:
        pytest.skip("private recorded source fixture unavailable")
    instrument = m.InstrumentId.from_str("BTCUSD.a.MT5")
    fixture = Path(recording)
    with fixture.open() as source:
        frames = [frame for frame in map(json.loads, source)
                  if frame["kind"] in {"session_calendar", "depth"}]
    assert frames
    for expected in frames:
        published = []
        view = NautilusView(expected["binding_id"], {str(instrument): expected["symbol"]})
        output = MarketOutput(view, lambda frame, **cursor: published.append(frame))
        seen = int(expected["received_ns"])
        if expected["kind"] == "session_calendar":
            fields = {key: expected[key] for key in
                      ("trading_day", "timezone", "day_boundary_rule", "bar_anchor")}
            for key in ("daily_open_utc_ns", "daily_close_utc_ns"):
                fields[key] = int(expected[key])
            metadata = ObservationMetadata("session", (str(instrument),), seen, seen, fields, {})
        else:
            assert expected["status"] in {"unavailable", "stale"}
            fields = {key: expected[key] for key in ("status", "reason")}
            metadata = ObservationMetadata("depth", (str(instrument),), 0, seen, fields, {})
        output.data(metadata.as_nautilus_data())
        [projected] = published
        exclude = {"delivery", "source_session", "sequence", "stream"}
        assert {k: v for k, v in projected.items() if k not in exclude} == {
            k: v for k, v in expected.items() if k not in exclude
        }


def test_standard_orderbook_deltas_project_exact_aggregated_levels():
    from generic_collector.nautilus_session import MarketOutput

    instrument = m.InstrumentId.from_str("ACME.REPLAY")
    output_frames = []
    output = MarketOutput(NautilusView("binding", {str(instrument): "ACME"}),
                          lambda frame, **cursor: output_frames.append(frame))
    bids = m.BookOrder(m.OrderSide.BUY, m.Price.from_str("12.10"), m.Quantity.from_str("0.3"), 1)
    asks = m.BookOrder(m.OrderSide.SELL, m.Price.from_str("12.50"), m.Quantity.from_str("1.2"), 2)
    deltas = m.OrderBookDeltas(instrument, [
        m.OrderBookDelta(instrument, m.BookAction.ADD, bids, 0, 1, 100, 101),
        m.OrderBookDelta(instrument, m.BookAction.ADD, asks, 0, 2, 100, 101),
    ])
    output.data(deltas)
    assert output_frames[0]["bids"] == [{"price": "12.1", "volume": "0.3"}]
    assert output_frames[0]["asks"] == [{"price": "12.5", "volume": "1.2"}]
