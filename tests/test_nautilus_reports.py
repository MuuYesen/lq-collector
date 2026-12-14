import asyncio
from decimal import Decimal
import json
from pathlib import Path

from nautilus_trader import model as m
from nautilus_trader.live import ExecutionClientConfig
from tl_store.mt5.gateway import GatewayProfile
from tl_store.mt5.market_data import MT5Contract
from tl_store.mt5.native_execution import MT5ExecutionClientFactory, MT5ReadOnlyExecutionConfig

from generic_collector.nautilus_capture import ViewChannel, _observations
from generic_collector.nautilus_session import ObservationSession
from generic_collector.nautilus_view import NautilusView


def test_account_observation_preserves_all_view_fields():
    d = Decimal
    time = 1_797_000_001_000
    ns = time * 1_000_000
    identity = "MT5:demo:example:1234"
    instrument = "BTCUSD.MT5"
    binding = "fixture"
    order = dict(ticket="20", type=0, state=4, volume_initial=d(".25"), volume_current=d(0),
                 price_open=d("10.20"), sl=d(0), tp=d("20.50"), time_setup_msc=time-5,
                 time_done_msc=time-4, position_id="50")
    raw = {
        "account": dict(currency="USD", balance=d(100), equity=d(101), margin=d(10),
                        margin_free=d(91), profit=d(1)),
        "contract": dict(name="BTCUSD", digits=2, trade_tick_size=".01", trade_contract_size="10",
                         volume_min=".01", volume_max="100", volume_step=".01", currency_base="BTC",
                         currency_profit="USD"),
        "observation": dict(observed_utc_ns=ns, symbol="BTCUSD"),
        "positions": [dict(identifier="40", type=0, volume=d(".3"), price_open=d("10.20"),
                           price_current=d("10.30"), sl=d(0), tp=d("20.50"), profit=d(".30"),
                           time_msc=time-120_000, time_update_msc=time-1, contract_size=d(10))],
        "orders": [dict(order, ticket="30", state=1, volume_current=d(".25"), time_done_msc=None)],
        "history": [order],
        "deals": [dict(ticket="60", order="20", position_id="50", type=0, entry=1, volume=d(".25"),
                       price=d("10.20"), fee=d("-.01"), commission=d("-.02"), profit=d(".13"),
                       swap=d("-.03"), time_msc=time-4, contract_size=d(10))],
        "coverage": dict(from_ms=time-120_000, to_ms=time), "errors": {},
        "more": dict(orders=False, history=True, executions=False),
    }
    channel = ViewChannel(binding, binding, identity, "demo", "USD", "lots", "account", ("BTCUSD",), None)
    options = MT5ReadOnlyExecutionConfig(
        GatewayProfile("ws://127.0.0.1:8000", 1234, "example", True, ("BTCUSD",)),
        "test-read-token-123456789000", "USD", m.AssetClass.CRYPTOCURRENCY,
    )
    factory = MT5ExecutionClientFactory(options)

    class FixtureFactory:
        def create(self, **kwargs):
            client = factory.create(**kwargs)

            async def observation():
                return raw

            client._observations.snapshot = observation
            return client

    async def project():
        view = NautilusView(binding, {instrument: "BTCUSD"}, volume_divisors={instrument: d(10)})
        async with ObservationSession("MT5", view=view, execution_factory=FixtureFactory(),
                                      execution_config=ExecutionClientConfig(), publish=lambda *_: None) as session:
            contract = MT5Contract.from_symbol(raw["contract"], m.AssetClass.CRYPTOCURRENCY, ns)
            return _observations(view, channel, *await session.snapshot(),
                                 instruments={instrument: contract.instrument})

    # Frozen output of the released v2 projection for this same input.
    expected = json.loads(Path(__file__).with_name("fixtures").joinpath("nautilus-report-view.json").read_text())
    wire_fields = {"source_session", "sequence", "stream"}
    actual = asyncio.run(project())
    assert actual["positions"][0].pop("notional") == "30.9"
    assert {k: v for k, v in actual.items() if k not in wire_fields} == {
        k: v for k, v in expected.items() if k not in wire_fields
    }


def test_native_bar_history_preserves_all_view_fields(monkeypatch):
    from contextlib import asynccontextmanager
    from datetime import datetime, timezone
    from types import SimpleNamespace

    from tl_store.mt5 import bar_history
    from generic_collector.nautilus_capture import _bar_frames

    opening = int(datetime(2026, 12, 3, 3, 50, tzinfo=timezone.utc).timestamp())
    broker_wall = opening + 7200
    now = (opening + 10) * 1_000_000_000
    bar_type = m.BarType.from_str("BTCUSD.MT5-1-MINUTE-BID-EXTERNAL")
    view = NautilusView("fixture", {"BTCUSD.MT5": "BTCUSD"})
    calls = []

    async def gateway_request(operation, params):
        calls.append((operation, params))
        return [dict(time=broker_wall, open="10.1", high="11.2", low="9.3", close="10.4",
                     tick_volume=720, real_volume=0, spread=500)]

    @asynccontextmanager
    async def gateway():
        yield SimpleNamespace(request=gateway_request)

    async def clock(source, symbol):
        assert symbol == "BTCUSD"
        return (broker_wall + 10) * 1000, (opening + 10) * 1000

    monkeypatch.setattr(bar_history, "_observed_clock", clock)
    monkeypatch.setattr(bar_history.time, "time_ns", lambda: now)

    async def bars(symbol, interval, *, end, before, limit):
        assert (symbol, interval) == ("BTCUSD", "1m")
        request = SimpleNamespace(bar_type=bar_type, limit=limit, start_ns=None, end_ns=end)
        data, metadata, *_ = await bar_history.native_bars(request, gateway, server="ICMarketsSC-Demo")
        return SimpleNamespace(data=data, params={"observation_metadata": metadata})

    session = SimpleNamespace(view=view, bars=bars, output=SimpleNamespace(calendars={}))
    channel = ViewChannel("fixture", "fixture", "MT5:demo:fixture:1234", "demo", "USD", "lots",
                          "market", ("BTCUSD",), None)
    request = dict(request_id="capture-history", symbol="BTCUSD", interval="1m", end_utc_ns=str(now),
                   before_utc_ns=None, limit=10)
    row, end = asyncio.run(_bar_frames(session, channel, request))
    assert calls[0][0] == "bars_page"
    assert row == dict(schema="leafquant.market-view.v2", binding_id="fixture", role="market", kind="bar",
                       stream="pending", source_session="pending", sequence="0", received_ns=str(now),
                       request_id="capture-history", symbol="BTCUSD", interval="1m",
                       open_utc_ns=str(opening * 1_000_000_000), o="10.1", h="11.2", l="9.3", c="10.4",
                       volume="720", volume_kind="ticks", closed=False, trading_day="2026-12-03")
    assert end["kind"] == "history_end" and end["status"] == "ok"
    assert end["complete"] is True and end["next_before_utc_ns"] is None


def test_real_mt5_recorded_deals_preserve_available_financial_fields():
    import os

    import pytest
    from tl_store.observation_metadata import ObservationMetadata

    recording = os.environ.get("LEAFQUANT_MT5_STRATEGY_RECORDING")
    if recording is None:
        pytest.skip("private MT5 strategy recording unavailable")
    with Path(recording).open() as stream:
        entries = [row["fields"] for row in map(json.loads, stream) if row["kind"] == "mt5_deal"]
    assert entries
    options = MT5ReadOnlyExecutionConfig(
        GatewayProfile("ws://127.0.0.1:8000", 1234, "example", True, ("BTCUSD",)),
        "test-read-token-123456789000", "USD", m.AssetClass.CRYPTOCURRENCY,
    )
    factory = MT5ExecutionClientFactory(options)
    from generic_collector.nautilus_session import ObservationClock
    client = factory.create(name="MT5", config=ExecutionClientConfig(), cache=None,
                            clock=ObservationClock(), trader_id=m.TraderId("OBSERVATION-001"))
    contract = MT5Contract.from_symbol(
        dict(name="BTCUSD", digits=2, trade_tick_size=".01", trade_contract_size="1",
             volume_min=".01", volume_max="100", volume_step=".01", currency_base="BTC",
             currency_profit="USD"),
        m.AssetClass.CRYPTOCURRENCY, 0,
    )
    view = NautilusView("replay", {"BTCUSD.MT5": "BTCUSD"})
    for entry in entries:
        assert entry["currency"] == "USD"
        stamp = entry["time_msc"] * 1_000_000
        report, supplement = client._fill(dict(entry, contract_size=None), contract, stamp)
        actual = view.fill(report, metadata=ObservationMetadata.from_dict(supplement))
        for wire_field, source_field in (
            ("volume", "volume"), ("price", "price"), ("pnl", "profit"),
            ("fee", "fee"), ("commission", "commission"), ("swap", "swap"),
        ):
            assert Decimal(actual[wire_field]) == Decimal(entry[source_field])
        assert actual["deal_id"] == entry["ticket"] and actual["order_id"] == entry["order"]
        assert actual["position_id"] == entry["position_id"] and int(actual["utc_ns"]) == stamp
        assert actual["side"] == {0: "buy", 1: "sell"}[entry["type"]]
        assert actual["entry"] == {0: "in", 1: "out"}[entry["entry"]]


def test_real_strategy_wallet_reports_preserve_each_recorded_amount():
    import os

    import pytest
    from nautilus_trader.core import UUID4
    from tl_store.observation_metadata import ObservationMetadata

    recording = os.environ.get("LEAFQUANT_MT5_STRATEGY_RECORDING")
    if recording is None:
        pytest.skip("private MT5 strategy recording unavailable")
    view = NautilusView("replay", {"BTCUSD.MT5": "BTCUSD"})
    count = 0
    with Path(recording).open() as stream:
        for event in map(json.loads, stream):
            if event["kind"] != "account_observation":
                continue
            facts = event["fields"]["native_info"]["observation_v2"]
            native = facts["account"]
            fields = {name: Decimal(native[key]) for name, key in (
                ("balance", "balance"), ("equity", "equity"),
                ("margin_free", "available_margin"), ("margin_used", "margin_used"),
            ) if native.get(key) is not None}
            ts = int(facts["account_ts_ns"])
            account_id = m.AccountId("MT5-1234")
            state = m.AccountState(
                account_id, m.AccountType.MARGIN, [], [], True, UUID4(), ts, ts,
                base_currency=m.Currency.from_str(native["currency"]),
            )
            metadata = ObservationMetadata("account", (str(account_id),), ts, ts, fields, {})
            frame = view.account(state, identity="MT5:demo:example:1234", environment="demo",
                                 positions=[], orders=None, order_history=None, fills=None, metadata=metadata)
            assert int(frame["observed_utc_ns"]) == ts
            assert frame["currency"] == native["currency"]
            for field, value in fields.items():
                assert Decimal(frame[field]) == value
            count += 1
    assert count


def test_real_strategy_one_second_bars_preserve_ohlc_and_closure():
    import os

    import pytest

    recording = os.environ.get("LEAFQUANT_MT5_STRATEGY_RECORDING")
    if recording is None:
        pytest.skip("private MT5 strategy recording unavailable")
    view = NautilusView("replay", {"BTCUSD.MT5": "BTCUSD"})
    count = 0
    with Path(recording).open() as stream:
        for event in map(json.loads, stream):
            if event["kind"] != "bar_observation":
                continue
            native = event["fields"]
            bar_type = m.BarType.from_str(native["bar_type"])
            bar = m.Bar(bar_type, *(m.Price.from_str(str(native[key])) for key in ("open", "high", "low", "close")),
                        m.Quantity.from_str(str(native["volume"])), int(native["ts_event"]), int(native["ts_init"]))
            projected = view.bar(bar)
            assert projected["interval"] == "1s" and projected["closed"] == native["closed"]
            assert int(projected["open_utc_ns"]) + 1_000_000_000 == int(native["ts_event"])
            for output, source in zip("ohlc", ("open", "high", "low", "close"), strict=True):
                assert Decimal(projected[output]) == Decimal(native[source])
            count += 1
    assert count
