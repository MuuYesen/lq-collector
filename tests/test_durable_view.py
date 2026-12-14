import asyncio
import json
from pathlib import Path
import sqlite3
import stat
import time

import pytest

from bridge.generic_collector import view_v2
from bridge.generic_collector.durable_view import DurableViewOutbox


def outbox(path, **changes):
    return DurableViewOutbox(path, **dict(
        {"binding_id": "binding-1", "archive_binding_id": "archive-1",
         "account_identity": "source:demo:account", "role": "market"}, **changes,
    ))


def quote(symbol="ABC", bid="1.00", received_ns=10):
    return view_v2.template(
        "quote", "market", "binding-1", received_ns, symbol=symbol, bid=bid, ask="2.00",
        source_utc_ns="9", decision_ready=True,
    )


class Relay:
    def __init__(self, *, change_ack=None):
        self.sent = []
        self.read = 0
        self.change_ack = change_ack

    async def send(self, wire):
        self.sent.append(wire)

    async def recv(self):
        wire = self.sent[self.read]
        self.read += 1
        receipt = view_v2.expected_ack(json.loads(wire), wire.encode("ascii"))
        if self.change_ack is not None:
            receipt = self.change_ack(receipt)
        return json.dumps(receipt)


async def allow():
    pass


def test_private_wal_is_owned_and_pinned_to_full_registration(tmp_path):
    path = tmp_path / "view.sqlite"
    with outbox(path):
        with pytest.raises(BlockingIOError):
            outbox(path)
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
        assert stat.S_IMODE(path.with_suffix(".sqlite.owner").stat().st_mode) == 0o600
        with sqlite3.connect(path) as reader:
            assert reader.execute("PRAGMA journal_mode").fetchone() == ("wal",)
    with pytest.raises(ValueError, match="registration"):
        outbox(path, archive_binding_id="another-archive")
    with outbox(path) as reopened:
        assert reopened.pending() == 0


def test_local_sequence_and_delivery_bytes_survive_restart(tmp_path):
    path = tmp_path / "view.sqlite"
    with outbox(path) as first:
        assert first.publish(quote())
        saved = first.head()
    with outbox(path) as resumed:
        assert resumed.head() == saved
        assert resumed.cursors() == {}
        assert resumed.publish(quote())
        relay = Relay()
        assert asyncio.run(resumed.deliver_batch(relay, allow)) == 2
        assert resumed.pending() == 0
        earlier, later = map(json.loads, relay.sent)
        assert (earlier["sequence"], later["sequence"]) == ("1", "2")
        assert earlier["source_session"] == later["source_session"]
        assert earlier["delivery"]["id"] != later["delivery"]["id"]


def test_source_cursors_gaps_and_duplicate_are_per_stream(tmp_path):
    path = tmp_path / "view.sqlite"
    with outbox(path) as first:
        first.publish(quote(), source_session="source-a", source_sequence=5)
        first.publish(quote("XYZ"), source_session="other", source_sequence=18)
    with outbox(path) as resumed:
        assert resumed.cursor("quote:ABC") == ("source-a", 5)
        assert not resumed.publish(quote(received_ns=20), source_session="source-a", source_sequence=5)
        with pytest.raises(ValueError, match="sequence"):
            resumed.publish(quote(bid="1.01"), source_session="source-a", source_sequence=5)
        resumed.publish(quote(), source_session="source-a", source_sequence=8)
        resumed.publish(quote(), source_session="source-b", source_sequence=0)
        with pytest.raises(ValueError, match="retired"):
            resumed.publish(quote(), source_session="source-a", source_sequence=9)
        assert resumed.cursors() == {"quote:ABC": ("source-b", 0), "quote:XYZ": ("other", 18)}
        relay = Relay()
        assert asyncio.run(resumed.deliver_batch(relay, allow)) == 6
        abc = [frame for frame in map(json.loads, relay.sent) if frame.get("symbol") == "ABC"]
        assert [frame["sequence"] for frame in abc] == ["5", "7", "8", "0", "1"]
        assert (abc[1]["missing_from"], abc[1]["missing_to"]) == ("6", "7")
        assert abc[3]["previous_session"] == "source-a"
        assert abc[3]["missing_from"] is abc[3]["missing_to"] is None


def test_account_snapshot_supersedes_older_pending_rows(tmp_path):
    identity = "MT5:demo:ExampleBroker-Demo:10000001"
    fixture = Path(__file__).resolve().parents[1] / "schema/fixtures/valid/account-snapshot.json"
    base = json.loads(fixture.read_text())
    base["binding_id"] = "binding-1"
    base["account_ref"] = view_v2.account_ref(identity)
    with outbox(tmp_path / "account.sqlite", role="account", account_identity=identity, max_records=8) as queue:
        for index in range(4):
            observed = str(time.time_ns() + index)
            frame = dict(base, received_ns=observed, observed_utc_ns=observed, balance=str(1000 + index))
            assert queue.publish(frame)
        assert queue.pending() == 1
        head = json.loads(queue.head().body)
        assert head["balance"] == "1003"
        assert head["sequence"] == "4"


def _seed_account_pending(queue, frames):
    delivery_stream, ordinal, _count, pending_bytes = queue._db.execute(
        "SELECT delivery_stream,ordinal,pending_count,pending_bytes FROM scope WHERE id=1",
    ).fetchone()
    records = []
    for offset, frame in enumerate(frames, 1):
        record = queue._record(delivery_stream, ordinal + offset, "ACCOUNT", frame)
        records.append(record)
        queue._db.execute(
            "INSERT INTO pending VALUES(?,?,?,?)",
            (record.ordinal, record.delivery_id, record.digest, record.body),
        )
    added_bytes = sum(len(record.body) for record in records)
    queue._db.execute(
        "UPDATE scope SET ordinal=?, pending_count=pending_count+?, pending_bytes=pending_bytes+? WHERE id=1",
        (ordinal + len(records), len(records), added_bytes),
    )
    queue._db.commit()


def test_stale_account_head_is_retired_before_delivery(tmp_path, monkeypatch):
    identity = "source:demo:account"
    fixture = Path(__file__).resolve().parents[1] / "schema/fixtures/valid/account-snapshot.json"
    stale_observed = "1797152475267393125"
    fresh_ns = "1797156560713038732"
    base = dict(
        json.loads(fixture.read_text()),
        binding_id="binding-1",
        account_ref=view_v2.account_ref(identity),
        stream="live",
        source_session="v-cutover5",
    )
    with outbox(tmp_path / "account.sqlite", role="account", account_identity=identity) as queue:
        stale = dict(
            base, received_ns=stale_observed, observed_utc_ns=stale_observed, sequence="1", balance="1000",
        )
        fresh = dict(
            base, received_ns=fresh_ns, observed_utc_ns=fresh_ns, sequence="2", balance="2001",
        )
        _seed_account_pending(queue, [stale, fresh])
        assert queue.pending() == 2
        monkeypatch.setattr(
            "bridge.generic_collector.durable_view.time.time_ns",
            lambda: 1_797_156_561_000_000_000,
        )
        relay = Relay()
        assert asyncio.run(queue.deliver_batch(relay, allow, timeout=30)) == 1
        assert queue.pending() == 0
        delivered = json.loads(relay.sent[0])
        assert delivered["observed_utc_ns"] == fresh_ns


def test_capacity_failure_never_advances_cursor_or_enqueues_partial_gap(tmp_path):
    identity = "MT5:demo:ExampleBroker-Demo:10000001"
    fixture = Path(__file__).resolve().parents[1] / "schema/fixtures/valid/account-snapshot.json"
    frame = json.loads(fixture.read_text())
    frame["binding_id"] = "binding-1"
    frame["account_ref"] = view_v2.account_ref(identity)
    with outbox(tmp_path / "account.sqlite", role="account", account_identity=identity, max_records=1) as queue:
        queue.publish(frame)
        received = int(frame["received_ns"])
        retry = dict(frame, received_ns=str(received + 1), balance="2")
        assert queue.publish(retry)
        assert queue.pending() == 1


def test_market_outbox_pressure_coalesces_to_latest_quote(tmp_path):
    with outbox(tmp_path / "view.sqlite", max_records=3) as queue:
        for source_sequence in (1, 2, 3, 4):
            assert queue.publish(
                quote(received_ns=10 + source_sequence),
                source_session="source",
                source_sequence=source_sequence,
            )
        assert queue.pending() <= 3
        assert queue.cursor("quote:ABC") == ("source", 4)
        relay = Relay()
        while queue.pending():
            assert asyncio.run(queue.deliver_batch(relay, allow, limit=16)) > 0
        frames = list(map(json.loads, relay.sent))
        quotes = [frame for frame in frames if frame["kind"] == "quote"]
        assert quotes[-1]["received_ns"] == "14"


def test_retire_reconciles_when_market_coalesce_removed_already_sent_rows(tmp_path):
    async def exercise(queue):
        for source_sequence in (1, 2):
            assert queue.publish(
                quote(received_ns=10 + source_sequence),
                source_session="source",
                source_sequence=source_sequence,
            )
        relay = Relay()
        batch = queue._select(16)
        assert len(batch) == 2
        await queue._send(relay, batch)
        for record in batch:
            receipt = await queue._receipt(relay)
            assert receipt == record.expected_receipt()
        with queue._db:
            queue._coalesce_market_pending(queue._db)
        queue._retire(batch)
        assert queue.pending() == 0

    with outbox(tmp_path / "view.sqlite", max_records=10) as queue:
        asyncio.run(exercise(queue))


def test_account_outbox_drains_with_bounded_batch_window(tmp_path):
    fixture = Path(__file__).resolve().parents[1] / "schema/fixtures/valid/account-snapshot.json"
    identity = "source:demo:account"
    snapshot = dict(json.loads(fixture.read_text()), binding_id="binding-1",
                    account_ref=view_v2.account_ref(identity))
    with outbox(tmp_path / "view.sqlite", role="account", account_identity=identity, max_records=200) as queue:
        relay = Relay()
        delivered = 0
        for index in range(64):
            observed = str(time.time_ns() + index)
            frame = dict(
                snapshot, received_ns=observed, observed_utc_ns=observed, balance=str(1000 + index),
            )
            assert queue.publish(frame)
            count = asyncio.run(queue.deliver_batch(relay, allow, limit=32, timeout=30))
            assert count == 1
            delivered += count
        assert delivered == 64
        assert queue.pending() == 0


def test_receipt_failure_replays_exact_wire_on_a_new_connection(tmp_path):
    with outbox(tmp_path / "view.sqlite") as queue:
        queue.publish(quote())
        relay = Relay(change_ack=lambda receipt: dict(receipt, binding_id="foreign"))
        with pytest.raises(ValueError, match="receipt"):
            asyncio.run(queue.deliver_batch(relay, allow))
        assert queue.pending() == 1
        with pytest.raises(ConnectionError, match="new transport"):
            asyncio.run(queue.deliver_batch(relay, allow))
        retry = Relay()
        assert asyncio.run(queue.deliver_batch(retry, allow)) == 1
        assert relay.sent == retry.sent


def test_two_windows_each_open_and_close_with_full_recheck(tmp_path):
    async def exercise(queue):
        for _ in range(5):
            queue.publish(quote())
        checks = []

        class CheckedRelay(Relay):
            async def send(self, wire):
                checks.append(("send", len(self.sent), self.read))
                await super().send(wire)

        relay = CheckedRelay()

        class Authority:
            async def __call__(self):
                checks.append(("check", len(relay.sent), relay.read))

            async def refresh(self):
                pass

        assert await queue.deliver_batch(relay, Authority(), limit=2) == 2
        assert (len(relay.sent), relay.read, queue.pending()) == (4, 2, 3)
        assert await queue.deliver_batch(relay, Authority(), limit=2) == 2
        assert await queue.deliver_batch(relay, Authority(), limit=2) == 1
        assert [(sent, received) for op, sent, received in checks if op == "check"] == [
            (0, 0), (2, 0), (4, 2), (4, 2), (5, 4), (5, 5),
        ]

    with outbox(tmp_path / "view.sqlite") as queue:
        asyncio.run(exercise(queue))


def test_closing_authorization_failure_keeps_acked_record(tmp_path):
    async def exercise(queue):
        checks = 0

        class Authority:
            async def __call__(self):
                nonlocal checks
                checks += 1
                if checks == 2:
                    raise PermissionError("lease revoked")

            async def refresh(self):
                pass

        queue.publish(quote())
        relay = Relay()
        with pytest.raises(PermissionError, match="revoked"):
            await queue.deliver_batch(relay, Authority())
        assert queue.pending() == relay.read == 1
        retry = Relay()
        assert await queue.deliver_batch(retry, allow) == 1
        assert relay.sent == retry.sent

    with outbox(tmp_path / "view.sqlite") as queue:
        asyncio.run(exercise(queue))


def test_history_and_unscoped_frames_never_enter_live_delivery(tmp_path):
    with outbox(tmp_path / "view.sqlite") as queue:
        with pytest.raises(ValueError, match="[Hh]istory"):
            queue.publish(view_v2.template("history_end", "market", "binding-1", 11,
                request_id="test", status="ok", complete=True, next_before_utc_ns=None))
        with pytest.raises(ValueError, match="scope"):
            queue.publish(dict(quote(), binding_id="another-binding"))
        with pytest.raises(ValueError, match="symbol"):
            queue.publish(quote(), symbol="XYZ")
        assert queue.pending() == 0


def test_explicit_shared_stream_can_carry_multiple_symbols(tmp_path):
    with outbox(tmp_path / "view.sqlite") as queue:
        queue.publish(dict(quote("ABC"), stream="shared"), source_session="native", source_sequence=1)
        queue.publish(dict(quote("XYZ"), stream="shared"), source_session="native", source_sequence=3)
        relay = Relay()
        assert asyncio.run(queue.deliver_batch(relay, allow)) == 3
        first, gap, last = map(json.loads, relay.sent)
        assert first["symbol"] == "ABC" and last["symbol"] == "XYZ"
        assert gap["kind"] == "gap" and "symbol" not in gap
        assert gap["missing_from"] == gap["missing_to"] == "2"


def test_account_role_requires_registered_account_reference(tmp_path):
    fixture = Path(__file__).resolve().parents[1] / "schema/fixtures/valid/account-snapshot.json"
    snapshot = dict(json.loads(fixture.read_text()), binding_id="binding-1")
    with outbox(tmp_path / "view.sqlite", role="account") as queue:
        with pytest.raises(ValueError, match="account"):
            queue.publish(snapshot)
        assert queue.publish(dict(snapshot, account_ref=view_v2.account_ref("source:demo:account")))
        assert json.loads(queue.head().body)["delivery"]["symbol"] == "ACCOUNT"


def test_hard_wire_and_batch_byte_bounds(tmp_path, monkeypatch):
    from bridge.generic_collector import durable_view

    monkeypatch.setattr(durable_view, "MAX_FRAME_BYTES", {"market": 600})
    monkeypatch.setattr(durable_view, "MAX_BATCH_BYTES", 650)
    with outbox(tmp_path / "view.sqlite") as queue:
        oversized = view_v2.template(
            "capabilities", "market", "binding-1", 10, volume_unit="units",
            symbols=[f"{index:02}" + "A" * 30 for index in range(16)],
            capabilities=dict.fromkeys(
                ("quotes","depth","account","history","orders","deals","bars_native","sessions"), False
            ),
        )
        with pytest.raises(ValueError, match="wire size"):
            queue.publish(oversized)
        for _ in range(3):
            assert queue.publish(quote())
        relay = Relay()
        assert asyncio.run(queue.deliver_batch(relay, allow)) == 1
        assert len(relay.sent) == queue.pending() == 2


def test_depth_status_has_independent_sequence(tmp_path):
    with outbox(tmp_path / "view.sqlite") as queue:
        depth = view_v2.template("depth", "market", "binding-1", 11,
                                 symbol="ABC", status="ok",
                                 bids=[{"price": "1", "volume": "1"}],
                                 asks=[{"price": "2", "volume": "1"}])
        status = dict(depth, status="stale", reason="waiting for fresh depth", bids=[], asks=[])
        queue.publish(depth, source_session="depth-source", source_sequence=6)
        queue.publish(status)
        queue.publish(depth, source_session="depth-source", source_sequence=7)
        relay = Relay()
        assert asyncio.run(queue.deliver_batch(relay, allow)) == 3
        assert [(f["stream"], f["sequence"]) for f in map(json.loads, relay.sent)] == [
            ("depth:ABC", "6"), ("depth-status:ABC", "1"), ("depth:ABC", "7"),
        ]


def test_foreign_sqlite_version_cannot_be_adopted(tmp_path):
    path = tmp_path / "foreign.sqlite"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE foreign_state(data BLOB)")
        db.execute("PRAGMA user_version=1")
    with pytest.raises(ValueError, match="another schema"):
        outbox(path)


def test_encode_escapes_non_ascii_metadata_like_production_missing(tmp_path):
    """Regression for 2026-12-13 UpCloud: broker supplemental text must not break ASCII wire bytes."""
    from bridge.generic_collector.durable_view import _encode

    fixture = Path(__file__).resolve().parents[1] / "schema/fixtures/valid/account-snapshot.json"
    frame = json.loads(fixture.read_text())
    frame["positions"][0]["missing"]["note"] = "комментарий брокера"
    wire = _encode(frame)
    assert wire.isascii()
    assert b"\\u043" in wire
    identity = "MT5:demo:ExampleBroker-Demo:10000001"
    with outbox(
        tmp_path / "view.sqlite",
        role="account",
        account_identity=identity,
    ) as queue:
        frame["binding_id"] = "binding-1"
        frame["account_ref"] = view_v2.account_ref(identity)
        assert queue.publish(frame)


def test_full_512_frame_send_windows(tmp_path):
    async def exercise(queue):
        frame = quote()
        for _ in range(1025):
            queue.publish(frame)
        relay = Relay()
        assert await queue.deliver_batch(relay, allow) == 512
        assert (len(relay.sent), relay.read, queue.pending()) == (1024, 512, 513)
        assert await queue.deliver_batch(relay, allow) == 512
        assert await queue.deliver_batch(relay, allow) == 1
        assert len(relay.sent) == relay.read == 1025
        assert queue.pending() == 0

    with outbox(tmp_path / "view.sqlite") as queue:
        asyncio.run(exercise(queue))


def test_coalesce_account_pending_keeps_capabilities_sequence_contiguous(tmp_path):
    import time
    fixture = Path(__file__).resolve().parents[1] / "schema/fixtures/valid/account-snapshot.json"
    snapshot = dict(json.loads(fixture.read_text()), binding_id="binding-1",
                    account_ref=view_v2.account_ref("source:demo:account"),
                    observed_utc_ns=str(time.time_ns()))
    cap = view_v2.template(
        "capabilities", "account", "binding-1", 10, volume_unit="units",
        symbols=["ABC"],
        capabilities=dict.fromkeys(("quotes", "depth", "account", "history", "orders", "deals", "bars_native", "sessions"), False),
    )
    with outbox(tmp_path / "view.sqlite", role="account") as queue:
        assert queue.publish(cap)
        assert queue.publish(snapshot)
        assert queue.publish(cap)
        assert queue.publish(snapshot)
        assert queue.publish(cap)
        assert queue.publish(snapshot)
        relay = Relay()
        delivered = asyncio.run(queue.deliver_batch(relay, allow))
        assert delivered == 4
        pairs = [(json.loads(raw)["stream"], int(json.loads(raw)["sequence"])) for raw in relay.sent]
        assert pairs == [("meta", 1), ("meta", 2), ("meta", 3), ("live", 1)]
        assert queue.pending() == 0
        assert queue.publish(cap)
        assert asyncio.run(queue.deliver_batch(relay, allow)) == 1
        last = json.loads(relay.sent[-1])
        assert (last["stream"], int(last["sequence"])) == ("meta", 4)
