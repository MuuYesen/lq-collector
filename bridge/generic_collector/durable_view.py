"""Durable live market-view.v2 delivery for one registered Collector role."""

import asyncio
from dataclasses import dataclass
import fcntl
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import time
from time import monotonic
from uuid import uuid4

from . import view_v2


MAX_BATCH_RECORDS = 512
MAX_BATCH_BYTES = 512 * 1024
MAX_FRAME_BYTES = {"market": 64 * 1024, "account": 256 * 1024}
MAX_ORDINAL = 2**53 - 1
MAX_SOURCE_SEQUENCE = 2**64 - 1
MAX_STREAMS = 1024
MAX_RETIRED_SESSIONS = 4096
_APPLICATION_ID = 0x4C515632
_ID = re.compile(r"[A-Za-z0-9_.:#-]{1,128}", re.ASCII)
_SYMBOL = re.compile(r"[A-Za-z0-9_.-]{1,32}", re.ASCII)
_STREAM = re.compile(r"[a-z][A-Za-z0-9:._-]{0,63}", re.ASCII)
_COALESCE_STREAM_PREFIXES = ("quote:", "depth:", "depth-status:")
# Same wall-clock window as lib/trade-hud/account-view.mjs ACCOUNT_FRESHNESS_MS.
_ACCOUNT_OBSERVATION_FRESHNESS_NS = 30_000_000_000
_ACCOUNT_FUTURE_SLACK_NS = 1_000_000_000


def _matches(pattern, value):
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def _encode(value):
    # The peer's canonical JSON uses literal ASCII strings and compact, sorted keys.
    return json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":"),
                      allow_nan=False).encode("ascii")


def _unique(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("Duplicate live view receipt field")
    return result


def _private_file(path):
    fd = os.open(path, os.O_NOFOLLOW | os.O_CREAT | os.O_RDWR | os.O_NONBLOCK, 0o600)
    try:
        details = os.fstat(fd)
        if not stat.S_ISREG(details.st_mode) or details.st_nlink != 1 or details.st_uid != os.geteuid():
            raise ValueError("A private, regular outbox file is required")
        os.fchmod(fd, 0o600)
    except BaseException:
        os.close(fd)
        raise
    return fd


@dataclass(frozen=True)
class Pending:
    ordinal: int
    delivery_id: str
    digest: str
    body: bytes

    def expected_receipt(self):
        frame = json.loads(self.body)
        if self.digest != view_v2.wire_sha256(self.body) or frame["delivery"]["id"] != self.delivery_id:
            raise ValueError("Durable view outbox bytes changed")
        return view_v2.expected_ack(frame, self.body)


class DurableViewOutbox:
    def __init__(self, path, *, binding_id, archive_binding_id, account_identity, role,
                 max_records=4096, max_bytes=32 * 1024 * 1024):
        if (role not in ("market", "account")
                or not all(_matches(_ID, value) for value in (binding_id, archive_binding_id, account_identity))
                or type(max_records) is not int or not 1 <= max_records <= 100_000
                or type(max_bytes) is not int or not 1 <= max_bytes <= 1024**3):
            raise ValueError("Bounded view delivery and an exact registration are required")
        path = Path(path)
        if not path.is_absolute():
            raise ValueError("An absolute outbox path is required")
        self.binding_id = binding_id
        self.archive_binding_id = archive_binding_id
        self.account_identity = account_identity
        self.role = role
        self.max_records = max_records
        self.max_bytes = max_bytes
        self._sending = asyncio.Lock()
        self._staged = None
        self._failed_transport = None
        self._owner = _private_file(path.with_suffix(path.suffix + ".owner"))
        self._db = None
        self.last_batch = None
        registration = _encode([binding_id, archive_binding_id, account_identity, role])
        try:
            fcntl.flock(self._owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
            os.close(_private_file(path))
            self._db = sqlite3.connect(path, timeout=1)
            self._initialize(registration)
            directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        except BaseException:
            self.close()
            raise

    def _initialize(self, registration):
        db = self._db
        version, = db.execute("PRAGMA user_version").fetchone()
        application_id, = db.execute("PRAGMA application_id").fetchone()
        fresh = version == application_id == 0 and not db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' LIMIT 1").fetchone()
        if not fresh and (version, application_id) != (1, _APPLICATION_ID):
            raise ValueError("Outbox file belongs to another schema")
        if db.execute("PRAGMA journal_mode=WAL").fetchone() != ("wal",):
            raise ValueError("Durable view outbox requires local WAL")
        db.execute("PRAGMA synchronous=NORMAL")
        db.executescript(f"""
            BEGIN;
            CREATE TABLE IF NOT EXISTS scope(
                id INTEGER PRIMARY KEY CHECK(id=1), registration BLOB NOT NULL,
                delivery_stream TEXT NOT NULL, ordinal INTEGER NOT NULL,
                pending_count INTEGER NOT NULL, pending_bytes INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS pending(
                ordinal INTEGER PRIMARY KEY, delivery_id TEXT NOT NULL, digest TEXT NOT NULL, body BLOB NOT NULL
            );
            CREATE TABLE IF NOT EXISTS streams(
                name TEXT PRIMARY KEY, session TEXT NOT NULL, sequence TEXT NOT NULL,
                source_sequence TEXT, source_digest TEXT
            );
            CREATE TABLE IF NOT EXISTS retired(
                stream TEXT NOT NULL, session TEXT NOT NULL, PRIMARY KEY(stream, session)
            );
            PRAGMA application_id={_APPLICATION_ID};
            PRAGMA user_version=1;
            COMMIT;
        """)
        with db:
            db.execute("INSERT OR IGNORE INTO scope VALUES(1,?,?,0,0,0)", (registration, uuid4().hex))
            if db.execute("SELECT registration FROM scope WHERE id=1").fetchone() != (registration,):
                raise ValueError("Durable view outbox registration changed")

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def close(self):
        self._staged = None
        self._failed_transport = None
        try:
            if self._db is not None:
                self._db.close()
        finally:
            self._db = None
            if self._owner is not None:
                os.close(self._owner)
                self._owner = None

    def pending(self):
        return self._db.execute("SELECT pending_count FROM scope WHERE id=1").fetchone()[0]

    def head(self):
        batch = self._select(1)
        if not batch:
            return None
        record = batch[0]
        record.expected_receipt()
        return record

    def cursor(self, stream):
        row = self._db.execute(
            "SELECT session,source_sequence FROM streams WHERE name=? AND source_sequence IS NOT NULL",
            (stream,),
        ).fetchone()
        return (row[0], int(row[1])) if row is not None else None

    def cursors(self):
        return {name: (session, int(sequence)) for name, session, sequence in self._db.execute(
            "SELECT name,session,source_sequence FROM streams WHERE source_sequence IS NOT NULL")}

    def _refresh_pending_totals(self, db):
        row = db.execute(
            "SELECT count(*), coalesce(sum(length(body)),0) FROM pending",
        ).fetchone()
        db.execute("UPDATE scope SET pending_count=?, pending_bytes=? WHERE id=1", row)

    @staticmethod
    def _account_snapshot_stale(frame, now_ns):
        if frame.get("kind") != "account_snapshot":
            return False
        observed = frame.get("observed_utc_ns")
        if not isinstance(observed, str) or not observed.isdigit():
            return True
        at = int(observed)
        return at > now_ns + _ACCOUNT_FUTURE_SLACK_NS or now_ns - at > _ACCOUNT_OBSERVATION_FRESHNESS_NS

    def _resequence_live_stream(self, db, stream, *, min_seq=None):
        """Keep remaining pending frames on a live stream contiguous without sequence gaps."""
        rows = db.execute("SELECT ordinal, body FROM pending ORDER BY ordinal").fetchall()
        stream_rows = []
        for ordinal, body in rows:
            frame = json.loads(body)
            if frame.get("stream") == stream and frame.get("kind") != "gap":
                stream_rows.append((ordinal, frame))
        previous = db.execute(
            "SELECT session,sequence,source_sequence,source_digest FROM streams WHERE name=?",
            (stream,),
        ).fetchone()
        if not stream_rows:
            if min_seq is not None and previous is not None:
                db.execute(
                    "INSERT OR REPLACE INTO streams VALUES(?,?,?,?,?)",
                    (stream, previous[0], str(max(0, min_seq - 1)), previous[2], previous[3]),
                )
            return
        next_seq = min_seq if min_seq is not None else int(stream_rows[0][1]["sequence"])
        for ordinal, frame in stream_rows:
            if int(frame["sequence"]) != next_seq:
                updated = _encode(view_v2.validate_frame(dict(frame, sequence=str(next_seq))))
                db.execute(
                    "UPDATE pending SET digest=?, body=? WHERE ordinal=?",
                    (view_v2.wire_sha256(updated), updated, ordinal),
                )
            next_seq += 1
        if previous is not None:
            session = stream_rows[-1][1].get("source_session") or previous[0]
            db.execute(
                "INSERT OR REPLACE INTO streams VALUES(?,?,?,?,?)",
                (stream, session, str(next_seq - 1), previous[2], previous[3]),
            )

    def _drop_pending_account_snapshots(self, db, stream):
        """Remove every queued account_snapshot on one live stream."""
        if self.role != "account":
            return 0
        removed = 0
        min_seq = None
        for ordinal, body in db.execute("SELECT ordinal, body FROM pending ORDER BY ordinal").fetchall():
            frame = json.loads(body)
            if frame.get("stream") == stream and frame.get("kind") != "gap":
                seq = int(frame["sequence"])
                min_seq = seq if min_seq is None else min(min_seq, seq)
            if frame.get("kind") == "account_snapshot" and frame.get("stream") == stream:
                db.execute("DELETE FROM pending WHERE ordinal=?", (ordinal,))
                removed += 1
        if removed:
            self._resequence_live_stream(db, stream, min_seq=min_seq)
            self._refresh_pending_totals(db)
        return removed

    def _coalesce_account_pending(self, db, *, prefer_stream=None):
        """Keep only the newest pending account_snapshot per stream."""
        if self.role != "account":
            return 0
        rows = db.execute("SELECT ordinal, body FROM pending ORDER BY ordinal").fetchall()
        grouped = {}
        stream_min_seq = {}
        for ordinal, body in rows:
            frame = json.loads(body)
            stream = frame.get("stream")
            if stream is not None and frame.get("kind") != "gap":
                seq = int(frame["sequence"])
                prev = stream_min_seq.get(stream)
                stream_min_seq[stream] = seq if prev is None else min(prev, seq)
            if frame.get("kind") != "account_snapshot":
                continue
            if stream is None:
                continue
            grouped.setdefault(stream, []).append((ordinal, frame))
        removed = 0
        for stream, items in grouped.items():
            if prefer_stream is not None and stream != prefer_stream:
                continue
            if len(items) <= 1:
                continue
            items.sort(key=lambda pair: int(pair[1]["sequence"]))
            *dropped, _kept = items
            for ordinal, _frame in dropped:
                db.execute("DELETE FROM pending WHERE ordinal=?", (ordinal,))
                removed += 1
            self._resequence_live_stream(db, stream, min_seq=stream_min_seq.get(stream))
        if removed:
            self._refresh_pending_totals(db)
        return removed

    def _retire_stale_account_pending(self, db, now_ns):
        """Drop account snapshots that Vantage would reject as source_not_fresh."""
        if self.role != "account":
            return 0
        removed = 0
        touched = {}
        while True:
            row = db.execute("SELECT ordinal, body FROM pending ORDER BY ordinal LIMIT 1").fetchone()
            if row is None:
                break
            frame = json.loads(row[1])
            if not self._account_snapshot_stale(frame, now_ns):
                break
            stream = frame.get("stream")
            if stream is not None and frame.get("kind") != "gap":
                seq = int(frame["sequence"])
                prev = touched.get(stream)
                touched[stream] = seq if prev is None else min(prev, seq)
            db.execute("DELETE FROM pending WHERE ordinal=?", (row[0],))
            removed += 1
        if removed:
            for stream, min_seq in touched.items():
                self._resequence_live_stream(db, stream, min_seq=min_seq)
            self._refresh_pending_totals(db)
        return removed

    def _coalesce_market_pending(self, db, *, prefer_stream=None):
        """Drop older coalesceable market frames and keep only the newest pending row per stream."""
        if self.role != "market":
            return 0
        rows = db.execute("SELECT ordinal, body FROM pending ORDER BY ordinal").fetchall()
        grouped = {}
        for ordinal, body in rows:
            frame = json.loads(body)
            stream = frame.get("stream")
            if stream is None or not stream.startswith(_COALESCE_STREAM_PREFIXES):
                continue
            grouped.setdefault(stream, []).append((ordinal, frame))
        removed = 0
        for stream, items in grouped.items():
            if prefer_stream is not None and stream != prefer_stream:
                continue
            if len(items) <= 1:
                continue
            *dropped, kept = items
            for ordinal, _frame in dropped:
                db.execute("DELETE FROM pending WHERE ordinal=?", (ordinal,))
                removed += 1
            kept_frame = kept[1]
            previous = db.execute(
                "SELECT session,sequence,source_sequence,source_digest FROM streams WHERE name=?",
                (stream,),
            ).fetchone()
            wire_before = str(int(kept_frame["sequence"]) - 1)
            if previous is not None and previous[2] is not None:
                source_before = str(max(0, int(previous[2]) - len(dropped)))
                session = kept_frame.get("source_session") or previous[0]
                db.execute(
                    "INSERT OR REPLACE INTO streams VALUES(?,?,?,?,?)",
                    (stream, session, wire_before, source_before, previous[3]),
                )
        if removed:
            self._refresh_pending_totals(db)
        return removed

    def _drop_oldest_market_pending(self, db):
        row = db.execute("SELECT ordinal, body FROM pending ORDER BY ordinal LIMIT 1").fetchone()
        if row is None:
            return 0
        ordinal, body = row
        frame = json.loads(body)
        stream = frame.get("stream")
        db.execute("DELETE FROM pending WHERE ordinal=?", (ordinal,))
        if stream is not None and frame.get("source_session") is not None:
            previous = db.execute(
                "SELECT session,sequence,source_sequence,source_digest FROM streams WHERE name=?",
                (stream,),
            ).fetchone()
            wire_before = str(max(0, int(frame["sequence"]) - 1))
            if previous is not None and previous[0] == frame["source_session"] and previous[2] is not None:
                source_before = str(max(0, int(frame.get("sequence", 0)) - 1))
                db.execute(
                    "INSERT OR REPLACE INTO streams VALUES(?,?,?,?,?)",
                    (stream, frame["source_session"], wire_before, source_before, previous[3]),
                )
        self._refresh_pending_totals(db)
        return 1

    def _relieve_capacity(self, db, *, needed, stream=None):
        freed = 0
        while freed < needed:
            removed = (self._coalesce_market_pending(db, prefer_stream=stream)
                       + self._coalesce_account_pending(db, prefer_stream=stream)
                       + self._retire_stale_account_pending(db, time.time_ns()))
            if removed:
                freed += removed
                count = db.execute("SELECT pending_count FROM scope WHERE id=1").fetchone()[0]
                if count + needed <= self.max_records:
                    return True
                continue
            if self.role == "market" and self._drop_oldest_market_pending(db):
                freed += 1
                count = db.execute("SELECT pending_count FROM scope WHERE id=1").fetchone()[0]
                if count + needed <= self.max_records:
                    return True
                continue
            return False
        return False

    def publish(self, frame, *, symbol=None, source_session=None, source_sequence=None):
        """Persist a live frame and advance its cursor together. Return false on an exact source replay.

        Pass both source cursor fields for a genuinely numbered stream. Otherwise the outbox
        assigns its own sequence. An explicit frame stream overrides the per-kind defaults.
        """
        if (not isinstance(frame, dict) or frame.get("binding_id") != self.binding_id
                or frame.get("role") != self.role or "delivery" in frame):
            raise ValueError("Frame differs from the registered delivery scope")
        if "request_id" in frame or frame.get("kind") in ("account_history_page", "history_end"):
            raise ValueError("History responses use the request channel")
        if frame.get("kind") == "gap":
            raise ValueError("Gap frames are derived from cursor continuity")
        view_v2.validate_frame(frame)
        if ("account_ref" in frame
                and frame["account_ref"] != view_v2.account_ref(self.account_identity)):
            raise ValueError("Live view account differs from the registered account")
        frame_symbol = frame.get("symbol")
        if frame_symbol is not None and symbol not in (None, frame_symbol):
            raise ValueError("Delivery symbol differs from the frame")
        symbol = frame_symbol or symbol or ("ACCOUNT" if self.role == "account" else "ALL")
        if not _matches(_SYMBOL, symbol):
            raise ValueError("Invalid delivery symbol")
        frame_kind = frame["kind"]
        if (frame_kind == "depth" and source_sequence is None
                and frame["status"] in ("stale", "unavailable")):
            frame_kind = "depth-status"
        symbol_stream = f"{frame_kind}:{frame_symbol}" if frame_symbol is not None else None
        stream = frame["stream"]
        if stream == "pending":
            stream = symbol_stream or ("live" if self.role == "account" and frame_kind != "capabilities" else "meta")
        if not _matches(_STREAM, stream):
            raise ValueError("Invalid delivery stream")
        has_source = source_sequence is not None
        if (has_source != (source_session is not None)
                or has_source and (not _matches(_ID, source_session)
                                   or source_session.startswith(view_v2.HISTORY_SESSION)
                                   or type(source_sequence) is not int
                                   or not 0 <= source_sequence <= MAX_SOURCE_SEQUENCE)):
            raise ValueError("Invalid live source session or sequence")

        db = self._db
        with db:
            if self.role == "account" and frame_kind == "account_snapshot":
                self._drop_pending_account_snapshots(db, stream)
            delivery_stream, ordinal, count, pending_bytes = db.execute(
                "SELECT delivery_stream,ordinal,pending_count,pending_bytes FROM scope WHERE id=1"
            ).fetchone()
            previous = db.execute(
                "SELECT session,sequence,source_sequence,source_digest FROM streams WHERE name=?",
                (stream,),
            ).fetchone()
            if previous is None and db.execute("SELECT count(*) FROM streams").fetchone()[0] >= MAX_STREAMS:
                raise OSError("Durable view stream capacity exhausted")
            if previous is not None and (previous[2] is not None) != has_source:
                raise ValueError("Delivery stream changed cursor mode")

            records = []
            if has_source:
                source_digest = view_v2.wire_sha256(_encode({
                    key: value for key, value in frame.items()
                    if key not in ("stream", "source_session", "sequence", "received_ns")
                }))
                gap_symbol = frame_symbol if stream == symbol_stream else None
                result = self._source_position(frame["received_ns"], stream, gap_symbol, source_session,
                                               source_sequence, source_digest, previous)
                if result is None:
                    return False
                wire_sequence, gap = result
                if gap is not None:
                    records.append(gap)
            else:
                source_session = f"v-{delivery_stream}"
                wire_sequence = int(previous[1]) + 1 if previous is not None else 1
                source_digest = None
            frame = dict(frame, stream=stream, source_session=source_session, sequence=str(wire_sequence))
            records.append(frame)

            if count + len(records) > self.max_records or ordinal + len(records) > MAX_ORDINAL:
                if self._relieve_capacity(db, needed=len(records), stream=stream):
                    delivery_stream, ordinal, count, pending_bytes = db.execute(
                        "SELECT delivery_stream,ordinal,pending_count,pending_bytes FROM scope WHERE id=1"
                    ).fetchone()
                if count + len(records) > self.max_records or ordinal + len(records) > MAX_ORDINAL:
                    if self.role == "market":
                        return False
                    if self.role == "account" and self._relieve_capacity(db, needed=len(records), stream=stream):
                        delivery_stream, ordinal, count, pending_bytes = db.execute(
                            "SELECT delivery_stream,ordinal,pending_count,pending_bytes FROM scope WHERE id=1"
                        ).fetchone()
                    if count + len(records) > self.max_records or ordinal + len(records) > MAX_ORDINAL:
                        if self.role == "market":
                            return False
                        raise OSError("Durable view outbox record capacity exhausted")
            pending = [self._record(delivery_stream, ordinal + offset, symbol, value)
                       for offset, value in enumerate(records, 1)]
            added_bytes = sum(len(record.body) for record in pending)
            if pending_bytes + added_bytes > self.max_bytes:
                if self._relieve_capacity(db, needed=len(records), stream=stream):
                    delivery_stream, ordinal, count, pending_bytes = db.execute(
                        "SELECT delivery_stream,ordinal,pending_count,pending_bytes FROM scope WHERE id=1"
                    ).fetchone()
                    pending = [self._record(delivery_stream, ordinal + offset, symbol, value)
                               for offset, value in enumerate(records, 1)]
                    added_bytes = sum(len(record.body) for record in pending)
                if pending_bytes + added_bytes > self.max_bytes:
                    if self.role == "market":
                        return False
                    if self._relieve_capacity(db, needed=len(records), stream=stream):
                        delivery_stream, ordinal, count, pending_bytes = db.execute(
                            "SELECT delivery_stream,ordinal,pending_count,pending_bytes FROM scope WHERE id=1"
                        ).fetchone()
                        pending = [self._record(delivery_stream, ordinal + offset, symbol, value)
                                   for offset, value in enumerate(records, 1)]
                        added_bytes = sum(len(record.body) for record in pending)
                    if pending_bytes + added_bytes > self.max_bytes:
                        if self.role == "market":
                            return False
                        raise OSError("Durable view outbox byte capacity exhausted")
            db.executemany("INSERT INTO pending VALUES(?,?,?,?)",
                           [(r.ordinal, r.delivery_id, r.digest, r.body) for r in pending])
            db.execute("INSERT OR REPLACE INTO streams VALUES(?,?,?,?,?)",
                       (stream, source_session, str(wire_sequence),
                        str(source_sequence) if has_source else None, source_digest))
            db.execute(
                "UPDATE scope SET ordinal=?,pending_count=pending_count+?,pending_bytes=pending_bytes+? WHERE id=1",
                (ordinal + len(pending), len(pending), added_bytes),
            )
        return True

    def _source_position(self, received_ns, stream, gap_symbol, session, sequence, digest, previous):
        """Translate a zero-based source epoch by one to make room for its opening gap."""
        wire_sequence = max(1, sequence)
        if previous is None:
            return wire_sequence, None
        old_session, old_wire, old_source, old_digest = previous
        if old_session == session:
            old_wire, old_source = int(old_wire), int(old_source)
            if sequence == old_source and digest == old_digest:
                return None
            if sequence <= old_source:
                raise ValueError("Live view source sequence regressed or conflicted")
            wire_sequence = old_wire + sequence - old_source
            if wire_sequence == old_wire + 1:
                return wire_sequence, None
            missing_from, missing_to = str(old_wire + 1), str(wire_sequence - 1)
        else:
            if self._db.execute("SELECT 1 FROM retired WHERE stream=? AND session=?",
                                (stream, session)).fetchone():
                raise ValueError("A retired live view source session returned")
            if self._db.execute("SELECT count(*) FROM retired").fetchone()[0] >= MAX_RETIRED_SESSIONS:
                raise OSError("Durable view retired session capacity exhausted")
            self._db.execute("INSERT INTO retired VALUES(?,?)", (stream, old_session))
            missing_from = missing_to = None
        gap = dict(view_v2.template("gap", self.role, self.binding_id, received_ns,
                                    previous_session=old_session, missing_from=missing_from,
                                    missing_to=missing_to),
                   stream=stream, source_session=session, sequence=str(wire_sequence - 1))
        if gap_symbol is not None:
            gap["symbol"] = gap_symbol
        return wire_sequence, gap

    def _record(self, delivery_stream, ordinal, symbol, frame):
        identity = view_v2.wire_sha256(_encode(
            [self.archive_binding_id, self.account_identity, self.role, symbol, delivery_stream, ordinal]))
        delivery = dict(archive_binding_id=self.archive_binding_id, account_identity=self.account_identity,
                        symbol=symbol, stream=delivery_stream, ordinal=ordinal, id=identity)
        body = _encode(view_v2.validate_frame(dict(frame, delivery=delivery)))
        if len(body) > MAX_FRAME_BYTES[self.role]:
            raise ValueError("Live view frame exceeds its wire size limit")
        return Pending(ordinal, identity, view_v2.wire_sha256(body), body)

    def _select(self, limit, after=0):
        rows = self._db.execute(
            "SELECT ordinal,delivery_id,digest,body FROM pending WHERE ordinal>? ORDER BY ordinal LIMIT ?",
            (after, limit),
        )
        batch, size = [], 0
        try:
            for row in rows:
                record = Pending(*row)
                length = len(record.body)
                if length > MAX_FRAME_BYTES[self.role]:
                    raise ValueError("Stored live view frame exceeds its wire size limit")
                size += length
                if size > MAX_BATCH_BYTES:
                    break
                batch.append(record)
        finally:
            rows.close()
        return batch

    @staticmethod
    async def _send(transport, batch):
        for record in batch:
            record.expected_receipt()
            await transport.send(record.body.decode("ascii"))

    @staticmethod
    async def _receipt(transport):
        while True:
            raw = await transport.recv()
            if not isinstance(raw, (str, bytes)) or len(raw) > 4096:
                raise ValueError("Invalid live view receipt size")
            value = json.loads(raw, object_pairs_hook=_unique)
            if not (isinstance(value, dict) and value.get("view_protocol") == view_v2.CONTROL_PROTOCOL):
                return value

    @staticmethod
    async def _keep_fresh(refresh, ended):
        while not ended.is_set():
            await refresh()
            try:
                await asyncio.wait_for(ended.wait(), 0.2)
            except TimeoutError:
                continue

    async def deliver_batch(self, transport, recheck, *, limit=MAX_BATCH_RECORDS, timeout=15):
        """Retire the first window after its exact ACKs and preflight the next window."""
        if (not callable(recheck) or type(limit) is not int or not 1 <= limit <= MAX_BATCH_RECORDS
                or type(timeout) not in (int, float) or not 0 < timeout <= 30):
            raise ValueError("A bounded live view batch and current authorization are required")
        async with self._sending:
            if transport is self._failed_transport:
                raise ConnectionError("Retry live view delivery using a new transport")
            if self.role == "account":
                with self._db:
                    self._retire_stale_account_pending(self._db, time.time_ns())
            staged, self._staged = self._staged, None
            preopened = staged is not None and staged[0] is transport
            batch = staged[1] if preopened else self._select(limit)
            if not batch:
                return 0
            started = monotonic()
            closing, ended = None, asyncio.Event()
            try:
                async with asyncio.timeout(timeout):
                    if not preopened:
                        await recheck()
                    checked = monotonic()
                    closing = asyncio.create_task(self._keep_fresh(getattr(recheck, "refresh", recheck), ended))
                    if not preopened:
                        await self._send(transport, batch)
                    following = self._select(limit, batch[-1].ordinal)
                    if following:
                        await recheck()
                        await self._send(transport, following)
                        self._staged = (transport, following)
                    for record in batch:
                        receipt = await self._receipt(transport)
                        if receipt != record.expected_receipt():
                            raise ValueError("Live view receipt differs from the persisted wire")
                    acked = monotonic()
                    ended.set()
                    # Refresh is an optimization. A full closing recheck is the proof.
                    await asyncio.gather(closing, return_exceptions=True)
                    await recheck()
                    self._retire(batch)
            except BaseException:
                self._staged = None
                self._failed_transport = transport
                raise
            finally:
                if closing is not None:
                    if not closing.done():
                        closing.cancel()
                    await asyncio.gather(closing, return_exceptions=True)
            done = monotonic()
            self.last_batch = dict(frames=len(batch), pending=self.pending(),
                                   check_ms=int((checked - started) * 1000),
                                   wire_ms=int((acked - checked) * 1000),
                                   retire_ms=int((done - acked) * 1000))
            return len(batch)

    def _retire(self, batch):
        with self._db:
            retired = 0
            bytes_removed = 0
            for record in batch:
                cursor = self._db.execute(
                    "DELETE FROM pending WHERE ordinal=? AND delivery_id=? AND digest=? AND body=?",
                    (record.ordinal, record.delivery_id, record.digest, record.body),
                )
                if cursor.rowcount:
                    retired += 1
                    bytes_removed += len(record.body)
            if retired == len(batch):
                self._db.execute(
                    "UPDATE scope SET pending_count=pending_count-?,pending_bytes=pending_bytes-? WHERE id=1",
                    (retired, bytes_removed),
                )
            else:
                self._refresh_pending_totals(self._db)
