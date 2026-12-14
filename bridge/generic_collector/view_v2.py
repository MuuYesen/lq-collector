"""Validation, serialization and receipts for leafquant.market-view.v2."""

import hashlib
import importlib.util
import json
from decimal import Decimal
from pathlib import Path

SCHEMA = "leafquant.market-view.v2"
DEPTH_LEVELS = 10
ACK_SCHEMA = "leafquant.market-view-ack.v2"
CONTROL_PROTOCOL = "leafquant.market-view-control.v2"
HISTORY_SESSION = "h-"


def _validator():
    here = Path(__file__).resolve()
    for root in (here.parents[2], here.parents[1]):  # repo checkout, then flat image layout
        path = root / "schema" / "validate.py"
        if path.is_file():
            spec = importlib.util.spec_from_file_location("market_view_v2_validate", path)
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            return module
    raise ImportError("market-view.v2 validator is missing from the Collector closure")


_loaded = _validator()
validate_frame = _loaded.validate_frame
FrameError = _loaded.FrameError
validate_request = _loaded.validate_request
validate_manifest = _loaded.validate_manifest


def number(value):
    """Plain decimal text without exponent or trailing zeros."""
    return format(Decimal(value).normalize(), "f")


def _frame(kind, role, binding_id, session, sequence, received_ns, delivery=None, *, stream, **body):
    frame = dict(schema=SCHEMA, binding_id=binding_id, role=role, kind=kind, stream=stream, source_session=session,
                 sequence=str(sequence), received_ns=str(received_ns), **body)
    if delivery is not None:
        frame["delivery"] = dict(delivery)
    return frame


def account_ref(identity):
    """Opaque account reference from registered identity string."""
    return "acct-" + hashlib.sha256(identity.encode()).hexdigest()[:32]


def capabilities(binding_id, role, session, received_ns, symbols, volume_unit, *, depth, account, history,
                 stream=None, orders=False, deals=False, bars_native=False, sessions=False, unavailable=None):
    caps = dict(quotes=True, depth=depth, account=account, history=history, orders=orders, deals=deals,
                bars_native=bars_native, sessions=sessions)
    body = dict(capabilities=caps, symbols=list(symbols), volume_unit=volume_unit)
    if unavailable:
        body["unavailable"] = dict(unavailable)
    return _frame("capabilities", role, binding_id, session, 1, received_ns,
                  stream=stream or ("meta" if role == "market" else "live"), **body)


def encode(frame):
    return json.dumps(frame, sort_keys=True, separators=(",", ":"), allow_nan=False, ensure_ascii=True).encode("ascii")


async def receive_receipt(transport):
    """Next receipt; skip market-view control interleaves."""
    while True:
        raw = await transport.recv()
        try:
            value = json.loads(raw)
        except (TypeError, ValueError):
            return raw
        if not (isinstance(value, dict) and value.get("view_protocol") == CONTROL_PROTOCOL):
            return raw


def wire_sha256(wire):
    return hashlib.sha256(wire).hexdigest()


def expected_ack(frame, wire):
    delivery = frame.get("delivery")
    return dict(schema=ACK_SCHEMA, binding_id=frame["binding_id"], role=frame["role"],
                source_session=frame["source_session"], sequence=frame["sequence"],
                delivery_id=None if delivery is None else delivery["id"], wire_sha256=wire_sha256(wire),
                status="applied")


def template(kind, role, binding_id, received_ns, **body):
    return _frame(kind, role, binding_id, "pending", 0, received_ns, stream="pending", **body)