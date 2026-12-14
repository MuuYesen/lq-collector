"""Shared validator for leafquant.market-view.v2 frames (Collector side).

Structure comes from market-view.v2.schema.json; the extra rules below are the
cross-field checks a JSON Schema cannot express. validate.mjs enforces the same set.
"""
import json
from decimal import Decimal
from pathlib import Path

import importlib.util

_spec = importlib.util.spec_from_file_location("lq_minischema", Path(__file__).with_name("minischema.py"))
_mini = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mini)
SchemaError, Validator = _mini.SchemaError, _mini.Validator

SCHEMA_PATH = Path(__file__).with_name("market-view.v2.schema.json")
_VALIDATOR = Validator(json.loads(SCHEMA_PATH.read_text("utf-8")))
REQUEST_PATH = Path(__file__).with_name("history-request.v2.schema.json")
_REQUEST = Validator(json.loads(REQUEST_PATH.read_text("utf-8")))
_MANIFEST = Validator(json.loads(Path(__file__).with_name("collector-manifest.v3.schema.json").read_text("utf-8")))
MAX_SOURCE_AHEAD_NS = 30_000_000_000


class FrameError(ValueError):
    pass


def _semantic(f):
    kind = f["kind"]
    if kind == "quote":
        if Decimal(f["bid"]) > Decimal(f["ask"]):
            raise FrameError("bid exceeds ask")
        if f["source_utc_ns"] is not None and int(f["source_utc_ns"]) > int(f["received_ns"]) + MAX_SOURCE_AHEAD_NS:
            raise FrameError("source time is ahead of receipt")
    elif kind == "session_calendar":
        if int(f["daily_open_utc_ns"]) >= int(f["daily_close_utc_ns"]):
            raise FrameError("session open must precede close")
    elif kind == "gap":
        a, b = f["missing_from"], f["missing_to"]
        if (a is None) != (b is None) or (a is not None and int(a) > int(b)):
            raise FrameError("invalid gap range")
    elif kind == "bar":
        o, h, l, c = (Decimal(f[k]) for k in "ohlc")
        if not l <= min(o, c) or not max(o, c) <= h:
            raise FrameError("bar OHLC is inconsistent")
    elif kind == "depth":
        for side, key in (("bids", True), ("asks", False)):
            prices = [Decimal(x["price"]) for x in f[side]]
            if prices != sorted(prices, reverse=key) or len(set(prices)) != len(prices):
                raise FrameError(f"{side} must be strictly best-first")
        if f["bids"] and f["asks"] and Decimal(f["bids"][0]["price"]) >= Decimal(f["asks"][0]["price"]):
            raise FrameError("depth is crossed")
    elif kind == "account_snapshot":
        ids = [p["position_id"] for p in f["positions"]]
        if len(ids) != len(set(ids)):
            raise FrameError("duplicate position id")


def validate_frame(frame):
    """Return the frame if valid; raise FrameError otherwise."""
    try:
        _VALIDATOR.validate(frame)
    except SchemaError as error:
        raise FrameError(str(error)[:200]) from None
    _semantic(frame)
    return frame


def validate_request(request):
    """Validate a Vantage -> Collector history request (bars or account_history)."""
    if not _REQUEST.is_valid(request):
        raise FrameError("request does not match the history-request schema")
    if request["kind"] == "account_history" and int(request["from_utc_ns"]) > int(request["to_utc_ns"]):
        raise FrameError("history range is inverted")
    return request


def validate_manifest(manifest):
    """Validate the single registration-bound, credential-free Collector manifest."""
    try:
        _MANIFEST.validate(manifest)
    except SchemaError as error:
        raise FrameError("manifest/" + str(error)[:160]) from None
    rows = manifest["sources"]
    for field in ("identity", "authority_id", "state", "binding"):
        if len({row[field] for row in rows}) != len(rows):
            raise FrameError("Sources require independent bindings, ownership and state")
    for row in rows:
        symbols, roles, divisors = row["symbols"], row["roles"], row["volume_divisors"]
        if not symbols or len(set(symbols.values())) != len(symbols) or not roles or not divisors.keys() <= symbols.keys():
            raise FrameError("Sources require explicit independent symbols and roles")
        for role, definition in roles.items():
            operation = definition["authorization"]
            if operation.endswith(("_account", "_market")) and not operation.endswith(role):
                raise FrameError("Gate authorization must match collection role")
            if role == "market" and definition["snapshot_history"]:
                raise FrameError("Snapshot history belongs to the account role")
    return manifest
