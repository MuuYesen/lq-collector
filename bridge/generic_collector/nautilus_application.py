"""Serve trusted source bindings through the common Nautilus and Vantage runtimes."""

import argparse
import asyncio
from dataclasses import dataclass
from functools import partial
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import stat
import sys
import time

from account_host_ipc import COLLECTION_SCHEMA, _read_accounts
from account_worker_gate import SourceOwnershipUncertain
from leafquant_runtime.iam_ingress import CollectorIngress, WireProtocolUnsupportedError
from tl_store.observation_adapters import build_observation_adapter, observation_secret_fields

from .health import Health, clear_uncertain, mark_uncertain
from .view_v2 import validate_manifest
from .nautilus_capture import NautilusCapture, ViewChannel
from .nautilus_session import ObservationSession
from .nautilus_view import NautilusView
from .runtime import run_source, safe_exception


_HASH = re.compile(r"[a-f0-9]{64}")


def _unique(pairs):
    body = {}
    for key, value in pairs:
        if key in body:
            raise ValueError("Duplicate source configuration field")
        body[key] = value
    return body


def _private_file(path, *, limit, digest=None, secret=False):
    path = Path(path)
    if not path.is_absolute() or path.parent.resolve() != path.parent or ".." in path.parts:
        raise ValueError("Canonical configuration file required")
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        status = os.fstat(stream.fileno())
        if (not stat.S_ISREG(status.st_mode) or status.st_nlink != 1 or status.st_size > limit
                or status.st_mode & (0o077 if secret else 0o022)):
            raise ValueError("Private bounded configuration file required")
        body = stream.read(limit + 1)
    if len(body) > limit:
        raise ValueError("Configuration file exceeds its bound")
    if digest is not None and (not isinstance(digest, str) or not _HASH.fullmatch(digest)
                               or hashlib.sha256(body).hexdigest() != digest):
        raise ValueError("Pinned configuration digest differs")
    return body


def _document(reference):
    if not isinstance(reference, dict) or set(reference) != {"path", "sha256"}:
        raise ValueError("A pinned configuration reference is required")
    if not isinstance(reference["sha256"], str):
        raise ValueError("An exact configuration digest is required")
    return json.loads(_private_file(reference["path"], limit=65536, digest=reference["sha256"]), object_pairs_hook=_unique)


@dataclass(frozen=True)
class Descriptor:
    identity: str
    authority_id: str
    state: Path
    adapter: str
    connection: dict
    symbols: dict
    binding: str
    archive_binding: str
    currency: str
    environment: str
    roles: dict
    volume_divisors: dict


def _sources(document):
    result = []
    for source in validate_manifest(document)["sources"]:
        state = Path(source["state"])
        if not state.is_absolute() or state.resolve() != state or not state.is_dir() or state.stat().st_mode & 0o077:
            raise ValueError("Private source state directory required")
        result.append(Descriptor(**dict(source, state=state)))
    return result


def _adapter(source):
    connection = _document(source.connection)
    if set(connection) != {"options", "secrets"} or not isinstance(connection["options"], dict) or not isinstance(connection["secrets"], dict):
        raise ValueError("Exact normalized connection and credential references required")
    options = dict(connection["options"])
    required_secrets = observation_secret_fields(source.adapter)
    if set(connection["secrets"]) != required_secrets or required_secrets.intersection(options):
        raise ValueError("Adapter credentials require the exact protected file references")
    for key, path in connection["secrets"].items():
        options[key] = _private_file(path, limit=16384, secret=True).decode("ascii").removesuffix("\n")
    adapter = build_observation_adapter(source.adapter, options)
    if (adapter.account_identity != source.identity
            or set(adapter.instruments) != set(source.symbols)):
        raise PermissionError("The installed adapter configuration differs from the registered source")
    return adapter


class Authority:
    def __init__(self, source, operation_ids, role_socket, uid, manifest):
        self.source = source
        self.operation_ids = operation_ids
        self.socket = role_socket
        self.uid = uid
        self.manifest = manifest
        self.lock = asyncio.Lock()
        self.observed = float("-inf")
        self.status = "unknown"

    async def authorize(self, max_age=1):
        async with self.lock:
            uncertain = (self.source.state / "generic-source-uncertain.json").exists()
            if not uncertain and time.monotonic() - self.observed < min(max_age, 1):
                return self.status
            _document(self.manifest)
            _document(self.source.connection)
            for role in self.source.roles.values():
                _document(role["iam"])
            if self.socket is None:
                if uncertain:
                    self.status, self.observed = "unknown", time.monotonic()
                    return self.status
                self.status, self.observed = "authorized", time.monotonic()
                return self.status
            for operation in sorted({item["authorization"] for item in self.source.roles.values()}):
                result = await asyncio.to_thread(
                    _read_accounts, self.socket, expected_uid=self.uid, registered_ids=self.operation_ids[operation],
                    timeout=5, schema=COLLECTION_SCHEMA, operation=operation, running_only=True,
                )
                if result is None or self.source.authority_id not in result:
                    if result is not None and uncertain:
                        clear_uncertain(self.source.state)
                    self.status = "unknown" if result is None else "revoked"
                    self.observed = time.monotonic()
                    return self.status
            if uncertain:
                clear_uncertain(self.source.state)
            self.status, self.observed = "authorized", time.monotonic()
            return self.status

    async def check(self, max_age=1):
        if await self.authorize(max_age) != "authorized":
            raise PermissionError("Current collection authorization required")


async def _run_source(source, operation_ids, host, reference, stop):
    from decimal import Decimal

    authority = Authority(source, operation_ids, host.host_account_socket, host.host_account_peer_uid, reference)
    health = Health(source.state, source.identity)

    def factory():
        adapter = _adapter(source)
        divisions = {name: Decimal(value) for name, value in source.volume_divisors.items()}
        if any(not value.is_finite() or value <= 0 for value in divisions.values()):
            raise ValueError("Exact positive instrument volume divisor required")
        view = NautilusView(source.binding, source.symbols, volume_divisors=divisions)
        channels = []
        for role, role_config in source.roles.items():
            program = _document(role_config["iam"])
            if (role_config["authorization"].endswith(("_account", "_market"))
                    and program["collector_configuration"]["roles"] != [role]):
                raise PermissionError("A dedicated role authorization requires a dedicated IAM document")
            ingress = CollectorIngress.from_configuration(program, binding_id=source.binding, role=role)
            channels.append(ViewChannel(
                source.binding, source.archive_binding, source.identity, source.environment,
                source.currency, adapter.volume_unit, role, tuple(source.symbols.values()),
                ingress, role_config["snapshot_history"],
            ))
        market = "market" in source.roles
        account = "account" in source.roles

        market_delivery = asyncio.Event()
        account_delivery = asyncio.Event()

        def session(*, publish, cursor):
            return ObservationSession(
                adapter.venue, view=view, market_factory=adapter.data_factory if market or account else None,
                market_config=adapter.market_config(), execution_factory=adapter.execution_factory if account else None,
                execution_config=adapter.account_config(), publish=publish, depth=market, expected_account_id=adapter.success_account_id,
                history_types=adapter.history_types(source.symbols),
                bar_types=adapter.history_types(source.symbols).values() if market else (),
                cursor=cursor,
            )

        async def check():
            await authority.check()

        check.refresh = partial(authority.check, max_age=.4)

        return NautilusCapture(
            state=source.state, channels=channels, create_session=session,
            authorization=check, diagnostics=diagnose_transport, applied=health.update,
            market_delivery_ready=market_delivery, account_delivery_ready=account_delivery,
        )

    async def report(status):
        health.update(collection_authorization=status)

    async def diagnose(diagnostic):
        health.record_diagnostic(diagnostic)

    async def diagnose_transport(error):
        await diagnose(safe_exception(error, "data_output"))

    async def unused_publish(event):
        raise ValueError("Collector output must go through the registered Vantage view channel")

    try:
        await run_source(factory, authority.authorize, unused_publish, stop, report=report, on_error=diagnose)
    except SourceOwnershipUncertain:
        mark_uncertain(source.state, source.identity)
        await hold_uncertain(stop)


UNCERTAIN_RESTART_SECONDS = 60


async def hold_uncertain(stop, seconds=UNCERTAIN_RESTART_SECONDS):
    """Release of the source could not be proven inside this process, so it never collects again here.

    Only a new process proves release. After a bounded wait the process exits and the container runtime restarts it;
    the start-up path keeps the marker (and refuses collection) until the host gate gives a definitive reply, then
    clears it. Authorization is not relaxed and the marker stays visible meanwhile.
    """
    try:
        await asyncio.wait_for(stop.wait(), seconds)
    except TimeoutError:
        raise SourceOwnershipUncertain("Source ownership uncertain; restarting the process") from None


async def _run(args):
    reference = {"path": args.configuration, "sha256": args.configuration_sha256}
    sources = _sources(_document(reference))
    ids_by_operation = {}
    for source in sources:
        for role in source.roles.values():
            ids_by_operation.setdefault(role["authorization"], set()).add(source.authority_id)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for signum in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(signum, stop.set)
    async with asyncio.TaskGroup() as group:
        for source in sources:
            group.create_task(_run_source(source, ids_by_operation, args, reference, stop))
        await stop.wait()


def preflight(args):
    """Release preflight: build every registered source's adapter from the real pinned configuration exactly as start-up does
    (``_sources`` + ``_adapter``: manifest digest, private files, adapter options and credentials, the identity/instrument check),
    start nothing and open no connection. A construction error (an option the installed adapter does not accept, a digest or
    credential mismatch) therefore fails the deployment check instead of the running container."""
    reference = {"path": args.configuration, "sha256": args.configuration_sha256}
    for source in _sources(_document(reference)):
        _adapter(source)
        print(json.dumps({"preflight": "ok", "source": source.identity, "adapter": source.adapter}), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--configuration", required=True)
    parser.add_argument("--configuration-sha256", required=True)
    parser.add_argument("--preflight", action="store_true",
                        help="construct every source's adapter from the real configuration, then exit (no connection, nothing started)")
    parser.add_argument("--host-account-socket", default=None)
    parser.add_argument("--host-account-peer-uid", default=None, type=int)
    args = parser.parse_args()
    if args.host_account_socket is not None and (args.host_account_peer_uid is None or args.host_account_peer_uid < 0):
        parser.error("The expected gate peer UID must be non-negative when --host-account-socket is set")
    if args.preflight:
        preflight(args)
        return
    asyncio.run(_run(args))


if __name__ == "__main__":
    try:
        main()
    except WireProtocolUnsupportedError as error:
        print(json.dumps({"stage": "wire_protocol", "required": error.required, "actual": error.actual, "message": str(error)}), file=sys.stderr, flush=True)
        raise SystemExit(2) from None
    except Exception as error:
        print(json.dumps({"stage": "collector_startup", "error_class": type(error).__name__}), flush=True)
        raise SystemExit(2) from None
