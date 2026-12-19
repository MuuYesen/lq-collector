import asyncio
import hashlib
from types import SimpleNamespace

from generic_collector.nautilus_application import Authority


def test_gate_uses_registration_key_and_fails_closed_when_it_revokes(tmp_path, monkeypatch):
    manifest = tmp_path / "manifest.json"
    manifest.write_text("{}")
    manifest.chmod(0o600)
    reference = {"path": str(manifest), "sha256": hashlib.sha256(manifest.read_bytes()).hexdigest()}
    source = SimpleNamespace(state=tmp_path, authority_id="account-registry-key", identity="exchange:demo:1",
                             connection=reference, roles={"account": {"authorization": "authorize_collection", "iam": reference}})
    allowed = {"account-registry-key"}
    operations = {"authorize_collection": set(allowed)}

    def gate(path, *, expected_uid, registered_ids, timeout, schema, operation, running_only):
        assert path == "test-socket"
        assert expected_uid == 42 and registered_ids == {"account-registry-key"}
        assert timeout == 5 and running_only is True
        return set(allowed)

    monkeypatch.setattr("generic_collector.nautilus_application._read_accounts", gate)

    async def verify():
        authority = Authority(source, operations, "test-socket", 42, reference)
        assert await authority.authorize(max_age=0) == "authorized"
        allowed.clear()
        assert await authority.authorize(max_age=0) == "revoked"

    asyncio.run(verify())


def test_factory_requires_the_same_account_and_symbols_as_the_registration(tmp_path):
    from generic_collector.nautilus_application import _adapter
    import json
    import pytest

    token = tmp_path / "test-secret"
    token.write_text("fixture-bearer-token-value")
    token.chmod(0o600)
    config = tmp_path / "adapter.json"
    config.write_text(json.dumps({
        "options": dict(endpoint="ws://127.0.0.1:8000", login=1234, server="example",
                        demo=True, currency="USD", symbols=["BTCUSD"]),
        "secrets": {"token": str(token)},
    }))
    config.chmod(0o600)
    ref = {"path": str(config), "sha256": hashlib.sha256(config.read_bytes()).hexdigest()}
    source = SimpleNamespace(connection=ref, adapter="mt5", identity="MT5:demo:example:1234",
                             symbols={"BTCUSD.MT5": "BTCUSD"})
    assert _adapter(source).account_identity == source.identity
    source.symbols = {"XAUUSD.MT5": "XAUUSD"}
    with pytest.raises(PermissionError):
        _adapter(source)
    inline = json.loads(config.read_text())
    inline["options"]["token"] = inline["secrets"].pop("token")
    config.write_text(json.dumps(inline))
    source.connection["sha256"] = hashlib.sha256(config.read_bytes()).hexdigest()
    with pytest.raises(ValueError, match="protected file references"):
        _adapter(source)


def test_uncertain_marker_clears_on_definitive_gate_reply_and_never_passes_freely(tmp_path, monkeypatch):
    from generic_collector.health import mark_uncertain

    manifest = tmp_path / "manifest.json"
    manifest.write_text("{}")
    manifest.chmod(0o600)
    reference = {"path": str(manifest), "sha256": hashlib.sha256(manifest.read_bytes()).hexdigest()}
    source = SimpleNamespace(
        state=tmp_path, authority_id="account-registry-key", identity="exchange:demo:1",
        connection=reference, roles={"account": {"authorization": "authorize_collection", "iam": reference}},
    )
    operations = {"authorize_collection": {"account-registry-key"}}
    marker = tmp_path / "generic-source-uncertain.json"
    reply = [None]

    def gate(path, *, expected_uid, registered_ids, timeout, schema, operation, running_only):
        return reply[0]

    monkeypatch.setattr("generic_collector.nautilus_application._read_accounts", gate)

    async def verify():
        # 1) Indeterminate gate reply (None) keeps uncertain marker and returns "unknown".
        mark_uncertain(tmp_path, source.identity)
        authority = Authority(source, operations, "test-socket", 42, reference)
        assert await authority.authorize(max_age=10) == "unknown"
        assert marker.exists()

        # 2) Definitive authorized reply clears the marker and authorizes.
        reply[0] = {"account-registry-key"}
        assert await authority.authorize(max_age=10) == "authorized"
        assert not marker.exists()

        # 3) Counter-example: definitive revoked reply with marker present never grants access.
        mark_uncertain(tmp_path, source.identity)
        reply[0] = set()
        assert await authority.authorize(max_age=10) == "revoked"
        assert not marker.exists()

        # 4) Counter-example: gate-less mode (socket=None) with marker present stays "unknown".
        mark_uncertain(tmp_path, source.identity)
        gateless = Authority(source, operations, None, 42, reference)
        assert await gateless.authorize(max_age=10) == "unknown"
        assert marker.exists()

    asyncio.run(verify())


def test_uncertain_source_exits_the_process_after_a_bounded_wait_but_stops_cleanly_on_shutdown():
    import pytest

    from account_worker_gate import SourceOwnershipUncertain
    from generic_collector.nautilus_application import hold_uncertain

    async def scenario():
        stop = asyncio.Event()
        with pytest.raises(SourceOwnershipUncertain):
            await hold_uncertain(stop, 0.05)
        stop.set()
        await hold_uncertain(stop, 5)

    asyncio.run(scenario())
