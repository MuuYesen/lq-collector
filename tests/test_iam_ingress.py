"""Host-side consumers (the account gate) pin the authority and inject the challenge connection."""
import pytest

from leafquant_runtime.iam_ingress import DEFAULT_STREAM_PATH, CollectorIngress, collector_connection, connection_header

CREDS = {"access_key_id": "AKIA" + "A" * 16, "secret_access_key": "synthetic-secret-only"}
CFG = {"sender_configuration": {"credentials": CREDS},
       "collector_configuration": {"available": True, "protocol": "leafquant.sts.v1",
                                   "credential_source": "sender_configuration.credentials",
                                   "challenge_url": "https://sentinel.example.test/api/collector/challenge",
                                   "vantage_origin": "https://sentinel.example.test",
                                   "bindings": [{"binding_id": "b", "generation": "2"}],
                                   "roles": ["account", "market"]}}


def test_configured_hosts_accepted_and_fixed_authority_must_match():
    ingress = CollectorIngress.from_configuration(CFG, binding_id="b", role="account")
    assert (ingress.challenge_host, ingress.vantage_host) == ("sentinel.example.test", "sentinel.example.test")
    fixed = ("sentinel.example.test", "sentinel.example.test")
    assert CollectorIngress.from_configuration(CFG, binding_id="b", role="account", fixed_authority=fixed).generation == "2"
    for other in (("sentinel.example.test", "other.test"), ("other.test", "sentinel.example.test")):
        with pytest.raises(ValueError):
            CollectorIngress.from_configuration(CFG, binding_id="b", role="account", fixed_authority=other)


def test_connection_header_uses_injected_connection():
    seen = []

    class Conn:
        def __init__(self, host, timeout):
            seen.append(host)

        def request(self, *a, **k):
            raise OSError("stop")

        def close(self):
            pass

    with pytest.raises(ValueError):
        connection_header(CREDS, binding_id="b", generation="2", role="account",
                          challenge_host="sentinel.example.test", connection_for=Conn)
    assert seen == ["sentinel.example.test"]


def test_stream_path_defaults_to_vantage_base_path_and_is_configurable():
    assert DEFAULT_STREAM_PATH == "/vantage/api/cfd/stream"
    assert CollectorIngress.from_configuration(CFG, binding_id="b", role="account").stream_path == DEFAULT_STREAM_PATH
    custom = {**CFG, "collector_configuration": {**CFG["collector_configuration"], "stream_path": "/api/cfd/stream"}}
    assert CollectorIngress.from_configuration(custom, binding_id="b", role="account").stream_path == "/api/cfd/stream"
    for bad in ("api/cfd/stream", "/vantage/api/cfd/stream?x=1", "/vantage/../api/cfd/stream", "/other", 5):
        broken = {**CFG, "collector_configuration": {**CFG["collector_configuration"], "stream_path": bad}}
        with pytest.raises(ValueError):
            CollectorIngress.from_configuration(broken, binding_id="b", role="account")


def test_connection_target_uses_configured_origin_and_stream_path(monkeypatch):
    import asyncio
    import leafquant_runtime.iam_ingress as ii
    monkeypatch.setattr(ii, "connection_header", lambda *a, **k: "LeafQuant-IAM test")
    seen = []

    class Ctx:
        async def __aenter__(self):
            return object()

        async def __aexit__(self, *a):
            return False

    def connect(target, **kw):
        seen.append(target)
        return Ctx()

    async def run():
        async with collector_connection(CREDS, binding_id="b", generation="2", role="market", challenge_host="c.test",
                                        vantage_host="sentinel.example.test", connect_for=connect):
            pass

    asyncio.run(run())
    assert seen == ["wss://sentinel.example.test/vantage/api/cfd/stream?binding_id=b&role=market"]
