"""Host-side consumers (the account gate) pin the authority and inject the challenge connection."""
import pytest

from leafquant_runtime.iam_ingress import CollectorIngress, connection_header

CREDS = {"access_key_id": "AKIA" + "A" * 16, "secret_access_key": "synthetic-secret-only"}
CFG = {"sender_configuration": {"credentials": CREDS},
       "collector_configuration": {"available": True, "protocol": "leafquant.sts.v1",
                                   "credential_source": "sender_configuration.credentials",
                                   "challenge_url": "https://sentinel.example.test/api/collector/challenge",
                                   "vantage_origin": "https://vantage.example.test",
                                   "bindings": [{"binding_id": "b", "generation": "2"}],
                                   "roles": ["account", "market"]}}


def test_configured_hosts_accepted_and_fixed_authority_must_match():
    ingress = CollectorIngress.from_configuration(CFG, binding_id="b", role="account")
    assert (ingress.challenge_host, ingress.vantage_host) == ("sentinel.example.test", "vantage.example.test")
    fixed = ("sentinel.example.test", "vantage.example.test")
    assert CollectorIngress.from_configuration(CFG, binding_id="b", role="account", fixed_authority=fixed).generation == "2"
    for other in (("sentinel.example.test", "other.test"), ("other.test", "vantage.example.test")):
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
