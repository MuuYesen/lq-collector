import json
from types import SimpleNamespace

import pytest

from generic_collector import nautilus_application as app


def args(tmp_path):
    return SimpleNamespace(configuration=str(tmp_path / "c.json"), configuration_sha256="a" * 64)


def test_preflight_constructs_every_sources_adapter_from_the_pinned_configuration_and_starts_nothing(tmp_path, monkeypatch, capsys):
    sources = [SimpleNamespace(identity="mt5:demo:1", adapter="mt5"), SimpleNamespace(identity="mt5:demo:2", adapter="mt5")]
    seen = []
    monkeypatch.setattr(app, "_document", lambda reference: seen.append(reference) or {"sources": []})
    monkeypatch.setattr(app, "_sources", lambda document: sources)
    built = []
    monkeypatch.setattr(app, "_adapter", lambda source: built.append(source.identity))
    monkeypatch.setattr(app, "_run", lambda *a, **k: pytest.fail("preflight must not run the collector"))
    app.preflight(args(tmp_path))
    assert seen == [{"path": str(tmp_path / "c.json"), "sha256": "a" * 64}]               # the same pinned reference start-up uses
    assert built == ["mt5:demo:1", "mt5:demo:2"]
    out = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [row["source"] for row in out] == built and all(row["preflight"] == "ok" for row in out)


def test_a_construction_error_fails_the_preflight_not_the_running_container(tmp_path, monkeypatch):
    monkeypatch.setattr(app, "_document", lambda reference: {})
    monkeypatch.setattr(app, "_sources", lambda document: [SimpleNamespace(identity="x", adapter="mt5")])

    def reject(source):
        raise TypeError("__init__() got an unexpected keyword argument 'history_mode'")
    monkeypatch.setattr(app, "_adapter", reject)
    with pytest.raises(TypeError, match="history_mode"):
        app.preflight(args(tmp_path))


def test_main_preflight_flag_exits_without_starting(tmp_path, monkeypatch):
    monkeypatch.setattr("sys.argv", ["x", "--configuration", "c", "--configuration-sha256", "a" * 64, "--preflight"])
    called = []
    monkeypatch.setattr(app, "preflight", lambda a: called.append(a.preflight))
    monkeypatch.setattr(app, "_run", lambda *a, **k: pytest.fail("must not start"))
    app.main()
    assert called == [True]
