"""Verify the exact deployable Collector source closure."""

import hashlib
import json
from pathlib import Path
import subprocess


REPO = Path(__file__).resolve().parents[1]


def test_locked_collector_is_a_single_vantage_only_closure():
    deploy = REPO / "deploy"
    lock = json.loads((deploy / "generic-source-lock.json").read_text())
    assert lock["version"] == 2
    sources = lock["sources"]
    assert set(sources) >= {
        "generic_collector/nautilus_application.py",
        "generic_collector/nautilus_session.py",
        "generic_collector/nautilus_view.py",
        "generic_collector/view_v2.py",
        "leafquant_runtime/iam_ingress.py",
    }
    assert not any(name.startswith("generic_collector/mt5_") for name in sources)
    assert all("monitor" not in path and "sender" not in path for path in sources)
    for target, item in sources.items():
        if item.get("repo"):
            continue  # single-source in lq-trading; bytes checked below against the staged pin
        source = REPO / item["path"]
        assert source.is_file() and not source.is_symlink(), target
        assert hashlib.sha256(source.read_bytes()).hexdigest() == item["sha256"], target

    dockerfile = (deploy / "Dockerfile.generic").read_text()
    compose = (deploy / "compose.yaml").read_text()
    assert '"generic_collector.nautilus_application"' in dockerfile
    assert "entrypoint:" not in compose
    assert "archive-receipts" not in compose and ":/evidence" not in compose


def test_runtime_files_are_single_source_in_lq_trading_not_copied_here():
    lock = json.loads((REPO / "deploy/generic-source-lock.json").read_text())["sources"]
    external = {t for t, i in lock.items() if i.get("repo")}
    assert external == {"leafquant_runtime/iam_ingress.py", "leafquant_runtime/host_collector_authorization.py"}
    assert all(lock[t]["repo"] == "lq-trading" for t in external)
    pins = json.loads((REPO / "SOURCE-PINS.json").read_text())
    assert len(pins["lq-trading"]["commit"]) == 40
    tracked = subprocess.run(["git", "-C", str(REPO), "ls-files", "deploy/pinned"], capture_output=True, text=True).stdout
    assert tracked.strip() == "", "pinned runtime files must not be committed here"
    # the staged files (deploy/stage_pinned_inputs.py) must match the lock byte for byte
    for target in external:
        staged = REPO / "deploy/pinned" / target
        assert staged.is_file(), "run deploy/stage_pinned_inputs.py first"
        assert hashlib.sha256(staged.read_bytes()).hexdigest() == lock[target]["sha256"], target


def test_build_requires_pinned_lq_trading_checkout(tmp_path):
    import sys
    sys.path.insert(0, str(REPO / "deploy"))
    import generic_build
    import pytest

    with pytest.raises(ValueError, match="checkout"):
        generic_build.checked_sources(None)
    other = tmp_path / "lq-trading"
    subprocess.run(["git", "init", "-q", str(other)], check=True)
    subprocess.run(["git", "-C", str(other), "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "--allow-empty", "-m", "x"], check=True)
    with pytest.raises(ValueError, match="pinned commit"):
        generic_build.checked_sources(other)
