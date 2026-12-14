"""Verify the exact deployable Collector source closure."""

import hashlib
import json
from pathlib import Path


REPO = Path(__file__).resolve().parents[1]


def test_locked_collector_is_a_single_vantage_only_closure():
    deploy = REPO / "deploy/ctrader"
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
        source = REPO / item["path"]
        assert source.is_file() and not source.is_symlink(), target
        assert hashlib.sha256(source.read_bytes()).hexdigest() == item["sha256"], target

    dockerfile = (deploy / "Dockerfile.generic").read_text()
    compose = (deploy / "compose.yaml").read_text()
    assert '"generic_collector.nautilus_application"' in dockerfile
    assert "entrypoint:" not in compose
    assert "archive-receipts" not in compose and ":/evidence" not in compose
