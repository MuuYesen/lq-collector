"""Collector wheelhouse fetch obeys locks and official-source policy."""

import importlib.util
import json
import subprocess
from pathlib import Path
from unittest import mock

REPO = Path(__file__).resolve().parents[1]
DEPLOY = REPO / "deploy/ctrader"


def _module():
    spec = importlib.util.spec_from_file_location(
        "ensure_collector_wheelhouse", DEPLOY / "ensure_collector_wheelhouse.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_adapter_lock_describes_linux_cp313_tl_store():
    lock = json.loads((DEPLOY / "collector-adapter-lock.json").read_text())
    assert lock["release"] == "0.2.1a15"
    name = lock["wheel"]["filename"]
    assert name == "tl_store-0.2.1a15-cp313-cp313-manylinux_2_34_x86_64.whl"
    assert len(lock["wheel"]["sha256"]) == 64
    assert "qualified_ci" not in lock


def test_ensure_public_reuses_matching_cached_wheel(tmp_path):
    module = _module()
    wheelhouse = tmp_path / "cache"
    wheelhouse.mkdir()
    path = wheelhouse / "websockets-15.0.1-cp313-cp313-manylinux_2_34_x86_64.whl"
    path.write_bytes(b"ws-wheel")
    sha = module.digest(path)
    with mock.patch.object(module, "fetch_pypi", side_effect=AssertionError("must not fetch")):
        resolved = module.ensure_public("websockets", "15.0.1", sha, wheelhouse, refresh=False)
    assert resolved == path


def test_pip_download_targets_cp313_manylinux_x86_64(tmp_path):
    module = _module()
    destination = tmp_path / "download"
    destination.mkdir()
    wheel = destination / "websockets-15.0.1-cp313-cp313-manylinux_2_34_x86_64.whl"
    wheel.write_bytes(b"x")
    with mock.patch.object(subprocess, "run") as run:
        run.return_value = mock.Mock(returncode=0)
        module.pip_download("websockets", "15.0.1", destination)
    command = run.call_args.args[0]
    assert "--platform=manylinux_2_34_x86_64" in command
    assert "--python-version=3.13" in command
    assert "--abi=cp313" in command