"""prepare_generic_configuration.py finds schema/ by searching upward, so it works at any staged depth."""
import shutil
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
SCRIPT = REPO / "deploy" / "prepare_generic_configuration.py"


def _import_probe(script):
    code = "import runpy,sys; runpy.run_path(sys.argv[1], run_name='probe'); print('ok')"
    return subprocess.run([sys.executable, "-c", code, str(script)], capture_output=True, text=True)


def test_works_in_repo_checkout():
    assert _import_probe(SCRIPT).stdout.strip() == "ok"


def test_works_when_staged_at_other_depth(tmp_path):
    shutil.copytree(REPO / "schema", tmp_path / "schema", ignore=shutil.ignore_patterns("fixtures"))
    staged = tmp_path / "deploy" / "ctrader" / SCRIPT.name
    staged.parent.mkdir(parents=True)
    shutil.copy(SCRIPT, staged)
    assert _import_probe(staged).stdout.strip() == "ok"


def test_missing_schema_fails_clearly(tmp_path):
    lone = tmp_path / "a" / "b" / SCRIPT.name
    lone.parent.mkdir(parents=True)
    shutil.copy(SCRIPT, lone)
    result = _import_probe(lone)
    assert result.returncode != 0 and "schema/validate.py not found" in result.stderr
