#!/usr/bin/env python3
"""Stage the pinned lq-trading runtime files into deploy/pinned/ (gitignored) so tests can import them.

    python3 deploy/stage_pinned_inputs.py --lq-trading <lq-trading checkout at the SOURCE-PINS.json commit>
    python3 deploy/stage_pinned_inputs.py            # find lq-trading through LQ_WORKSPACE/repos.json and use a detached worktree of the pin

The files are single-source in lq-trading and never committed here; the bytes must equal generic-source-lock.json.
"""
import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from generic_build import ROOT, checked_sources

DEST = ROOT / "deploy" / "pinned"


def stage(checkout):
    sources = checked_sources(checkout)
    shutil.rmtree(DEST, ignore_errors=True)
    for target, source in sources.items():
        if target.startswith("leafquant_runtime/"):
            path = DEST / target
            path.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, path)
            print("staged", path)


def workspace():
    env = os.environ.get("LQ_WORKSPACE")
    if env:
        return Path(env)
    for p in ROOT.parents:
        if (p / "repos.json").is_file():
            return p
    sys.exit("workspace not found: pass --lq-trading or set LQ_WORKSPACE to the directory holding repos.json")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--lq-trading", type=Path)
    args = parser.parse_args()
    if args.lq_trading:
        stage(args.lq_trading)
        return
    ws = workspace()
    repo = next(ws / r["path"] for r in json.loads((ws / "repos.json").read_text())["repos"] if r["repo"] == "lq-trading")
    commit = json.loads((ROOT / "SOURCE-PINS.json").read_text())["lq-trading"]["commit"]
    with tempfile.TemporaryDirectory(prefix="collector-pinned-") as td:
        checkout = Path(td) / "lq-trading"
        subprocess.run(["git", "-C", str(repo), "worktree", "add", "--detach", str(checkout), commit], check=True, capture_output=True)
        try:
            stage(checkout)
        finally:
            subprocess.run(["git", "-C", str(repo), "worktree", "remove", "--force", str(checkout)], capture_output=True)
            subprocess.run(["git", "-C", str(repo), "worktree", "prune"], capture_output=True)


if __name__ == "__main__":
    main()
