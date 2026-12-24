"""Build the single Nautilus Collector image from a clean main checkout."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile

from ensure_collector_wheelhouse import load_adapter_lock, prepare
from generic_build import BASE, ROOT, stage


def resolved_adapter(wheelhouse: Path) -> tuple[Path, str]:
    lock = load_adapter_lock()
    wheel = lock["wheel"]
    path = wheelhouse / wheel["filename"]
    return path, wheel["sha256"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--wheelhouse",
        type=Path,
        help="Persistent wheel cache; locked wheels are fetched when missing",
    )
    parser.add_argument("--refresh-wheels", action="store_true", help="Re-fetch wheels before build")
    parser.add_argument("--runtime-wheels", type=Path)
    parser.add_argument("--adapter-wheel", type=Path)
    parser.add_argument("--adapter-sha256")
    parser.add_argument("--lq-trading", type=Path,
                        help="lq-trading checkout at the commit pinned in SOURCE-PINS.json (iam_ingress / host_collector_authorization source)")
    parser.add_argument("--docker-context", default=os.environ.get("DOCKER_CONTEXT"))
    output = parser.add_mutually_exclusive_group(required=True)
    output.add_argument("--context", type=Path)
    output.add_argument("--tag")
    args = parser.parse_args()

    runtime_wheels = args.runtime_wheels
    adapter_wheel = args.adapter_wheel
    adapter_sha256 = args.adapter_sha256
    if args.wheelhouse is not None or runtime_wheels is None or adapter_wheel is None:
        cache = prepare(args.wheelhouse, refresh=args.refresh_wheels)
        runtime_wheels = runtime_wheels or cache
        if adapter_wheel is None or adapter_sha256 is None:
            adapter_wheel, adapter_sha256 = resolved_adapter(cache)

    if runtime_wheels is None or adapter_wheel is None or adapter_sha256 is None:
        parser.error("--wheelhouse or both --runtime-wheels and --adapter-wheel/--adapter-sha256 are required")

    options = dict(adapter_wheel=adapter_wheel, adapter_sha256=adapter_sha256, lq_trading=args.lq_trading)
    if args.context is not None:
        stage(args.context, runtime_wheels, **options)
        return

    def git(directory, *command):
        return subprocess.check_output(["git", "-C", str(directory), *command], text=True).strip()

    revision = git(ROOT, "rev-parse", "HEAD")
    upstream = git(ROOT, "ls-remote", "origin", "refs/heads/main").split()
    if not upstream or upstream[0] != revision or git(ROOT, "status", "--porcelain"):
        parser.error("The Collector is built from clean origin/main only")
    trading_commit = json.loads((ROOT / "SOURCE-PINS.json").read_text())["lq-trading"]["commit"]
    provenance = json.dumps([{"repo": "lq-collector", "commit": revision, "dirty": False},
                             {"repo": "lq-trading", "commit": trading_commit, "dirty": False}],
                            separators=(",", ":"))
    with tempfile.TemporaryDirectory(prefix="lq-collector-") as temporary:
        context = stage(Path(temporary) / "context", runtime_wheels, **options)
        docker_cmd = ["docker"]
        if args.docker_context:
            docker_cmd.extend(["--context", args.docker_context])
        docker_cmd.extend([
            "build", "--platform", "linux/amd64",
            "--network=none", "--pull=false", "--build-arg", f"COLLECTOR_PYTHON_IMAGE={BASE}",
            "--label", f"org.opencontainers.image.revision={revision}",
            "--label", "org.opencontainers.image.source=https://github.com/MuuYesen/lq-collector",
            "--label", "org.leafquant.dirty=false",
            "--label", f"org.leafquant.repos={provenance}",
            "--tag", args.tag, str(context),
        ])
        subprocess.run(docker_cmd, check=True)


if __name__ == "__main__":
    main()