"""Stage the exact source and offline wheel closure for the Collector image."""

import hashlib
import json
from pathlib import Path
import re
import shutil
import subprocess


HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
BASE = "python@sha256:4cea12ab7d78a3312c85f8cab19b6971d4fe9704da25443986c0bc20a6678850"
_TL_STORE = re.compile(r"tl_store-([0-9]+\.[0-9]+\.[0-9]+a[0-9]+)-cp313-cp313-manylinux_2_34_x86_64\.whl")
_SHA256 = re.compile(r"[a-f0-9]{64}")


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def pins():
    return json.loads((ROOT / "SOURCE-PINS.json").read_text())


def pinned_checkout(path, repo, relative_paths):
    """Return a cross-repo checkout whose HEAD is the commit in SOURCE-PINS.json and whose pinned files are unmodified."""
    if path is None:
        raise ValueError(f"--{repo} checkout at the SOURCE-PINS.json commit is required")
    path = Path(path).resolve()

    def git(*command):
        return subprocess.run(["git", "-C", str(path), *command], check=True, capture_output=True, text=True).stdout.strip()

    if git("rev-parse", "HEAD") != pins()[repo]["commit"]:
        raise ValueError(f"{repo} checkout is not at the pinned commit {pins()[repo]['commit'][:12]}")
    if git("status", "--porcelain", "--untracked-files=no", "--", *relative_paths):
        raise ValueError(f"{repo} pinned files have uncommitted changes")
    return path


def checked_sources(lq_trading=None):
    lock = json.loads((HERE / "generic-source-lock.json").read_text())
    if set(lock) != {"version", "sources"} or lock["version"] != 2:
        raise ValueError("Exact Collector source lock required")
    external = [item["path"] for item in lock["sources"].values() if item.get("repo")]
    if any(item.get("repo") not in (None, "lq-trading") for item in lock["sources"].values()):
        raise ValueError("Unknown cross-repo source")
    trading = pinned_checkout(lq_trading, "lq-trading", external) if external else None
    sources = {}
    for target, item in lock["sources"].items():
        target = Path(target)
        relative = Path(item["path"])
        if (target.is_absolute() or relative.is_absolute()
                or ".." in target.parts or ".." in relative.parts):
            raise ValueError("Invalid Collector source path")
        path = (trading if item.get("repo") else ROOT) / relative
        if path.is_symlink() or not path.is_file() or digest(path) != item["sha256"]:
            raise ValueError(f"Collector source differs from the release lock: {target}")
        sources[str(target)] = path
    return sources


def stage(destination, wheels, *, adapter_wheel, adapter_sha256, lq_trading=None):
    sources = checked_sources(lq_trading)
    match = _TL_STORE.fullmatch(adapter_wheel.name)
    if (not match or not _SHA256.fullmatch(adapter_sha256) or adapter_wheel.is_symlink()
            or not adapter_wheel.is_file() or digest(adapter_wheel) != adapter_sha256):
        raise ValueError("The qualified CPython 3.13 Linux amd64 TL-Store wheel and SHA are required")
    requirements = (HERE / "collector-generic-requirements.txt").read_text()
    selected = {adapter_wheel.name: (adapter_wheel, adapter_sha256)}
    for line in requirements.splitlines():
        if not line or line.startswith("#"):
            continue
        requirement = re.fullmatch(r"([a-z0-9-]+)==([^ ]+) --hash=sha256:([0-9a-f]{64})", line)
        if not requirement:
            raise ValueError("Exact Collector dependency lock required")
        name, version, sha = requirement.groups()
        candidates = list(wheels.glob(f"{name.replace('-', '_')}-{version}-*.whl"))
        if len(candidates) != 1 or candidates[0].is_symlink() or digest(candidates[0]) != sha:
            raise ValueError(f"Missing exact runtime wheel: {name}")
        selected[candidates[0].name] = (candidates[0], sha)
    if destination.exists() and any(destination.iterdir()):
        raise ValueError("Empty dedicated build context required")
    (destination / "wheels").mkdir(mode=0o700, parents=True)
    for target, source in sources.items():
        path = destination / "app" / target
        path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, path)
    for name, (source, sha) in selected.items():
        target = destination / "wheels" / name
        shutil.copyfile(source, target)
        if digest(target) != sha:
            raise ValueError("Wheel bytes changed during staging")
    shutil.copyfile(HERE / "Dockerfile.generic", destination / "Dockerfile")
    (destination / "requirements.txt").write_text(
        requirements + f"tl-store=={match[1]} --hash=sha256:{adapter_sha256}\n"
    )
    manifest = {
        "version": 2,
        "application": {name: digest(destination / "app" / name) for name in sources},
        "wheels": {name: sha for name, (_, sha) in selected.items()},
        "base": BASE,
    }
    (destination / "source-manifest.json").write_text(json.dumps(manifest, sort_keys=True, indent=2) + "\n")
    return destination
