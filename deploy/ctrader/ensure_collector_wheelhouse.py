"""Fetch and verify locked Collector Linux amd64 wheels into a persistent wheelhouse.

Official distribution only: PyPI (and optional GitHub Release assets when tagged
in collector-adapter-lock.json). Unpublished versions fail; no CI artifact fallback.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
DEFAULT_WHEELHOUSE = (
    Path.home() / ".local/share/leafquant/wheelhouse/collector-cp313-linux-amd64"
)
_REQUIREMENT = re.compile(r"([a-z0-9-]+)==([^ ]+) --hash=sha256:([0-9a-f]{64})")
_PIP_PLATFORM = "manylinux_2_34_x86_64"
_PIP_PYTHON = "3.13"
_PIP_ABI = "cp313"


def digest(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def load_adapter_lock() -> dict:
    lock = json.loads((HERE / "collector-adapter-lock.json").read_text())
    if lock.get("version") != 1 or not lock.get("wheel", {}).get("sha256"):
        raise ValueError("Exact Collector adapter lock required")
    if "qualified_ci" in lock:
        raise ValueError("Collector adapter lock must not reference CI artifacts")
    return lock


def parse_requirements() -> list[tuple[str, str, str]]:
    rows = []
    for line in (HERE / "collector-generic-requirements.txt").read_text().splitlines():
        if not line or line.startswith("#"):
            continue
        match = _REQUIREMENT.fullmatch(line)
        if not match:
            raise ValueError("Exact Collector dependency lock required")
        rows.append(match.groups())
    return rows


def verified(path: Path, expected_sha: str) -> Path:
    if path.is_symlink() or not path.is_file():
        raise ValueError(f"Regular wheel file required: {path.name}")
    found = digest(path)
    if found != expected_sha:
        raise ValueError(f"SHA-256 mismatch for {path.name}: expected {expected_sha}, got {found}")
    return path


def install_wheel(cache: Path, source: Path, expected_sha: str) -> Path:
    target = cache / source.name
    cache.mkdir(mode=0o700, parents=True, exist_ok=True)
    if target.is_file() and not target.is_symlink() and digest(target) == expected_sha:
        return target
    if target.exists():
        target.unlink()
    shutil.copyfile(source, target)
    return verified(target, expected_sha)


def pip_download(distribution: str, version: str, destination: Path) -> list[Path]:
    destination.mkdir(parents=True, exist_ok=True)
    command = [
        sys.executable,
        "-m",
        "pip",
        "download",
        f"{distribution}=={version}",
        "--dest",
        str(destination),
        "--only-binary=:all:",
        f"--python-version={_PIP_PYTHON}",
        f"--platform={_PIP_PLATFORM}",
        "--implementation=cp",
        f"--abi={_PIP_ABI}",
        "--no-deps",
    ]
    subprocess.run(command, check=True, capture_output=True, text=True)
    wheels = sorted(destination.glob("*.whl"))
    if not wheels:
        raise ValueError(f"No PyPI wheel downloaded for {distribution}=={version}")
    dist_prefix = distribution.replace("-", "_") + f"-{version}-"
    candidates = [wheel for wheel in wheels if wheel.name.startswith(dist_prefix)]
    if len(candidates) != 1:
        raise ValueError(f"Ambiguous PyPI download for {distribution}=={version}")
    return candidates


def fetch_pypi(distribution: str, version: str, expected_sha: str, cache: Path) -> Path:
    with tempfile.TemporaryDirectory(prefix="lq-collector-pypi-") as temporary:
        try:
            (wheel,) = pip_download(distribution, version, Path(temporary))
        except subprocess.CalledProcessError as error:
            raise ValueError(
                f"{distribution}=={version} is not available on PyPI; publish before updating the lock"
            ) from error
        return install_wheel(cache, wheel, expected_sha)


def fetch_github_release_asset(repository: str, tag: str, filename: str, cache: Path, expected_sha: str) -> Path:
    with tempfile.TemporaryDirectory(prefix="lq-collector-gh-release-") as temporary:
        tmp = Path(temporary)
        subprocess.run(
            ["gh", "release", "download", tag, "-R", repository, "-p", filename, "-D", str(tmp)],
            check=True,
            capture_output=True,
            text=True,
        )
        matches = list(tmp.glob(filename))
        if len(matches) != 1:
            raise ValueError(f"GitHub Release {tag} on {repository} lacks {filename}")
        return install_wheel(cache, matches[0], expected_sha)


def ensure_tl_store(lock: dict, cache: Path, *, refresh: bool) -> Path:
    wheel_info = lock["wheel"]
    cached = cache / wheel_info["filename"]
    if not refresh and cached.is_file() and not cached.is_symlink():
        return verified(cached, wheel_info["sha256"])
    errors: list[str] = []
    try:
        path = fetch_pypi(lock["package"], lock["release"], wheel_info["sha256"], cache)
        print(f"verified {wheel_info['filename']} from PyPI", file=sys.stderr)
        return path
    except ValueError as error:
        errors.append(str(error))
    release = lock.get("github_release")
    if isinstance(release, dict) and release.get("repository") and release.get("tag"):
        try:
            path = fetch_github_release_asset(
                release["repository"],
                release["tag"],
                wheel_info["filename"],
                cache,
                wheel_info["sha256"],
            )
            print(
                f"verified {wheel_info['filename']} from GitHub Release {release['tag']}",
                file=sys.stderr,
            )
            return path
        except (subprocess.CalledProcessError, ValueError) as error:
            errors.append(f"GitHub Release: {error}")
    raise ValueError(
        "Locked TL-Store wheel is not published on PyPI"
        + (" or GitHub Release" if lock.get("github_release") else "")
        + "; publish before bumping collector-adapter-lock.json. "
        + "; ".join(errors)
    )


def ensure_public(distribution: str, version: str, expected_sha: str, cache: Path, *, refresh: bool) -> Path:
    prefix = distribution.replace("-", "_") + f"-{version}-"
    cached = next((path for path in cache.glob(prefix + "*.whl") if path.is_file() and not path.is_symlink()), None)
    if not refresh and cached is not None:
        return verified(cached, expected_sha)
    path = fetch_pypi(distribution, version, expected_sha, cache)
    print(f"verified {path.name} from PyPI", file=sys.stderr)
    return path


def prepare(cache: Path | None = None, *, refresh: bool = False) -> Path:
    wheelhouse = Path(
        cache
        or os.environ.get("LEAFQUANT_COLLECTOR_WHEELHOUSE", DEFAULT_WHEELHOUSE)
    ).expanduser()
    adapter_lock = load_adapter_lock()
    ensure_tl_store(adapter_lock, wheelhouse, refresh=refresh)
    for distribution, version, sha in parse_requirements():
        ensure_public(distribution, version, sha, wheelhouse, refresh=refresh)
    manifest = {
        "wheelhouse": str(wheelhouse.resolve()),
        "wheels": {
            path.name: digest(path)
            for path in sorted(wheelhouse.glob("*.whl"))
            if path.is_file() and not path.is_symlink()
        },
    }
    (wheelhouse / "MANIFEST.json").write_text(json.dumps(manifest, sort_keys=True, indent=2) + "\n")
    return wheelhouse


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--wheelhouse",
        type=Path,
        default=None,
        help=f"Persistent cache directory (default {DEFAULT_WHEELHOUSE})",
    )
    parser.add_argument(
        "--refresh",
        action="store_true",
        help="Ignore cached wheels and re-fetch from official sources",
    )
    args = parser.parse_args()
    path = prepare(args.wheelhouse, refresh=args.refresh)
    print(json.dumps({"wheelhouse": str(path)}, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())