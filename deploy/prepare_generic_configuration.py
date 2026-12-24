"""Pin the original normalized deployment inputs in one credential-free Collector manifest."""

import argparse
from copy import deepcopy
import hashlib
import json
import os
from pathlib import Path
import stat
import sys
import tempfile

def _schema_dir():
    """Nearest ancestor holding schema/validate.py: the checkout root here, the staged tree when copied elsewhere."""
    for parent in Path(__file__).resolve().parents:
        if (parent / "schema" / "validate.py").is_file():
            return parent / "schema"
    raise RuntimeError("schema/validate.py not found above " + __file__)


sys.path.insert(0, str(_schema_dir()))
from validate import validate_manifest


def private_bytes(value):
    path = Path(value)
    if not path.is_absolute() or path.resolve() != path:
        raise ValueError("Canonical deployment path required")
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        before = os.fstat(stream.fileno())
        if (not stat.S_ISREG(before.st_mode) or before.st_uid != os.geteuid()
                or before.st_nlink != 1 or before.st_mode & 0o077 or not 0 < before.st_size <= 65536):
            raise ValueError("Private bounded deployment input required")
        data = stream.read(65537)
        after = os.fstat(stream.fileno())
    def signature(info):
        return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns
    if (len(data) != before.st_size or signature(before) != signature(after)
            or signature(after) != signature(path.lstat())):
        raise ValueError("Deployment input changed while being read")
    return data


def _pin(reference):
    if set(reference) != {"source", "path"}:
        raise ValueError("Explicit original and read-only mounted configuration paths required")
    return {"path": reference["path"], "sha256": hashlib.sha256(private_bytes(reference["source"])).hexdigest()}


def prepare(deployment, target, *, expected_previous_sha256=None):
    """Project the deployment's normalized strategy inputs without copying any source document."""
    manifest = deepcopy(deployment)
    for source in manifest["sources"]:
        source["connection"] = _pin(source["connection"])
        for role in source["roles"].values():
            role["iam"] = _pin(role["iam"])
    validate_manifest(manifest)
    body = (json.dumps(manifest, sort_keys=True, separators=(",", ":")) + "\n").encode("ascii")
    digest = hashlib.sha256(body).hexdigest()
    target = Path(target)
    if not target.is_absolute() or target.parent.resolve() != target.parent:
        raise ValueError("Canonical configuration destination required")
    parent = target.parent.stat()
    if parent.st_uid != os.geteuid() or parent.st_mode & 0o022:
        raise ValueError("Protected deployment directory required")
    if target.exists() or target.is_symlink():
        previous = private_bytes(target)
        if previous == body:
            return digest
        if hashlib.sha256(previous).hexdigest() != expected_previous_sha256:
            raise ValueError("Changed manifest requires the expected prior SHA-256")
    with tempfile.NamedTemporaryFile(dir=target.parent, prefix=".collector-manifest-", delete=False) as output:
        temporary = Path(output.name)
        try:
            output.write(body)
            output.flush()
            os.fsync(output.fileno())
            os.replace(temporary, target)
            fd = os.open(target.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        finally:
            temporary.unlink(missing_ok=True)
    return digest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--normalized-deployment", required=True, type=Path)
    parser.add_argument("--manifest", required=True, type=Path)
    parser.add_argument("--expected-previous-sha256")
    args = parser.parse_args()
    print(prepare(json.loads(private_bytes(args.normalized_deployment)), args.manifest,
                  expected_previous_sha256=args.expected_previous_sha256))


if __name__ == "__main__":
    main()
