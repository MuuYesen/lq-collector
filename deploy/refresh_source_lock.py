"""Rewrite deploy/generic-source-lock.json so every locked source's sha256 matches the file in this checkout.

Run it after changing anything the lock lists (bridge/generic_collector/*, deploy/pinned/*, schema/*) and commit the result:
    python3 deploy/refresh_source_lock.py
The same lock is enforced by tests/test_generic_source_lock.py (CI, also on pull requests) and by deploy/generic_build.py at build time.
"""

import hashlib
import json
from pathlib import Path

LOCK = Path(__file__).resolve().parent / "generic-source-lock.json"
ROOT = LOCK.parent.parent


def refresh():
    text = LOCK.read_text()
    lock = json.loads(text)
    changed = []
    for target, item in lock["sources"].items():
        digest = hashlib.sha256((ROOT / item["path"]).read_bytes()).hexdigest()
        if digest != item["sha256"]:
            item["sha256"] = digest
            changed.append(target)
    LOCK.write_text(json.dumps(lock, indent=2, ensure_ascii=False) + ("\n" if text.endswith("\n") else ""))
    return changed


if __name__ == "__main__":
    names = refresh()
    print("refreshed: " + ", ".join(names) if names else "lock already up to date")
