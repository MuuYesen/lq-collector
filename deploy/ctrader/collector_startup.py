"""Start the Vantage Collector with a deployment-pinned source manifest."""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess

ROOT = Path(__file__).resolve().parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("up", "status", "stop"))
    config = parser.add_mutually_exclusive_group()
    config.add_argument("--configuration-sha256")
    config.add_argument("--normalized-deployment", type=Path)
    parser.add_argument("--expected-previous-sha256")
    args = parser.parse_args()
    env = {key: value for key, value in os.environ.items() if not key.startswith("COMPOSE_")}
    base = ["docker", "compose", "--project-name", "leafquant-collector",
            "--env-file", str(ROOT / ".env"), "-f", str(ROOT / "compose.yaml")]
    digest = args.configuration_sha256 or env.get("COLLECTOR_CONFIGURATION_SHA256")
    if args.normalized_deployment is not None:
        if args.action != "up":
            parser.error("A normalized deployment is used only for up")
        from prepare_generic_configuration import prepare, private_bytes

        preview = subprocess.run(
            [*base, "config", "--format", "json"], env=dict(env, COLLECTOR_CONFIGURATION_SHA256="render-only"),
            cwd=ROOT, check=True, capture_output=True, text=True,
        )
        mounts = json.loads(preview.stdout)["services"]["collector"]["volumes"]
        roots = [row["source"] for row in mounts if row["target"] == "/etc/leafquant"
                 and row["type"] == "bind" and row.get("read_only") is True]
        if len(roots) != 1:
            parser.error("An exact read-only configuration mount is required")
        manifest = Path(roots[0]) / "collector-configuration-v3.json"
        digest = prepare(json.loads(private_bytes(args.normalized_deployment)), manifest,
                         expected_previous_sha256=args.expected_previous_sha256)
    if args.action == "up" and (not digest or not re.fullmatch(r"[a-f0-9]{64}", digest)):
        parser.error("The reviewed source manifest SHA-256 is required")
    env["COLLECTOR_CONFIGURATION_SHA256"] = digest or "read-only"
    operation = {
        "up": ["up", "-d", "--no-build", "--pull", "never", "collector"],
        "status": ["ps", "-a"],
        "stop": ["stop", "collector"],
    }[args.action]
    return subprocess.run(
        [*base, *operation],
        env=env, cwd=ROOT, check=False,
    ).returncode


if __name__ == "__main__":
    raise SystemExit(main())
