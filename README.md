# lq-collector

Standalone generic Nautilus observation Collector for LeafQuant Vantage (`leafquant.market-view.v2`, LGPL-3.0).

## Relationship with NautilusTrader & `tl-store` Adapters

- `lq-collector` is a broker-neutral observation runtime built on standard Python **NautilusTrader** (`MarketDataClient` / `ExecutionClient` factories and `nautilus_trader.model` types).
- Broker-specific adapters (such as `tl-store` read-only MT5 / cTrader adapters) are loaded dynamically from installed Python packages via `tl_store.observation_adapters.build_observation_adapter`, never hardcoded inside `lq-collector`.
- `lq-collector` projects Nautilus events and reports into `leafquant.market-view.v2` frames, persists them in bounded per-role SQLite outboxes (`market.view.sqlite` / `account.view.sqlite`), and delivers them over WSS using per-user AWS4-HMAC-SHA256 STS challenge proofs (`leafquant.sts.v1`).

## Installation & Build

Build the container image from a clean `main` checkout using the standard `Dockerfile.generic` and PyPI-locked wheels (`tl-store`, `nautilus-trader`, `websockets`):

```bash
python3 deploy/build_collector.py \
  --wheelhouse /path/to/wheelhouse \
  --lq-trading /path/to/lq-trading \
  --tag ghcr.io/muuyesen/lq-collector:main
```

`leafquant_runtime/iam_ingress.py` and `host_collector_authorization.py` have a single implementation in lq-trading (`共享运行时/runtime_support/leafquant_runtime/`); this repo keeps no copy. `SOURCE-PINS.json` pins the lq-trading commit (`--lq-trading` must be checked out exactly there) and `deploy/generic-source-lock.json` pins the file bytes. For tests run `python3 deploy/stage_pinned_inputs.py --lq-trading <checkout>` first (stages into the gitignored `deploy/pinned/`).

Prebuilt images are published to `ghcr.io/muuyesen/lq-collector` by `.github/workflows/collector-image.yml`.

## Configuration

1. **Manifest (`collector-configuration-v3.json`)**: Conforms to `schema/collector-manifest.v3.schema.json`, referencing your adapter connection JSON, IAM credentials JSON, and private state directory.
2. **IAM Credentials (`iam.json`)**: Contains `collector_configuration` (`protocol: "leafquant.sts.v1"`, `challenge_url: "https://<sentinel-host>/api/collector/challenge"`, `vantage_origin: "https://<vantage-host>"`, `roles`, `bindings`) and `sender_configuration.credentials` (`access_key_id`, `secret_access_key`).

## Running

### Standard User Deployment (No Local Account Gate)

When `--host-account-socket` is omitted, `lq-collector` validates the local manifest/IAM configuration and authenticates directly with Vantage using your IAM challenge proof:

```bash
docker run --rm \
  -v /path/to/etc:/etc/leafquant:ro \
  -v /path/to/state:/state \
  ghcr.io/muuyesen/lq-collector:main \
  --configuration /etc/leafquant/collector-configuration-v3.json \
  --configuration-sha256 <sha256>
```

### Managed Host Deployment (With Local `account-gate`)

Pass `--host-account-socket` and `--host-account-peer-uid` to require local host container pin verification in addition to central IAM:

```bash
  --host-account-socket /run/leafquant-account-gate/view.sock \
  --host-account-peer-uid 0
```

## Protocol Version Handshake

`lq-collector` declares `X-LeafQuant-Wire-Protocol: leafquant.market-view.v2` on every WSS upgrade. If the server requires a newer protocol, it rejects the handshake with HTTP `426` (or closes with `4001`) and an upgrade message; `lq-collector` prints the reason to `stderr` and exits with status `2`.
