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
  --tag ghcr.io/muuyesen/lq-collector:main
```

Prebuilt images are published to `ghcr.io/muuyesen/lq-collector` by `.github/workflows/collector-image.yml`.

## Configuration

1. **Manifest (`collector-configuration-v3.json`)**: Conforms to `schema/collector-manifest.v3.schema.json`, referencing your adapter connection JSON, IAM credentials JSON, and private state directory.
2. **IAM Credentials (`iam.json`)**: Contains `collector_configuration` (`protocol: "leafquant.sts.v1"`, `challenge_url: "https://<sentinel-host>/api/collector/challenge"`, `vantage_origin: "https://sentinel.leafquant.com"`, optional `stream_path` (default `/vantage/api/cfd/stream`), `roles`, `bindings`) and `sender_configuration.credentials` (`access_key_id`, `secret_access_key`).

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

## Release notes

### Vantage moved under the Sentinel origin (upgrade required, 2026-12-25)

Vantage is now served at `https://sentinel.leafquant.com/vantage/`; the stand-alone host `vantage.leafquant.com` is gone (no redirect, no compatibility path). The Collector builds its stream address from the configuration: `collector_configuration.vantage_origin` (now `https://sentinel.leafquant.com`) plus `stream_path` (default `/vantage/api/cfd/stream`), i.e. `wss://sentinel.leafquant.com/vantage/api/cfd/stream` by default. No host name is hard-coded in the Collector any more.

- **Older Collector versions do not work any more.** They connect to `wss://<vantage_origin host>/api/cfd/stream`. Against the new origin that path answers HTTP `426` with `collector_wire_protocol_unsupported` ("Upgrade lq-collector ..."), which the old client prints and exits on; an old `iam.json` that still names `vantage.leafquant.com` fails at TLS/connect because that host no longer exists.
- Upgrade: pull the new image (`ghcr.io/muuyesen/lq-collector:main` or the pinned tag of this release), then download the configuration again from Sentinel (Connections page) so that `vantage_origin` is the new origin. Self-edited `iam.json` files: set `vantage_origin` to `https://sentinel.leafquant.com` or leave `stream_path` out.
