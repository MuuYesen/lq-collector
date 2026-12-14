# Collector Nautilus 离线端到端联调（WinPC）

第三次 UpCloud 切换前，在 **WinPC**（`docker --context lq-winpc`）用**新 Collector 镜像** + **Vantage 验收栈**（与前任 `/tmp/accept` 同构：relay + `customer/accept.py`）证明：

- Nautilus `DataClient` → `market-view.v2` → outbox → WSS → relay → Vantage 回执并排空；
- 账户快照通道同理；
- **不连接真实 MT5 网关**（录制回放或 `tests/test_nautilus_session.py` 中的 Replay 工厂）。

## 1. 交付门禁（源码）

在 **lq-vantage `main` 干净提交**上更新 `deploy/ctrader/generic-source-lock.json` 后构建。

```sh
cd /path/to/lq-vantage
export VANTAGE_REVISION="$(git rev-parse --short=8 HEAD)"

python3 deploy/ctrader/build_collector.py \
  --refresh-wheels \
  --tag "leafquant/collector:main-$VANTAGE_REVISION"
```

锁定的 wheel 自动写入 `~/.local/share/leafquant/wheelhouse/collector-cp313-linux-amd64`（见 `deploy/ctrader/README.md`）。**不要**再手工指向 `/tmp` 下的 wheel。

## 2. 镜像内回归（delivery 闸门 + 双通道 relay）

在 **WinPC 本机 git 检出**上挂载 `tests/`（勿从 macOS 经 context 挂单文件，WinPC 侧会得到空目录）。

```sh
docker --context lq-winpc run --rm --entrypoint bash \
  -v "C:/path/to/lq-vantage/tests:/work/tests:ro" \
  -e PYTHONPATH=/app \
  leafquant/collector:main-"$VANTAGE_REVISION" \
  -c 'pip install -q pytest && python -m pytest /work/tests/test_nautilus_session.py -q'
```

期望：**6+ passed**（含双通道回执、relay 晚就绪、行情/账户中途断开恢复、history-mode off 的 ASCII wire 测试）。一键门禁：`deploy/ctrader/offline/winpc_full_stack.sh`（需 `COLLECTOR_IMAGE`；可选 `ACCEPT_ROOT`）。

## 3. 验收栈（参考 `/tmp/accept`）

在 WinPC 上沿用已部署的 Vantage relay 验收 compose（路径以现场为准，常见为 `/tmp/accept` 或 `/tmp/vantage-accept`）：

1. 为 Collector 准备 **离线 runtime 树**（`build_nautilus_runtime_layout.py`，MT5 连接 JSON 指向 **录制 RPC / 测试替身**，非生产网关）。
2. `compose.yaml` 中 `COLLECTOR_IMAGE=leafquant/collector:main-<rev>`，门禁 socket 与 IAM 与 accept 栈一致。
3. 启动 Collector + relay；观察 `generic-health` / status JSON：`market_delivery` 与 `account_delivery` **非 null**，`market.view.sqlite` **pending 下降且不顶 4096**。
4. 运行 `customer/accept.py`（与 UpCloud 切换同参数口径），全绿后记录 digest 与日志路径。

## 4. 失败判据（与第二次切换相同）

- `market_delivery` / `account_delivery` 长期 **null**；
- outbox **`pending_count` → 4096** 且 `Durable view outbox record capacity exhausted`；
- relay 无回执或 accept 失败。

任一出现则**不得**第三次 `nautilus_upcloud_cutover.py start`；修复后从 §1 重跑。

## 5. 根因与修复（2026-12-13）

**竞态**：`ObservationSession` 在 WSS `_send` 连通前即订阅行情，`publish` 灌满 4096 条 outbox，`_send` 从未 `deliver_batch` 成功，health 中 `*_delivery` 为 null。

**修法**：`market_delivery_ready` / `account_delivery_ready`；`_send` 在 ingress `connect` 后置位；`ObservationSession.__aenter__` 在订阅 quote 前 `await` 市场 delivery；`_collect` 在账户快照前 `await` 账户 delivery。`_send` 任务在 `async with session` 之前启动。