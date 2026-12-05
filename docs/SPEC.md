# 架构与接口契约规范（SPEC）

## 1. 模块依赖拓扑（DAG）

项目划分为 7 个物理隔离的业务子包与 1 个只负责持久化/配置加载的 `core` 基础层，跨模块仅允许导入目标模块的 `contracts.py`、`service.py` 或 `__init__.py` 公开门面，严禁穿透内部引擎文件或形成环依赖：

```text
core/feature_store.py (SQLite WAL + 乐观锁 CAS + 规范 SHA-256 摘要)
  ├── M1 schema_registry   (Schema 版本注册 / 生效窗冲突检测 / 乐观锁推进)
  ├── M2 pit_assembler     (严格 event_ts < request_ts 的 PIT 统计特征拼装)
  ├── M3 compat_adapter    ──▶ M1, M2 (跨版本映射 / 单位变换 / 摘要缓存失效)
  ├── M4 drift_sentinel    ──▶ M3     (Welford 标准化 / 零方差保护 / PSI+CSI)
  ├── M5 fallback_blender  ──▶ M1, M3, M4 (三级降级梯队 / 持久化熔断开关)
  ├── M6 bid_evaluator     ──▶ M3, M5 (极端 Logits 稳定 / 校准 / OOD / 批不变)
  └── M7 feature_digest    ──▶ M1..M6 (版本血缘摘要 / 决策单落库 / 一致性核验)
```

## 2. 持久化状态表（SQLite WAL）

所有跨模块状态均持久化于 `src/ad_feature_bridge/core/feature_store.py` 管理的 SQLite WAL 数据库：

| 表名 | 核心主键与锁字段 | 职责 |
| --- | --- | --- |
| `schema_versions` | `(namespace, version)` + `lock_version` | 保存 v1/v2/v3 特征 Schema、半开生效窗、字段映射、`schema_digest` 与冲突原因 |
| `ad_events` | `event_id` + `(ad_id, event_ts)` / `(ad_id, ingest_ts)` 双索引 | 存储带事件发生时间戳与入库墙钟的曝光、点击、转化日志；事件时间 `event_ts` 防未来穿越，入库时间 `ingest_ts` 支撑晚到补录的双时间轴可见性截断 |
| `feature_transform_cache` | `cache_key` + `schema_digest` + `config_digest` | 摘要绑定的跨版本特征转换缓存，版本或配置变动后标记 `INVALIDATED` |
| `welford_stats` | `(namespace, feature_name)` | 持久化在线样本数、均值、二阶中心矩 `m2` 及极值，支持 Chan 归并 |
| `drift_alerts` | `alert_id` | 持久化特征级 PSI/CSI 漂移告警记录及严重等级 |
| `fallback_switches` | `namespace` + `lock_version` | 持久化当前降级熔断档位（`FULL_FEATURES` / `LIGHT_FEATURES` / `STATIC_CATEGORY_PRIOR`） |
| `calibration_state` | `namespace` | 持久化拟合后的温度标量 `temperature` 及校准前后 ECE |
| `decision_receipts` | `receipt_id` + `digest_hash` | 持久化单次竞价降级兜底决策单、版本血缘台账、签发墙钟 `issued_at`、可见性截断 `visibility_cutoff_ts`、当时可见事件 ID 清单 `visible_event_ids_json`、原始请求快照 `raw_request_json` 与重放状态 `replay_status` |

## 3. 降级状态机与跨模块传播

1. **Schema 推进传播**：调用 `SchemaRegistryService.promote_version()` 后，自动收口前任现役版本开放窗、提升目标版本 `lock_version` 并批量作废 `feature_transform_cache` 中旧摘要缓存行；下游 `compat_adapter` 检测到摘要变更后执行重算并写入新 `schema_digest`，最终反映在 `feature_digest` 决策单血缘字段中。
2. **漂移熔断传播**：`drift_sentinel` 检测到 `max_psi >= psi_trip_threshold` 或 `CRITICAL` 漂移后，调用 `FallbackBlenderService.apply_drift_report()` 通过乐观锁更新 `fallback_switches`；后续实时请求进入 `fallback_blender` 与 `bid_evaluator` 时自动按不低于全局熔断档位的策略执行裁剪或类目先验兜底。

## 4. 命令行与 HTTP API 契约

### 双时间轴历史可见性与决策单重放（晚到补录治理）

历史特征同时受两条时间轴约束，二者不可互相替代：

1. **事件时间轴（`event_ts`）**：业务事件真实发生时刻，始终强制 `event_ts < request_ts`，阻断未来穿越（TRAP-42）。
2. **入库时间轴（`ingest_ts`）**：事件进入特征库的墙钟时刻，决定某一评估时刻“当时是否可见”。

两条评估口径严格隔离、互不改写：

- **新竞价评估（`LIVE_ALLOWED_LATE_ARRIVAL`）**：入库可见性上界为评估发起的当前墙钟。晚到补录事件只要在本次评估前入库、且事件时间在请求前（由事件时间轴保证），即在 `late_arrival.allowed_ingest_delay_sec` 允许时限内被吸收，同一请求可据此算出新出价；新评估只签发新决策单，从不回写旧单。
- **旧单原样重放（`REPLAY_VISIBILITY_CUTOFF`）**：以决策单固化的 `visibility_cutoff_ts`（签发墙钟）为入库上界，仅重放 `visible_event_ids` 中的可见事件；晚于签发墙钟入库的补录被显式排除并计入 `late_ingest_excluded_count`，重放结果与原单逐字段比对（出价、决策动作、Logit、概率、梯队、PIT 血缘签名），结论回写 `replay_status`（`REPLAYED_MATCHED` / `REPLAYED_DIVERGED`），重放全程不签发新单、不改写原单出价与依据。
- **不可原样重放（`NOT_REPLAYABLE`）**：未固化原始请求快照或可见性截断墙钟的历史旧单（含旧库迁移数据），显式标记并给出 `replay_block_reason`，禁止用当前数据补算冒充原单。

### CLI 子命令（`python3 -m ad_feature_bridge.cli`）
- `demo`：引导基础 v1/v2 Schema 与历史日志，执行正常竞价评分、Schema v3 推进及旧缓存作废重算。
- `degraded`：注入未来穿越日志、高缺失请求、OOD 极端请求与分布漂移样本，验证全链路降级兜底。
- `register-schema --schema-file <path> [--strict-overlap]`：注册 Schema 并检测生效窗重叠。
- `evaluate --request-json <json-or-file> [--bootstrap]`：单条竞价请求七阶段完整评估（吸收允许时限内补录并签发可重放决策单）。
- `replay-receipt --receipt-id <id>`：按签发时可见历史原样重放旧决策单并核验；无可见依据旧单返回 `NOT_REPLAYABLE`。
- `drift-check --baseline-file <path> --current-file <path> [--apply-fallback]`：PSI/CSI 漂移核验与可选自动熔断。
- `toggle-fallback --tier <tier> --expected-lock <int>`：基于乐观锁手动切换降级档位。

### HTTP API（`python3 -m ad_feature_bridge.server`）
- `GET /healthz`：探活及 SQLite WAL / 当前降级开关状态。
- `GET /routes`：返回全部注册路由清单。
- `GET /api/schemas`、`POST /api/schemas`、`POST /api/schemas/promote`：Schema 查询、注册与版本推进。
- `POST /api/events`：写入历史广告事件日志。
- `POST /api/evaluate`：执行实时竞价特征适配、降级与校准评估并落库决策单。
- `POST /api/drift/check`：批次分布漂移评估并可选联动全局熔断。
- `GET /api/fallback/switch`、`POST /api/fallback/toggle`：读取与乐观锁切换降级开关（陈旧锁返回 HTTP 409）。
- `GET /api/receipts`、`GET /api/receipts/{receipt_id}`、`POST /api/receipts/replay`：查询持久化决策单、查询单条决策单（含双时间轴重放状态与可见依据）、按签发时可见历史原样重放并核验（无依据旧单返回 `NOT_REPLAYABLE`）。
- `GET /api/ledger/summary`：查询汇总台账。
