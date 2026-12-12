# 数据契约、接口规范与运行指标 (`SPEC.md`)

## 1. 核心数据契约

### 1.1 观测任务 (`ObservationTask`)

| 字段 | 类型 | 约束与说明 |
| --- | --- | --- |
| `task_id` | `str` | 非空唯一观测任务标识 |
| `band_code` | `str` | 频段代号（`L`/`S`/`C`/`X`/`Ku`/`Ka`/`Q`/`W`） |
| `target_freq_ghz` | `float` | 目标中心频率（GHz），必须 `> 0` |
| `pol_mode` | `str` | 允许值：`LP_HV`、`CP_LR`、`DUAL_STOKES` |
| `window_start_mjd` | `float` | 观测窗口起始修正儒略日 |
| `window_end_mjd` | `float` | 观测窗口结束修正儒略日，须 `>= window_start_mjd` |
| `is_mmwave_rare` | `bool` | 是否标记为超宽带毫米波稀缺长尾观测任务 |
| `epoch_gen` | `str` | 任务所属规则代次标签，默认 `RG-2026-v1` |

### 1.2 馈源候选 (`FeedCandidate`)

| 字段 | 类型 | 约束与说明 |
| --- | --- | --- |
| `candidate_id` | `str` | 候选记录唯一标识，为空时视为无效槽位 |
| `task_id` | `str` | 关联的观测任务标识，无对应任务时记入孤儿丢弃 |
| `station_code` | `str` | 天线站编码（如 `ANT-01`） |
| `horn_id` | `str` | 馈源喇叭编码（如 `FH-C-01`），为空时按填充槽掩码过滤 |
| `center_freq_ghz` | `float \| None` | 实测中心频率（GHz）；缺失或哨兵值进入掩码隔离 |
| `bandwidth_ghz` | `float \| None` | 有效带宽（GHz） |
| `xpol_db` | `float \| None` | 交叉偏振隔离度（dB） |
| `sys_temp_k` | `float \| None` | 系统噪声温度（K） |
| `vswr` | `float \| None` | 电压驻波比 |
| `aperture_eff` | `float \| None` | 馈源照明效率 |
| `gain_dbi` | `float \| None` | 馈源增益（dBi） |
| `pol_mode` | `str` | 馈源实测偏振模式 |
| `obs_mjd` | `float` | 采样时刻，必须落在 `[window_start_mjd, window_end_mjd]` |
| `weight` | `float` | 初始候选权重，非有限值或 `<= 0` 时被掩码屏蔽 |
| `is_padding` | `bool` | 显式填充位标记，为 `True` 时不参与统计归约与梯度更新 |
| `relevance_grade` | `float` | 人工标定或实测适配相关性等级（`[0.0, 1.0]`） |
| `shard_id` | `str` | 所属子阵分片标识 |

### 1.3 六维编码特征 (`FEATURE_NAMES`)

1. `freq_mismatch_rel`：相对中心频段失配负惩罚 `-abs(center_freq - target_freq) / max(bandwidth, 1e-12)`
2. `xpol_margin_db`：交叉偏振隔离度相对频段底线余量 `xpol_db - xpol_floor_db`
3. `tsys_inv_eff`：频段标称噪温折算效率 `(aperture_eff * nominal_tsys_k) / max(sys_temp_k, 1e-12)`
4. `vswr_penalty`：超出目标驻波比的负惩罚 `-max(0, vswr - vswr_target)`
5. `gain_dbi_scaled`：极端值稳健压缩后的馈源增益
6. `pol_alignment_score`：偏振对齐分（完全一致 `1.0`、双斯托克斯兼容 `0.5`、失配 `0.0`）

## 2. 配置文件规范

- `config/band_profiles.json`：定义 `encoder_version`、缺失哨兵列表 `missing_sentinels`、极端量级压缩阈值 `extreme_abs_threshold` 及各频段参考电性能参数。
- `config/rfi_bounds.json`：定义标准波段与毫米波段噪温/隔离度/驻波比软硬界限、稳健偏差 Z 阈值 `max_rfi_mad_z`、降权系数 `downweight_factor`、稀缺毫米波保底权重 `rare_mmwave_min_weight` 及整片子阵损坏隔离比例 `corrupt_shard_ratio_threshold`。

## 3. SQLite WAL 账本表结构

- `rule_generations`：`rule_gen (PK)`、`encoder_version`、`weights_json`、`bias_str`、`version_num`、`active`、`created_at`
- `batch_commits`：`commit_key (PK)`、`batch_id`、`rule_gen`、`version_num`、`checkpoint_id`、`shard_ids_json`、`candidate_count`、`checksum`、`status`、`created_at`、`payload_fingerprint`（跨代次幂等重放匹配用，旧库经 `ALTER TABLE` 平滑迁移补列）
- `weight_checkpoints`：`checkpoint_id (PK)`、`rule_gen`、`version_num`、`weights_json`、`bias_str`、`commit_key`、`created_at`
- `shard_receipts`：`(shard_id, commit_key) (PK)`、`rule_gen`、`status`、`retracted_reason`、`retracted_at`

### 并发与幂等约定

- 重复提交相同 `commit_key` 且 `checksum` 相同：返回 HTTP `200` 与 `idempotent_replay: true`，不递增版本号，不重复步进权重。
- 重复提交相同 `commit_key` 但 `checksum` 不同：返回 HTTP `409`，抛出 `LedgerConflictError`。
- `batch_commits.payload_fingerprint` 记录与权重无关的观测载荷指纹（统计矩摘要、分片模式、有效候选数）。规则换版后到达的交界观测乱序重试，只要载荷指纹一致即按幂等重放处理：不重复入账、不二次步进，并从原始提交检查点恢复榜单，保证榜单与首次提交一致。
- 写入检查点时 `expected_version` 与当前账本版本不符：返回 HTTP `409`，抛出 `OptimisticLockError`。
- 撤回故障子阵 `/radio/shards/retract`：将该子阵对应活跃提交标记为 `RETRACTED`，在单事务内把规则权重与版本号恢复至最早受损检查点之前的最近干净检查点。

### RFI 隔离、保底与对账口径

- 子阵损坏比例达到 `corrupt_shard_ratio_threshold` 时整片子阵隔离，片内候选（含 Q/W/D 稀缺毫米波馈源）一律记为 `QUARANTINED`、有效权重置零，并在 `QuarantineDecision.shard_isolated` 标记是否仅因子阵隔离（自身硬击穿的馈源该标记为 `False`，永不参与保底）。
- 覆盖保底 `apply_coverage_fallback`：仅当某观测任务在本窗没有任何有效权重候选时，才把该任务下确定性选出（按候选编号排序取首）的子阵隔离稀缺馈源以 `rare_mmwave_min_weight` 重新放回；健康备选到达后保底自动失效，正式榜与“从未启用保底”时逐位一致。原始隔离判定不变，保底只改写有效权重映射。
- 精排榜单 `score_and_rank` 剔除有效权重 `<= 0` 的隔离馈源，隔离馈源不占榜位。
- 对账口径统一：`/radio/rank/align` 返回的 `eligible_candidates` 与账本 `batch_commits.candidate_count` 都只统计有效权重 `> 0` 的馈源，隔离馈源不进入榜单与账本计数；`fallback_preserved_candidates` 单独披露本窗保底放回数量。

### 观测去重口径

- 一级去重键 `(task_id, candidate_id)` 处理同一候选记录重放，计入 `FeedSlotAudit.duplicate_candidate_count`。
- 物理观测键 `(task_id, station_code, horn_id, obs_mjd)` 处理相邻观测窗对同一喇叭同一采样时刻的重复记账（即便候选编号不同），计入 `FeedSlotAudit.duplicate_observation_count`，重复副本在掩码阶段剔除且只入账一次。

## 4. HTTP 接口契约

- `GET /healthz` -> `200 {"status":"ok","service":"feedhorn_pol_rnk","active_rule_generation":...,"ledger_version":...}`
- `GET /routes` -> `200 {"routes":[...]}`
- `POST /radio/rank/align` -> 请求体包含 `batch_id`、`commit_key`、`batch_size`、`mode`、`tasks`、`candidates`；返回活跃候选数、屏蔽/裁剪计数、RFI 隔离计数、有效候选数 `eligible_candidates`、保底放回数 `fallback_preserved_candidates`、统计矩摘要、账本版本、NDCG@5 与按任务排序后的候选列表（不含有效权重为 0 的隔离馈源）。
- `GET /radio/ledger` -> 返回当前激活规则、提交与撤回统计、检查点总数及最近提交记录。
- `POST /radio/shards/retract` -> 请求体 `{"shard_id":"...","reason":"..."}`；返回受影响提交列表及恢复后的检查点与版本号。
- `POST /radio/rules` -> 请求体 `{"rule_generation":"...","reset_weights":[...],"reset_bias":"..."}`；返回新代次状态及已清空累积态计数 `purge_count`。

## 5. 演进兼容契约（Phase 2 预留）

- 候选特征字典反序列化 (`FeedCandidate.from_mapping`) 对未识别的扩展遥测字段保持向后容错，便于后续接入仰角、大气透射率与斯托克斯交叉项。
- `weight_checkpoints` 已保留递增主键 `checkpoint_id` 与来源 `commit_key`，后续可直接用于增量只读同步与跨站点审计回放。
