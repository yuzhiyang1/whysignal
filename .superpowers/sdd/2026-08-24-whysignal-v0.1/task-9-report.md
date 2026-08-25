# Task 9 报告：确定性历史回放与事后评估

## 状态

已完成 reviewer fix round 1。实现仍是内部历史回放服务，没有新增线上 `/api/replays`，全量 API 测试继续覆盖该路由不存在。

固定匿名合成演示的实际报告为：候选尝试 1、唯一接受候选 1、NOTIFIED 决策 1、SUPPRESSED 决策 0、重复尝试 0、引用正确率 100%、平均事件数据延迟 2.0000 秒、Fake Provider 调用 1、Outcome 1。该结果只描述本合成夹具的确定性执行，不代表真实 BTC 历史、预测能力或投资表现。

## 实现

- `EvidenceKind.OUTCOME`、`EvidenceOutcome`、`EvidencePort.record_outcome` 和真实 `SemanticaAdapter` 把 Outcome 建模为一等 evidence entity；实体包含稳定 ref、PostgreSQL outcome/signal identity、`evaluation_as_of`、`evaluation_due_at`、方向、精确 Decimal 指标和 `outcome.v1` 版本。
- Outcome 的直接 `wasDerivedFrom` 来源是唯一 SignalCandidate 与实际参加计算的 6 个 PRICE Observation。Semantica 以 Outcome evaluation activity 和 evaluation-service agent 保存生成语义；重启后仍可解析完整 lineage 和 metadata。
- PostgreSQL Outcome 使用确定性 UUIDv5；其 JSONB 快照保存完整 Outcome EvidenceRef、Candidate EvidenceRef 与评估 Observation refs。Semantica metadata 反向保存 PG `outcome_id`、`signal_id`，形成双向关联，不修改旧 migration。
- `EvaluationService` 先检查 embargo，再从真实 PostgreSQL observation window 读取、验证 6 个完整槽位并计算；不再直接从夹具对象计算 Outcome。Semantica 写失败不会创建 PG Outcome 或把 Signal 转为 EVALUATED；同一状态重试可幂等完成。
- `duplicate_count` 来自每次真实规则命中的既有 `ShortCrowdingResult.idempotency_key` 执行事件。报告同时给出 `candidate_attempt_count`、`unique_accepted_candidate_count` 和 machine-readable 定义；主夹具实际只有一次尝试，因此重复数仍为 brief 要求的 0。
- `notification_count_definition = NOTIFIED_DECISION_COUNT` 明确该数是调查决策数，不表示 webhook delivery。
- 引用正确率对模型实际引用去重后，逐项校验 PG 稳定引用、`occurred_at <= as_of`、真实 Semantica integrity 和可解析 root lineage。

## TDD 与 mutation probes

### RED：Outcome evidence contract

先新增 Semantica Outcome 重启/lineage 契约测试，得到：

```text
ImportError: cannot import name 'EvidenceOutcome'
```

实现领域模型、port 和 adapter 后，真实 Semantica restart、直接来源关系、metadata 和稳定幂等 ref 均为 GREEN。随后增加 source tamper probe：直接篡改真实 Semantica SQLite 的 `source_document`，`verify_integrity` 返回失败，幂等重试也 fail closed。

### RED：embargo 后双存储关联

在既有 `00:54:59Z` / `00:55:00Z` 测试中先要求 PG 快照包含 `outcome_evidence_ref`，初始失败为缺少该键。实现后验证：到期前 PG Outcome 和 Semantica Outcome 都为 0；恰到期后两者都为 1，Semantica 重启可从 Outcome 解析 1 个 Candidate 和 6 个直接 PRICE Observation。

故障注入测试让真实 adapter 在 `record_outcome` 阶段失败：PG Outcome 保持 0，Signal 保持 NOTIFIED，且没有 Outcome entity；恢复 adapter 后在同一 PG/Semantica 状态重试成功，双存储各有且仅有 1 个 Outcome。

### RED：统计与引用 mutation probes

先新增重复统计与引用计算测试，得到：

```text
ImportError: cannot import name 'summarize_candidate_attempts'
ImportError: cannot import name 'calculate_citation_correctness'
```

GREEN 后，输入 `A, A, B` 三次候选尝试得到 attempts=3、unique=2、duplicates=1；演示运行由实际一次命中计算为 duplicates=0，没有报告常量。

引用 probe 在真实 Semantica 中同时提供 1 个有效引用、1 个错误 content hash 引用、1 个未来时间引用和 1 个缺失引用，精确结果为 `25.0000%`。因此把实现 mutation 为固定 100 会直接失败。

### 指标路径 probes

- 第 7 个快照的事件观察时间固定为 `00:29:58Z`，候选边界为 `00:30:00Z`；平均延迟严格定义为 `candidate_as_of - FeatureResult.latest_observed_at`，精确断言 `2.0000` 秒，不使用 wall clock。
- 独立合成小场景提供 7 条边界内 COUNTER context，真实 Fake Provider 返回 SUPPRESS；精确断言 `suppressed_count=1`、`notification_count=0`，不改变 12 窗口主演示。
- Outcome 精确断言 `direction=DOWN`、`realized_return_pct=-1.4925`、`max_abs_move_pct=1.4925`；JSON 序列化仍为 Decimal 字符串，不经过 float 报告边界。
- 测试递归遍历序列化报告所有层级的 key，大小写无关禁止任何包含 `accuracy` 的命名。

## 演示数据 schema

`data/demo/btc_short_crowding.json` 顶层字段：

- `dataset_id`：稳定演示数据版本。
- `data_classification`：固定为 `SYNTHETIC_DEMO`。
- `disclaimer`：明确匿名合成、不是真实 BTC 历史、不代表预测准确率、不构成投资建议。
- `instrument`、`interval_minutes`、`candidate_as_of`、`evaluation_window_minutes`。
- `rule_config`：固定 `short_crowding.v1` 和 `UNVALIDATED_DEMO_DEFAULT` 阈值。
- `snapshots`：恰好 12 个严格递增、无重复、间隔五分钟的完整快照；Decimal 均用 JSON 字符串。第 7 个快照 `observed_at` 比 collection slot 早 2 秒，用于确定性非零延迟。
- `contexts`：一条候选边界前的合成支持上下文和一条边界后的合成未来上下文。

第 1 至第 7 个快照覆盖唯一完整 30 分钟候选窗口且第 7 个窗口唯一命中。第 8 至第 12 个快照不进入 Feature、Rule 或 Investigator，只在 embargo 满足后由 Evaluation Service 写入并读取。

## 确定性、统计定义与 Outcome provenance graph

```text
PG SignalCandidate EvidenceRef ─┐
                               ├─ wasDerivedFrom ─> Semantica Outcome
PG PRICE Observation x 6 ──────┘                       │
                                                      ├─ metadata -> PG signal_id/outcome_id
PG signal_outcomes.snapshot <─ stable Outcome ref ────┘
```

- 两次运行先清空真实测试库，并分别使用独立 Semantica SQLite/ContextGraph/FAISS 状态；完整 `ReplayReport.model_dump_json().encode("utf-8")` byte-identical。
- 候选 identity 使用现有 `ShortCrowdingResult.idempotency_key`，其领域定义由 `instrument + rule_version + window_start` 生成。`duplicate_count = attempt_count - unique_accepted_count`。
- `notification_count` 是 `SignalStatus.NOTIFIED` 决策数；不是通知尝试、HTTP 请求或 webhook delivery 数。
- Outcome 的所有计算在 Decimal 域量化到四位；旧表 Float 列只在仓储边界转换，规范值同时以 JSONB 字符串和 Semantica metadata 字符串保存。
- 报告不包含随机主键、`created_at` 或 wall clock；稳定 Outcome ref 和确定性 PG Outcome UUID 在隔离运行之间一致。

## `as_of` threat model

| 风险 | 约束与证据 |
| --- | --- |
| 未来行情进入 Feature/Rule | 候选阶段同时过滤 `collection_slot_at <= candidate_as_of` 和 `observed_at <= candidate_as_of`，只先持久化前 7 个快照；Feature Engine 继续拒绝未来槽和未来组件。 |
| PostgreSQL 中已有未来数据被调查重读 | `SignalInvestigationService` 通过 `MarketObservationRepository.list_window(..., as_of=...)` 重建 Feature，并要求与传入结果逐字段一致。 |
| 未来上下文进入模型 | ContextSource 按 `occurred_at <= as_of` 过滤；调查请求再次拒绝未来 evidence。Fake Provider 审计的未来证据数为 0。 |
| 后五个快照生成新候选 | 后续快照只在调查结束且 evaluation embargo 到期后写入；最终只有一个 `DerivedFeatureRecord`，其 `window_end` 固定为第 7 个快照。 |
| 提前计算或暴露 Outcome | Evaluation Service 在任何结果读取前检查 `evaluation_due_at <= evaluation_as_of`；领域模型和 PG repository 再次拒绝提前结果。到期前 PG/Semantica Outcome 都为 0。 |
| Outcome 引用未来或不完整窗口 | PG 查询同时使用 `window_end` 与 `as_of`，并精确校验 6 个五分钟 PRICE 槽位；Semantica adapter 拒绝晚于 evaluation_as_of 的来源 ref。 |
| evidence 部分成功被当成业务成功 | Semantica Outcome 成功且 flush 后才在单个 PG 事务写 Outcome 并转换 EVALUATED；任一步抛错都不返回成功报告。Semantica 写失败故障测试证明 PG 不进入成功终态，同一状态可幂等重试。 |
| 引用缺失、篡改或越过时间边界 | 计分同时检查 PG 引用存在、事件时间、Semantica integrity 与 root lineage；负例比例精确为 25%。 |
| wall clock 造成报告漂移 | wall clock 只留在既有租约和数据库审计列，不参与报告时间、延迟、ID、排序或 Outcome 数值。 |

## 验证命令

环境：`postgresql+asyncpg://postgres@127.0.0.1:55432/whysignal_test_task7`，符合现有 `WHYSIGNAL_TEST_DATABASE_URL` 的 55432 端口和 `whysignal_test*` 数据库防误连约定；Semantica 使用真实 SQLite、ContextGraph 和 FAISS 状态。

```text
python -m pytest tests/unit/test_replay_as_of.py tests/integration/test_demo_replay.py tests/contract/test_semantica_provenance.py -q
20 passed, 858 warnings in 69.03s

python -m pytest -q
245 passed, 2238 warnings in 204.84s

python -m ruff check src tests
All checks passed!

python -m mypy src
Success: no issues found in 51 source files

git diff --check
PASS（仅 Git 的 LF/CRLF working-copy 提示，无 whitespace error）
```

## Commit

- 原 Task 9 实现：`94dfa9823321efc02a148149a49ba5811cbac538`。
- Fix round 1 实现与测试：`579f5ee99577fb2585667ff802b63cfb1476a6c4`（`fix: harden replay outcome provenance`）。

## 已知风险

- PostgreSQL 与 Semantica 是两个独立事实库，没有跨库原子提交。当前顺序保证不会先返回不完整业务成功，并用稳定 identity/idempotency key 支持重试；若 Semantica 已成功而随后发生 PG commit 级故障，可能短暂存在不可从 PG 发现的 Semantica Outcome，调用重试会按同一 ref 补齐 PG。后续生产化可引入显式 outbox/reconciliation 状态机。
- Semantica 0.6.5 仍产生 `datetime.utcnow()` 弃用警告，rdflib 仍产生 `ConjunctiveGraph` 弃用警告；均来自固定上游依赖。
- `run_replay` 仍要求调用方提供隔离 PG 和 Semantica 路径。本测试通过专用 `whysignal_test` 库清理和独立 Semantica 目录证明确定性，不应把该内部工具直接暴露为线上 route。
- 旧 `signal_outcomes` 百分比列仍是 Float；本轮遵循“不改旧 migration”，精确规范值保存在 JSONB 和 Semantica metadata，报告只从规范字符串恢复 Decimal。
