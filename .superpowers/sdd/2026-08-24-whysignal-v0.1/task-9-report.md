# Task 9 报告：确定性历史回放与事后评估

## 状态

已完成。实现范围是内部历史回放服务，不新增线上 `/api/replays`；全量 API 测试继续验证该路由返回 404。

演示结果只代表固定匿名合成数据上的确定性执行：候选 1、通知决策 1、压制 0、重复 0、引用正确率 100%、平均数据延迟 0 秒、Fake Provider 调用 1、Outcome 1。没有计算或声明预测准确率。

## 实现

- 新增 `whysignal.replay.models`：严格校验回放请求、12 个五分钟快照、合成数据标识、报告和 Outcome。
- 新增 `run_replay(request)`：按候选事件时间先写入 7 个可见快照，复用 `FeatureEngine`、`ShortCrowdingRule`、`SignalInvestigationService`、`Investigator`、`FakeInvestigationProvider`、真实 PostgreSQL 仓储和 `SemanticaAdapter`。
- 新增 `EvaluationService`：仅在 `evaluation_due_at <= evaluation_as_of` 时读取候选后的五个快照，计算实际方向、收益和最大绝对波动，并与信号 `EVALUATED` 状态在同一 PostgreSQL 事务内持久化。
- 新增 `SignalOutcomeRepository`，复用既有 `signal_outcomes` 表和状态机；没有修改旧 migration。
- `MarketObservationRepository.get_or_create` 仅增加可选 `record_id`。线上调用仍使用默认 UUID；回放以 UUIDv5 固定 observation ID，使真实 Semantica EvidenceRef 在隔离运行之间稳定。
- `FakeInvestigationProvider.calls` 保存真实请求的只读审计视图；报告记录候选键、`as_of`、EvidenceRef、市场快照数、最晚证据时间和未来证据数。

## TDD 证据

### RED 1：`as_of` 边界

先新增 `test_replay_hides_future_snapshots_from_feature_rule_and_investigator`。

```text
ModuleNotFoundError: No module named 'whysignal.replay'
```

GREEN：实现最小回放链路后，真实 PostgreSQL 与 Semantica 用例 `1 passed`。Provider 请求只包含 7 个候选期快照，`latest_evidence_at = 2026-08-01T00:30:00Z`，未来证据数为 0。

### RED 2：Outcome embargo

再新增 `test_outcome_is_embargoed_until_evaluation_due_at`。

```text
assert at_due.evaluated_outcome_count == 1
E assert 0 == 1
```

GREEN：实现 Evaluation Service 与 Outcome 仓储后，两条单元边界用例 `2 passed`。`00:54:59Z` 无 Outcome；`00:55:00Z` 恰到期后写入 1 条 Outcome，并转换为 `EVALUATED`。

### RED 3：隔离运行确定性

最后新增真实演示集成测试。第一次 RED 在报告字节索引 776 发现差异，定位为 PostgreSQL 随机 observation UUID 导致 EvidenceRef 漂移。

GREEN：仅回放写入使用稳定 UUIDv5 后，定向套件结果：

```text
3 passed, 432 warnings in 40.41s
```

两次运行分别使用清空后的同一专用测试库和不同 Semantica 目录，`ReplayReport.model_dump_json().encode("utf-8")` 逐字节相同。

## 演示数据 schema

`data/demo/btc_short_crowding.json` 顶层字段：

- `dataset_id`：稳定演示数据版本。
- `data_classification`：固定为 `SYNTHETIC_DEMO`。
- `disclaimer`：明确说明匿名合成、不是真实 BTC 历史、不代表预测准确率、不构成投资建议。
- `instrument`、`interval_minutes`、`candidate_as_of`、`evaluation_window_minutes`。
- `rule_config`：固定 `short_crowding.v1` 和 `UNVALIDATED_DEMO_DEFAULT` 阈值。
- `snapshots`：恰好 12 个严格递增、无重复、间隔五分钟的完整快照；Decimal 均以 JSON 字符串表达。
- `contexts`：一条候选边界前的合成支持上下文和一条边界后的合成未来上下文。

第 1 至第 7 个快照覆盖唯一完整 30 分钟候选窗口，第 7 个窗口命中规则。第 8 至第 12 个快照在调查结束且评估到期前不会写入，之后只由 Evaluation Service 用于 Outcome。

## 确定性与统计定义

- 报告不包含随机数据库主键、`created_at` 或 wall clock。
- `average_latency_seconds` 定义为候选 `as_of - FeatureResult.latest_observed_at`，只使用事件时间并在 Decimal 域量化到四位小数。
- `duplicate_count` 定义为：同一次隔离回放中，除首次命中外再次出现相同 `instrument + rule_version + window_start` 候选键的次数。本夹具只有一个候选窗口，因此为 0；不同隔离运行不互相计为重复。
- `citation_correctness_pct` 对模型实际引用去重后，逐个从 PostgreSQL `evidence_refs` 恢复领域引用，再调用真实 `SemanticaAdapter.verify_integrity` 和 `get_lineage`；本夹具全部可解析，为 100%。
- Outcome 计算始终使用 Decimal；既有表的 Float 列只在仓储边界转换，规范四位小数同时以字符串保存在 JSONB 快照中，报告从快照恢复 Decimal。
- 两次隔离运行的候选数、通知数、压制数、重复数、引用正确率、延迟、Fake Provider 调用审计和 Outcome 值完全一致。

## `as_of` 威胁模型

| 风险 | 约束与证据 |
| --- | --- |
| 未来行情进入 Feature/Rule | 候选阶段同时过滤 `collection_slot_at <= candidate_as_of` 和 `observed_at <= candidate_as_of`，并且只先持久化前 7 个快照；Feature Engine 自身继续拒绝未来槽和未来组件。 |
| PostgreSQL 中已有未来数据被调查重读 | `SignalInvestigationService` 继续通过 `MarketObservationRepository.list_window(..., as_of=...)` 重建 Feature，并要求与传入结果逐字段一致。 |
| 未来上下文进入模型 | 回放 ContextSource 先按 `occurred_at <= as_of` 过滤；调查服务和 `InvestigationRequest` 再次拒绝未来证据。Provider 审计显示未来证据数为 0。 |
| 后续五个快照被规则使用 | 后续快照仅在调查完成且 `evaluation_as_of` 到期后写入；数据库最终只有一个 `DerivedFeatureRecord`，其 `window_end` 为第 7 个快照时间。 |
| 提前写 Outcome | Evaluation Service 在任何后续数据持久化前先检查 `evaluation_due_at <= evaluation_as_of`；到期前数据库 Outcome 数为 0。仓储再次拒绝 `evaluated_at < evaluation_window_end`。 |
| wall clock 造成报告漂移 | wall clock 只留在既有调查租约和数据库审计列中，不参与报告时间、延迟、ID、排序或 Outcome 数值。 |

## 验证命令

测试环境：`postgresql+asyncpg://postgres@127.0.0.1:55432/whysignal_test_task7`，数据库名和端口符合现有 `WHYSIGNAL_TEST_DATABASE_URL` 防误连约定；Semantica 使用每次独立临时目录中的真实 SQLite、ContextGraph 和 FAISS 状态。

```text
uv run pytest tests/unit/test_replay_as_of.py tests/integration/test_demo_replay.py -q
3 passed, 432 warnings in 40.41s

uv run pytest -q
239 passed, 1887 warnings in 166.72s

uv run ruff check src tests
All checks passed!

uv run mypy src
Success: no issues found in 51 source files

git diff --check
PASS
```

## Commit

- 实现提交：`94dfa9823321efc02a148149a49ba5811cbac538`（`feat: add deterministic historical replay`）。

## 已知风险

- Semantica 0.6.5 在全量测试中产生 `datetime.utcnow()` 弃用警告，另有 rdflib `ConjunctiveGraph` 弃用警告；均来自固定上游依赖，不影响本次结果，但升级前必须重跑现有契约测试。
- `run_replay` 会写入请求指定的 PostgreSQL 与 Semantica 路径；调用方必须提供隔离状态。本任务的两次确定性验证均先清空专用 `whysignal_test` 业务表，并使用不同 Semantica 目录。
- 关系表的 Outcome 百分比列是既有 Float schema；本任务没有修改 migration，而是在 Decimal 计算后仅于仓储边界转换，并以 JSONB 字符串快照保留规范值。
