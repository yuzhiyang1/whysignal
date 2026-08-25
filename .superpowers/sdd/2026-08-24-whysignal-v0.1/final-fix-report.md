# WhySignal v0.1 final fix report

## 结论

- 修复基线：`c9bf482`
- 分支：`codex/whysignal-v0.1`
- 修复范围：final review 的 A–H；未修改任何旧 migration，只新增 `20260824_0008_post_decision_evidence.py`
- 最终状态：Critical、Important、Minor 均已关闭；没有已知未关闭 review finding
- 提交：本报告与实现使用同一 scoped commit，提交信息为 `fix: close WhySignal final review findings`；提交后范围为 `c9bf482..HEAD`
- 禁止动作：未 push、未 merge、未 tag

## RED 证据与修复闭环

本轮先以 mutation/真实 PostgreSQL 测试暴露旧行为，再实现修复：

1. 事件时间语义：旧实现把 scheduled slot 与可见性 `as_of` 混用；四端点 `observed_at=slot+1/2/3/4ms` 会把已闭合槽误判成未来。新增 cutoff mutation 后验证 wall clock 之后的重复 PRICE 不可见；进一步增加四端点略早于 scheduled slot 的反向用例，RED 时 job 在 feature 阶段失败，分离 slot/cutoff 后通过。
2. 原子快照：旧 writer 逐行短事务，不具备 0/4 原子性。新增第 1～4 次 insert 故障、deferred FK commit 故障、相同/冲突内容并发测试；RED 后改为单事务固定顺序写四行，失败用独立事务记录 gap。
3. Semantica fencing：阻塞 `to_thread` 超过 timeout 或被取消时，旧等待逻辑会释放 lease，而同步线程仍可能继续写。新增 timeout、CancelledError、takeover 和 stable side effect 测试；另以 `heartbeat_enabled=False` 做 mutation，RED 路径实际暴露 lease 过期争用，修复后 Semantica settle 路径强制 heartbeat。
4. 受限 replay API：旧 `/api/replays` 为 404。新增空 body 成功、重复/并发一致、body 路径/DB URL/证据路径/标的注入、query 注入与 OpenAPI 安全测试；query mutation 初始返回 409 而非拒绝，修复后稳定 422 且不回显输入。
5. 实时评估：旧 `EvaluationService` 绑定 `ReplayDataset`。新增真实 PG live collector→investigation→NOTIFIED→due evaluation→EVALUATED 用例；对 Candidate 的 instrument 与 window_end 分别做 JSONB mutation，两次均在 Outcome 写入前以 `EVALUATION_CANDIDATE_BINDING_INVALID` 失败关闭。
6. 事后来源：新增真实 Semantica UserFeedback 重启测试，RED 时 lineage metadata 缺少 `feedback_type`；修复后 Outcome/UserFeedback 均为可读取 root。Semantica 首次失败时，PG feedback/outbox 保留 PENDING，重启恢复后转 RECORDED 且不重复。
7. 证据 API fail-closed：人为构造 `RECORDED` 但缺少 `evidence_ref` 的 outbox，RED 时 API 静默忽略并返回 200；修复后稳定返回 `EVIDENCE_INTEGRITY_FAILED`。没有 AgentDecision 的 feedback mutation 初始错误创建永久 PENDING 事实，修复后 409 且 PG feedback/outbox 均为 0。
8. 数值与 webhook：NaN、正负 Infinity、非正 price/volume/OI mutation 在旧边界被接受；修复后 live/replay 一致拒绝并写 `COLLECTION_GAP`，funding 保留有限负数/零。Feishu 空 token、额外 path、编码斜杠、非 443 端口和非 ASCII token 均拒绝。

一次中间验证曾错误地并行运行三个共享同一测试库的 pytest 进程，fixture 互相 `TRUNCATE` 导致 FK、404 和窗口缺口假失败。停止并行、严格串行重跑后相关套件及最终全量全部通过；该结果未被计入产品缺陷。

## 设计与实现

### A. Scheduled slot 与数据 cutoff

- `collection_slot_at` 只负责计划窗口的闭区间与完整槽位集合。
- `MarketSnapshot.data_available_at()` 返回 PRICE、VOLUME_24H、OPEN_INTEREST、FUNDING_RATE 四组件最大 `observed_at`。
- PG 查询以 `window_start/window_end` 限制 scheduled slot，以独立 `as_of` 限制 `observed_at`；不再用 cutoff 二次裁剪 scheduled slot。
- Feature、Rule、Investigation 使用稳定事件 cutoff，绝不以采集完成 wall clock 放宽可见性。
- replay 继续要求 `observed_at <= collection_slot_at <= replay as_of`，保持严格历史边界。

### B. 原子 observation snapshot

- `MarketObservationWriter` 收窄为 `write_snapshot` 与 `write_gap`。
- `TransactionalMarketObservationWriter.write_snapshot` 在一个 PG 事务中固定写四组件，只可能提交 0 或 4 行。
- 任意 insert/commit/冲突失败自动回滚；`write_gap` 使用全新短事务，不能复用失败 session。
- 相同内容重试收敛为四行；竞争写入内容不同则稳定抛幂等冲突，不会形成混合快照。

### C. Semantica timeout/cancellation fencing

- Semantica `to_thread` 边界在 timeout/cancellation 后继续等待同步调用真实 settle，期间保持 lease heartbeat。
- Semantica 路径强制 heartbeat，测试用普通 heartbeat 开关不能关闭该安全属性。
- settle 后才记录 pending/释放当前 owner+epoch；恢复依赖稳定实体 ID，对已发生副作用做幂等对账。
- `SemanticaAdapter` 的 mutation、read 与 flush 使用同一可重入锁串行化。
- scheduler shutdown 先停止接收任务并等待所有 active job，之后才执行 flush。

### D. 受限 `POST /api/replays`

- 请求体模型为空且 `extra=forbid`，query 也必须为空。
- 路径固定为仓库 bundled `data/demo/btc_short_crowding.json`；DB 与 Semantica 只取应用 Settings/依赖。
- 请求不能指定文件路径、数据库 URL、证据路径、instrument 或规则。
- 应用内 replay lock 串行化并发请求；PG/Semantica 业务幂等键保证重复报告稳定。
- HTTP 错误只返回稳定 code/message，不回显内部路径、连接或注入值。

### E. 实时到期评估

- `EvaluationService` 只依赖 PG signal、SignalCandidate EvidenceRef、investigation evidence plan 与 PG observations，不再接收 `ReplayDataset`。
- `signals.evaluation_due_at` 固化为持久化事实；仅 `evaluation_due_at <= evaluation_as_of` 才执行。
- Outcome 价格窗口必须按 5 分钟槽完整覆盖 `signal.window_end..evaluation_due_at`，instrument/rule/window/candidate ref 必须逐字段一致。
- worker 每轮原子采集后先恢复 post-decision outbox，再执行 due evaluation，然后才计算本轮 Feature/Rule。
- Outcome 与 outbox 在同一 PG 事务提交；Semantica 恢复完成后才推进 `EVALUATED`。

### F. Outcome/UserFeedback provenance

- `EvidenceKind`、领域模型和 `EvidencePort` 增加 `UserFeedback`；其唯一父实体为 `AgentDecision`。
- Outcome 与 Feedback 都使用 PG-first 不可变 outbox、lease owner、epoch、expiry、status 与稳定 EvidenceRef。
- feedback API 只有在 AgentDecision 已完成时才保存事实；返回 `evidence_status=PENDING|RECORDED`，PENDING 不虚称证据已完成。
- evidence API 组合 AgentDecision 上游、Outcome 与全部 Feedback roots；任一 pending、缺失 ref、类型不匹配、重复 root 或完整性失败都 fail-closed。
- Web 时间线识别 Outcome/UserFeedback，并展示真实 direction/return、feedback type/comment metadata；详情页展示 Outcome 指标与证据状态。

### G/H. 小项与不回归

- OKX/live 与 replay 都拒绝非有限数值；price、volume、OI 必须大于 0，funding 可为有限负数或零。
- candidate lock 改为固定 64 条 SHA-256 stripes，避免按历史候选永久增长。
- Feishu URL 仅允许官方域名、HTTPS 默认端口或显式 443、精确单段非空 ASCII token；query/fragment/userinfo/编码斜杠均拒绝，既有 secret redaction 保留。
- UNKNOWN notification、HMAC cursor、12-slot deterministic replay、README replay-before-API 顺序、CI/Compose 文件和无交易能力 OpenAPI 均未回归。

## Migration 0008

`migrations/versions/20260824_0008_post_decision_evidence.py`：

- 新增并回填 `signals.evaluation_due_at = window_end + 25 minutes`，随后设置 NOT NULL、时间约束与 due index。
- 新增 `post_decision_evidence_outbox`：稳定 aggregate 唯一键、不可变 payload、PENDING/RECORDED 状态、EvidenceRef、lease owner/epoch/expiry、错误类型与恢复索引。
- downgrade 只移除 0008 自身对象。
- `0001`～`0007` 均未修改；真实 Alembic 空库升级及约束 mutation 已包含在全量测试。

## 最终验证

| 门禁 | 结果 |
| --- | --- |
| `uv run pytest --cov=whysignal --cov-report=term-missing`（真实 PG `127.0.0.1:55432/whysignal_test_task7`） | `293 passed`，总覆盖率 `89%`，耗时 `278.90s` |
| Demo acceptance / deterministic replay / migration / API / contract | 已包含于上述 293 项，全绿 |
| `pnpm --dir web test -- --run` | `3 files / 13 tests passed` |
| `pnpm --dir web build` | TypeScript + Vite build 通过，75 modules transformed |
| `pnpm --dir web lint` | oxlint 通过 |
| `uv run ruff check .` | 通过 |
| `uv run mypy src` | 53 source files 无问题 |
| `uv lock --check` | 193 packages，lock 一致 |
| `git diff --check` | 通过；仅 Windows `LF will be replaced by CRLF` 提示，无 whitespace error |
| OpenAPI security probe | 仅 6 条业务路径，`order/trade/withdraw` 命中数为 0 |
| Docker / Compose | 本机 `DOCKER_CLI_NOT_FOUND`，未执行、未虚报 |

全量产生的 2544 条 warning 来自固定依赖 Semantica 0.6.5 的 `datetime.utcnow()` deprecation 与 rdflib `ConjunctiveGraph` deprecation；没有应用测试 warning 升级为失败。

## Remaining risks

1. Python 无法强杀已经进入 `asyncio.to_thread` 的同步 Semantica 调用。如果底层 SQLite/文件系统永久阻塞，系统会为了保持 fencing 持续 heartbeat，当前 worker 与 shutdown 也可能长期等待。README 已明确运维处置：诊断本地存储后重启，不通过提前释放 lease 引入并发副作用。
2. 当前环境缺少 Docker CLI，因此 Compose 启动链未在本机复验；CI/Compose 文件未被本轮修改，Python/Web/真实 PG 门禁已全部通过。

除以上已披露的环境/运行时固有限制外，没有未关闭的 Critical、Important 或 Minor 项。
