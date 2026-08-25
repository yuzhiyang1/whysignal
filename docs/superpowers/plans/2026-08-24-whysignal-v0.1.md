# WhySignal v0.1 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 交付一个可本地演示、可追溯、不会自动交易的 BTC 市场信号观察 Agent，完整跑通“公开行情 → 确定性候选规则 → Agent 调查 → Semantica 依据链 → Web/飞书通知 → 用户反馈 → 历史评估”。

**Architecture:** 后端采用模块化单体。PostgreSQL 保存业务事实和时间序列，Semantica 保存决策价值对象的来源、派生关系和决策上下文；所有 Semantica 调用收口到 `EvidencePort`。规则引擎只做确定性判断，LLM 只调查候选事件且输出结构化结果。React Web 通过 FastAPI REST API 展示信号及依据链。

**Tech Stack:** Python 3.12、FastAPI、SQLAlchemy 2、Alembic、PostgreSQL 16、Semantica 0.6.5、Pydantic 2、httpx、APScheduler、OpenAI-compatible API、pytest、mypy、ruff、React 19、TypeScript、Vite、TanStack Query、Vitest、Docker Compose、GitHub Actions。

**Spec:** `docs/superpowers/specs/2026-08-24-whysignal-design.md`

## Global Constraints

- 只接入 OKX 公共行情接口；代码、配置和页面中不得出现下单、账户、提现能力。
- 只支持 `BTC-USDT-SWAP`，规则输出只能是“候选观察信号”，不得输出买卖建议。
- 时间统一保存为 UTC aware datetime；API 使用 ISO 8601 `Z` 格式。
- 所有业务写入使用幂等键；重试不得制造重复候选或重复通知。
- 历史回放的所有查询必须显式接收 `as_of`，禁止读取未来数据。
- Fake Provider 与固定行情夹具必须能够在无网络、无真实模型、无飞书时完成演示和 CI。
- 新增 Python 公共类、协议和复杂业务方法写简洁中文 docstring；注释解释业务约束，不复述代码。
- 每个任务按 Red → Green → Refactor 执行；不得先写实现再补测试。
- 每个任务的提交命令仅在用户已明确授权 Git 提交后执行；否则保留为未提交改动并报告。

## Target File Structure

```text
whysignal/
├── .env.example
├── .github/workflows/ci.yml
├── .gitignore
├── .python-version
├── README.md
├── compose.yaml
├── pyproject.toml
├── uv.lock
├── alembic.ini
├── migrations/
│   ├── env.py
│   └── versions/20260824_0001_initial.py
├── data/
│   ├── demo/btc_short_crowding.json
│   └── semantica/.gitkeep
├── src/whysignal/
│   ├── __init__.py
│   ├── main.py
│   ├── config.py
│   ├── api/{dependencies.py,health.py,signals.py,replay.py}
│   ├── agent/{models.py,ports.py,fake_provider.py,openai_provider.py,investigator.py}
│   ├── evidence/{models.py,port.py,semantica_adapter.py,service.py}
│   ├── features/{models.py,engine.py}
│   ├── market/{models.py,ports.py,okx_client.py,collector.py}
│   ├── notifications/{models.py,ports.py,feishu_webhook.py,service.py}
│   ├── persistence/{base.py,models.py,session.py,repositories.py}
│   ├── replay/{models.py,service.py}
│   ├── rules/{models.py,short_crowding.py}
│   ├── signals/{models.py,state_machine.py,service.py}
│   └── worker/{jobs.py,scheduler.py}
├── tests/
│   ├── api/
│   ├── contract/
│   ├── integration/
│   ├── unit/
│   └── fixtures/okx/
└── web/
    ├── package.json
    ├── pnpm-lock.yaml
    ├── vite.config.ts
    └── src/
        ├── api/client.ts
        ├── components/{EvidenceTimeline.tsx,FeedbackButtons.tsx,SignalCard.tsx}
        ├── pages/{SignalDetailPage.tsx,SignalListPage.tsx}
        ├── test/setup.ts
        ├── App.tsx
        └── main.tsx
```

## Task 1: 建立可测试的后端骨架

**Files:**

- Create: `.python-version`, `.gitignore`, `.env.example`, `pyproject.toml`
- Create: `src/whysignal/__init__.py`, `src/whysignal/config.py`, `src/whysignal/main.py`
- Create: `src/whysignal/api/health.py`
- Test: `tests/unit/test_config.py`, `tests/api/test_health.py`

- [ ] **Step 1: 初始化 Python 3.12 与项目依赖**

```powershell
uv python install 3.12
uv init --python 3.12 --package
uv add fastapi "uvicorn[standard]" "pydantic-settings" sqlalchemy alembic asyncpg httpx apscheduler semantica==0.6.5 openai
uv add --dev pytest pytest-asyncio pytest-cov respx mypy ruff
```

在 `pyproject.toml` 固定 `requires-python = ">=3.12,<3.13"`，配置 `ruff`、`mypy` 和 `pytest`。`.env.example` 只提供无秘密的默认项：数据库 URL、演示模式、模型基址、模型名、飞书 webhook 空值、Semantica 路径。

- [ ] **Step 2: 先写配置失败测试**

```python
def test_settings_rejects_private_okx_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OKX_API_KEY", "must-not-exist")

    with pytest.raises(ValidationError, match="不接受 OKX 私有凭证"):
        Settings()
```

同时测试默认 instrument 为 `BTC-USDT-SWAP`、默认模式为 demo、Semantica 路径位于 `./data/semantica/`。

- [ ] **Step 3: 运行失败测试**

Run: `uv run pytest tests/unit/test_config.py -q`

Expected: FAIL，因为 `Settings` 尚不存在。

- [ ] **Step 4: 实现严格配置与应用工厂**

`Settings` 使用 `extra="forbid"`，增加 `@model_validator(mode="before")`，发现任何 `OKX_API_KEY`、`OKX_SECRET_KEY`、`OKX_PASSPHRASE` 即拒绝启动。应用入口使用 `create_app(settings: Settings | None = None) -> FastAPI`，健康接口返回版本、运行模式和依赖状态，不返回任何密钥。

- [ ] **Step 5: 增加并通过健康检查测试**

Run: `uv run pytest tests/unit/test_config.py tests/api/test_health.py -q`

Expected: PASS，`GET /api/health` 返回 200 和 `{"status":"ok","mode":"demo"}` 的稳定字段。

- [ ] **Step 6: 静态检查并提交**

Run: `uv run ruff check .; uv run mypy src`

Commit: `git add .python-version .gitignore .env.example pyproject.toml uv.lock src tests && git commit -m "chore: bootstrap WhySignal backend"`

## Task 2: 先通过 Semantica 持久化契约门槛

**Files:**

- Create: `src/whysignal/evidence/models.py`, `src/whysignal/evidence/port.py`
- Create: `src/whysignal/evidence/semantica_adapter.py`, `src/whysignal/evidence/service.py`
- Test: `tests/contract/test_semantica_provenance.py`, `tests/contract/test_semantica_decision_state.py`

- [ ] **Step 1: 定义不泄漏 Semantica 类型的端口**

```python
class EvidencePort(Protocol):
    def record_observation(self, observation: EvidenceObservation) -> EvidenceRef: ...
    def record_derivation(self, feature: EvidenceFeature, source_refs: Sequence[EvidenceRef]) -> EvidenceRef: ...
    def record_decision(self, decision: EvidenceDecision, used_refs: Sequence[EvidenceRef]) -> EvidenceRef: ...
    def get_lineage(self, ref: EvidenceRef) -> EvidenceLineage: ...
    def verify_integrity(self, ref: EvidenceRef) -> IntegrityResult: ...
    def export_bundle(self, root_ref: EvidenceRef, output: Path, format: ExportFormat) -> Path: ...
    def flush(self) -> None: ...
```

领域模型只保存稳定字符串 ID、时间、哈希、类型和元数据；不得把 Semantica 对象传入业务层。

- [ ] **Step 2: 写六项契约测试并确认失败**

测试使用 `tmp_path` 创建真实 SQLite provenance 文件和本地 decision state：

1. Observation 重启后可读取；
2. DerivedFeature 可追溯到 Observation；
3. AgentDecision 的 `used_refs` 完整；
4. adapter 关闭并重建后 lineage 不丢失；
5. 测试副本被篡改后完整性校验失败；
6. JSON 导出可由 `json.loads` 读取并包含根实体 ID。

Run: `uv run pytest tests/contract/test_semantica_provenance.py tests/contract/test_semantica_decision_state.py -q`

Expected: FAIL，因为 adapter 尚不存在。

- [ ] **Step 3: 用 Semantica 0.6.5 实现 adapter**

实现要求：

- `ProvenanceManager(storage_path=...)` 使用固定 SQLite 文件；
- `ContextGraph` 与 FAISS state 在 adapter 启动时加载、每次 decision 写入后原子保存；
- Observation、Feature、Decision 使用可重复生成的外部 ID；
- 将 Semantica 关系映射集中在一个私有方法，至少覆盖 `wasDerivedFrom`、`used`、`wasGeneratedBy`、`wasAttributedTo`；
- `flush()` 先写临时目录，再替换正式 state，避免半写状态；
- 如果 Semantica 0.6.5 某项没有稳定公开 API，在 `SemanticaAdapter` 内实现兼容层并用契约测试锁定行为，不把兼容逻辑泄漏到业务层。

- [ ] **Step 4: 验证重启、篡改与导出**

Run: `uv run pytest tests/contract -q`

Expected: 6 项契约全部 PASS；测试退出后临时目录可删除，没有后台线程残留。

- [ ] **Step 5: 记录真实 API 差异并提交**

在 `docs/semantica-contract.md` 写清已执行的 Semantica 版本、实际使用的 API、六项结果和已知限制。不得把失败项写成支持。

Commit: `git add src/whysignal/evidence tests/contract docs/semantica-contract.md && git commit -m "feat: establish Semantica evidence contract"`

## Task 3: 建立领域状态机与 PostgreSQL 持久化

**Files:**

- Create: `src/whysignal/persistence/base.py`, `session.py`, `models.py`, `repositories.py`
- Create: `src/whysignal/signals/models.py`, `state_machine.py`
- Create: `alembic.ini`, `migrations/env.py`, `migrations/versions/20260824_0001_initial.py`
- Test: `tests/unit/test_signal_state_machine.py`, `tests/integration/test_repositories.py`

- [ ] **Step 1: 写状态转换和幂等约束测试**

允许的转换只有：

```text
CANDIDATE -> INVESTIGATING
INVESTIGATING -> NOTIFIED | SUPPRESSED | INCONCLUSIVE
NOTIFIED | SUPPRESSED | INCONCLUSIVE -> EVALUATED
```

测试非法回退抛出 `InvalidSignalTransition`；同一 `(instrument, rule_version, window_start)` 只能存在一个 signal；同一 `(signal_id, channel)` 只能有一个成功通知。

- [ ] **Step 2: 运行失败测试**

Run: `uv run pytest tests/unit/test_signal_state_machine.py tests/integration/test_repositories.py -q`

Expected: FAIL，因为模型和仓储尚不存在。

- [ ] **Step 3: 实现模型与首个迁移**

表包括：`market_observations`、`derived_features`、`signals`、`evidence_refs`、`notification_attempts`、`user_feedback`、`signal_outcomes`。状态使用字符串枚举并通过数据库约束限制；JSON 字段只存结构化快照，不替代核心可查询列。

关键约束：

- `market_observations(source, instrument, observed_at, kind)` unique；
- `signals(idempotency_key)` unique；
- `notification_attempts(idempotency_key)` unique；
- `user_feedback(signal_id, feedback_type)` unique；
- 所有表包含 `created_at`，可变实体额外包含 `updated_at`。

- [ ] **Step 4: 在临时 PostgreSQL 上运行迁移与仓储测试**

Run: `uv run alembic upgrade head`

Run: `uv run pytest tests/unit/test_signal_state_machine.py tests/integration/test_repositories.py -q`

Expected: PASS，重复写入返回已有记录，不产生第二行。

- [ ] **Step 5: 提交**

Commit: `git add alembic.ini migrations src/whysignal/persistence src/whysignal/signals tests && git commit -m "feat: add signal domain and persistence"`

## Task 4: 采集并规范化 OKX 公共行情

**Files:**

- Create: `src/whysignal/market/models.py`, `ports.py`, `okx_client.py`, `collector.py`
- Create: `tests/fixtures/okx/{ticker.json,open_interest.json,funding_rate.json,error.json}`
- Test: `tests/contract/test_okx_client.py`, `tests/unit/test_market_collector.py`

- [ ] **Step 1: 用官方响应快照写解析契约测试**

为以下公共接口固定响应夹具：

- `/api/v5/market/ticker?instId=BTC-USDT-SWAP`
- `/api/v5/public/open-interest?instType=SWAP&instId=BTC-USDT-SWAP`
- `/api/v5/public/funding-rate?instId=BTC-USDT-SWAP`

测试字符串数值使用 `Decimal`，毫秒时间戳转为 UTC aware datetime，OKX `code != "0"`、空 `data`、instrument 不符都抛出可分类异常。

- [ ] **Step 2: 运行失败测试**

Run: `uv run pytest tests/contract/test_okx_client.py -q`

Expected: FAIL，因为 `OkxPublicMarketClient` 尚不存在。

- [ ] **Step 3: 实现只读客户端和采集器**

```python
class MarketDataPort(Protocol):
    async def fetch_snapshot(self, instrument: str, as_of: datetime) -> MarketSnapshot: ...
```

客户端固定 allowlist host 和 endpoint，不接收任意 URL；使用 httpx timeout 与有上限的指数退避。Collector 将同一采集周期的 price、volume、OI、funding 组成 `MarketSnapshot`，检查最大时间偏差和新鲜度，再幂等保存。

- [ ] **Step 4: 测试缺口和陈旧数据失败关闭**

测试任一字段缺失、时间戳超过 `max_staleness_seconds`、三次限流后仍失败时：保存采集缺口，不返回伪造快照，不触发规则。

Run: `uv run pytest tests/contract/test_okx_client.py tests/unit/test_market_collector.py -q`

Expected: PASS。

- [ ] **Step 5: 提交**

Commit: `git add src/whysignal/market tests/fixtures/okx tests/contract/test_okx_client.py tests/unit/test_market_collector.py && git commit -m "feat: collect OKX public market snapshots"`

## Task 5: 实现版本化指标与唯一候选规则

**Files:**

- Create: `src/whysignal/features/models.py`, `engine.py`
- Create: `src/whysignal/rules/models.py`, `short_crowding.py`
- Test: `tests/unit/test_feature_engine.py`, `tests/unit/test_short_crowding_rule.py`

- [ ] **Step 1: 写公式和边界测试**

`FeatureEngine.calculate(window, as_of)` 只读取 `observed_at <= as_of` 的完整快照，产生：

- `oi_change_pct = (latest_oi - first_oi) / first_oi * 100`
- `price_change_pct = (latest_price - first_price) / first_price * 100`
- `negative_funding_count`
- `realized_range_pct = (max_price - min_price) / first_price * 100`

测试零分母、缺口、未来数据、窗口不足均拒绝计算；Decimal 量化规则固定在测试中。

- [ ] **Step 2: 写候选规则测试**

```python
ShortCrowdingConfig(
    version="short_crowding.v1",
    validation_status="UNVALIDATED_DEMO_DEFAULT",
    window_minutes=30,
    min_oi_change_pct=Decimal("3.0"),
    max_price_change_pct=Decimal("1.0"),
    required_negative_funding_samples=3,
    max_staleness_seconds=420,
)
```

测试所有条件同时满足才命中；等于阈值的边界行为明确；缺失、陈旧、正 funding、价格已大涨均不产生候选。输出原因必须逐条件记录实际值、阈值和结果。

- [ ] **Step 3: 运行失败测试**

Run: `uv run pytest tests/unit/test_feature_engine.py tests/unit/test_short_crowding_rule.py -q`

Expected: FAIL。

- [ ] **Step 4: 实现纯函数引擎并写入依据引用**

Feature 和 Rule 不访问数据库、不调用网络、不调用 LLM。Service 层负责持久化，并依次调用 `EvidencePort.record_derivation()` 与候选依据记录。幂等键为 `sha256(instrument|rule_version|window_start_utc)`。

- [ ] **Step 5: 通过测试并提交**

Run: `uv run pytest tests/unit/test_feature_engine.py tests/unit/test_short_crowding_rule.py -q`

Commit: `git add src/whysignal/features src/whysignal/rules tests/unit && git commit -m "feat: detect deterministic short crowding candidates"`

## Task 6: 实现有约束的调查 Agent

**Files:**

- Create: `src/whysignal/agent/models.py`, `ports.py`, `fake_provider.py`, `openai_provider.py`, `investigator.py`
- Create: `src/whysignal/signals/service.py`
- Test: `tests/unit/test_investigator.py`, `tests/integration/test_signal_investigation.py`

- [ ] **Step 1: 定义严格输出 Schema 并写失败测试**

```python
class InvestigationResult(BaseModel):
    confirmed_facts: list[CitedClaim]
    supporting_evidence: list[CitedClaim]
    counter_evidence: list[CitedClaim]
    unknowns: list[str]
    explanation: str
    confidence: float = Field(ge=0, le=1)
    next_conditions: list[str]
    decision: Literal["NOTIFY", "SUPPRESS", "INCONCLUSIVE"]
```

每个 `CitedClaim` 至少一个可解析 `evidence_ref`。测试缺少 `counter_evidence`、引用不存在、把未来 outcome 当事实、出现“买入/卖出/稳赚”等禁用表达时验证失败。

- [ ] **Step 2: 实现 ModelPort 和确定性 Fake Provider**

```python
class InvestigationModelPort(Protocol):
    async def investigate(self, request: InvestigationRequest) -> InvestigationResult: ...
```

Fake Provider 根据固定输入生成固定字段和排序。OpenAI-compatible Provider 只传入 allowlist 证据包，使用结构化输出；外部文本包裹为不可信数据，不能参与系统指令。

- [ ] **Step 3: 实现调查编排和状态转换**

编排顺序固定：锁定候选 → `INVESTIGATING` → 加载截至 `as_of` 的依据 → 调用模型 → 验证引用与禁用表达 → 记录 AgentDecision → 保存 Semantica state → 转为终态。若模型超时/Schema 错误则 `INCONCLUSIVE`；若 Semantica 决策写入或 flush 失败，不得进入 `NOTIFIED`。

- [ ] **Step 4: 验证故障路径**

Run: `uv run pytest tests/unit/test_investigator.py tests/integration/test_signal_investigation.py -q`

Expected: 正常、模型超时、无反向证据、坏引用、Semantica 写失败五条路径全部 PASS。

- [ ] **Step 5: 提交**

Commit: `git add src/whysignal/agent src/whysignal/signals/service.py tests && git commit -m "feat: investigate candidates with cited evidence"`

## Task 7: 暴露 API、调度任务与幂等通知

**Files:**

- Create: `src/whysignal/api/dependencies.py`, `signals.py`, `replay.py`
- Create: `src/whysignal/notifications/models.py`, `ports.py`, `feishu_webhook.py`, `service.py`
- Create: `src/whysignal/worker/jobs.py`, `scheduler.py`
- Modify: `src/whysignal/main.py`
- Test: `tests/api/test_signals_api.py`, `tests/unit/test_notification_service.py`, `tests/integration/test_observation_job.py`

- [ ] **Step 1: 写 API 合约测试**

固定接口：

- `GET /api/signals?status=&cursor=&limit=`
- `GET /api/signals/{signal_id}`
- `GET /api/signals/{signal_id}/evidence`
- `POST /api/signals/{signal_id}/feedback`
- `POST /api/replays`

详情响应必须包含事实、支持证据、反向证据、未知项、confidence、next conditions、数据新鲜度、免责声明和 evidence URL。

- [ ] **Step 2: 写通知幂等测试**

站内信号是事实来源，飞书是可选投递渠道。测试首次成功、相同幂等键重试、飞书 500 后重试、未配置 webhook 四种情况；成功通知只能有一条记录，失败不影响 Web 查询。

- [ ] **Step 3: 实现 API 与飞书 webhook adapter**

飞书消息使用交互卡片 JSON，但 v0.1 的反馈链接打开 Web 页面，不依赖飞书回调服务。日志只记录 HTTP 状态与 attempt ID，不记录完整 webhook URL。

- [ ] **Step 4: 实现单实例调度闭环**

APScheduler 每五分钟触发 `observe_market_job(as_of)`：采集 → 特征 → 规则 → 调查 → 通知。Job 使用数据库 advisory lock 和信号幂等键，防止重叠执行。应用关闭时等待当前 job 完成并 flush Evidence Service。

- [ ] **Step 5: 执行 API 与集成测试**

Run: `uv run pytest tests/api/test_signals_api.py tests/unit/test_notification_service.py tests/integration/test_observation_job.py -q`

Expected: PASS，同一 `as_of` 连续执行两次只生成一个候选和一次成功通知。

- [ ] **Step 6: 提交**

Commit: `git add src/whysignal/api src/whysignal/notifications src/whysignal/worker src/whysignal/main.py tests && git commit -m "feat: expose signal workflow and notifications"`

## Task 8: 实现信号列表、详情和反馈 Web

**Files:**

- Create: `web/package.json`, `web/pnpm-lock.yaml`, `web/vite.config.ts`, `web/tsconfig.json`
- Create: `web/src/api/client.ts`, `web/src/App.tsx`, `web/src/main.tsx`
- Create: `web/src/components/SignalCard.tsx`, `EvidenceTimeline.tsx`, `FeedbackButtons.tsx`
- Create: `web/src/pages/SignalListPage.tsx`, `SignalDetailPage.tsx`
- Create: `web/src/test/setup.ts`
- Test: `web/src/components/*.test.tsx`, `web/src/pages/*.test.tsx`

- [ ] **Step 1: 初始化 React TypeScript 测试环境**

Run: `pnpm create vite web --template react-ts`

Run: `cd web; pnpm add @tanstack/react-query react-router-dom; pnpm add -D vitest jsdom @testing-library/react @testing-library/jest-dom @testing-library/user-event msw`

- [ ] **Step 2: 先写三条用户行为测试**

1. 列表显示状态、时间、新鲜度、置信度和“非投资建议”；
2. 详情将事实、支持、反向、未知分区展示，引用可展开到依据时间线；
3. 用户点击“噪声”后调用 feedback API，按钮进入已提交状态，重复点击不再发送。

Run: `cd web; pnpm test -- --run`

Expected: FAIL，因为页面组件尚不存在。

- [ ] **Step 3: 实现两页最小可用界面**

使用 TanStack Query 管理服务端状态；API 类型集中在 `client.ts`。颜色不能单独表达状态，必须同时有文本标签。证据时间线按 `observed_at` 排序并显示来源、派生公式版本、规则版本和 Agent decision。

- [ ] **Step 4: 通过测试和构建**

Run: `cd web; pnpm test -- --run; pnpm build`

Expected: 测试 PASS，TypeScript 无错误，生成 `web/dist`。

- [ ] **Step 5: 提交**

Commit: `git add web && git commit -m "feat: add explainable signal web interface"`

## Task 9: 历史回放与事后评估

**Files:**

- Create: `src/whysignal/replay/models.py`, `service.py`
- Create: `data/demo/btc_short_crowding.json`
- Test: `tests/unit/test_replay_as_of.py`, `tests/integration/test_demo_replay.py`

- [ ] **Step 1: 写禁止未来数据的测试**

构造 `as_of=2026-08-01T00:30:00Z`，在其前后各放数据。断言 Feature Engine、规则和 Investigator 请求都看不到 `as_of` 后记录；Outcome 只有在 `evaluation_due_at <= evaluation_as_of` 后才能写入。

- [ ] **Step 2: 固定可触发候选的匿名演示数据**

夹具包含 12 个五分钟快照，明确标注为演示数据，不冒充真实历史。第 7 个窗口恰好命中 `short_crowding.v1`，后续窗口只供 Evaluation Service 使用。

- [ ] **Step 3: 实现 replay service**

```python
async def run_replay(request: ReplayRequest) -> ReplayReport:
    """按事件时间推进回放，任何组件都只能读取当前 as_of 之前的数据。"""
```

报告包含候选数、通知数、压制数、重复数、引用正确率、平均延迟和 Fake Provider 调用数；不计算或宣称预测准确率。

- [ ] **Step 4: 运行确定性回放两次**

Run: `uv run pytest tests/unit/test_replay_as_of.py tests/integration/test_demo_replay.py -q`

Expected: 两次报告完全相同，候选数为 1，重复数为 0，所有引用均可解析。

- [ ] **Step 5: 提交**

Commit: `git add src/whysignal/replay data/demo tests && git commit -m "feat: add deterministic historical replay"`

## Task 10: 容器化、CI、README 与最终验收

**Files:**

- Create: `Dockerfile`, `web/Dockerfile`, `compose.yaml`, `.github/workflows/ci.yml`
- Create: `README.md`, `data/semantica/.gitkeep`
- Modify: `.env.example`, `src/whysignal/main.py`
- Test: `tests/integration/test_demo_acceptance.py`

- [ ] **Step 1: 写端到端验收测试**

测试从空数据库导入演示数据、产生候选、Fake Agent 调查、生成站内通知、查询依据链、提交反馈、重启 Evidence adapter 后再次读取 lineage。断言没有交易能力路由，OpenAPI 中不存在 `order`、`trade`、`withdraw` 路径。

- [ ] **Step 2: 编写容器和持久化挂载**

`compose.yaml` 包含 `postgres`、`api`、`web` 三个服务，并将：

- PostgreSQL 挂载到 named volume；
- `./data/semantica/provenance.db` 挂载到 API 容器固定路径；
- `./data/semantica/agent_state/` 挂载到 API 容器固定目录；
- Web 只依赖 API 健康检查；
- API 只依赖 PostgreSQL healthy，不把启动顺序当作迁移成功。

- [ ] **Step 3: 编写 CI**

GitHub Actions 使用 Python 3.12、Node 22、pnpm 10 和 PostgreSQL service，依次执行：

```text
uv sync --locked
uv run ruff check .
uv run mypy src
uv run pytest --cov=whysignal --cov-report=term-missing
pnpm --dir web install --frozen-lockfile
pnpm --dir web test -- --run
pnpm --dir web build
```

- [ ] **Step 4: 编写可复现 README**

README 包含：项目为什么存在、架构图、Semantica 在哪里发挥作用、五分钟演示命令、真实 OKX 公共数据模式、可选飞书配置、测试命令、证据链截图位、限制与安全声明。醒目说明“非投资建议、不自动交易、不接收 OKX 私钥”。

- [ ] **Step 5: 执行本机可执行验收**

Run: `uv sync --locked; uv run ruff check .; uv run mypy src; uv run pytest -q`

Run: `pnpm --dir web install --frozen-lockfile; pnpm --dir web test -- --run; pnpm --dir web build`

Expected: 全部 PASS。

- [ ] **Step 6: 在有 Docker 的环境验证 Compose**

Run: `docker compose config`

Run: `docker compose up --build -d; docker compose exec api uv run pytest tests/integration/test_demo_acceptance.py -q`

Run: `docker compose restart api; docker compose exec api uv run pytest tests/contract/test_semantica_provenance.py -q`

Expected: Compose 配置有效，端到端测试 PASS，API 重启后 lineage 仍可读取。

当前规划机器未安装 Docker，因此执行阶段必须将本步骤明确标为“待 Docker 环境验证”，不能声称已通过。

- [ ] **Step 7: 最终安全与范围审计**

Run: `rg -n -i "api[_-]?key|secret|passphrase|withdraw|place.order|auto.?trade|买入|卖出|稳赚" . --glob '!uv.lock' --glob '!web/pnpm-lock.yaml' --glob '!docs/**'`

人工核对匹配项只存在于拒绝逻辑、测试和免责声明。确认 `git status --short` 只有本项目预期文件，测试输出和 README 不包含秘密。

- [ ] **Step 8: 提交最终交付**

Commit: `git add Dockerfile compose.yaml .github README.md .env.example data/semantica web/Dockerfile tests/integration/test_demo_acceptance.py src/whysignal/main.py && git commit -m "docs: package WhySignal reproducible demo"`

## Execution Checkpoints

每个 Task 完成后都要记录：

1. 实际执行的测试命令与结果；
2. 与本计划不一致的 API 或依赖行为；
3. 是否新增安全边界或已知限制；
4. 当前 Git diff 是否只包含本 Task；
5. 只有获得 Git 授权时才执行该 Task 的 commit。

Task 2 是硬门槛。Semantica 六项契约未通过前，不进入 Task 3；若存在上游限制，先更新 `docs/semantica-contract.md` 和本计划，再由用户确认是否接受降级方案。
