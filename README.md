# WhySignal

WhySignal 是一个可复现的 BTC 永续合约风险信号演示：它把公开行情、确定性特征、规则命中、Agent 调查和用户反馈串成一条可校验的依据链。项目刻意不回答“该不该买卖”，而是回答“这个观察为什么出现、用了哪些事实、有哪些反证和未知项”。

> **非投资建议。不自动交易。不接收 OKX 私钥、API Key、Secret Key 或 Passphrase。**

## 为什么这个项目立得住脚

- 规则先生成候选，Agent 只能从带稳定引用的白名单事实中选择，不能凭空补充可展示事实。
- PostgreSQL 保存业务状态和幂等边界；Semantica 0.6.5 保存来源、派生、决策上下文和可恢复状态。
- 数据缺失、陈旧、时间穿越、证据被篡改、模型超时和投递结果不确定时都失败关闭。
- 演示回放使用匿名合成数据与确定性 Fake Provider，适合复现流程，不被包装成真实 BTC 历史或预测准确率。
- OpenAPI 只有健康检查、受限内置回放、信号查询、依据查询和反馈写入，不存在下单、交易或提现路径。

## 架构

```mermaid
flowchart LR
    OKX[OKX 三个固定公共 GET 端点] --> COLLECT[五分钟采集与完整性检查]
    FIXTURE[匿名合成 JSON] --> REPLAY[replay-demo]
    COLLECT --> PG[(PostgreSQL)]
    REPLAY --> PG
    PG --> FEATURE[版本化特征]
    FEATURE --> RULE[确定性规则]
    RULE --> AGENT[Fake Provider / 受限 Agent]
    AGENT --> SEM[(Semantica SQLite + ContextGraph + FAISS)]
    AGENT --> PG
    PG --> EVAL[到期事后评估]
    EVAL --> SEM
    PG --> API[FastAPI 查询与反馈 API]
    SEM --> API
    API --> WEB[Nginx + React Web]
    AGENT -. 可选 .-> FEISHU[飞书 Webhook]
```

容器职责明确：`postgres` 使用 named volume；`api` 启动前显式执行 `alembic upgrade head`，迁移失败就不启动 Uvicorn；`web` 由非 root Nginx 提供静态文件并把 `/api/` 反代到健康的 API。API 等待 PostgreSQL healthy，Web 等待 API healthy，但启动顺序不被当作迁移成功。

线上 scheduler、行情采集和 HTTP API 由同一个 FastAPI lifespan 组装，共享同一个 `SemanticaAdapter`。v0.1 不承诺长驻进程热加载另一个进程写入的 ContextGraph/FAISS 状态：演示必须在启动 API 前完成 replay；如果在 API 运行期间由外部进程执行 `replay-demo`，外部运行 `replay-demo` 后必须重启 API。

`POST /api/replays` 是上述外部进程边界的受限替代：它只接受空 JSON 对象，只运行仓库 bundled `data/demo/btc_short_crowding.json`，并复用当前进程已经配置的 PostgreSQL、Semantica 与串行锁。请求不能传路径、数据库 URL、证据文件、标的或规则覆盖值；并发和重复请求按同一稳定业务键收敛。

## 五分钟演示（PowerShell）

需要 Docker Engine 与 Compose v2。首次启动先创建持久化绑定目标；这样 Docker 不会把缺失的 `provenance.db` 错建成目录。

```powershell
Copy-Item .compose.env.example .compose.env
$cursorSecret = python -c "import secrets; print(secrets.token_urlsafe(48))"
$postgresPassword = python -c "import secrets; print(secrets.token_urlsafe(32))"
$content = Get-Content .compose.env -Raw
$content = $content.Replace("CURSOR_SECRET=", "CURSOR_SECRET=$cursorSecret")
$content = $content.Replace("POSTGRES_PASSWORD=", "POSTGRES_PASSWORD=$postgresPassword")
Set-Content -LiteralPath .compose.env -Value $content -Encoding utf8
New-Item -ItemType Directory -Force data/semantica/agent_state | Out-Null
New-Item -ItemType File -Force data/semantica/provenance.db | Out-Null
docker compose --env-file .compose.env config
docker compose --env-file .compose.env build api web
docker compose --env-file .compose.env up -d --wait postgres
docker compose --env-file .compose.env run --rm --no-deps api sh -c "uv run alembic upgrade head && uv run python -m whysignal.main replay-demo"
docker compose --env-file .compose.env up -d --wait api web
docker compose --env-file .compose.env ps
$signals = Invoke-RestMethod http://localhost:8080/api/signals
if (-not $signals.items) { throw "演示信号未导入" }
$signalId = $signals.items[0].id
$evidence = Invoke-RestMethod "http://localhost:8080/api/signals/$signalId/evidence"
if (-not $evidence.integrity.valid) { throw "依据链完整性校验失败" }
$evidence.root_ref.entity_id
Start-Process http://localhost:8080
```

`up -d --wait postgres` 先等待数据库 healthy。随后的一次性 `compose run` 会覆盖镜像默认 CMD，只执行 migration 和 replay，完成后退出，不会提前启动 Uvicorn；它与后续 API 使用同一个 `DATABASE_URL` 和两组 Semantica bind mount。最后才启动 API/Web，因此 API 构造 adapter 时能恢复已导入状态。`Invoke-RestMethod` 对非 2xx 会报错，上面的探针同时确认列表可解析且 evidence endpoint 返回完整 lineage。

`replay-demo` 的标准输出是一个 JSON 报告；Semantica 的索引进度只写入标准错误。打开 Web 后可看到一条最终为 `EVALUATED` 的信号，展开依据链并提交“有价值 / 噪声 / 解释错误”反馈。

这里的“站内通知”不是单独的 inbox 表：调查产出 `NOTIFIED` 信号后，它立即可由 `/api/signals` 和 Web 列表查询；回放报告中的 `notification_count` 定义为 `NOTIFIED_DECISION_COUNT`。合成事后窗口到期后，同一信号会继续推进为 `EVALUATED`。未配置飞书不影响站内查询。

Linux 主机在同一个 shell 先执行以下命令，再运行上面的 Compose 命令；shell 环境变量优先于 `.compose.env` 中的 1000 默认值：

```bash
export HOST_UID=$(id -u)
export HOST_GID=$(id -g)
```

Compose 会让 API 以宿主的非 root 身份写入两个 bind mount。镜像只把 `/app/data/semantica` 父目录设为可写，使 SQLite 能创建 WAL/SHM；整个 `/app` 仍不可写，不要把宿主数据目录改成全局可写。

`--env-file .compose.env` 只负责 Compose 变量插值；该文件不会整体挂载或注入 API，只有 `compose.yaml` 的 `api.environment` 白名单字段会进入长驻进程。Compose 的 migration、replay 和 API 始终只收到同一个 `DATABASE_URL=.../whysignal`，不会注入 `WHYSIGNAL_TEST_DATABASE_URL`。

## 合成回放与真实 OKX 公共数据的边界

`python -m whysignal.main replay-demo` 只读取 [`data/demo/btc_short_crowding.json`](data/demo/btc_short_crowding.json)，固定事件时间、固定规则配置并调用 `FakeInvestigationProvider`。它不访问 OKX，结果只证明流程可复现。

API 常驻进程中的五分钟 scheduler 会走真实公开行情路径，但 v0.1 仍固定为安全的 `MODE=demo`：

- `GET https://www.okx.com/api/v5/market/ticker`
- `GET https://www.okx.com/api/v5/public/open-interest`
- `GET https://www.okx.com/api/v5/public/funding-rate`

host、path、query、HTTP 方法和唯一标的 `BTC-USDT-SWAP` 都由 [`src/whysignal/market/okx_client.py`](src/whysignal/market/okx_client.py) 的 allowlist 固定。当前没有 `MODE=real` 配置，也没有私有 API 客户端；“真实 OKX 模式”仅指上述公开只读采集路径。凑满连续七个五分钟完整快照前不会生成实时候选。

计划 `collection_slot_at` 只决定五分钟窗口是否闭合；同一轮四个端点中最大的真实 `observed_at` 才是数据可见性 cutoff。价格、24 小时成交量和 OI 必须为有限正数，funding 可正、可负、可为零但必须有限。四类 observation 在单一 PostgreSQL 事务中只能 0 或 4 条提交；任何取数、数值或持久化故障都在独立恢复安全事务中写 `COLLECTION_GAP`，partial snapshot 永远不会被当作完整窗口。

## Semantica 的七类依据能力

业务层只依赖 [`EvidencePort`](src/whysignal/evidence/port.py)，Semantica 0.6.5 的兼容与持久化细节集中在 [`SemanticaAdapter`](src/whysignal/evidence/semantica_adapter.py)。

| 依据类型 | 回答的问题 | 产生位置 | Semantica 作用 |
| --- | --- | --- | --- |
| `Observation` | 原始价格、成交量、OI、资金费率是什么 | `signals/service.py`、`replay/service.py` | SQLite provenance 保存来源、时间与内容哈希 |
| `DerivedFeature` | 窗口指标如何从观察值计算 | `features/engine.py`、`signals/service.py` | `wasDerivedFrom` 连接上游 Observation，保存公式版本 |
| `RuleCondition` | 哪一条阈值通过或失败 | `rules/short_crowding.py`、`signals/service.py` | 保存条件结果、规则版本与 Feature 来源 |
| `SignalCandidate` | 为什么形成这一个候选 | `signals/service.py` | 聚合 Feature 与全部 RuleCondition 的派生关系 |
| `AgentDecision` | Agent 使用什么依据作出何种决定 | `agent/investigator.py`、`signals/service.py` | Activity `used`、`wasGeneratedBy`、`wasAttributedTo`，并持久化 ContextGraph 与 FAISS 指纹 |
| `Outcome` | 观察窗口到期后实际发生什么 | `replay/service.py` | 把事后观察与候选连接为可审计结果，不宣称预测准确率 |
| `UserFeedback` | 用户如何评价既有决定 | `api/signals.py` | 以 AgentDecision 为父实体保存反馈类型、评论和提交时间 |

Outcome 与 UserFeedback 都先把业务事实和不可变 outbox 原子提交到 PostgreSQL，再写 Semantica。API 的 `evidence_status=PENDING` 只表示事实已保存、证据仍待恢复；只有 `RECORDED` 才表示 Semantica 已完成。worker 会以 lease、epoch fencing 和稳定实体 ID 恢复，详情依据 API 会组合 AgentDecision、Outcome 与全部 UserFeedback roots，并对任一 root 完整性失败执行 fail-closed。

Semantica 0.6.5 的同步调用运行在线程中，`asyncio` 超时或取消无法终止该线程。因此系统在底层调用真正 settle 前持续 heartbeat 并保留 lease，禁止旧 owner 与 takeover 并发 mutation/flush；scheduler shutdown 也会先等待在途任务。若底层调用永久阻塞，当前 worker 与 shutdown 可能长期等待，需要运维先诊断本地 SQLite/文件系统，再重启进程；系统不会用释放 lease 后并发重放来掩盖这一风险。

FAISS 中保存的是由内容哈希生成的 32 维可恢复指纹，不是语义嵌入。Semantica 0.6.5 的 metadata checksum、FAISS metadata 持久化和 JSON-LD 过度派生差异，以及 WhySignal 的兼容策略，见 [`docs/semantica-contract.md`](docs/semantica-contract.md)。

## 可选飞书通知

Compose 请在 `.compose.env` 中设置 `FEISHU_WEBHOOK_URL`；本地非 Docker 运行请在 `.env` 中设置。只有 `NOTIFIED` 信号才会尝试投递。配置只接受飞书或 Lark 官方固定 HTTPS webhook host、默认端口或显式 `443`，且 path 必须精确为 `/open-apis/bot/v2/hook/{非空单段 token}`；额外 path、编码斜杠、query、fragment、用户信息和非官方 host 都会被拒绝。

```dotenv
FEISHU_WEBHOOK_URL=https://open.feishu.cn/open-apis/bot/v2/hook/your-token
WEB_BASE_URL=http://localhost:8080
```

飞书返回 `UNKNOWN` 表示请求结果无法确认。系统不会自动重发这类 attempt，必须由人工先在飞书侧和 `notification_attempts` 审计记录中对账，避免重复通知。

## API

| 方法 | 路径 | 用途 |
| --- | --- | --- |
| `GET` | `/api/health` | 进程健康状态，不回显配置 |
| `POST` | `/api/replays` | 只运行 bundled demo；请求体必须为 `{}` |
| `GET` | `/api/signals` | 查询站内信号，支持状态和签名游标 |
| `GET` | `/api/signals/{id}` | 查询双向证据、未知项和新鲜度 |
| `GET` | `/api/signals/{id}/evidence` | 校验并读取 Semantica lineage |
| `POST` | `/api/signals/{id}/feedback` | 幂等提交用户反馈 |

OpenAPI 可在 `http://localhost:8000/docs` 查看。仓库的 acceptance test 会遍历 OpenAPI paths，拒绝任何包含 `order`、`trade` 或 `withdraw` 的路径。

## 测试

Python 集成测试要求一个端口为 55432、数据库名以 `whysignal_test` 开头的隔离 PostgreSQL。CI 从空 PostgreSQL service 执行迁移，再运行完整命令链：

```powershell
$env:WHYSIGNAL_TEST_DATABASE_URL = "postgresql+asyncpg://postgres:postgres-ci-only@127.0.0.1:55432/whysignal_test"
uv sync --locked
uv run alembic upgrade head
uv run ruff check .
uv run mypy src
uv run pytest --cov=whysignal --cov-report=term-missing
pnpm --dir web install --frozen-lockfile
pnpm --dir web test -- --run
pnpm --dir web build
```

[`tests/integration/test_demo_acceptance.py`](tests/integration/test_demo_acceptance.py) 会另外创建一个全新的临时 PostgreSQL 数据库，从空库执行 Alembic，跨独立 Python 进程运行 Fake Provider 回放，再通过真实 ASGI API 查询信号与 lineage、提交反馈，并两次重建 Semantica adapter 验证持久化恢复；它不是把单元 mock 拼成 E2E。

## 证据链截图

**待补真实截图：Docker Compose 在可用 Docker 环境通过完整验收后，截取信号详情页展开的 Evidence Timeline，画面需同时包含完整性状态、Observation → DerivedFeature → RuleCondition → SignalCandidate → AgentDecision 的实体类型和反馈区域。**

当前仓库没有用设计稿、测试渲染或伪造图片冒充运行截图。

## 限制与安全声明

- 规则阈值标记为 `UNVALIDATED_DEMO_DEFAULT`，未经历史验证，不能外推收益或准确率。
- v0.1 只支持 `BTC-USDT-SWAP`，只读三个 OKX 公共 GET 接口。
- 服务拒绝 `OKX_API_KEY`、`OKX_SECRET_KEY`、`OKX_PASSPHRASE`；不保存账户、仓位、私钥或交易凭证。
- 模型输入仅含白名单 evidence package；展示文本由已验证字段渲染。
- 缺失数据、未来数据、陈旧数据、证据完整性失败和非法状态不会降级为可信信号。
- `CURSOR_SECRET` 必须至少 32 字节。Compose 不提供公开默认值，五分钟演示也必须先生成高熵值。
- `data/semantica/provenance.db` 与 `data/semantica/agent_state/` 是本地运行数据，已从 Git 和镜像构建上下文排除。
- 本项目只用于信息研究与风险观察，非投资建议，不自动交易，不接收 OKX 私钥。

## 当前交付验证状态

编写本 README 的 Windows 环境没有 Docker CLI，因此尚未执行 `docker compose config`、镜像构建、Compose E2E 或容器重启验收；这些项目明确为**待 Docker 环境验证**，不能据此宣称容器已经运行通过。本机已执行的 Python、Web、静态安全审计结果以 Task 10 报告为准。
