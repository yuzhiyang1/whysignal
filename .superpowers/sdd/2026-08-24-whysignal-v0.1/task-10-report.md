# Task 10 执行报告：容器化、CI、README 与最终验收

日期：2026-08-25

分支：`codex/whysignal-v0.1`

提交：`docs: package WhySignal reproducible demo`（本报告与实现位于同一 feature commit；最终哈希记录在任务回传中）

## 结论

Task 10 的代码、容器定义、CI、可复现 README 和真实端到端 acceptance 已完成。本机没有 Docker CLI，因此镜像构建、`docker compose config`、Compose 启动和容器重启验收没有执行，状态明确为“待 Docker 环境验证”。没有把静态 YAML 解析写成 Compose 已通过。

## Fix round 1（基于 `40aad4f`）

Reviewer 提出的 2 个 Critical、1 个 Important 和 1 个 Minor 已按 ledger 裁决修复：

1. 长驻 API 的 Compose environment 已彻底移除 `WHYSIGNAL_TEST_DATABASE_URL`。migration、replay 和 runtime 只使用同一个 `DATABASE_URL=.../whysignal`；测试 URL 只在 CI migration/pytest step 和 acceptance 测试进程中显式注入。
2. README 演示顺序改为 PostgreSQL healthy → 一次性 migration + replay → 启动长驻 API/Web → HTTP evidence 探针。`compose run` 覆盖镜像 CMD，完成后退出，不会提前启动 Uvicorn。
3. Acceptance 增加 stale adapter 负例：先构造 adapter、再由外部 replay 写状态时 evidence API 返回 409；replay 退出后新建的长驻 adapter 返回 200。README 明确外部 replay 后必须重启 API。
4. Compose 仍以 `HOST_UID/HOST_GID` 的任意非 root 宿主身份运行；镜像只把 `/app/data/semantica` 父目录设为 mode 0777，供 SQLite 创建 WAL/SHM，没有放宽整个 `/app`。
5. 飞书配置口径统一：Compose 使用 `.compose.env`，本地非 Docker 可使用 `.env`；README 明确 `--env-file` 只负责 Compose 插值。

本轮先新增 4 个 packaging contract，初始结果为 `4 failed`，分别命中上述 Compose 测试库污染、README 顺序、目录权限和配置口径；修复后为 `4 passed`。

## RED / GREEN

### RED

先新增 `tests/integration/test_demo_acceptance.py`，连接真实 PostgreSQL 维护库并创建全新的 `whysignal_test_acceptance_*` 空数据库，执行真实 Alembic migration，再以独立 Python 进程调用计划中的演示入口。

首次有效 RED：

```text
uv run pytest tests/integration/test_demo_acceptance.py -q
FAILED: json.loads(completed.stdout)
JSONDecodeError: Expecting value: line 1 column 1
```

原因是 `python -m whysignal.main replay-demo` 当时没有 CLI 行为，进程返回后 stdout 为空。实现入口后，测试进一步发现 Semantica 进度输出会污染 JSON stdout；实现将进度转到 stderr，保证 stdout 是单个稳定 JSON 报告。随后按真实领域状态修正验收语义：`notification_count` 证明调查曾产生 `NOTIFIED`，事后结果写入后同一信号最终为 `EVALUATED`。

### GREEN

最终回归：

```text
uv run pytest tests/integration/test_demo_acceptance.py -q
1 passed in 35.04s
```

## E2E 层级

Acceptance 不是单元 mock 拼装，实际跨越：

1. 本机端口 55432 的真实 PostgreSQL 17；
2. 动态创建的全新隔离数据库；
3. `python -m alembic upgrade head` 的 7 个真实 migration；
4. 独立 Python 子进程中的 `replay-demo`；
5. 仓库匿名合成 JSON、真实 Feature/Rule/Signal service 与 `FakeInvestigationProvider`；
6. 真实 Semantica 0.6.5 SQLite、ContextGraph 与 FAISS 状态；
7. FastAPI + HTTPX ASGITransport 的公开 API；
8. 信号列表/详情/依据查询、反馈写入；
9. replay 前构造的 stale adapter 通过 HTTP fail closed 为 409；
10. replay 退出后才构造长驻 adapter/app，HTTP evidence 返回 200；
11. 再次重新构造 `SemanticaAdapter` 后，通过 HTTP 再读同一 lineage；
12. OpenAPI 全路径审计，确认没有 `order`、`trade`、`withdraw` 路径。

这里的站内通知按当前领域定义为“产生 `NOTIFIED` 决策后由 `/api/signals` 和 Web 查询”，没有虚构独立 inbox。完整回放在事后窗口到期后把状态继续推进到 `EVALUATED`，报告仍保留 `NOTIFIED_DECISION_COUNT=1`。

## 容器与持久化

- API：Python 3.12.11 slim 多阶段构建，uv 0.7.12，运行期非 root；镜像保留 dev 依赖与 tests，以满足 brief 中容器内 acceptance 命令。
- API 启动：`uv run alembic upgrade head && exec uv run uvicorn ...`；迁移失败不会启动服务。
- API healthcheck：访问 `/api/health`。
- Web：Node 22 + pnpm 10.28.2 构建，非 root Nginx 生产服务，`/api/` 真实反代到 `api:8000`，不是 Vite dev server。
- Compose：PostgreSQL named volume；Semantica `provenance.db` 与 `agent_state/` 分别 bind mount；Web 只等待 API healthy，API 只等待 PostgreSQL healthy。
- 权限：API 默认为 UID/GID 1000，也允许通过 `HOST_UID/HOST_GID` 映射任意宿主非 root 身份；只放宽 `/app/data/semantica` 父目录，供 SQLite 创建 WAL/SHM，README 要求预先创建 bind file 与 agent state 目录。
- 密钥：Compose 不含生产 secret 默认值；`.compose.env.example` 的数据库密码和 `CURSOR_SECRET` 为空，README 使用 `secrets.token_urlsafe` 生成。
- `.dockerignore` 排除 `.env`、本地数据库、Semantica agent state、venv、缓存、coverage、node_modules、dist、私钥和 secret 文件。

### Docker 实际验证

```text
docker version
DOCKER_ERROR: The term 'docker' is not recognized ...
```

因此以下均未执行、未声称通过：

- `docker compose config`
- `docker compose up --build -d`
- 容器内 acceptance
- API 容器重启后的 Semantica contract
- Nginx 反代的真实浏览器访问

补充静态检查只证明 `compose.yaml` 是可解析 YAML，最新输出为 `STATIC_COMPOSE_OK services=postgres,api,web runtime_db=DATABASE_URL only`，不等同 Compose schema 验证。4 个 packaging contract 同时锁定 runtime 无测试 URL、README 顺序、bind mount 与 UID 权限、配置文件口径。CI 已加入 `docker compose config --quiet`，但该 workflow 尚未在本次本机执行。

## CI

`.github/workflows/ci.yml` 使用：

- Ubuntu 24.04；
- Python 3.12；
- Node 22；
- pnpm 10.28.2；
- PostgreSQL 17 service，映射本机 55432 并创建 `whysignal_test`；
- checkout、setup-uv、pnpm/action-setup、setup-node 全部固定到本次查询到的 tag commit SHA；
- 在 pytest 前显式执行空库 `uv run alembic upgrade head`；
- `WHYSIGNAL_TEST_DATABASE_URL` 只存在于 migration 和 pytest 两个 step 的局部 environment，不会进入 Compose API runtime；
- dev dependency 已包含 `pytest-cov`。

CI 命令顺序符合 brief：

```text
uv sync --locked
uv run alembic upgrade head
uv run ruff check .
uv run mypy src
uv run pytest --cov=whysignal --cov-report=term-missing
pnpm --dir web install --frozen-lockfile
pnpm --dir web test -- --run
pnpm --dir web build
docker compose config --quiet
```

Workflow 文件已生成，但尚未 push，GitHub Actions 未实际运行。

## 本机命令结果

### Python

```text
uv sync --locked
Resolved 193 packages
Audited 170 packages

uv run ruff check .
All checks passed!

uv run mypy src
Success: no issues found in 51 source files

uv run pytest --cov=whysignal --cov-report=term-missing
250 passed, 2238 warnings in 227.48s
TOTAL 3906 statements, 422 missing, 89% coverage
```

Warnings 来自 Semantica 0.6.5 的 `datetime.utcnow()` 和 rdflib `ConjunctiveGraph` 弃用提示，属于已记录的上游兼容限制；没有测试失败。

### Web

```text
pnpm --dir web install --frozen-lockfile
Lockfile is up to date; pnpm 10.28.2

pnpm --dir web test -- --run
3 test files passed, 13 tests passed

pnpm --dir web build
75 modules transformed; build passed
dist/assets/index-Da6aFiaS.js 277.55 kB (gzip 88.07 kB)
```

pnpm 报告 `msw@2.15.0` build script 被忽略；现有测试与 production build 均成功，不需要该脚本生成运行产物。

## 安全匹配人工分类

已执行 brief 原命令，并补充 `--hidden` 扫描 `.github`、`.env.example` 和 `.compose.env.example`（排除 Git、venv、临时目录和构建产物）。匹配项人工分类如下：

- 拒绝逻辑：`config.py` 拒绝 OKX 私有 credential；`investigator.py` 拒绝买入、卖出、稳赚表达；acceptance 拒绝交易能力路径。
- 必要实现：HMAC 游标的 `secret` 参数、可选 OpenAI adapter 的 `api_key` 参数；均无具体密钥值。
- 环境占位：Compose 和两个 example env 只有变量名或空值，`CURSOR_SECRET` 没有公开默认常量。
- 测试夹具：`test-only`、`ci-only`、`must-not-exist`、`secret-token` 等明确假值，只验证拒绝、签名或日志脱敏。
- 文档：README 的非投资建议、无交易能力、密钥生成和 OpenAPI 拒绝说明。
- CI：`postgres-ci-only` 与 `ci-only-cursor-secret...` 只用于隔离 service，未冒充生产 secret。

结论：未发现真实 secret、OKX 私钥、自动交易实现或交易路径。README、测试输出和 Git diff 未包含本机凭证。

## README 可复现检查

- 五分钟命令与真实入口 `python -m whysignal.main replay-demo` 一致，`--help` 已确认只有该子命令。
- 命令顺序由 packaging contract 锁定为 PostgreSQL `--wait` → 一次性 migration/replay → API/Web `--wait`，并以真实 HTTP evidence 请求收尾。
- Compose 使用独立 `.compose.env`，避免编排变量被严格的 Pydantic `.env` 配置误判为额外输入。
- 线上 scheduler/collection/API 共享 lifespan 内同一 adapter；外部 replay 不承诺 hot reload，README 要求重启 API。
- 清楚区分 synthetic replay 与常驻 scheduler 的三个 OKX 公共 GET 端点；没有虚构 `MODE=real`。
- Mermaid 架构、Semantica 六类依据及具体文件、站内通知定义、可选飞书、UNKNOWN 人工对账、限制和安全声明齐全。
- 截图位置明确标为“待补真实截图”，没有用设计稿或测试图片伪造运行证据。
- Docker 未实测状态醒目标注。

## Git 范围

当前变更只包含 Task 10：容器/反代、Compose、CI、env examples、README、Semantica 占位目录、acceptance、演示 CLI、忽略规则和本报告。没有修改既有业务迁移、Semantica adapter、规则、API contract 或 Web 页面代码，没有 push、merge、tag 或 release。

## 未验证项与 concerns

1. 本机无 Docker CLI，Compose schema、镜像依赖下载、非 root bind mount、healthcheck、Nginx 反代和容器 restart 尚待 Docker 环境执行 brief 命令。
2. GitHub Actions workflow 尚未远端运行。
3. 本次 acceptance 使用合成 replay，没有访问真实 OKX 网络，也没有验证连续七个实时采集槽。
4. 未配置真实飞书 webhook；飞书投递与 `UNKNOWN` 人工对账规则由既有自动化测试验证，本次没有真实外部投递。
5. 没有真实浏览器截图；README 保留明确待补占位。
