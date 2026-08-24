"""WhySignal FastAPI 应用工厂与资源生命周期。"""

import argparse
import asyncio
import sys
from collections.abc import AsyncIterator, Sequence
from contextlib import AsyncExitStack, asynccontextmanager, redirect_stdout
from datetime import timedelta
from decimal import Decimal
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from whysignal.agent.fake_provider import FakeInvestigationProvider
from whysignal.api.dependencies import AppDependencies
from whysignal.api.health import router as health_router
from whysignal.api.replays import router as replays_router
from whysignal.api.signals import router as signals_router
from whysignal.config import Settings
from whysignal.evidence.post_decision import PostDecisionEvidenceService
from whysignal.evidence.semantica_adapter import SemanticaAdapter
from whysignal.features.engine import FeatureEngine
from whysignal.market.collector import MarketCollector
from whysignal.market.okx_client import OkxPublicMarketClient
from whysignal.notifications.feishu_webhook import FeishuWebhookClient
from whysignal.notifications.service import NotificationService
from whysignal.persistence.session import create_session_factory
from whysignal.replay.models import ReplayDataset, ReplayReport, ReplayRequest
from whysignal.replay.service import EvaluationService, run_replay
from whysignal.rules.models import ShortCrowdingConfig
from whysignal.signals.service import SignalInvestigationService
from whysignal.worker.jobs import ObservationJob, TransactionalMarketObservationWriter
from whysignal.worker.scheduler import ObservationScheduler


def create_app(
    settings: Settings | None = None,
    *,
    dependencies: AppDependencies | None = None,
) -> FastAPI:
    """创建仅支持演示模式的 WhySignal HTTP 应用。

    测试必须显式传入配置；生产入口在 lifespan 启动、对外服务前验证环境配置。
    """
    if dependencies is not None and settings is None:
        raise ValueError("注入测试依赖时必须同时显式注入 Settings")

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncIterator[None]:
        """启动时创建外部资源，关闭时等待 job、flush 证据并释放连接。"""
        effective_settings = settings or Settings()  # type: ignore[call-arg]
        # BaseSettings 在运行时从 CURSOR_SECRET 注入必填项，mypy 无法识别环境来源。
        application.state.settings = effective_settings
        async with AsyncExitStack() as stack:
            runtime = dependencies or await _build_runtime_dependencies(
                effective_settings
            )
            application.state.dependencies = runtime
            if runtime.close is not None:
                stack.push_async_callback(runtime.close)
            if runtime.scheduler is not None:
                # 先注册补偿，再启动；start 部分失败也会执行 shutdown 与资源关闭。
                stack.push_async_callback(runtime.scheduler.shutdown)
                runtime.scheduler.start()
            yield

    app = FastAPI(title="WhySignal", version="0.1.0", lifespan=lifespan)
    if settings is not None:
        app.state.settings = settings
    if dependencies is not None:
        # 无 lifespan 的 ASGI 单元测试仍可使用显式注入，不会创建真实资源。
        app.state.dependencies = dependencies

    @app.exception_handler(RequestValidationError)
    async def handle_validation_error(
        request: Request, error: RequestValidationError
    ) -> JSONResponse:
        """稳定归类 422，且不回显可能包含敏感内容的请求输入。"""
        del request
        fields = [
            ".".join(str(part) for part in item["loc"])
            for item in error.errors()
        ]
        return JSONResponse(
            status_code=422,
            content={
                "detail": {
                    "code": "VALIDATION_ERROR",
                    "message": "请求参数无效",
                    "fields": fields,
                }
            },
        )

    app.include_router(health_router)
    app.include_router(signals_router)
    app.include_router(replays_router)
    return app


async def _build_runtime_dependencies(settings: Settings) -> AppDependencies:
    """仅在 lifespan 启动阶段组装生产依赖，不在模块 import 时连接外部系统。"""
    engine, session_factory = create_session_factory(settings.database_url)
    resources = AsyncExitStack()
    await resources.__aenter__()
    resources.push_async_callback(engine.dispose)
    semantica_root = Path(settings.semantica_path)
    try:
        evidence = await asyncio.to_thread(
            SemanticaAdapter,
            semantica_root / "provenance.db",
            semantica_root / "agent_state",
        )
        okx = OkxPublicMarketClient()
        resources.push_async_callback(okx.aclose)
        feishu = (
            FeishuWebhookClient(settings.feishu_webhook_url)
            if settings.feishu_webhook_url
            else None
        )
        if feishu is not None:
            resources.push_async_callback(feishu.aclose)
        writer = TransactionalMarketObservationWriter(session_factory)
        investigation = SignalInvestigationService(
            session_factory,
            evidence,
            FakeInvestigationProvider(),
        )
        notification = NotificationService(
            session_factory,
            feishu,
            web_base_url=settings.web_base_url,
        )
        rule_config = _default_rule_config()
        post_decision = PostDecisionEvidenceService(session_factory, evidence)
        evaluation = EvaluationService(session_factory, evidence, post_decision)
        job = ObservationJob(
            session_factory=session_factory,
            collector=MarketCollector(
                okx,
                writer,
                max_staleness_seconds=30,
            ),
            feature_engine=FeatureEngine(),
            rule_config=rule_config,
            investigation_service=investigation,
            notification_service=notification,
            evaluation_service=evaluation,
            post_decision_service=post_decision,
        )
        scheduler = ObservationScheduler(job, evidence)
    except BaseException:
        await resources.aclose()
        raise

    return AppDependencies(
        session_factory=session_factory,
        evidence_port=evidence,
        scheduler=scheduler,
        close=resources.aclose,
    )


def _default_rule_config() -> ShortCrowdingConfig:
    """返回明确标注未验证的单一演示规则阈值。"""
    return ShortCrowdingConfig(
        version="short_crowding.v1",
        validation_status="UNVALIDATED_DEMO_DEFAULT",
        window_minutes=30,
        min_oi_change_pct=Decimal("3"),
        max_price_change_pct=Decimal("1"),
        required_negative_funding_samples=3,
        max_staleness_seconds=30,
    )


async def replay_demo(
    settings: Settings,
    dataset_path: Path = Path("data/demo/btc_short_crowding.json"),
) -> ReplayReport:
    """把仓库内合成数据回放到配置指定的 PostgreSQL 与 Semantica。"""
    dataset = ReplayDataset.model_validate_json(dataset_path.read_text(encoding="utf-8"))
    semantica_root = Path(settings.semantica_path)
    return await run_replay(
        ReplayRequest(
            dataset_path=dataset_path,
            database_url=settings.database_url,
            candidate_as_of=dataset.candidate_as_of,
            evaluation_as_of=dataset.candidate_as_of
            + timedelta(minutes=dataset.evaluation_window_minutes),
            semantica_provenance_path=semantica_root / "provenance.db",
            semantica_state_path=semantica_root / "agent_state",
        )
    )


def cli(argv: Sequence[str] | None = None) -> int:
    """提供可复现且唯一的演示数据导入入口。"""
    parser = argparse.ArgumentParser(prog="python -m whysignal.main")
    subparsers = parser.add_subparsers(dest="command", required=True)
    subparsers.add_parser(
        "replay-demo",
        help="导入匿名合成数据并执行 Fake Provider 调查与事后回放",
    )
    arguments = parser.parse_args(argv)
    if arguments.command == "replay-demo":
        # Semantica 会输出索引进度；转到 stderr，保证 stdout 始终是单个 JSON 报告。
        with redirect_stdout(sys.stderr):
            report = asyncio.run(replay_demo(Settings()))  # type: ignore[call-arg]
        # Settings 的 CURSOR_SECRET 来自运行环境，报告只包含无秘密的稳定业务字段。
        print(report.model_dump_json())
        return 0
    parser.error("未知命令")


app = create_app()


if __name__ == "__main__":
    raise SystemExit(cli())
