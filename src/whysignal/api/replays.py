"""只允许运行仓库内置匿名演示数据的受限 replay HTTP API。"""

import asyncio
import logging
from datetime import timedelta
from pathlib import Path
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, ConfigDict

from whysignal.api.dependencies import AppDependencies
from whysignal.api.signals import get_dependencies
from whysignal.replay.models import ReplayDataset, ReplayReport, ReplayRequest
from whysignal.replay.service import run_replay

router = APIRouter(prefix="/api/replays", tags=["replays"])
logger = logging.getLogger(__name__)
_DEMO_PATH = Path(__file__).resolve().parents[3] / "data" / "demo" / "btc_short_crowding.json"


class CreateReplayRequest(BaseModel):
    """HTTP replay 不接受任何调用方可控路径、连接或标的参数。"""

    model_config = ConfigDict(extra="forbid")


@router.post("", response_model=ReplayReport)
async def create_replay(
    payload: CreateReplayRequest,
    request: Request,
    dependencies: Annotated[AppDependencies, Depends(get_dependencies)],
) -> ReplayReport:
    """串行运行唯一 bundled demo，并复用应用已配置的 PG 与 Semantica。"""
    del payload
    if request.query_params:
        raise _api_error(422, "VALIDATION_ERROR", "请求参数无效")
    if dependencies.evidence_port is None:
        raise _api_error(409, "REPLAY_NOT_READY", "回放依据服务尚未就绪")
    dataset = ReplayDataset.model_validate_json(_DEMO_PATH.read_text(encoding="utf-8"))
    lock = getattr(request.app.state, "replay_lock", None)
    if not isinstance(lock, asyncio.Lock):
        lock = asyncio.Lock()
        request.app.state.replay_lock = lock
    settings = request.app.state.settings
    semantica_root = Path(settings.semantica_path)
    try:
        async with lock:
            return await run_replay(
                ReplayRequest(
                    dataset_path=_DEMO_PATH,
                    database_url=settings.database_url,
                    candidate_as_of=dataset.candidate_as_of,
                    evaluation_as_of=dataset.candidate_as_of
                    + timedelta(minutes=dataset.evaluation_window_minutes),
                    semantica_provenance_path=semantica_root / "provenance.db",
                    semantica_state_path=semantica_root / "agent_state",
                ),
                session_factory=dependencies.session_factory,
                evidence_port=dependencies.evidence_port,
            )
    except asyncio.CancelledError:
        raise
    except Exception as error:  # noqa: BLE001 - 路径、数据库与证据细节不得回显
        logger.exception("内置演示回放失败 error_type=%s", type(error).__name__)
        raise _api_error(409, "REPLAY_FAILED", "内置演示回放暂时失败") from error


def _api_error(status_code: int, code: str, message: str) -> HTTPException:
    """构造稳定且不包含配置值的 replay 错误。"""
    return HTTPException(status_code, detail={"code": code, "message": message})
