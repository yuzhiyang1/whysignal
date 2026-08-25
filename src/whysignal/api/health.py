"""应用健康检查接口。"""

from typing import Any, cast

from fastapi import APIRouter, Request

from whysignal.config import Settings

router = APIRouter(prefix="/api", tags=["health"])


@router.get("/health")
def get_health(request: Request) -> dict[str, Any]:
    """返回不含敏感配置的演示服务运行状态。

    骨架阶段不主动探测数据库或 Semantica，避免健康检查意外连接外部依赖；
    `not_checked` 明确表示该依赖的连通性尚未验证。
    """
    settings = cast(Settings, request.app.state.settings)
    return {
        "status": "ok",
        "version": "0.1.0",
        "mode": settings.mode,
        "dependencies": {
            "database": "not_checked",
            "semantica": "not_checked",
        },
    }
