"""WhySignal FastAPI 应用工厂。"""

from fastapi import FastAPI

from whysignal.api.health import router as health_router
from whysignal.config import Settings


def create_app(settings: Settings | None = None) -> FastAPI:
    """创建仅支持演示模式的 WhySignal HTTP 应用。

    允许测试传入配置实例，生产入口则在应用创建时验证环境配置。
    """
    app = FastAPI(title="WhySignal", version="0.1.0")
    app.state.settings = settings or Settings()
    app.include_router(health_router)
    return app


app = create_app()
