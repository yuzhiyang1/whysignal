"""调查模型的可替换应用端口。"""

from collections.abc import Sequence
from datetime import datetime
from typing import Protocol

from whysignal.agent.models import (
    ContextEvidence,
    InvestigationRequest,
    ModelInvestigationResult,
)


class InvestigationModelPort(Protocol):
    """只接收受控证据包并返回严格结构化调查结果的模型端口。"""

    async def investigate(self, request: InvestigationRequest) -> ModelInvestigationResult:
        """调查一个已由确定性规则产生的候选事件。"""
        ...


class ContextSourcePort(Protocol):
    """按候选与截止时间读取可验证的额外上下文证据。"""

    async def load_context(
        self,
        *,
        candidate_key: str,
        instrument: str,
        as_of: datetime,
    ) -> Sequence[ContextEvidence]:
        """返回不晚于 as_of 的上下文，不得执行交易或账户操作。"""
        ...
