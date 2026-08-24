"""调查模型的可替换应用端口。"""

from typing import Protocol

from whysignal.agent.models import InvestigationRequest, InvestigationResult


class InvestigationModelPort(Protocol):
    """只接收受控证据包并返回严格结构化调查结果的模型端口。"""

    async def investigate(self, request: InvestigationRequest) -> InvestigationResult:
        """调查一个已由确定性规则产生的候选事件。"""
        ...
