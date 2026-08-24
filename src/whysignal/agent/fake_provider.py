"""用于 CI 和本地演示的确定性调查模型。"""

from collections.abc import Iterable

from whysignal.agent.models import (
    CitedClaim,
    EvidencePackageItem,
    InvestigationDecision,
    InvestigationRequest,
    InvestigationResult,
)


class FakeInvestigationProvider:
    """只按证据角色分组，不生成包外事实的确定性 Provider。"""

    async def investigate(self, request: InvestigationRequest) -> InvestigationResult:
        """对规范事实稳定排序，并用是否存在支持/反向证据决定结果。"""
        confirmed = _claims_for_role(request.evidence_package, "CONFIRMED")
        supporting = _claims_for_role(request.evidence_package, "SUPPORTING")
        counter = _claims_for_role(request.evidence_package, "COUNTER")
        if counter:
            decision: InvestigationDecision = "SUPPRESS"
            explanation = "当前反向证据不足以支持发送信号，保留依据并继续观察。"
        elif supporting:
            decision = "NOTIFY"
            explanation = "当前确定性条件已满足，发送仅供观察的市场状态信号。"
        else:
            decision = "INCONCLUSIVE"
            explanation = "当前依据只能确认市场事实，尚不足以形成可发送信号。"
        return InvestigationResult(
            confirmed_facts=confirmed,
            supporting_evidence=supporting,
            counter_evidence=counter,
            unknowns=([] if counter else ["白名单证据包未提供额外反向上下文。"]),
            explanation=explanation,
            confidence=0.75 if decision == "NOTIFY" else 0.5,
            next_conditions=["继续观察下一采集槽的价格、持仓量和资金费率。"],
            decision=decision,
        )


def _claims_for_role(
    items: Iterable[EvidencePackageItem],
    role: str,
) -> list[CitedClaim]:
    """把指定角色的规范事实转成按内容和实体 ID 排序的引用声明。"""
    selected = sorted(
        (item for item in items if item.role == role),
        key=lambda item: (item.fact, item.evidence_ref),
    )
    return [
        CitedClaim(claim=item.fact, evidence_refs=[item.evidence_ref])
        for item in selected
    ]
