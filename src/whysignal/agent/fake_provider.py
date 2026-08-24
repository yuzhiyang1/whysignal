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
    """只按支持与反向证据数量裁决、不生成包外事实的确定性 Provider。"""

    async def investigate(self, request: InvestigationRequest) -> InvestigationResult:
        """对规范事实稳定排序，并用是否存在支持/反向证据决定结果。"""
        confirmed = _claims_for_role(request.evidence_package, "CONFIRMED")
        supporting = _claims_for_role(request.evidence_package, "SUPPORTING")
        counter = _claims_for_role(request.evidence_package, "COUNTER")
        if len(counter) > len(supporting):
            decision: InvestigationDecision = "SUPPRESS"
            explanation = "反向证据数量超过支持证据，抑制本次候选。"
        elif supporting and len(supporting) > len(counter):
            decision = "NOTIFY"
            explanation = "当前确定性条件已满足，发送仅供观察的市场状态信号。"
        else:
            decision = "INCONCLUSIVE"
            explanation = "支持与反向证据数量相同，当前结论存在冲突。"
        return InvestigationResult(
            confirmed_facts=confirmed,
            supporting_evidence=supporting,
            counter_evidence=counter,
            unknowns=(
                ["支持与反向证据冲突仍待确认。"]
                if supporting and counter
                else ["白名单证据包未提供额外反向上下文。"]
            ),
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
