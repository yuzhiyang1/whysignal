"""模型调用、失败关闭与证据引用验证。"""

import asyncio
import json
from collections.abc import Mapping

from pydantic import ValidationError

from whysignal.agent.models import (
    EvidencePackageItem,
    InvestigationRequest,
    InvestigationResult,
)
from whysignal.agent.ports import InvestigationModelPort

_FORBIDDEN_EXPRESSIONS = (
    "买入",
    "卖出",
    "稳赚",
    "保证收益",
    "立即交易",
    "下单",
    "提现",
    "guaranteed profit",
    "buy",
    "sell",
)


class InvestigationValidationError(ValueError):
    """模型结果违反白名单证据或安全表达约束。"""


class Investigator:
    """在固定超时和验证边界内调用可替换调查模型。"""

    def __init__(
        self,
        model: InvestigationModelPort,
        *,
        timeout_seconds: float = 15.0,
    ) -> None:
        """绑定模型端口；超时必须为正数以维持失败关闭语义。"""
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds 必须为正数")
        self._model = model
        self._timeout_seconds = timeout_seconds

    async def investigate(self, request: InvestigationRequest) -> InvestigationResult:
        """调用模型并验证完整 Schema、引用和禁语，任何失败均转为待观察。"""
        try:
            async with asyncio.timeout(self._timeout_seconds):
                raw_result = await self._model.investigate(request)
            result = InvestigationResult.model_validate(raw_result)
            validate_investigation_result(result, request)
            return result
        except TimeoutError:
            return _inconclusive_result("MODEL_TIMEOUT")
        except (ValidationError, InvestigationValidationError):
            return _inconclusive_result("INVALID_MODEL_OUTPUT")
        except Exception:  # noqa: BLE001 - 模型适配器失败必须统一失败关闭
            return _inconclusive_result("MODEL_FAILURE")


def validate_investigation_result(
    result: InvestigationResult,
    request: InvestigationRequest,
) -> None:
    """验证每条事实都原样来自本次白名单包且只引用包内实体。"""
    serialized_result = json.dumps(
        result.model_dump(mode="json"), ensure_ascii=False
    ).casefold()
    matched_expression = next(
        (expression for expression in _FORBIDDEN_EXPRESSIONS if expression in serialized_result),
        None,
    )
    if matched_expression is not None:
        raise InvestigationValidationError(f"调查结果包含禁用表达：{matched_expression}")

    allowed_items = {item.evidence_ref: item for item in request.evidence_package}
    if result.decision == "NOTIFY" and (
        not result.confirmed_facts or not result.supporting_evidence
    ):
        raise InvestigationValidationError(
            "NOTIFY 必须同时包含已确认事实和支持证据的引用声明"
        )

    sections = (
        ("confirmed_facts", result.confirmed_facts, frozenset({"CONFIRMED"})),
        ("supporting_evidence", result.supporting_evidence, frozenset({"SUPPORTING"})),
        ("counter_evidence", result.counter_evidence, frozenset({"COUNTER"})),
    )
    for section_name, claims, allowed_roles in sections:
        for claim in claims:
            _validate_claim(
                claim.claim,
                claim.evidence_refs,
                allowed_items,
                allowed_roles,
                section_name,
            )


def _validate_claim(
    claim: str,
    evidence_refs: list[str],
    allowed_items: Mapping[str, EvidencePackageItem],
    allowed_roles: frozenset[str],
    section_name: str,
) -> None:
    """确保声明的每个引用都属于包内同一规范事实和对应证据角色。"""
    for evidence_ref in evidence_refs:
        item = allowed_items.get(evidence_ref)
        if item is None:
            raise InvestigationValidationError(
                f"EvidenceRef 不在白名单 evidence package：{evidence_ref}"
            )
        if item.role not in allowed_roles:
            raise InvestigationValidationError(
                f"{section_name} 引用了不匹配的证据角色：{item.role}"
            )
        if item.fact != claim:
            raise InvestigationValidationError("claim 不是所引用证据中的规范事实")


def _inconclusive_result(reason: str) -> InvestigationResult:
    """生成不引用未验证模型文本的确定性失败结果。"""
    return InvestigationResult(
        confirmed_facts=[],
        supporting_evidence=[],
        counter_evidence=[],
        unknowns=["调查模型未形成通过安全验证的结构化结果。"],
        explanation=f"{reason}：保留候选及确定性依据，等待后续重试或人工查看。",
        confidence=0.0,
        next_conditions=["在相同 as_of 证据边界内安全重试调查。"],
        decision="INCONCLUSIVE",
    )
