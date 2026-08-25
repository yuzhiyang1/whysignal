"""模型调用、失败关闭与证据引用验证。"""

import asyncio
import json
import unicodedata
from collections.abc import Mapping

import regex
from pydantic import ValidationError

from whysignal.agent.models import (
    EvidencePackageItem,
    InvestigationRequest,
    InvestigationResult,
    ModelInvestigationResult,
)
from whysignal.agent.ports import InvestigationModelPort

_FORBIDDEN_COMPACT_EXPRESSIONS = (
    "买入",
    "卖出",
    "稳赚",
    "保证收益",
    "立即交易",
    "下单",
    "提现",
    "guaranteedprofit",
    "profitguaranteed",
    "profitisguaranteed",
    "riskfreeprofit",
    "buy",
    "sell",
)
_DEFAULT_IGNORABLE = regex.compile(r"\p{Default_Ignorable_Code_Point}+")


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
            # Provider 返回的 Pydantic 实例也属于不可信输入；先拆成普通数据再深度重验，
            # 避免 model_copy(update=...) 绕过父模型或嵌套字段约束。
            validation_input = (
                raw_result.model_dump(mode="python")
                if isinstance(raw_result, ModelInvestigationResult)
                else raw_result
            )
            model_result = ModelInvestigationResult.model_validate(validation_input)
            validate_model_investigation_result(model_result, request)
            return _render_result(model_result)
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
    """兼容验证应用结果中的引用选择；展示字段不属于模型信任边界。"""
    model_result = ModelInvestigationResult(
        confirmed_facts=result.confirmed_facts,
        supporting_evidence=result.supporting_evidence,
        counter_evidence=result.counter_evidence,
        confidence=result.confidence,
        decision=result.decision,
    )
    validate_model_investigation_result(model_result, request)


def validate_model_investigation_result(
    result: ModelInvestigationResult,
    request: InvestigationRequest,
) -> None:
    """验证模型可控字段只选择白名单规范事实、角色与稳定引用。"""
    serialized_result = _compact_safety_text(
        json.dumps(result.model_dump(mode="json"), ensure_ascii=False)
    )
    matched_expression = next(
        (
            expression
            for expression in _FORBIDDEN_COMPACT_EXPRESSIONS
            if expression in serialized_result
        ),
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

def _normalize_free_text(value: str) -> str:
    """先兼容分解再过滤格式/组合/控制字符，最后统一兼容字符与空白。"""
    decomposed = _DEFAULT_IGNORABLE.sub("", unicodedata.normalize("NFKD", value))
    filtered = "".join(
        character
        for character in decomposed
        if unicodedata.category(character) not in {"Cf", "Mn", "Me"}
        and not unicodedata.category(character).startswith("C")
    )
    return " ".join(unicodedata.normalize("NFKC", filtered).split())


def _compact_safety_text(value: str) -> str:
    """移除可用于拆分禁语的空白和标点，同时保留字母与汉字。"""
    normalized = _normalize_free_text(value).casefold()
    return "".join(
        character
        for character in normalized
        if not unicodedata.category(character).startswith(("P", "Z"))
        and not character.isspace()
    )


def _render_result(result: ModelInvestigationResult) -> InvestigationResult:
    """用固定 code/template 生成全部展示文本，模型没有对应输入字段。"""
    explanation = (
        f"EVIDENCE_SUMMARY：本次结论基于 {len(result.confirmed_facts)} 条已确认事实、"
        f"{len(result.supporting_evidence)} 条支持证据和 "
        f"{len(result.counter_evidence)} 条反向证据；所有事实均来自已验证 EvidenceRef。"
    )
    unknowns = (
        ["UNKNOWN_EVIDENCE_BALANCE：当前引用结构未形成单向结论。"]
        if result.decision == "INCONCLUSIVE"
        else []
    )
    return InvestigationResult(
        confirmed_facts=result.confirmed_facts,
        supporting_evidence=result.supporting_evidence,
        counter_evidence=result.counter_evidence,
        unknowns=unknowns,
        explanation=explanation,
        confidence=result.confidence,
        next_conditions=[
            "NEXT_RULE_EVALUATION：等待新的 UTC observation 槽后重新运行确定性规则。"
        ],
        decision=result.decision,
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
        unknowns=[f"{reason}：模型结构化选择未通过应用验证。"],
        explanation=f"{reason}：本次没有采用任何模型生成文本。",
        confidence=0.0,
        next_conditions=["RETRY_SAME_BOUNDARY：在相同 as_of 证据边界内安全重试。"],
        decision="INCONCLUSIVE",
    )
