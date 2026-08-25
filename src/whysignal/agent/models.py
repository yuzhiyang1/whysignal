"""调查 Agent 的严格输入、引用声明与结构化结果。"""

import re
from datetime import UTC, datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from whysignal.evidence.models import JsonValue

type InvestigationDecision = Literal["NOTIFY", "SUPPRESS", "INCONCLUSIVE"]
type EvidenceRole = Literal["CONFIRMED", "SUPPORTING", "COUNTER", "CONTEXT"]
type PackageEvidenceKind = Literal[
    "Observation",
    "DerivedFeature",
    "RuleCondition",
    "SignalCandidate",
]

_EVIDENCE_REF_PATTERN = re.compile(
    r"^whysignal:(?:observation|derivedfeature|rulecondition|signalcandidate|agentdecision):[0-9a-f]{64}$"
)


class CitedClaim(BaseModel):
    """一条只能由至少一个稳定 EvidenceRef 支撑的事实声明。"""

    model_config = ConfigDict(extra="forbid", frozen=True)

    claim: str = Field(min_length=1)
    evidence_refs: list[str] = Field(min_length=1)

    @field_validator("claim")
    @classmethod
    def _reject_blank_claim(cls, value: str) -> str:
        """拒绝只有空白字符的声明。"""
        if not value.strip():
            raise ValueError("claim 不能为空")
        return value

    @field_validator("evidence_refs")
    @classmethod
    def _validate_evidence_refs(cls, value: list[str]) -> list[str]:
        """确保所有引用都符合 EvidencePort 的稳定实体 ID 语法。"""
        if any(_EVIDENCE_REF_PATTERN.fullmatch(item) is None for item in value):
            raise ValueError("evidence_refs 包含不可解析的 EvidenceRef")
        if len(set(value)) != len(value):
            raise ValueError("evidence_refs 不能重复")
        return value


class EvidencePackageItem(BaseModel):
    """可交给模型的一条白名单事实，外部文本始终按不可信数据处理。"""

    model_config = ConfigDict(extra="forbid", frozen=True)

    evidence_ref: str
    evidence_kind: PackageEvidenceKind
    occurred_at: datetime
    content_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    fact: str = Field(min_length=1)
    role: EvidenceRole
    metadata: dict[str, JsonValue] = Field(default_factory=dict)

    @field_validator("evidence_ref")
    @classmethod
    def _validate_evidence_ref(cls, value: str) -> str:
        """只接受 EvidencePort 可解析的稳定实体 ID。"""
        if _EVIDENCE_REF_PATTERN.fullmatch(value) is None:
            raise ValueError("evidence_ref 不是可解析的 EvidenceRef")
        return value

    @field_validator("occurred_at")
    @classmethod
    def _require_utc(cls, value: datetime) -> datetime:
        """证据包时间必须明确使用 UTC。"""
        if value.tzinfo is None or value.utcoffset() != UTC.utcoffset(value):
            raise ValueError("occurred_at 必须使用 UTC")
        return value

    @field_validator("fact")
    @classmethod
    def _reject_blank_fact(cls, value: str) -> str:
        """模型只能选择有内容的规范事实。"""
        if not value.strip():
            raise ValueError("fact 不能为空")
        return value

    @model_validator(mode="after")
    def _match_ref_kind(self) -> "EvidencePackageItem":
        """防止模型包把派生实体伪装成 Observation 或反向伪装。"""
        ref_kind = self.evidence_ref.split(":", maxsplit=2)[1]
        expected_ref_kind = {
            "Observation": "observation",
            "DerivedFeature": "derivedfeature",
            "RuleCondition": "rulecondition",
            "SignalCandidate": "signalcandidate",
        }[self.evidence_kind]
        if ref_kind != expected_ref_kind:
            raise ValueError("evidence_kind 与 evidence_ref 实体类型不一致")
        return self


class ContextEvidence(BaseModel):
    """外部上下文端口返回的带角色事实；进入模型前转换为稳定证据实体。"""

    model_config = ConfigDict(extra="forbid", frozen=True)

    external_id: str = Field(min_length=1)
    occurred_at: datetime
    source: str = Field(min_length=1)
    fact: str = Field(min_length=1)
    role: Literal["SUPPORTING", "COUNTER", "CONTEXT"]
    metadata: dict[str, JsonValue] = Field(default_factory=dict)

    @field_validator("occurred_at")
    @classmethod
    def _require_context_utc(cls, value: datetime) -> datetime:
        """上下文证据时间必须明确使用 UTC。"""
        if value.tzinfo is None or value.utcoffset() != UTC.utcoffset(value):
            raise ValueError("occurred_at 必须使用 UTC")
        return value


class InvestigationRequest(BaseModel):
    """模型唯一可见的候选标识、截止时间和白名单证据包。"""

    model_config = ConfigDict(extra="forbid", frozen=True)

    candidate_key: str = Field(pattern=r"^[0-9a-f]{64}$")
    instrument: Literal["BTC-USDT-SWAP"] = "BTC-USDT-SWAP"
    as_of: datetime
    evidence_package: tuple[EvidencePackageItem, ...] = Field(min_length=1)

    @model_validator(mode="after")
    def _validate_package_boundary(self) -> "InvestigationRequest":
        """拒绝未来证据和重复实体，保证模型不能看到 as_of 之后的 outcome。"""
        if self.as_of.tzinfo is None or self.as_of.utcoffset() != UTC.utcoffset(self.as_of):
            raise ValueError("as_of 必须使用 UTC")
        refs = [item.evidence_ref for item in self.evidence_package]
        if len(set(refs)) != len(refs):
            raise ValueError("evidence_package 不能包含重复 EvidenceRef")
        if any(item.occurred_at > self.as_of for item in self.evidence_package):
            raise ValueError("evidence_package 不能包含晚于 as_of 的未来证据")
        return self


class ModelInvestigationResult(BaseModel):
    """模型唯一允许返回的选择型字段，不包含任何可展示自由文本。"""

    model_config = ConfigDict(extra="forbid", frozen=True)

    confirmed_facts: list[CitedClaim]
    supporting_evidence: list[CitedClaim]
    counter_evidence: list[CitedClaim]
    confidence: float = Field(ge=0, le=1)
    decision: InvestigationDecision


class InvestigationResult(BaseModel):
    """完整且不可补默认值的调查输出；反向证据字段必须显式存在。"""

    model_config = ConfigDict(extra="forbid", frozen=True)

    confirmed_facts: list[CitedClaim]
    supporting_evidence: list[CitedClaim]
    counter_evidence: list[CitedClaim]
    unknowns: list[str]
    explanation: str = Field(min_length=1)
    confidence: float = Field(ge=0, le=1)
    next_conditions: list[str]
    decision: InvestigationDecision

    @field_validator("explanation")
    @classmethod
    def _reject_blank_explanation(cls, value: str) -> str:
        """拒绝没有可展示解释的模型输出。"""
        if not value.strip():
            raise ValueError("explanation 不能为空")
        return value
