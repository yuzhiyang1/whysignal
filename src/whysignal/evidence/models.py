"""不依赖 Semantica 类型的证据领域模型。"""

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from enum import StrEnum
from hashlib import sha256
from typing import Literal

type JsonScalar = str | int | float | bool | None
type JsonValue = JsonScalar | list[JsonValue] | dict[str, JsonValue]
type JsonObject = Mapping[str, JsonValue]
type Instrument = Literal["BTC-USDT-SWAP"]


class EvidenceKind(StrEnum):
    """WhySignal 写入 Semantica 的稳定决策价值对象类型。"""

    OBSERVATION = "Observation"
    DERIVED_FEATURE = "DerivedFeature"
    RULE_CONDITION = "RuleCondition"
    SIGNAL_CANDIDATE = "SignalCandidate"
    AGENT_DECISION = "AgentDecision"
    OUTCOME = "Outcome"
    USER_FEEDBACK = "UserFeedback"


class EvidenceRelationType(StrEnum):
    """EvidencePort 暴露的稳定 PROV-O 关系名称。"""

    WAS_DERIVED_FROM = "wasDerivedFrom"
    USED = "used"
    WAS_GENERATED_BY = "wasGeneratedBy"
    WAS_ATTRIBUTED_TO = "wasAttributedTo"


class ExportFormat(StrEnum):
    """当前可迁移证据包的格式。"""

    JSON = "json"


@dataclass(frozen=True, slots=True)
class EvidenceObservation:
    """一次具备决策价值的原始市场观察。"""

    external_id: str
    observed_at: datetime
    source: str
    content_hash: str
    metadata: JsonObject = field(default_factory=dict)
    instrument: Instrument = "BTC-USDT-SWAP"

    def __post_init__(self) -> None:
        _validate_evidence_fields(
            self.external_id,
            self.observed_at,
            self.content_hash,
            self.instrument,
        )


@dataclass(frozen=True, slots=True)
class EvidenceFeature:
    """由确定性公式生成的版本化指标。"""

    external_id: str
    calculated_at: datetime
    feature_type: str
    content_hash: str
    metadata: JsonObject = field(default_factory=dict)
    instrument: Instrument = "BTC-USDT-SWAP"

    def __post_init__(self) -> None:
        _validate_evidence_fields(
            self.external_id,
            self.calculated_at,
            self.content_hash,
            self.instrument,
        )


@dataclass(frozen=True, slots=True)
class EvidenceRuleCondition:
    """规则针对一个 Feature 求值得到的显式条件实体。"""

    external_id: str
    evaluated_at: datetime
    name: str
    passed: bool
    content_hash: str
    metadata: JsonObject = field(default_factory=dict)
    instrument: Instrument = "BTC-USDT-SWAP"

    def __post_init__(self) -> None:
        _validate_evidence_fields(
            self.external_id,
            self.evaluated_at,
            self.content_hash,
            self.instrument,
        )
        if not self.name.strip():
            raise ValueError("RuleCondition name 不能为空")


@dataclass(frozen=True, slots=True)
class EvidenceSignalCandidate:
    """由 Feature 与全部规则条件共同派生的稳定候选实体。"""

    external_id: str
    created_at: datetime
    rule_version: str
    content_hash: str
    metadata: JsonObject = field(default_factory=dict)
    instrument: Instrument = "BTC-USDT-SWAP"

    def __post_init__(self) -> None:
        _validate_evidence_fields(
            self.external_id,
            self.created_at,
            self.content_hash,
            self.instrument,
        )
        if not self.rule_version.strip():
            raise ValueError("SignalCandidate rule_version 不能为空")


@dataclass(frozen=True, slots=True)
class EvidenceDecision:
    """Agent 基于已有证据作出的可审计决定。"""

    external_id: str
    decided_at: datetime
    outcome: str
    reasoning: str
    content_hash: str
    confidence: float = 0.5
    metadata: JsonObject = field(default_factory=dict)
    instrument: Instrument = "BTC-USDT-SWAP"

    def __post_init__(self) -> None:
        _validate_evidence_fields(
            self.external_id,
            self.decided_at,
            self.content_hash,
            self.instrument,
        )
        if not 0 <= self.confidence <= 1:
            raise ValueError("confidence 必须位于 0 到 1 之间")


@dataclass(frozen=True, slots=True)
class EvidenceOutcome:
    """评估窗口到期后，由候选与实际市场观察共同派生的事后结果。"""

    external_id: str
    outcome_id: str
    signal_id: str
    evaluated_at: datetime
    evaluation_due_at: datetime
    direction: Literal["UP", "DOWN", "FLAT"]
    realized_return_pct: Decimal
    max_abs_move_pct: Decimal
    evaluation_version: str
    content_hash: str
    metadata: JsonObject = field(default_factory=dict)
    instrument: Instrument = "BTC-USDT-SWAP"

    def __post_init__(self) -> None:
        """收紧身份、embargo 时间和精确指标，避免把未到期结果写成证据。"""
        _validate_evidence_fields(
            self.external_id,
            self.evaluated_at,
            self.content_hash,
            self.instrument,
        )
        _require_utc(self.evaluation_due_at, "evaluation_due_at")
        if self.evaluated_at < self.evaluation_due_at:
            raise ValueError("Outcome evaluated_at 不能早于 evaluation_due_at")
        if not self.outcome_id.strip() or not self.signal_id.strip():
            raise ValueError("Outcome signal_id 和 outcome_id 不能为空")
        if self.evaluation_version != "outcome.v1":
            raise ValueError("WhySignal v0.1 只支持 outcome.v1")
        if self.direction not in {"UP", "DOWN", "FLAT"}:
            raise ValueError("Outcome direction 必须是 UP、DOWN 或 FLAT")
        if not self.realized_return_pct.is_finite() or not self.max_abs_move_pct.is_finite():
            raise ValueError("Outcome 百分比必须是有限 Decimal")
        if self.max_abs_move_pct < 0:
            raise ValueError("Outcome max_abs_move_pct 不能为负数")


@dataclass(frozen=True, slots=True)
class EvidenceUserFeedback:
    """用户在决策之后提交、且必须挂接到 AgentDecision 的反馈事实。"""

    external_id: str
    feedback_id: str
    signal_id: str
    submitted_at: datetime
    feedback_type: Literal["VALUABLE", "NOISE", "EXPLANATION_ERROR"]
    comment: str | None
    content_hash: str
    metadata: JsonObject = field(default_factory=dict)
    instrument: Instrument = "BTC-USDT-SWAP"

    def __post_init__(self) -> None:
        """校验反馈身份、类型与可选评论，拒绝空白或伪造业务值。"""
        _validate_evidence_fields(
            self.external_id,
            self.submitted_at,
            self.content_hash,
            self.instrument,
        )
        if not self.feedback_id.strip() or not self.signal_id.strip():
            raise ValueError("UserFeedback signal_id 和 feedback_id 不能为空")
        if self.feedback_type not in {"VALUABLE", "NOISE", "EXPLANATION_ERROR"}:
            raise ValueError("UserFeedback feedback_type 无效")
        if self.comment is not None and not self.comment.strip():
            raise ValueError("UserFeedback comment 不能为空白")


@dataclass(frozen=True, slots=True)
class EvidenceRef:
    """业务层可长期保存且与 Semantica 实现无关的证据引用。"""

    entity_id: str
    kind: EvidenceKind
    occurred_at: datetime
    content_hash: str


@dataclass(frozen=True, slots=True)
class EvidenceRelation:
    """稳定实体、活动或主体 ID 之间的 PROV-O 关系。"""

    relation_type: EvidenceRelationType
    subject_id: str
    object_id: str


@dataclass(frozen=True, slots=True)
class EvidenceLineageEntry:
    """依据链读取 DTO，补充 Semantica 已持久化的可公开调查语义。"""

    ref: EvidenceRef
    source: str | None
    formula_version: str | None
    rule_version: str | None
    agent_decision: str | None
    metadata: JsonObject = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class EvidenceLineage:
    """从根证据向上游追溯得到的业务无关依据链。"""

    root_ref: EvidenceRef
    refs: tuple[EvidenceRef, ...]
    relations: tuple[EvidenceRelation, ...]
    entries: tuple[EvidenceLineageEntry, ...] = ()

    def related_ids(self, relation_type: EvidenceRelationType) -> tuple[str, ...]:
        """返回根实体或其生成活动在指定关系下直接引用的 ID。"""
        subjects = {self.root_ref.entity_id}
        if relation_type is EvidenceRelationType.USED:
            subjects.update(
                relation.object_id
                for relation in self.relations
                if relation.subject_id == self.root_ref.entity_id
                and relation.relation_type is EvidenceRelationType.WAS_GENERATED_BY
            )
        return tuple(
            relation.object_id
            for relation in self.relations
            if relation.subject_id in subjects
            and relation.relation_type is relation_type
        )


@dataclass(frozen=True, slots=True)
class IntegrityResult:
    """证据行、全局哈希链和决策状态的一致性检查结果。"""

    ref: EvidenceRef
    valid: bool
    checked_entries: int
    failures: tuple[str, ...] = ()


def make_evidence_ref(
    kind: EvidenceKind,
    external_id: str,
    occurred_at: datetime,
    content_hash: str,
) -> EvidenceRef:
    """只依赖领域字段生成跨进程稳定引用，供 outbox 预先固化 ID。"""
    digest = sha256(external_id.encode("utf-8")).hexdigest()
    return EvidenceRef(
        entity_id=f"whysignal:{kind.value.lower()}:{digest}",
        kind=kind,
        occurred_at=occurred_at,
        content_hash=content_hash,
    )


def _validate_evidence_fields(
    external_id: str,
    occurred_at: datetime,
    content_hash: str,
    instrument: str,
) -> None:
    """收紧持久化 ID、UTC 时间与 SHA-256 哈希的共同边界。"""
    if not external_id.strip():
        raise ValueError("external_id 不能为空")
    if occurred_at.tzinfo is None or occurred_at.utcoffset() is None:
        raise ValueError("证据时间必须包含 UTC 时区")
    if occurred_at.utcoffset() != UTC.utcoffset(occurred_at):
        raise ValueError("证据时间必须使用 UTC")
    if instrument != "BTC-USDT-SWAP":
        raise ValueError("WhySignal v0.1 只支持 BTC-USDT-SWAP")
    invalid_hash_character = any(
        character not in "0123456789abcdef" for character in content_hash
    )
    if len(content_hash) != 64 or invalid_hash_character:
        raise ValueError("content_hash 必须是小写 SHA-256 十六进制字符串")


def _require_utc(value: datetime, field_name: str) -> None:
    """证据领域时间必须明确使用 UTC。"""
    if value.tzinfo is None or value.utcoffset() != UTC.utcoffset(value):
        raise ValueError(f"{field_name} 必须使用 UTC")
