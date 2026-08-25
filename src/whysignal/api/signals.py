"""只读信号查询与用户反馈 HTTP API。"""

import asyncio
import base64
import hashlib
import hmac
import json
from datetime import UTC, datetime
from typing import Annotated, Literal, cast
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from pydantic import BaseModel, ConfigDict, Field, field_validator
from sqlalchemy import and_, or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from whysignal.agent.models import CitedClaim, InvestigationResult
from whysignal.api.dependencies import AppDependencies
from whysignal.evidence.models import EvidenceKind, EvidenceLineageEntry, EvidenceRef, JsonValue
from whysignal.evidence.port import EvidencePort
from whysignal.evidence.post_decision import PostDecisionEvidenceService
from whysignal.persistence.models import SignalOutcomeRecord, SignalRecord
from whysignal.persistence.repositories import (
    PostDecisionEvidenceOutboxRepository,
    UserFeedbackRepository,
)
from whysignal.signals.models import SignalStatus

router = APIRouter(prefix="/api/signals", tags=["signals"])

_DISCLAIMER = "仅用于信息研究与风险观察，不构成投资建议，也不提供自动交易能力。"
_VALIDATION_WARNING = "演示阈值，未经历史验证"


class ApiClaim(BaseModel):
    """一条展示事实及其稳定依据引用。"""

    model_config = ConfigDict(extra="forbid")

    claim: str
    evidence_refs: list[str]


class DataFreshness(BaseModel):
    """信号截止时间相对最新输入事实的可审计新鲜度。"""

    as_of: datetime
    latest_observed_at: datetime
    oldest_component_observed_at: datetime
    age_seconds: float
    is_stale: bool
    threshold_seconds: float


class SignalDetailResponse(BaseModel):
    """信号卡片完整依据，禁止省略反向证据与未知项。"""

    id: UUID
    instrument: str
    status: SignalStatus
    pending: bool
    validation_status: str
    validation_warning: str | None
    summary: str
    rule_version: str
    window_start: datetime
    window_end: datetime
    confirmed_facts: list[ApiClaim]
    supporting_evidence: list[ApiClaim]
    counter_evidence: list[ApiClaim]
    unknowns: list[str]
    explanation: str
    confidence: float | None
    next_conditions: list[str]
    data_freshness: DataFreshness
    disclaimer: str
    evidence_url: str
    outcome: "SignalOutcomeResponse | None" = None


class SignalOutcomeResponse(BaseModel):
    """到期后实际市场表现；只陈述事实，不表达预测准确率。"""

    evaluated_at: datetime
    evaluation_due_at: datetime
    direction: Literal["UP", "DOWN", "FLAT"]
    realized_return_pct: str
    max_abs_move_pct: str
    evidence_status: Literal["PENDING", "RECORDED"]
    evidence_ref: str | None


class SignalListItem(BaseModel):
    """列表页所需的稳定信号摘要。"""

    id: UUID
    instrument: str
    status: SignalStatus
    validation_status: str
    validation_warning: str | None
    summary: str
    score: float
    window_start: datetime
    window_end: datetime
    created_at: datetime
    evidence_url: str


class SignalListResponse(BaseModel):
    """游标分页的信号列表响应。"""

    items: list[SignalListItem]
    next_cursor: str | None


class EvidenceReferenceResponse(BaseModel):
    """可公开的稳定证据实体，不包含本地路径与后端配置。"""

    entity_id: str
    kind: EvidenceKind
    occurred_at: datetime
    content_hash: str
    source: str | None
    formula_version: str | None
    rule_version: str | None
    agent_decision: str | None
    metadata: dict[str, object]


class EvidenceRelationResponse(BaseModel):
    """证据链中的一条稳定关系。"""

    relation_type: str
    subject_id: str
    object_id: str


class EvidenceIntegrityResponse(BaseModel):
    """不暴露后端故障细节的完整性检查摘要。"""

    valid: bool
    checked_entries: int


class SignalEvidenceResponse(BaseModel):
    """详情页可展开的依据时间线与关系。"""

    root_ref: EvidenceReferenceResponse
    root_refs: list[EvidenceReferenceResponse]
    references: list[EvidenceReferenceResponse]
    relations: list[EvidenceRelationResponse]
    integrity: EvidenceIntegrityResponse


class FeedbackRequest(BaseModel):
    """用户对信号价值或解释质量提交的一种明确反馈。"""

    model_config = ConfigDict(extra="forbid")

    feedback_type: Literal["VALUABLE", "NOISE", "EXPLANATION_ERROR"]
    comment: str | None = Field(default=None, min_length=1, max_length=1000)

    @field_validator("comment")
    @classmethod
    def reject_blank_comment(cls, value: str | None) -> str | None:
        """评论若出现则必须包含可读内容。"""
        if value is not None and not value.strip():
            raise ValueError("comment 不能为空白")
        return value


class FeedbackResponse(BaseModel):
    """反馈幂等写入后的公开确认信息。"""

    id: UUID
    signal_id: UUID
    feedback_type: str
    comment: str | None
    created_at: datetime
    evidence_status: Literal["PENDING", "RECORDED"]
    evidence_ref: str | None


def get_dependencies(request: Request) -> AppDependencies:
    """从应用状态读取工厂已创建的依赖，不在模块导入时连接外部服务。"""
    dependencies = getattr(request.app.state, "dependencies", None)
    if not isinstance(dependencies, AppDependencies):
        raise RuntimeError("应用依赖尚未初始化")
    return dependencies


def get_session_factory(
    dependencies: Annotated[AppDependencies, Depends(get_dependencies)],
) -> async_sessionmaker[AsyncSession]:
    """向路由暴露窄化后的异步会话工厂。"""
    return dependencies.session_factory


def get_evidence_port(
    dependencies: Annotated[AppDependencies, Depends(get_dependencies)],
) -> EvidencePort:
    """返回生命周期内创建的 EvidencePort；缺失时稳定归类为服务未就绪。"""
    if dependencies.evidence_port is None:
        raise _api_error(409, "EVIDENCE_NOT_READY", "依据服务尚未就绪")
    return dependencies.evidence_port


@router.get("", response_model=SignalListResponse)
async def list_signals(
    request: Request,
    session_factory: Annotated[
        async_sessionmaker[AsyncSession], Depends(get_session_factory)
    ],
    status: SignalStatus | None = None,
    cursor: str | None = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
) -> SignalListResponse:
    """按状态过滤并使用创建时间与 UUID 组成的稳定游标倒序查询。"""
    statement = select(SignalRecord)
    if status is not None:
        statement = statement.where(SignalRecord.status == status)
    if cursor is not None:
        cursor_created_at, cursor_id = _decode_cursor(
            cursor,
            secret=request.app.state.settings.cursor_secret,
            status=status,
        )
        statement = statement.where(
            or_(
                SignalRecord.created_at < cursor_created_at,
                and_(
                    SignalRecord.created_at == cursor_created_at,
                    SignalRecord.id < cursor_id,
                ),
            )
        )
    statement = statement.order_by(
        SignalRecord.created_at.desc(), SignalRecord.id.desc()
    ).limit(limit + 1)
    async with session_factory() as session:
        rows = list(await session.scalars(statement))
    has_more = len(rows) > limit
    visible_rows = rows[:limit]
    next_cursor = (
        _encode_cursor(
            visible_rows[-1].created_at,
            visible_rows[-1].id,
            secret=request.app.state.settings.cursor_secret,
            status=status,
        )
        if has_more
        else None
    )
    return SignalListResponse(
        items=[_list_item(row) for row in visible_rows],
        next_cursor=next_cursor,
    )


@router.get("/{signal_id}", response_model=SignalDetailResponse)
async def get_signal_detail(
    signal_id: UUID,
    session_factory: Annotated[
        async_sessionmaker[AsyncSession], Depends(get_session_factory)
    ],
) -> SignalDetailResponse:
    """按 ID 返回可直接渲染的完整信号卡片。"""
    async with session_factory() as session:
        signal = await session.get(SignalRecord, signal_id)
        outcome = await session.scalar(
            select(SignalOutcomeRecord).where(
                SignalOutcomeRecord.signal_id == signal_id
            )
        )
    if signal is None:
        raise _api_error(404, "SIGNAL_NOT_FOUND", "信号不存在")
    return await _detail_response(session_factory, signal, outcome)


@router.get("/{signal_id}/evidence", response_model=SignalEvidenceResponse)
async def get_signal_evidence(
    signal_id: UUID,
    session_factory: Annotated[
        async_sessionmaker[AsyncSession], Depends(get_session_factory)
    ],
    evidence_port: Annotated[EvidencePort, Depends(get_evidence_port)],
) -> SignalEvidenceResponse:
    """读取已落盘的 AgentDecision 依据链及完整性摘要。"""
    async with session_factory() as session:
        signal = await session.get(SignalRecord, signal_id)
        post_decision_rows = await PostDecisionEvidenceOutboxRepository(
            session
        ).list_for_signal(signal_id)
    if signal is None:
        raise _api_error(404, "SIGNAL_NOT_FOUND", "信号不存在")
    raw_ref = signal.snapshot.get("decision_ref")
    if not isinstance(raw_ref, dict):
        raise _api_error(409, "EVIDENCE_NOT_READY", "信号依据尚未完成")
    if any(row.status != "RECORDED" for row in post_decision_rows):
        raise _api_error(409, "EVIDENCE_NOT_READY", "事后依据仍在恢复")
    try:
        decision_root = _evidence_ref(raw_ref)
        if decision_root.kind is not EvidenceKind.AGENT_DECISION:
            raise ValueError("decision root 类型不匹配")
        post_decision_roots: list[EvidenceRef] = []
        expected_kinds = {
            "OUTCOME": EvidenceKind.OUTCOME,
            "USER_FEEDBACK": EvidenceKind.USER_FEEDBACK,
        }
        for row in post_decision_rows:
            if not isinstance(row.evidence_ref, dict):
                raise ValueError("RECORDED outbox 缺少 EvidenceRef")
            root = _evidence_ref(row.evidence_ref)
            if root.kind is not expected_kinds.get(row.aggregate_kind):
                raise ValueError("事后证据 root 类型不匹配")
            post_decision_roots.append(root)
        root_refs = [decision_root, *post_decision_roots]
        if len({item.entity_id for item in root_refs}) != len(root_refs):
            raise ValueError("证据 root 重复")
    except (KeyError, TypeError, ValueError) as error:
        raise _api_error(
            409,
            "EVIDENCE_INTEGRITY_FAILED",
            "信号依据完整性校验失败",
        ) from error
    try:
        integrity_results = [
            await asyncio.to_thread(evidence_port.verify_integrity, root_ref)
            for root_ref in root_refs
        ]
    except Exception as error:  # noqa: BLE001 - 外部存储细节不得进入 HTTP 响应
        raise _api_error(409, "EVIDENCE_UNAVAILABLE", "信号依据暂时不可用") from error
    if any(not item.valid for item in integrity_results):
        raise _api_error(409, "EVIDENCE_INTEGRITY_FAILED", "信号依据完整性校验失败")
    try:
        lineages = [
            await asyncio.to_thread(evidence_port.get_lineage, root_ref)
            for root_ref in root_refs
        ]
    except Exception as error:  # noqa: BLE001 - 外部存储细节不得进入 HTTP 响应
        raise _api_error(409, "EVIDENCE_UNAVAILABLE", "信号依据暂时不可用") from error
    entries_by_id = {
        entry.ref.entity_id: entry
        for lineage in lineages
        for entry in lineage.entries
    }
    refs_by_id = {
        ref.entity_id: ref for lineage in lineages for ref in lineage.refs
    }
    relations_by_key = {
        (
            relation.relation_type.value,
            relation.subject_id,
            relation.object_id,
        ): relation
        for lineage in lineages
        for relation in lineage.relations
    }
    return SignalEvidenceResponse(
        root_ref=_reference_response(
            root_refs[0],
            entries_by_id.get(root_refs[0].entity_id),
        ),
        root_refs=[
            _reference_response(ref, entries_by_id.get(ref.entity_id))
            for ref in root_refs
        ],
        references=[
            _reference_response(ref, entries_by_id.get(ref.entity_id))
            for ref in refs_by_id.values()
        ],
        relations=[
            EvidenceRelationResponse(
                relation_type=relation.relation_type.value,
                subject_id=relation.subject_id,
                object_id=relation.object_id,
            )
            for relation in relations_by_key.values()
        ],
        integrity=EvidenceIntegrityResponse(
            valid=True,
            checked_entries=len(refs_by_id),
        ),
    )


@router.post("/{signal_id}/feedback", response_model=FeedbackResponse, status_code=201)
async def submit_signal_feedback(
    signal_id: UUID,
    payload: FeedbackRequest,
    response: Response,
    session_factory: Annotated[
        async_sessionmaker[AsyncSession], Depends(get_session_factory)
    ],
    dependencies: Annotated[AppDependencies, Depends(get_dependencies)],
) -> FeedbackResponse:
    """PG-first 幂等保存反馈，并明确返回 Semantica RECORDED/PENDING 状态。"""
    async with session_factory() as session, session.begin():
        signal = await session.get(SignalRecord, signal_id)
        if signal is None:
            raise _api_error(404, "SIGNAL_NOT_FOUND", "信号不存在")
        raw_decision_ref = signal.snapshot.get("decision_ref")
        try:
            decision_ref = (
                _evidence_ref(raw_decision_ref)
                if isinstance(raw_decision_ref, dict)
                else None
            )
        except (KeyError, TypeError, ValueError):
            decision_ref = None
        if (
            decision_ref is None
            or decision_ref.kind is not EvidenceKind.AGENT_DECISION
            or SignalStatus(signal.status)
            in {SignalStatus.CANDIDATE, SignalStatus.INVESTIGATING}
        ):
            raise _api_error(
                409,
                "FEEDBACK_DECISION_NOT_READY",
                "信号决定依据尚未完成",
            )
        repository = UserFeedbackRepository(session)
        existing = await repository.find(
            signal_id=signal_id,
            feedback_type=payload.feedback_type,
        )
        if existing is not None and existing.comment != payload.comment:
            raise _api_error(
                409,
                "FEEDBACK_IDEMPOTENCY_CONFLICT",
                "该反馈类型已提交且内容不同",
            )
        feedback = await repository.get_or_create(
            signal_id=signal_id,
            feedback_type=payload.feedback_type,
            comment=payload.comment,
        )
        if feedback.comment != payload.comment:
            raise _api_error(
                409,
                "FEEDBACK_IDEMPOTENCY_CONFLICT",
                "该反馈类型已提交且内容不同",
            )
        outbox_payload = _feedback_outbox_payload(
            signal,
            feedback.id,
            feedback.created_at,
            payload.feedback_type,
            payload.comment,
            cast(dict[str, JsonValue], raw_decision_ref),
        )
        await PostDecisionEvidenceOutboxRepository(session).get_or_create(
            signal_id=signal_id,
            aggregate_kind="USER_FEEDBACK",
            aggregate_id=feedback.id,
            payload=outbox_payload,
        )
    response.status_code = 200 if existing is not None else 201
    evidence_status: Literal["PENDING", "RECORDED"] = "PENDING"
    evidence_ref: str | None = None
    if dependencies.evidence_port is not None:
        sync = await PostDecisionEvidenceService(
            session_factory,
            dependencies.evidence_port,
        ).process_aggregate("USER_FEEDBACK", feedback.id)
        evidence_status = sync.status
        evidence_ref = sync.evidence_ref.entity_id if sync.evidence_ref else None
    return FeedbackResponse(
        id=feedback.id,
        signal_id=feedback.signal_id,
        feedback_type=feedback.feedback_type,
        comment=feedback.comment,
        created_at=feedback.created_at,
        evidence_status=evidence_status,
        evidence_ref=evidence_ref,
    )


async def _detail_response(
    session_factory: async_sessionmaker[AsyncSession],
    signal: SignalRecord,
    outcome: SignalOutcomeRecord | None,
) -> SignalDetailResponse:
    """把数据库事实快照映射为稳定且不泄漏内部信息的响应。"""
    snapshot = signal.snapshot
    status = SignalStatus(signal.status)
    validation_status, validation_warning = _validation_metadata(snapshot)
    pending = status in (SignalStatus.CANDIDATE, SignalStatus.INVESTIGATING)
    raw_result = snapshot.get("investigation_result")
    if pending:
        result: InvestigationResult | None = None
    else:
        try:
            result = InvestigationResult.model_validate(raw_result)
        except (TypeError, ValueError) as error:
            raise _api_error(
                409, "SIGNAL_SNAPSHOT_INVALID", "信号依据快照不可用"
            ) from error
        expected_decision = {
            SignalStatus.NOTIFIED: "NOTIFY",
            SignalStatus.SUPPRESSED: "SUPPRESS",
            SignalStatus.INCONCLUSIVE: "INCONCLUSIVE",
        }.get(status)
        if expected_decision is not None and result.decision != expected_decision:
            raise _api_error(409, "SIGNAL_SNAPSHOT_INVALID", "信号依据快照不可用")
    freshness = _data_freshness(snapshot)
    outcome_response: SignalOutcomeResponse | None = None
    if outcome is not None:
        async with session_factory() as session:
            outbox = await PostDecisionEvidenceOutboxRepository(
                session
            ).find_by_aggregate("OUTCOME", outcome.id)
        if outbox is None:
            raise _api_error(409, "SIGNAL_OUTCOME_INVALID", "结果依据状态不可用")
        outcome_response = SignalOutcomeResponse(
            evaluated_at=outcome.evaluated_at,
            evaluation_due_at=outcome.evaluation_window_end,
            direction=outcome.direction,  # type: ignore[arg-type]
            realized_return_pct=str(outcome.snapshot["realized_return_pct"]),
            max_abs_move_pct=str(outcome.snapshot["max_abs_move_pct"]),
            evidence_status=outbox.status,  # type: ignore[arg-type]
            evidence_ref=(
                str(outbox.evidence_ref["entity_id"])
                if isinstance(outbox.evidence_ref, dict)
                else None
            ),
        )
    return SignalDetailResponse(
        id=signal.id,
        instrument=signal.instrument,
        status=status,
        pending=pending,
        validation_status=validation_status,
        validation_warning=validation_warning,
        summary=signal.summary,
        rule_version=signal.rule_version,
        window_start=signal.window_start,
        window_end=signal.window_end,
        confirmed_facts=_validated_claims(result.confirmed_facts) if result else [],
        supporting_evidence=(
            _validated_claims(result.supporting_evidence) if result else []
        ),
        counter_evidence=_validated_claims(result.counter_evidence) if result else [],
        unknowns=list(result.unknowns) if result else ["调查仍在进行，尚无终态结论"],
        explanation=result.explanation if result else "调查处理中",
        confidence=result.confidence if result else None,
        next_conditions=list(result.next_conditions) if result else ["等待调查完成"],
        data_freshness=freshness,
        disclaimer=_DISCLAIMER,
        evidence_url=f"/api/signals/{signal.id}/evidence",
        outcome=outcome_response,
    )


def _list_item(signal: SignalRecord) -> SignalListItem:
    """只映射列表需要的字段，不透传内部 JSON 快照。"""
    validation_status, validation_warning = _validation_metadata(signal.snapshot)
    return SignalListItem(
        id=signal.id,
        instrument=signal.instrument,
        status=SignalStatus(signal.status),
        validation_status=validation_status,
        validation_warning=validation_warning,
        summary=signal.summary,
        score=signal.score,
        window_start=signal.window_start,
        window_end=signal.window_end,
        created_at=signal.created_at,
        evidence_url=f"/api/signals/{signal.id}/evidence",
    )


def _evidence_ref(payload: dict[str, object]) -> EvidenceRef:
    """从受数据库约束保护的快照恢复稳定依据引用。"""
    return EvidenceRef(
        entity_id=str(payload["entity_id"]),
        kind=EvidenceKind(str(payload["kind"])),
        occurred_at=_utc_datetime(payload["occurred_at"]),
        content_hash=str(payload["content_hash"]),
    )


def _reference_response(
    ref: EvidenceRef,
    entry: EvidenceLineageEntry | None = None,
) -> EvidenceReferenceResponse:
    """显式选择 EvidenceRef 的公共字段。"""
    return EvidenceReferenceResponse(
        entity_id=ref.entity_id,
        kind=ref.kind,
        occurred_at=ref.occurred_at,
        content_hash=ref.content_hash,
        source=entry.source if entry is not None else None,
        formula_version=entry.formula_version if entry is not None else None,
        rule_version=entry.rule_version if entry is not None else None,
        agent_decision=entry.agent_decision if entry is not None else None,
        metadata=dict(entry.metadata) if entry is not None else {},
    )


def _feedback_outbox_payload(
    signal: SignalRecord,
    feedback_id: UUID,
    created_at: datetime,
    feedback_type: str,
    comment: str | None,
    decision_ref: dict[str, JsonValue],
) -> dict[str, JsonValue]:
    """固化反馈事实与其 AgentDecision 父引用，供故障后无请求上下文恢复。"""
    domain = {
        "feedback_id": str(feedback_id),
        "signal_id": str(signal.id),
        "feedback_type": feedback_type,
        "comment": comment,
        "submitted_at": created_at.isoformat(),
        "instrument": signal.instrument,
        "rule_version": signal.rule_version,
    }
    content_hash = hashlib.sha256(
        json.dumps(
            domain,
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        ).encode("utf-8")
    ).hexdigest()
    return {
        "version": 1,
        "aggregate_kind": "USER_FEEDBACK",
        "decision_ref": decision_ref,
        "feedback": {
            "external_id": f"user-feedback:{feedback_id}",
            **domain,
            "content_hash": content_hash,
            "metadata": {
                "rule_version": signal.rule_version,
                "candidate_key": signal.idempotency_key,
            },
        },
    }


def _encode_cursor(
    created_at: datetime,
    signal_id: UUID,
    *,
    secret: str,
    status: SignalStatus | None,
) -> str:
    """把版本、过滤器和排序键编码为 HMAC 签名 URL-safe 游标。"""
    raw = json.dumps(
        {
            "v": 1,
            "status": status.value if status is not None else None,
            "created_at": created_at.isoformat(),
            "id": str(signal_id),
        },
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
    signature = hmac.new(secret.encode("utf-8"), raw, hashlib.sha256).digest()
    return f"{_base64_encode(raw)}.{_base64_encode(signature)}"


def _decode_cursor(
    cursor: str,
    *,
    secret: str,
    status: SignalStatus | None,
) -> tuple[datetime, UUID]:
    """验证版本、签名和 status 绑定，任何异常统一归类 INVALID_CURSOR。"""
    try:
        encoded_payload, encoded_signature = cursor.split(".", maxsplit=1)
        raw = _base64_decode(encoded_payload)
        supplied_signature = _base64_decode(encoded_signature)
        expected_signature = hmac.new(
            secret.encode("utf-8"), raw, hashlib.sha256
        ).digest()
        if not hmac.compare_digest(supplied_signature, expected_signature):
            raise ValueError("游标签名不匹配")
        payload = json.loads(raw)
        if not isinstance(payload, dict) or set(payload) != {
            "v",
            "status",
            "created_at",
            "id",
        }:
            raise ValueError("游标字段不完整")
        expected_status = status.value if status is not None else None
        if payload["v"] != 1 or payload["status"] != expected_status:
            raise ValueError("游标版本或过滤器不匹配")
        created_at = _utc_datetime(payload["created_at"])
        signal_id = UUID(str(payload["id"]))
    except (ValueError, TypeError, KeyError, json.JSONDecodeError) as error:
        raise _api_error(422, "INVALID_CURSOR", "cursor 格式无效") from error
    return created_at, signal_id


def _base64_encode(value: bytes) -> str:
    """输出不带 padding 的 URL-safe Base64。"""
    return base64.urlsafe_b64encode(value).decode("ascii").rstrip("=")


def _base64_decode(value: str) -> bytes:
    """严格解析 URL-safe Base64，拒绝非规范字符。"""
    padding = "=" * (-len(value) % 4)
    decoded = base64.b64decode(value + padding, altchars=b"-_", validate=True)
    if _base64_encode(decoded) != value:
        raise ValueError("Base64 编码不规范")
    return decoded


def _validated_claims(claims: list[CitedClaim]) -> list[ApiClaim]:
    """从严格 InvestigationResult 复制公共 claim 字段。"""
    return [
        ApiClaim(claim=item.claim, evidence_refs=list(item.evidence_refs))
        for item in claims
    ]


def _validation_metadata(snapshot: dict[str, object]) -> tuple[str, str | None]:
    """验证持久化规则状态一致，并为未验证默认阈值给出显式中文警告。"""
    validation_status = snapshot.get("validation_status")
    rule_config = snapshot.get("rule_config")
    if not isinstance(rule_config, dict):
        # 列表历史记录仍必须带顶层状态；详情 freshness 会进一步拒绝缺失配置。
        if validation_status == "UNVALIDATED_DEMO_DEFAULT":
            return validation_status, _VALIDATION_WARNING
        raise _api_error(409, "SIGNAL_RULE_CONFIG_INVALID", "信号规则配置不可用")
    if (
        validation_status != "UNVALIDATED_DEMO_DEFAULT"
        or rule_config.get("validation_status") != validation_status
    ):
        raise _api_error(409, "SIGNAL_RULE_CONFIG_INVALID", "信号规则配置不可用")
    return validation_status, _VALIDATION_WARNING


def _data_freshness(snapshot: dict[str, object]) -> DataFreshness:
    """从调查截止时刻和最新输入事实计算新鲜度，不用当前时间篡改历史。"""
    feature = snapshot.get("feature")
    if not isinstance(feature, dict):
        raise _api_error(409, "SIGNAL_SNAPSHOT_INVALID", "信号新鲜度快照不可用")
    try:
        as_of = _utc_datetime(snapshot["as_of"])
        latest = _utc_datetime(feature["latest_observed_at"])
        oldest = _utc_datetime(feature["latest_snapshot_oldest_component_at"])
    except (KeyError, TypeError, ValueError) as error:
        raise _api_error(409, "SIGNAL_SNAPSHOT_INVALID", "信号新鲜度快照不可用") from error
    rule_config = snapshot.get("rule_config")
    if not isinstance(rule_config, dict):
        raise _api_error(409, "SIGNAL_RULE_CONFIG_INVALID", "信号规则配置不可用")
    threshold = rule_config.get("max_staleness_seconds")
    if not isinstance(threshold, int) or isinstance(threshold, bool) or threshold < 0:
        raise _api_error(409, "SIGNAL_RULE_CONFIG_INVALID", "信号规则配置不可用")
    age_seconds = (as_of - oldest).total_seconds()
    return DataFreshness(
        as_of=as_of,
        latest_observed_at=latest,
        oldest_component_observed_at=oldest,
        age_seconds=age_seconds,
        is_stale=age_seconds > threshold or age_seconds < 0,
        threshold_seconds=float(threshold),
    )


def _utc_datetime(value: object) -> datetime:
    """解析并强制 UTC，避免 API 将本地时区误报为市场时间。"""
    parsed = datetime.fromisoformat(str(value))
    if parsed.tzinfo is None or parsed.utcoffset() != UTC.utcoffset(parsed):
        raise ValueError("时间必须使用 UTC")
    return parsed


def _api_error(status_code: int, code: str, message: str) -> HTTPException:
    """构造稳定错误分类，不返回数据库、路径或密钥细节。"""
    return HTTPException(status_code=status_code, detail={"code": code, "message": message})
