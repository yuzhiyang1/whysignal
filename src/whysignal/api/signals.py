"""只读信号查询与用户反馈 HTTP API。"""

import asyncio
import base64
import json
from datetime import UTC, datetime
from typing import Annotated, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from pydantic import BaseModel, ConfigDict, Field, field_validator
from sqlalchemy import and_, or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from whysignal.api.dependencies import AppDependencies
from whysignal.evidence.models import (
    EvidenceKind,
    EvidenceLineage,
    EvidenceRef,
    IntegrityResult,
)
from whysignal.evidence.port import EvidencePort
from whysignal.persistence.models import SignalRecord
from whysignal.persistence.repositories import UserFeedbackRepository
from whysignal.signals.models import SignalStatus

router = APIRouter(prefix="/api/signals", tags=["signals"])

_DISCLAIMER = "仅用于信息研究与风险观察，不构成投资建议，也不提供自动交易能力。"
_STALE_AFTER_SECONDS = 30.0


class ApiClaim(BaseModel):
    """一条展示事实及其稳定依据引用。"""

    model_config = ConfigDict(extra="forbid")

    claim: str
    evidence_refs: list[str]


class DataFreshness(BaseModel):
    """信号截止时间相对最新输入事实的可审计新鲜度。"""

    as_of: datetime
    latest_observed_at: datetime
    age_seconds: float
    is_stale: bool


class SignalDetailResponse(BaseModel):
    """信号卡片完整依据，禁止省略反向证据与未知项。"""

    id: UUID
    instrument: str
    status: SignalStatus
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


class SignalListItem(BaseModel):
    """列表页所需的稳定信号摘要。"""

    id: UUID
    instrument: str
    status: SignalStatus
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
        cursor_created_at, cursor_id = _decode_cursor(cursor)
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
        _encode_cursor(visible_rows[-1].created_at, visible_rows[-1].id)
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
    if signal is None:
        raise _api_error(404, "SIGNAL_NOT_FOUND", "信号不存在")
    return _detail_response(signal)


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
    if signal is None:
        raise _api_error(404, "SIGNAL_NOT_FOUND", "信号不存在")
    raw_ref = signal.snapshot.get("decision_ref")
    if not isinstance(raw_ref, dict):
        raise _api_error(409, "EVIDENCE_NOT_READY", "信号依据尚未完成")
    try:
        root_ref = _evidence_ref(raw_ref)
        lineage, integrity = await asyncio.to_thread(
            _load_evidence,
            evidence_port,
            root_ref,
        )
    except Exception as error:  # noqa: BLE001 - 外部存储细节不得进入 HTTP 响应
        raise _api_error(409, "EVIDENCE_UNAVAILABLE", "信号依据暂时不可用") from error
    return SignalEvidenceResponse(
        root_ref=_reference_response(lineage.root_ref),
        references=[_reference_response(ref) for ref in lineage.refs],
        relations=[
            EvidenceRelationResponse(
                relation_type=relation.relation_type.value,
                subject_id=relation.subject_id,
                object_id=relation.object_id,
            )
            for relation in lineage.relations
        ],
        integrity=EvidenceIntegrityResponse(
            valid=integrity.valid,
            checked_entries=integrity.checked_entries,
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
) -> FeedbackResponse:
    """幂等保存反馈；相同业务键改写内容时显式报告冲突。"""
    async with session_factory() as session, session.begin():
        signal = await session.get(SignalRecord, signal_id)
        if signal is None:
            raise _api_error(404, "SIGNAL_NOT_FOUND", "信号不存在")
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
        response.status_code = 200 if existing is not None else 201
        return FeedbackResponse(
            id=feedback.id,
            signal_id=feedback.signal_id,
            feedback_type=feedback.feedback_type,
            comment=feedback.comment,
            created_at=feedback.created_at,
        )


def _detail_response(signal: SignalRecord) -> SignalDetailResponse:
    """把数据库事实快照映射为稳定且不泄漏内部信息的响应。"""
    snapshot = signal.snapshot
    raw_result = snapshot.get("investigation_result", {})
    if not isinstance(raw_result, dict):
        raise _api_error(409, "SIGNAL_SNAPSHOT_INVALID", "信号依据快照不可用")
    freshness = _data_freshness(snapshot)
    return SignalDetailResponse(
        id=signal.id,
        instrument=signal.instrument,
        status=SignalStatus(signal.status),
        summary=signal.summary,
        rule_version=signal.rule_version,
        window_start=signal.window_start,
        window_end=signal.window_end,
        confirmed_facts=_claims(raw_result, "confirmed_facts"),
        supporting_evidence=_claims(raw_result, "supporting_evidence"),
        counter_evidence=_claims(raw_result, "counter_evidence"),
        unknowns=_string_list(raw_result, "unknowns"),
        explanation=str(raw_result.get("explanation", "")),
        confidence=_optional_float(raw_result.get("confidence")),
        next_conditions=_string_list(raw_result, "next_conditions"),
        data_freshness=freshness,
        disclaimer=_DISCLAIMER,
        evidence_url=f"/api/signals/{signal.id}/evidence",
    )


def _list_item(signal: SignalRecord) -> SignalListItem:
    """只映射列表需要的字段，不透传内部 JSON 快照。"""
    return SignalListItem(
        id=signal.id,
        instrument=signal.instrument,
        status=SignalStatus(signal.status),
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


def _reference_response(ref: EvidenceRef) -> EvidenceReferenceResponse:
    """显式选择 EvidenceRef 的公共字段。"""
    return EvidenceReferenceResponse(
        entity_id=ref.entity_id,
        kind=ref.kind,
        occurred_at=ref.occurred_at,
        content_hash=ref.content_hash,
    )


def _load_evidence(
    evidence_port: EvidencePort, root_ref: EvidenceRef
) -> tuple[EvidenceLineage, IntegrityResult]:
    """在同一 worker 线程顺序读取 lineage 与完整性，避免并发访问同步 adapter。"""
    return (
        evidence_port.get_lineage(root_ref),
        evidence_port.verify_integrity(root_ref),
    )


def _encode_cursor(created_at: datetime, signal_id: UUID) -> str:
    """把排序键编码为不含 SQL 结构的 URL-safe 游标。"""
    raw = json.dumps(
        {"created_at": created_at.isoformat(), "id": str(signal_id)},
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def _decode_cursor(cursor: str) -> tuple[datetime, UUID]:
    """严格解析客户端游标，格式错误稳定归类为 422。"""
    try:
        padding = "=" * (-len(cursor) % 4)
        raw = base64.b64decode(
            cursor + padding,
            altchars=b"-_",
            validate=True,
        )
        payload = json.loads(raw)
        if not isinstance(payload, dict) or set(payload) != {"created_at", "id"}:
            raise ValueError("游标字段不完整")
        created_at = _utc_datetime(payload["created_at"])
        signal_id = UUID(str(payload["id"]))
    except (ValueError, TypeError, KeyError, json.JSONDecodeError) as error:
        raise _api_error(422, "INVALID_CURSOR", "cursor 格式无效") from error
    return created_at, signal_id


def _claims(result: dict[str, object], field_name: str) -> list[ApiClaim]:
    """校验并复制模型声明，避免将任意快照结构透传给客户端。"""
    raw_value = result.get(field_name, [])
    if not isinstance(raw_value, list):
        raise _api_error(409, "SIGNAL_SNAPSHOT_INVALID", "信号依据快照不可用")
    try:
        return [ApiClaim.model_validate(item) for item in raw_value]
    except ValueError as error:
        raise _api_error(409, "SIGNAL_SNAPSHOT_INVALID", "信号依据快照不可用") from error


def _string_list(result: dict[str, object], field_name: str) -> list[str]:
    """只接受字符串列表，拒绝破损快照被静默转换。"""
    raw_value = result.get(field_name, [])
    if not isinstance(raw_value, list) or not all(
        isinstance(item, str) for item in raw_value
    ):
        raise _api_error(409, "SIGNAL_SNAPSHOT_INVALID", "信号依据快照不可用")
    return list(raw_value)


def _optional_float(value: object) -> float | None:
    """将完成调查后的数值置信度映射为 JSON 数值。"""
    if value is None:
        return None
    if not isinstance(value, int | float) or isinstance(value, bool):
        raise _api_error(409, "SIGNAL_SNAPSHOT_INVALID", "信号依据快照不可用")
    return float(value)


def _data_freshness(snapshot: dict[str, object]) -> DataFreshness:
    """从调查截止时刻和最新输入事实计算新鲜度，不用当前时间篡改历史。"""
    feature = snapshot.get("feature")
    if not isinstance(feature, dict):
        raise _api_error(409, "SIGNAL_SNAPSHOT_INVALID", "信号新鲜度快照不可用")
    try:
        as_of = _utc_datetime(snapshot["as_of"])
        latest = _utc_datetime(feature["latest_observed_at"])
    except (KeyError, TypeError, ValueError) as error:
        raise _api_error(409, "SIGNAL_SNAPSHOT_INVALID", "信号新鲜度快照不可用") from error
    age_seconds = (as_of - latest).total_seconds()
    return DataFreshness(
        as_of=as_of,
        latest_observed_at=latest,
        age_seconds=age_seconds,
        is_stale=age_seconds > _STALE_AFTER_SECONDS or age_seconds < 0,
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
