"""基于 PostgreSQL 冲突处理的幂等仓储。"""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from hashlib import sha256
from typing import cast
from uuid import UUID

from sqlalchemy import exists, or_, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from whysignal.evidence.models import EvidenceRef, JsonValue
from whysignal.persistence.market_observation_keys import (
    build_market_observation_key,
    normalize_gap_endpoint,
)
from whysignal.persistence.models import (
    DerivedFeatureRecord,
    EvidenceRefRecord,
    InvestigationAttemptRecord,
    MarketObservationRecord,
    NotificationAttemptRecord,
    PostDecisionEvidenceOutboxRecord,
    SignalOutcomeRecord,
    SignalRecord,
    UserFeedbackRecord,
)
from whysignal.signals.models import (
    InvestigationPhase,
    SignalCandidate,
    SignalStatus,
    SuccessfulNotification,
)
from whysignal.signals.state_machine import transition_signal


class NotificationIdempotencyConflict(RuntimeError):
    """通知幂等键已绑定到不同的业务语义。"""


class DerivedFeatureIdempotencyConflict(RuntimeError):
    """派生指标唯一键已绑定到不同输入或结果。"""


class EvidenceRefIdempotencyConflict(RuntimeError):
    """同一信号实体引用已绑定到不同证据语义。"""


class InvestigationAttemptIdempotencyConflict(RuntimeError):
    """同一信号的调查 attempt 已绑定到不同请求或证据快照。"""


class LeaseLost(RuntimeError):
    """调查 worker 的 owner/epoch/phase fencing token 已失效。"""


@dataclass(frozen=True, slots=True)
class AttemptLease:
    """一次 claim 产生的不可复用 fencing token。"""

    attempt_id: UUID
    signal_id: UUID
    owner: str
    epoch: int


class MarketObservationIdempotencyConflict(RuntimeError):
    """同一采集槽幂等键已绑定到不同的不可变行情内容。"""


class SignalOutcomeIdempotencyConflict(RuntimeError):
    """同一信号的事后评估已绑定到不同事件时间或结果。"""


class PostDecisionEvidenceIdempotencyConflict(RuntimeError):
    """同一事后事实的证据 outbox 已绑定到不同不可变载荷。"""


@dataclass(frozen=True, slots=True)
class PostDecisionEvidenceLease:
    """事后证据 outbox 一次 claim 产生的 fencing token。"""

    outbox_id: UUID
    signal_id: UUID
    owner: str
    epoch: int


class MarketObservationRepository:
    """按公共行情来源及观察窗口幂等保存市场观察。"""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def list_window(
        self,
        *,
        instrument: str,
        window_start: datetime,
        window_end: datetime,
        as_of: datetime,
    ) -> tuple[MarketObservationRecord, ...]:
        """按计划槽闭区间取数，并用独立事件 cutoff 隔离未来 observation。"""
        _require_supported_instrument(instrument)
        for field_name, value in (
            ("window_start", window_start),
            ("window_end", window_end),
            ("as_of", as_of),
        ):
            _require_utc(value, field_name)
        if window_end < window_start:
            raise ValueError("window_end 不能早于 window_start")
        rows = await self._session.scalars(
            select(MarketObservationRecord)
            .where(
                MarketObservationRecord.instrument == instrument,
                MarketObservationRecord.collection_slot_at >= window_start,
                MarketObservationRecord.collection_slot_at <= window_end,
                MarketObservationRecord.observed_at <= as_of,
                MarketObservationRecord.kind != "COLLECTION_GAP",
            )
            .order_by(
                MarketObservationRecord.collection_slot_at,
                MarketObservationRecord.kind,
            )
        )
        return tuple(rows)

    async def get_or_create(
        self,
        *,
        source: str,
        instrument: str,
        observed_at: datetime,
        kind: str,
        collection_slot_at: datetime | None = None,
        numeric_value: Decimal | None = None,
        unit: str | None = None,
        snapshot: Mapping[str, JsonValue] | None = None,
        record_id: UUID | None = None,
    ) -> MarketObservationRecord:
        """原子写入行情；回放可注入稳定 ID，其余调用仍使用数据库默认 UUID。"""
        _require_supported_instrument(instrument)
        _require_utc(observed_at, "observed_at")
        effective_collection_slot = collection_slot_at or observed_at
        _require_utc(effective_collection_slot, "collection_slot_at")
        requested_snapshot = dict(snapshot or {})
        if kind == "COLLECTION_GAP":
            requested_snapshot["endpoint"] = normalize_gap_endpoint(
                requested_snapshot.get("endpoint")
            )
        key_details = build_market_observation_key(
            source=source,
            instrument=instrument,
            observed_at=observed_at,
            collection_slot_at=effective_collection_slot,
            kind=kind,
            snapshot=requested_snapshot,
        )
        if kind == "COLLECTION_GAP" and key_details.missing_gap_fields:
            missing_fields = ", ".join(key_details.missing_gap_fields)
            raise ValueError(f"COLLECTION_GAP 必须包含非空字段：{missing_fields}")
        values: dict[str, object] = {
            "source": source,
            "instrument": instrument,
            "observed_at": observed_at,
            "collection_slot_at": effective_collection_slot,
            "kind": kind,
            "idempotency_key": key_details.key,
            "numeric_value": numeric_value,
            "unit": unit,
            "snapshot": requested_snapshot,
        }
        if record_id is not None:
            values["id"] = record_id
        statement = (
            insert(MarketObservationRecord)
            .values(**values)
            .on_conflict_do_nothing()
            .returning(MarketObservationRecord)
        )
        inserted = (await self._session.scalars(statement)).one_or_none()
        if inserted is not None:
            return inserted

        existing = await self._session.scalar(
            select(MarketObservationRecord).where(
                MarketObservationRecord.idempotency_key == key_details.key,
            )
        )
        if existing is None:  # pragma: no cover - 仅在数据库约束被外部破坏时发生
            raise RuntimeError("行情幂等冲突后未找到原记录")
        expected_content = (
            source,
            instrument,
            observed_at,
            effective_collection_slot,
            kind,
            numeric_value,
            unit,
            requested_snapshot,
        )
        existing_content = (
            existing.source,
            existing.instrument,
            existing.observed_at,
            existing.collection_slot_at,
            existing.kind,
            existing.numeric_value,
            existing.unit,
            existing.snapshot,
        )
        if existing_content != expected_content or (
            record_id is not None and existing.id != record_id
        ):
            raise MarketObservationIdempotencyConflict(
                "行情采集槽已存在，但 observed_at/value/unit/snapshot 等内容不一致"
            )
        return existing


class UserFeedbackRepository:
    """按信号和反馈类型幂等保存用户反馈。"""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def find(
        self, *, signal_id: UUID, feedback_type: str
    ) -> UserFeedbackRecord | None:
        """按业务唯一键读取既有反馈，供 API 区分首次创建与重试。"""
        return cast(
            UserFeedbackRecord | None,
            await self._session.scalar(
                select(UserFeedbackRecord).where(
                    UserFeedbackRecord.signal_id == signal_id,
                    UserFeedbackRecord.feedback_type == feedback_type,
                )
            ),
        )

    async def get_or_create(
        self,
        *,
        signal_id: UUID,
        feedback_type: str,
        comment: str | None = None,
        snapshot: Mapping[str, JsonValue] | None = None,
    ) -> UserFeedbackRecord:
        """原子写入反馈，业务唯一键冲突时返回数据库原记录。"""
        statement = (
            insert(UserFeedbackRecord)
            .values(
                signal_id=signal_id,
                feedback_type=feedback_type,
                comment=comment,
                snapshot=dict(snapshot or {}),
            )
            .on_conflict_do_nothing()
            .returning(UserFeedbackRecord)
        )
        inserted = (await self._session.scalars(statement)).one_or_none()
        if inserted is not None:
            return inserted

        existing = await self._session.scalar(
            select(UserFeedbackRecord).where(
                UserFeedbackRecord.signal_id == signal_id,
                UserFeedbackRecord.feedback_type == feedback_type,
            )
        )
        if existing is None:  # pragma: no cover - 仅在数据库约束被外部破坏时发生
            raise RuntimeError("反馈幂等冲突后未找到原记录")
        return existing


class SignalRepository:
    """持久化候选信号并复用相同规则窗口的既有记录。"""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def find_by_idempotency_key(self, idempotency_key: str) -> SignalRecord | None:
        """按稳定候选键读取既有信号，供恢复路径避免重新访问外部上下文。"""
        return cast(
            SignalRecord | None,
            await self._session.scalar(
                select(SignalRecord).where(
                    SignalRecord.idempotency_key == idempotency_key
                )
            ),
        )

    async def get_or_create(
        self,
        candidate: SignalCandidate,
        *,
        idempotency_key: str | None = None,
    ) -> SignalRecord:
        """以数据库唯一键原子写入，冲突时读取原记录。"""
        effective_idempotency_key = idempotency_key or _signal_idempotency_key(candidate)
        if len(effective_idempotency_key) != 64 or any(
            character not in "0123456789abcdef"
            for character in effective_idempotency_key
        ):
            raise ValueError("signal idempotency_key 必须是小写 SHA-256")
        statement = (
            insert(SignalRecord)
            .values(
                idempotency_key=effective_idempotency_key,
                instrument=candidate.instrument,
                rule_version=candidate.rule_version,
                window_start=candidate.window_start,
                window_end=candidate.window_end,
                status=SignalStatus.CANDIDATE,
                summary=candidate.summary,
                score=candidate.score,
                snapshot=dict(candidate.snapshot),
            )
            .on_conflict_do_nothing()
            .returning(SignalRecord)
        )
        inserted = (await self._session.scalars(statement)).one_or_none()
        if inserted is not None:
            return inserted

        existing = await self._session.scalar(
            select(SignalRecord).where(
                SignalRecord.instrument == candidate.instrument,
                SignalRecord.rule_version == candidate.rule_version,
                SignalRecord.window_start == candidate.window_start,
            )
        )
        if existing is None:  # pragma: no cover - 仅在数据库约束被外部破坏时发生
            raise RuntimeError("信号幂等冲突后未找到原记录")
        return existing

    async def lock_for_update(self, signal_id: UUID) -> SignalRecord:
        """以行锁串行化同一候选的调查，防止模型与证据重复执行。"""
        signal = await self._session.scalar(
            select(SignalRecord)
            .where(SignalRecord.id == signal_id)
            .with_for_update()
        )
        if signal is None:
            raise KeyError(f"信号不存在：{signal_id}")
        return signal

    async def transition_status(
        self,
        signal: SignalRecord,
        target: SignalStatus,
        *,
        snapshot: Mapping[str, JsonValue] | None = None,
    ) -> SignalRecord:
        """只经领域状态机推进状态，并可原子替换完整调查快照。"""
        current = SignalStatus(signal.status)
        signal.status = transition_signal(current, target)
        if snapshot is not None:
            signal.snapshot = dict(snapshot)
        await self._session.flush()
        return signal


class SignalOutcomeRepository:
    """按信号幂等保存事件时间到期后的事后市场结果。"""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def find(self, signal_id: UUID) -> SignalOutcomeRecord | None:
        """读取信号已有的唯一 Outcome。"""
        return cast(
            SignalOutcomeRecord | None,
            await self._session.scalar(
                select(SignalOutcomeRecord).where(
                    SignalOutcomeRecord.signal_id == signal_id
                )
            ),
        )

    async def get_or_create(
        self,
        *,
        outcome_id: UUID,
        signal_id: UUID,
        evaluated_at: datetime,
        evaluation_window_end: datetime,
        direction: str,
        realized_return_pct: Decimal,
        max_abs_move_pct: Decimal,
        snapshot: Mapping[str, JsonValue],
    ) -> SignalOutcomeRecord:
        """写入唯一结果；重试必须与原有时间、Decimal 结果和快照一致。"""
        _require_utc(evaluated_at, "evaluated_at")
        _require_utc(evaluation_window_end, "evaluation_window_end")
        if evaluated_at < evaluation_window_end:
            raise ValueError("evaluated_at 不能早于 evaluation_window_end")
        if direction not in {"UP", "DOWN", "FLAT"}:
            raise ValueError("direction 必须是 UP、DOWN 或 FLAT")
        if not realized_return_pct.is_finite() or not max_abs_move_pct.is_finite():
            raise ValueError("Outcome 百分比必须是有限 Decimal")
        if max_abs_move_pct < 0:
            raise ValueError("max_abs_move_pct 不能为负数")
        requested_snapshot = dict(snapshot)
        statement = (
            insert(SignalOutcomeRecord)
            .values(
                id=outcome_id,
                signal_id=signal_id,
                evaluated_at=evaluated_at,
                evaluation_window_end=evaluation_window_end,
                direction=direction,
                realized_return_pct=float(realized_return_pct),
                max_abs_move_pct=float(max_abs_move_pct),
                snapshot=requested_snapshot,
            )
            .on_conflict_do_nothing()
            .returning(SignalOutcomeRecord)
        )
        inserted = (await self._session.scalars(statement)).one_or_none()
        if inserted is not None:
            return inserted
        existing = await self.find(signal_id)
        if existing is None:  # pragma: no cover - 仅在数据库约束被外部破坏时发生
            raise RuntimeError("Outcome 幂等冲突后未找到原记录")
        matches = (
            existing.id == outcome_id
            and existing.evaluated_at == evaluated_at
            and existing.evaluation_window_end == evaluation_window_end
            and existing.direction == direction
            and Decimal(str(existing.realized_return_pct)) == realized_return_pct
            and Decimal(str(existing.max_abs_move_pct)) == max_abs_move_pct
            and existing.snapshot == requested_snapshot
        )
        if not matches:
            raise SignalOutcomeIdempotencyConflict("同一信号的 Outcome 重试语义不一致")
        return existing


class PostDecisionEvidenceOutboxRepository:
    """以不可变 payload、短租约和 epoch 恢复事后 Semantica 副作用。"""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_or_create(
        self,
        *,
        signal_id: UUID,
        aggregate_kind: str,
        aggregate_id: UUID,
        payload: Mapping[str, JsonValue],
    ) -> PostDecisionEvidenceOutboxRecord:
        """创建唯一 outbox；重试必须与首次提交的业务载荷逐字段一致。"""
        requested = dict(payload)
        statement = (
            insert(PostDecisionEvidenceOutboxRecord)
            .values(
                signal_id=signal_id,
                aggregate_kind=aggregate_kind,
                aggregate_id=aggregate_id,
                status="PENDING",
                payload=requested,
            )
            .on_conflict_do_nothing()
            .returning(PostDecisionEvidenceOutboxRecord)
        )
        inserted = (await self._session.scalars(statement)).one_or_none()
        if inserted is not None:
            return inserted
        existing = await self.find_by_aggregate(aggregate_kind, aggregate_id)
        if existing is None:  # pragma: no cover - 仅数据库约束被外部破坏时发生
            raise RuntimeError("事后证据 outbox 幂等冲突后未找到原记录")
        if existing.signal_id != signal_id or existing.payload != requested:
            raise PostDecisionEvidenceIdempotencyConflict(
                "事后证据 outbox 已绑定不同信号或 payload"
            )
        return existing

    async def find_by_aggregate(
        self,
        aggregate_kind: str,
        aggregate_id: UUID,
    ) -> PostDecisionEvidenceOutboxRecord | None:
        """按事实类型与事实 ID 读取唯一 outbox。"""
        return cast(
            PostDecisionEvidenceOutboxRecord | None,
            await self._session.scalar(
                select(PostDecisionEvidenceOutboxRecord).where(
                    PostDecisionEvidenceOutboxRecord.aggregate_kind
                    == aggregate_kind,
                    PostDecisionEvidenceOutboxRecord.aggregate_id == aggregate_id,
                )
            ),
        )

    async def list_for_signal(
        self,
        signal_id: UUID,
    ) -> tuple[PostDecisionEvidenceOutboxRecord, ...]:
        """按事实创建顺序列出某信号全部事后证据状态。"""
        return tuple(
            await self._session.scalars(
                select(PostDecisionEvidenceOutboxRecord)
                .where(PostDecisionEvidenceOutboxRecord.signal_id == signal_id)
                .order_by(
                    PostDecisionEvidenceOutboxRecord.created_at,
                    PostDecisionEvidenceOutboxRecord.id,
                )
            )
        )

    async def list_pending(
        self,
        *,
        limit: int,
    ) -> tuple[PostDecisionEvidenceOutboxRecord, ...]:
        """稳定列出待恢复 outbox，claim 时再做活动租约判断。"""
        return tuple(
            await self._session.scalars(
                select(PostDecisionEvidenceOutboxRecord)
                .where(PostDecisionEvidenceOutboxRecord.status == "PENDING")
                .order_by(
                    PostDecisionEvidenceOutboxRecord.created_at,
                    PostDecisionEvidenceOutboxRecord.id,
                )
                .limit(limit)
            )
        )

    async def claim(
        self,
        *,
        outbox_id: UUID,
        owner: str,
        now: datetime,
        lease_expires_at: datetime,
    ) -> tuple[PostDecisionEvidenceOutboxRecord, PostDecisionEvidenceLease] | None:
        """锁行 claim pending；活动他主租约或已完成记录立即返回 None。"""
        row = await self._session.scalar(
            select(PostDecisionEvidenceOutboxRecord)
            .where(PostDecisionEvidenceOutboxRecord.id == outbox_id)
            .with_for_update()
        )
        if row is None or row.status != "PENDING":
            return None
        if (
            row.lease_owner not in (None, owner)
            and row.lease_expires_at is not None
            and row.lease_expires_at > now
        ):
            return None
        row.lease_epoch += 1
        row.lease_owner = owner
        row.lease_expires_at = lease_expires_at
        await self._session.flush()
        return row, PostDecisionEvidenceLease(
            outbox_id=row.id,
            signal_id=row.signal_id,
            owner=owner,
            epoch=row.lease_epoch,
        )

    async def renew_fenced(
        self,
        lease: PostDecisionEvidenceLease,
        *,
        lease_expires_at: datetime,
    ) -> None:
        """只有当前 owner+epoch 的 pending outbox 可以续租。"""
        await self._fenced_update(
            lease,
            {"lease_expires_at": lease_expires_at},
        )

    async def complete_fenced(
        self,
        lease: PostDecisionEvidenceLease,
        *,
        evidence_ref: Mapping[str, JsonValue],
    ) -> None:
        """保存稳定 EvidenceRef，并在同一更新中释放租约。"""
        await self._fenced_update(
            lease,
            {
                "status": "RECORDED",
                "evidence_ref": dict(evidence_ref),
                "lease_owner": None,
                "lease_expires_at": None,
                "last_error_type": None,
            },
        )

    async def release_fenced(
        self,
        lease: PostDecisionEvidenceLease,
        *,
        error_type: str,
    ) -> None:
        """记录安全错误类型并释放当前 pending 租约。"""
        await self._fenced_update(
            lease,
            {
                "lease_owner": None,
                "lease_expires_at": None,
                "last_error_type": error_type,
            },
        )

    async def _fenced_update(
        self,
        lease: PostDecisionEvidenceLease,
        values: Mapping[str, object],
    ) -> None:
        """执行携带 id/signal/owner/epoch/status 的唯一事后证据更新入口。"""
        updated = await self._session.scalar(
            update(PostDecisionEvidenceOutboxRecord)
            .where(
                PostDecisionEvidenceOutboxRecord.id == lease.outbox_id,
                PostDecisionEvidenceOutboxRecord.signal_id == lease.signal_id,
                PostDecisionEvidenceOutboxRecord.status == "PENDING",
                PostDecisionEvidenceOutboxRecord.lease_owner == lease.owner,
                PostDecisionEvidenceOutboxRecord.lease_epoch == lease.epoch,
            )
            .values(**dict(values))
            .returning(PostDecisionEvidenceOutboxRecord.id)
        )
        if updated is None:
            raise LeaseLost(
                f"事后证据租约已丢失：outbox={lease.outbox_id}, epoch={lease.epoch}"
            )

class InvestigationAttemptRepository:
    """以行锁、租约和单向 phase 管理可恢复调查 Saga。"""

    _PHASE_ORDER = {
        InvestigationPhase.PREPARED: 0,
        InvestigationPhase.CONTEXT_READY: 1,
        InvestigationPhase.EVIDENCE_READY: 2,
        InvestigationPhase.MODEL_COMPLETED: 3,
        InvestigationPhase.DECISION_RECORDED: 4,
        InvestigationPhase.FINALIZED: 5,
    }

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_or_create(
        self,
        *,
        signal_id: UUID,
        attempt_key: str,
        request_snapshot: Mapping[str, JsonValue],
        evidence_plan: Mapping[str, JsonValue],
        lease_owner: str,
        lease_expires_at: datetime,
    ) -> InvestigationAttemptRecord:
        """原子创建不可变快照；冲突时逐字段确认重试语义一致。"""
        statement = (
            insert(InvestigationAttemptRecord)
            .values(
                signal_id=signal_id,
                attempt_key=attempt_key,
                phase=InvestigationPhase.PREPARED,
                request_snapshot=dict(request_snapshot),
                evidence_plan=dict(evidence_plan),
                lease_owner=lease_owner,
                lease_expires_at=lease_expires_at,
                lease_epoch=1,
            )
            .on_conflict_do_nothing()
            .returning(InvestigationAttemptRecord)
        )
        inserted = (await self._session.scalars(statement)).one_or_none()
        if inserted is not None:
            return inserted
        existing = await self._session.scalar(
            select(InvestigationAttemptRecord)
            .where(InvestigationAttemptRecord.signal_id == signal_id)
            .with_for_update()
        )
        if existing is None:  # pragma: no cover - 数据库约束被外部破坏
            raise RuntimeError("调查 attempt 幂等冲突后未找到原记录")
        if (
            existing.attempt_key != attempt_key
            or existing.request_snapshot != dict(request_snapshot)
            or existing.evidence_plan != dict(evidence_plan)
        ):
            raise InvestigationAttemptIdempotencyConflict(
                "既有调查 attempt 与本次不可变请求/证据快照不一致"
            )
        return existing

    async def claim(
        self,
        *,
        signal_id: UUID,
        owner: str,
        now: datetime,
        lease_expires_at: datetime,
    ) -> AttemptLease | None:
        """在行锁内原子 claim；每次成功均递增 epoch，活动他主租约返回 None。"""
        attempt = await self.lock_for_update(signal_id)
        if (
            attempt.lease_owner not in (None, owner)
            and attempt.lease_expires_at is not None
            and attempt.lease_expires_at > now
        ):
            return None
        attempt.lease_epoch += 1
        attempt.lease_owner = owner
        attempt.lease_expires_at = lease_expires_at
        await self._session.flush()
        return AttemptLease(
            attempt_id=attempt.id,
            signal_id=attempt.signal_id,
            owner=owner,
            epoch=attempt.lease_epoch,
        )

    async def lock_for_update(self, signal_id: UUID) -> InvestigationAttemptRecord:
        """锁定信号唯一 attempt，供租约或 phase 原子更新。"""
        attempt = await self.find_for_update(signal_id)
        if attempt is None:
            raise KeyError(f"信号缺少 investigation attempt：{signal_id}")
        return attempt

    async def find_for_update(
        self, signal_id: UUID
    ) -> InvestigationAttemptRecord | None:
        """锁定并返回可选 attempt，供首次准备与恢复共用。"""
        return cast(
            InvestigationAttemptRecord | None,
            await self._session.scalar(
                select(InvestigationAttemptRecord)
                .where(InvestigationAttemptRecord.signal_id == signal_id)
                .with_for_update()
            ),
        )

    async def advance_fenced(
        self,
        lease: AttemptLease,
        *,
        expected_phase: InvestigationPhase,
        target: InvestigationPhase,
        updates: Mapping[str, object] | None = None,
        lease_expires_at: datetime | None = None,
        release_lease: bool = False,
    ) -> None:
        """仅持有当前 owner+epoch 且 phase 匹配者可推进并提交副作用结果。"""
        if self._PHASE_ORDER[target] != self._PHASE_ORDER[expected_phase] + 1:
            raise ValueError(f"调查 phase 不允许从 {expected_phase} 跳到 {target}")
        values: dict[str, object] = {"phase": target, **dict(updates or {})}
        if release_lease:
            values.update({"lease_owner": None, "lease_expires_at": None})
        elif lease_expires_at is not None:
            values["lease_expires_at"] = lease_expires_at
        await self._execute_fenced_update(
            lease,
            expected_phase=expected_phase,
            values=values,
        )

    async def renew_fenced(
        self,
        lease: AttemptLease,
        *,
        expected_phase: InvestigationPhase,
        lease_expires_at: datetime,
    ) -> None:
        """以独立短事务续租；丢失 epoch 时禁止旧 worker 刷新新租约。"""
        await self._execute_fenced_update(
            lease,
            expected_phase=expected_phase,
            values={"lease_expires_at": lease_expires_at},
        )

    async def release_fenced(
        self,
        lease: AttemptLease,
        *,
        expected_phase: InvestigationPhase,
        error_type: str,
    ) -> None:
        """仅当前 token 可记录 pending 错误并释放自己的租约。"""
        await self._execute_fenced_update(
            lease,
            expected_phase=expected_phase,
            values={
                "last_error_type": error_type,
                "lease_owner": None,
                "lease_expires_at": None,
            },
        )

    async def _execute_fenced_update(
        self,
        lease: AttemptLease,
        *,
        expected_phase: InvestigationPhase,
        values: Mapping[str, object],
    ) -> None:
        """执行携带 attempt/owner/epoch/phase 四重条件的唯一更新入口。"""
        updated_id = await self._session.scalar(
            update(InvestigationAttemptRecord)
            .where(
                InvestigationAttemptRecord.id == lease.attempt_id,
                InvestigationAttemptRecord.signal_id == lease.signal_id,
                InvestigationAttemptRecord.lease_owner == lease.owner,
                InvestigationAttemptRecord.lease_epoch == lease.epoch,
                InvestigationAttemptRecord.phase == expected_phase,
            )
            .values(**dict(values))
            .returning(InvestigationAttemptRecord.id)
        )
        if updated_id is None:
            raise LeaseLost(
                f"调查租约已丢失：attempt={lease.attempt_id}, epoch={lease.epoch}"
            )

class DerivedFeatureRepository:
    """按公式版本和窗口幂等保存特征集及规则候选快照。"""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_or_create(
        self,
        *,
        instrument: str,
        feature_type: str,
        formula_version: str,
        window_start: datetime,
        window_end: datetime,
        numeric_value: float,
        unit: str | None,
        input_hash: str,
        snapshot: Mapping[str, JsonValue],
    ) -> DerivedFeatureRecord:
        """插入稳定派生对象；唯一键重试必须与原业务语义完全一致。"""
        _require_supported_instrument(instrument)
        _require_utc(window_start, "window_start")
        _require_utc(window_end, "window_end")
        requested_snapshot = dict(snapshot)
        statement = (
            insert(DerivedFeatureRecord)
            .values(
                instrument=instrument,
                feature_type=feature_type,
                formula_version=formula_version,
                window_start=window_start,
                window_end=window_end,
                numeric_value=numeric_value,
                unit=unit,
                input_hash=input_hash,
                snapshot=requested_snapshot,
            )
            .on_conflict_do_nothing()
            .returning(DerivedFeatureRecord)
        )
        inserted = (await self._session.scalars(statement)).one_or_none()
        if inserted is not None:
            return inserted
        existing = await self._session.scalar(
            select(DerivedFeatureRecord).where(
                DerivedFeatureRecord.instrument == instrument,
                DerivedFeatureRecord.feature_type == feature_type,
                DerivedFeatureRecord.formula_version == formula_version,
                DerivedFeatureRecord.window_start == window_start,
            )
        )
        if existing is None:  # pragma: no cover - 仅在数据库约束被外部破坏时发生
            raise RuntimeError("派生指标幂等冲突后未找到原记录")
        matches = (
            existing.window_end == window_end
            and existing.numeric_value == numeric_value
            and existing.unit == unit
            and existing.input_hash == input_hash
            and existing.snapshot == requested_snapshot
        )
        if not matches:
            raise DerivedFeatureIdempotencyConflict(
                f"派生指标 {feature_type} 的既有窗口内容与重试不一致"
            )
        return existing


class EvidenceRefRepository:
    """把 EvidencePort 稳定引用幂等关联到信号。"""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_or_create(self, signal_id: UUID, ref: EvidenceRef) -> EvidenceRefRecord:
        """保存领域 EvidenceRef，冲突时拒绝同实体 ID 的语义漂移。"""
        statement = (
            insert(EvidenceRefRecord)
            .values(
                signal_id=signal_id,
                entity_id=ref.entity_id,
                evidence_kind=ref.kind.value,
                occurred_at=ref.occurred_at,
                content_hash=ref.content_hash,
            )
            .on_conflict_do_nothing()
            .returning(EvidenceRefRecord)
        )
        inserted = (await self._session.scalars(statement)).one_or_none()
        if inserted is not None:
            return inserted
        existing = await self._session.scalar(
            select(EvidenceRefRecord).where(
                EvidenceRefRecord.signal_id == signal_id,
                EvidenceRefRecord.entity_id == ref.entity_id,
            )
        )
        if existing is None:  # pragma: no cover - 仅在数据库约束被外部破坏时发生
            raise RuntimeError("证据引用幂等冲突后未找到原记录")
        if (
            existing.evidence_kind != ref.kind.value
            or existing.occurred_at != ref.occurred_at
            or existing.content_hash != ref.content_hash
        ):
            raise EvidenceRefIdempotencyConflict(
                f"EvidenceRef {ref.entity_id} 的既有语义与重试不一致"
            )
        return existing


class NotificationRepository:
    """以信号与渠道为边界保存一次成功通知。"""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def find_success(
        self, *, signal_id: UUID, channel: str
    ) -> NotificationAttemptRecord | None:
        """读取一个信号渠道既有的唯一成功结果。"""
        return cast(
            NotificationAttemptRecord | None,
            await self._session.scalar(
                select(NotificationAttemptRecord).where(
                    NotificationAttemptRecord.signal_id == signal_id,
                    NotificationAttemptRecord.channel == channel,
                    NotificationAttemptRecord.status == "SUCCEEDED",
                )
            ),
        )

    async def find_delivery_barrier(
        self, *, signal_id: UUID, channel: str
    ) -> NotificationAttemptRecord | None:
        """读取已成功或可能已发送的 attempt；这些状态都禁止自动重放。"""
        return cast(
            NotificationAttemptRecord | None,
            await self._session.scalar(
                select(NotificationAttemptRecord)
                .where(
                    NotificationAttemptRecord.signal_id == signal_id,
                    NotificationAttemptRecord.channel == channel,
                    NotificationAttemptRecord.status.in_(
                        ("PENDING", "SUCCEEDED", "UNKNOWN")
                    ),
                )
                .with_for_update()
            ),
        )

    async def find_latest(
        self, *, signal_id: UUID, channel: str
    ) -> NotificationAttemptRecord | None:
        """读取最近一次尝试，供有限重试与 payload 一致性决策。"""
        return cast(
            NotificationAttemptRecord | None,
            await self._session.scalar(
                select(NotificationAttemptRecord)
                .where(
                    NotificationAttemptRecord.signal_id == signal_id,
                    NotificationAttemptRecord.channel == channel,
                )
                .order_by(
                    NotificationAttemptRecord.attempt_count.desc(),
                    NotificationAttemptRecord.created_at.desc(),
                    NotificationAttemptRecord.id.desc(),
                )
                .limit(1)
            ),
        )

    async def list_due_signal_ids(
        self,
        *,
        channel: str,
        now: datetime,
        max_attempts: int,
        limit: int,
    ) -> tuple[UUID, ...]:
        """列出未投递的新 NOTIFIED 与到期 FAILED，排除任何不确定/成功屏障。"""
        attempts = NotificationAttemptRecord
        any_attempt = exists(
            select(attempts.id).where(
                attempts.signal_id == SignalRecord.id,
                attempts.channel == channel,
            )
        )
        barrier = exists(
            select(attempts.id).where(
                attempts.signal_id == SignalRecord.id,
                attempts.channel == channel,
                attempts.status.in_(("PENDING", "SUCCEEDED", "UNKNOWN")),
            )
        )
        due_failed = exists(
            select(attempts.id).where(
                attempts.signal_id == SignalRecord.id,
                attempts.channel == channel,
                attempts.status == "FAILED",
                attempts.next_attempt_at.is_not(None),
                attempts.next_attempt_at <= now,
                attempts.attempt_count < max_attempts,
            )
        )
        rows = await self._session.scalars(
            select(SignalRecord.id)
            .where(
                SignalRecord.status == SignalStatus.NOTIFIED,
                ~barrier,
                or_(~any_attempt, due_failed),
            )
            .order_by(SignalRecord.created_at, SignalRecord.id)
            .limit(limit)
        )
        return tuple(rows)

    async def quarantine_stale_pending(
        self, *, channel: str, stale_before: datetime
    ) -> int:
        """把进程遗留 PENDING 置为 UNKNOWN；它们可能已经完成外发。"""
        result = await self._session.execute(
            update(NotificationAttemptRecord)
            .where(
                NotificationAttemptRecord.channel == channel,
                NotificationAttemptRecord.status == "PENDING",
                NotificationAttemptRecord.created_at <= stale_before,
            )
            .values(
                status="UNKNOWN",
                error_message="PENDING_RECOVERED_AS_UNKNOWN",
                next_attempt_at=None,
            )
            .returning(NotificationAttemptRecord.id)
        )
        return len(tuple(result.scalars()))

    async def create_pending(
        self,
        *,
        attempt_id: UUID,
        signal_id: UUID,
        channel: str,
        idempotency_key: str,
        response_snapshot: Mapping[str, JsonValue],
        attempt_count: int = 1,
    ) -> NotificationAttemptRecord:
        """创建预发送 PENDING；调用方必须在跨 HTTP 边界前提交事务。"""
        if attempt_count < 1:
            raise ValueError("attempt_count 必须大于 0")
        # 一旦开始下一次 retry，旧 FAILED 不再留在 due 队列中。
        await self._session.execute(
            update(NotificationAttemptRecord)
            .where(
                NotificationAttemptRecord.signal_id == signal_id,
                NotificationAttemptRecord.channel == channel,
                NotificationAttemptRecord.status == "FAILED",
            )
            .values(next_attempt_at=None)
        )
        attempt = NotificationAttemptRecord(
            id=attempt_id,
            signal_id=signal_id,
            channel=channel,
            status="PENDING",
            idempotency_key=idempotency_key,
            response_snapshot=dict(response_snapshot),
            attempt_count=attempt_count,
        )
        self._session.add(attempt)
        await self._session.flush()
        return attempt

    async def mark_succeeded(
        self,
        *,
        attempt_id: UUID,
        provider_message_id: str,
        delivered_at: datetime,
        http_status: int,
    ) -> NotificationAttemptRecord:
        """把本次 PENDING 原子推进为 SUCCEEDED，不另造第二条历史。"""
        attempt = await self._session.scalar(
            select(NotificationAttemptRecord)
            .where(NotificationAttemptRecord.id == attempt_id)
            .with_for_update()
        )
        if attempt is None:
            raise KeyError(f"通知 attempt 不存在：{attempt_id}")
        if attempt.status != "PENDING":
            raise NotificationIdempotencyConflict("通知 attempt 已离开 PENDING")
        attempt.status = "SUCCEEDED"
        attempt.provider_message_id = provider_message_id
        attempt.delivered_at = delivered_at
        attempt.response_snapshot = {
            **attempt.response_snapshot,
            "http_status": http_status,
        }
        await self._session.flush()
        return attempt

    async def mark_failed(
        self,
        *,
        attempt_id: UUID,
        error_message: str,
        response_snapshot: Mapping[str, JsonValue],
        next_attempt_at: datetime | None = None,
    ) -> NotificationAttemptRecord:
        """把收到明确失败响应的 PENDING 推进为可审计 FAILED。"""
        attempt = await self._session.scalar(
            select(NotificationAttemptRecord)
            .where(NotificationAttemptRecord.id == attempt_id)
            .with_for_update()
        )
        if attempt is None:
            raise KeyError(f"通知 attempt 不存在：{attempt_id}")
        if attempt.status != "PENDING":
            raise NotificationIdempotencyConflict("通知 attempt 已离开 PENDING")
        attempt.status = "FAILED"
        attempt.error_message = error_message
        attempt.next_attempt_at = next_attempt_at
        attempt.response_snapshot = {
            **attempt.response_snapshot,
            **dict(response_snapshot),
        }
        await self._session.flush()
        return attempt

    async def mark_unknown(
        self,
        *,
        attempt_id: UUID,
        error_message: str,
    ) -> NotificationAttemptRecord:
        """把无法证明送达与否的 PENDING 保守推进为不可自动重试 UNKNOWN。"""
        attempt = await self._session.scalar(
            select(NotificationAttemptRecord)
            .where(NotificationAttemptRecord.id == attempt_id)
            .with_for_update()
        )
        if attempt is None:
            raise KeyError(f"通知 attempt 不存在：{attempt_id}")
        if attempt.status == "UNKNOWN":
            return attempt
        if attempt.status != "PENDING":
            raise NotificationIdempotencyConflict("通知 attempt 已离开 PENDING")
        attempt.status = "UNKNOWN"
        attempt.error_message = error_message
        attempt.next_attempt_at = None
        await self._session.flush()
        return attempt

    async def record_failure(
        self,
        *,
        signal_id: UUID,
        channel: str,
        idempotency_key: str,
        error_message: str,
        response_snapshot: Mapping[str, JsonValue] | None = None,
    ) -> NotificationAttemptRecord:
        """保存一次失败尝试；不同幂等键允许形成独立审计记录。"""
        if not idempotency_key.strip():
            raise ValueError("idempotency_key 不能为空")
        if not error_message.strip():
            raise ValueError("error_message 不能为空")
        requested_snapshot = dict(response_snapshot or {})
        statement = (
            insert(NotificationAttemptRecord)
            .values(
                signal_id=signal_id,
                channel=channel,
                status="FAILED",
                idempotency_key=idempotency_key,
                error_message=error_message,
                response_snapshot=requested_snapshot,
            )
            .on_conflict_do_nothing()
            .returning(NotificationAttemptRecord)
        )
        inserted = (await self._session.scalars(statement)).one_or_none()
        if inserted is not None:
            return inserted

        existing = await self._session.scalar(
            select(NotificationAttemptRecord).where(
                NotificationAttemptRecord.idempotency_key == idempotency_key
            )
        )
        if existing is None:  # pragma: no cover - 仅在数据库约束被外部破坏时发生
            raise RuntimeError("失败通知幂等冲突后未找到原记录")
        _validate_failed_notification_retry(
            existing,
            signal_id=signal_id,
            channel=channel,
            idempotency_key=idempotency_key,
            error_message=error_message,
            response_snapshot=requested_snapshot,
        )
        return existing

    async def record_success(
        self, notification: SuccessfulNotification
    ) -> NotificationAttemptRecord:
        """原子记录成功通知，重复调用返回先前的成功记录。"""
        idempotency_key = _notification_idempotency_key(notification)
        statement = (
            insert(NotificationAttemptRecord)
            .values(
                signal_id=notification.signal_id,
                channel=notification.channel,
                status="SUCCEEDED",
                idempotency_key=idempotency_key,
                provider_message_id=notification.provider_message_id,
                delivered_at=notification.delivered_at,
                response_snapshot=dict(notification.response_snapshot),
            )
            .on_conflict_do_nothing()
            .returning(NotificationAttemptRecord)
        )
        inserted = (await self._session.scalars(statement)).one_or_none()
        if inserted is not None:
            return inserted

        existing = await self._session.scalar(
            select(NotificationAttemptRecord).where(
                NotificationAttemptRecord.signal_id == notification.signal_id,
                NotificationAttemptRecord.channel == notification.channel,
                NotificationAttemptRecord.status == "SUCCEEDED",
            )
        )
        if existing is None:  # pragma: no cover - 仅在数据库约束被外部破坏时发生
            raise RuntimeError("通知幂等冲突后未找到原记录")
        expected_payload_hash = notification.response_snapshot.get("payload_hash")
        if (
            expected_payload_hash is not None
            and existing.response_snapshot.get("payload_hash") != expected_payload_hash
        ):
            raise NotificationIdempotencyConflict(
                "通知成功幂等键对应的 payload_hash 不一致"
            )
        return existing


def _signal_idempotency_key(candidate: SignalCandidate) -> str:
    """从稳定业务唯一键生成固定长度幂等键。"""
    window_start_utc = (
        candidate.window_start.astimezone(UTC).isoformat().replace("+00:00", "Z")
    )
    raw_key = "|".join(
        (
            candidate.instrument,
            candidate.rule_version,
            window_start_utc,
        )
    )
    return sha256(raw_key.encode("utf-8")).hexdigest()


def _notification_idempotency_key(notification: SuccessfulNotification) -> str:
    """从信号、渠道和成功结果生成稳定幂等键。"""
    raw_key = f"{notification.signal_id}|{notification.channel}|SUCCEEDED"
    return sha256(raw_key.encode("utf-8")).hexdigest()


def _validate_failed_notification_retry(
    existing: NotificationAttemptRecord,
    *,
    signal_id: UUID,
    channel: str,
    idempotency_key: str,
    error_message: str,
    response_snapshot: Mapping[str, JsonValue],
) -> None:
    """确保同一失败幂等键没有被复用于不同业务语义。"""
    mismatched_fields = [
        field_name
        for field_name, matches in (
            ("signal_id", existing.signal_id == signal_id),
            ("channel", existing.channel == channel),
            ("status", existing.status == "FAILED"),
            ("error_message", existing.error_message == error_message),
            ("response_snapshot", existing.response_snapshot == response_snapshot),
        )
        if not matches
    ]
    if mismatched_fields:
        fields = ", ".join(mismatched_fields)
        raise NotificationIdempotencyConflict(
            f"通知幂等键 {idempotency_key!r} 的业务语义不一致：{fields}"
        )


def _require_supported_instrument(instrument: str) -> None:
    """禁止仓储越过 v0.1 的唯一标的边界。"""
    if instrument != "BTC-USDT-SWAP":
        raise ValueError("WhySignal v0.1 只支持 BTC-USDT-SWAP")


def _require_utc(value: datetime, field_name: str) -> None:
    """拒绝无时区或非 UTC 的持久化时间。"""
    if value.tzinfo is None or value.utcoffset() != UTC.utcoffset(value):
        raise ValueError(f"{field_name} 必须使用 UTC")
