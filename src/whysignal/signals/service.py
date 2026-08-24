"""候选信号、数据库事实、调查模型与 EvidencePort 的核心编排。"""

import json
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from decimal import Decimal
from enum import Enum
from hashlib import sha256
from typing import Literal, cast
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from whysignal.agent.investigator import Investigator
from whysignal.agent.models import (
    EvidencePackageItem,
    InvestigationRequest,
    InvestigationResult,
)
from whysignal.agent.ports import InvestigationModelPort
from whysignal.evidence.models import (
    EvidenceDecision,
    EvidenceFeature,
    EvidenceObservation,
    EvidenceRef,
    JsonValue,
)
from whysignal.evidence.port import EvidencePort
from whysignal.features.engine import FeatureCalculationError, FeatureEngine
from whysignal.features.models import FeatureResult, FeatureWindow
from whysignal.market.models import MarketSnapshot
from whysignal.persistence.models import MarketObservationRecord, SignalRecord
from whysignal.persistence.repositories import (
    DerivedFeatureRepository,
    EvidenceRefRepository,
    MarketObservationRepository,
    SignalRepository,
)
from whysignal.rules.models import RuleCondition, ShortCrowdingConfig, ShortCrowdingResult
from whysignal.signals.models import SignalCandidate, SignalStatus

_TERMINAL_STATUSES = frozenset(
    {
        SignalStatus.NOTIFIED,
        SignalStatus.SUPPRESSED,
        SignalStatus.INCONCLUSIVE,
        SignalStatus.EVALUATED,
    }
)


@dataclass(frozen=True, slots=True)
class SignalInvestigationOutcome:
    """一次已提交或由幂等重试读回的信号调查结果。"""

    signal_id: UUID
    status: SignalStatus
    result: InvestigationResult
    decision_ref: EvidenceRef | None


class SignalInvestigationService:
    """严格按候选锁、证据截止时间、模型验证和终态顺序完成调查。"""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        evidence_port: EvidencePort,
        model_port: InvestigationModelPort,
        *,
        model_timeout_seconds: float = 15.0,
    ) -> None:
        """注入 PostgreSQL 会话、EvidencePort 与可替换模型，不持有交易能力。"""
        self._session_factory = session_factory
        self._evidence = evidence_port
        self._investigator = Investigator(
            model_port,
            timeout_seconds=model_timeout_seconds,
        )

    async def investigate(
        self,
        *,
        features: FeatureResult,
        rule_result: ShortCrowdingResult,
        rule_config: ShortCrowdingConfig,
        as_of: datetime,
    ) -> SignalInvestigationOutcome:
        """锁定候选并以数据库 observation 重建、验证、记录和提交调查终态。"""
        _validate_inputs(features, rule_result, rule_config, as_of)
        candidate_observation = rule_result.candidate
        assert candidate_observation is not None
        base_snapshot = _base_signal_snapshot(features, rule_result, rule_config, as_of)
        candidate = SignalCandidate(
            rule_version=rule_result.rule_version,
            window_start=rule_result.window_start,
            window_end=rule_result.window_end,
            summary=candidate_observation.summary,
            score=_condition_score(rule_result),
            snapshot=base_snapshot,
            instrument=cast(Literal["BTC-USDT-SWAP"], rule_result.instrument),
        )

        async with self._session_factory() as session, session.begin():
            signal_repository = SignalRepository(session)
            signal = await signal_repository.get_or_create(
                candidate,
                idempotency_key=rule_result.idempotency_key,
            )
            signal = await signal_repository.lock_for_update(signal.id)
            existing = _existing_outcome(signal)
            if existing is not None:
                return existing
            _require_same_candidate_snapshot(signal, base_snapshot)
            if SignalStatus(signal.status) is SignalStatus.CANDIDATE:
                await signal_repository.transition_status(
                    signal,
                    SignalStatus.INVESTIGATING,
                )

            observations = await MarketObservationRepository(session).list_window(
                instrument=features.instrument,
                window_start=features.window_start,
                window_end=features.window_end,
                as_of=as_of,
            )
            try:
                rebuilt_features = _rebuild_features(observations, features, as_of)
            except (FeatureCalculationError, ValueError) as error:
                result = _failure_result("EVIDENCE_WINDOW_INVALID")
                return await _finish(
                    signal_repository,
                    signal,
                    result,
                    None,
                    failure_type=type(error).__name__,
                )

            feature_repository = DerivedFeatureRepository(session)
            feature_snapshot = _feature_snapshot(rebuilt_features)
            observation_payloads = tuple(_observation_payload(row) for row in observations)
            observation_input_hash = _content_hash(observation_payloads)
            await feature_repository.get_or_create(
                instrument=features.instrument,
                feature_type="FEATURE_SET",
                formula_version=features.formula_version,
                window_start=features.window_start,
                window_end=features.window_end,
                numeric_value=float(features.oi_change_pct),
                unit="COMPOSITE",
                input_hash=observation_input_hash,
                snapshot=feature_snapshot,
            )
            rule_snapshot = _rule_snapshot(rule_result, rule_config)
            await feature_repository.get_or_create(
                instrument=features.instrument,
                feature_type="SIGNAL_CANDIDATE",
                formula_version=rule_result.rule_version,
                window_start=features.window_start,
                window_end=features.window_end,
                numeric_value=_condition_score(rule_result),
                unit="SCORE",
                input_hash=_content_hash(
                    {"feature": feature_snapshot, "rule": rule_snapshot}
                ),
                snapshot=rule_snapshot,
            )

            evidence_ref_repository = EvidenceRefRepository(session)
            try:
                source_refs = tuple(
                    self._record_observation(row) for row in observations
                )
                for ref in source_refs:
                    await evidence_ref_repository.get_or_create(signal.id, ref)
                feature_ref = self._record_feature(
                    features,
                    feature_snapshot,
                    observation_input_hash,
                    source_refs,
                    as_of,
                )
                await evidence_ref_repository.get_or_create(signal.id, feature_ref)
                candidate_ref = self._record_candidate(
                    rule_result,
                    rule_snapshot,
                    feature_ref,
                    as_of,
                )
                await evidence_ref_repository.get_or_create(signal.id, candidate_ref)
            except Exception as error:  # noqa: BLE001 - EvidencePort 故障必须失败关闭
                result = _failure_result("SEMANTICA_WRITE_FAILURE")
                return await _finish(
                    signal_repository,
                    signal,
                    result,
                    None,
                    failure_type=type(error).__name__,
                )

            request = _investigation_request(
                rule_result.idempotency_key,
                as_of,
                observations,
                source_refs,
                feature_ref,
                candidate_ref,
                features,
                rule_result,
            )
            result = await self._investigator.investigate(request)
            used_refs = _used_refs(result, request, (*source_refs, feature_ref, candidate_ref))
            decision = _evidence_decision(rule_result, result, used_refs, as_of)
            try:
                decision_ref = self._evidence.record_decision(decision, used_refs)
                self._evidence.flush()
                await evidence_ref_repository.get_or_create(signal.id, decision_ref)
            except Exception as error:  # noqa: BLE001 - 未完成 state flush 绝不能通知
                failure_result = _failure_result("SEMANTICA_DECISION_FAILURE")
                return await _finish(
                    signal_repository,
                    signal,
                    failure_result,
                    None,
                    failure_type=type(error).__name__,
                )

            return await _finish(
                signal_repository,
                signal,
                result,
                decision_ref,
            )

    def _record_observation(self, row: MarketObservationRecord) -> EvidenceRef:
        """把 PostgreSQL observation 转为不泄漏 ORM 的 EvidencePort 领域对象。"""
        payload = _observation_payload(row)
        return self._evidence.record_observation(
            EvidenceObservation(
                external_id=f"postgresql:market-observation:{row.id}",
                observed_at=row.observed_at,
                source="postgresql:market_observations",
                content_hash=_content_hash(payload),
                metadata=payload,
                instrument="BTC-USDT-SWAP",
            )
        )

    def _record_feature(
        self,
        features: FeatureResult,
        snapshot: Mapping[str, JsonValue],
        input_hash: str,
        source_refs: Sequence[EvidenceRef],
        as_of: datetime,
    ) -> EvidenceRef:
        """记录从完整 observation 槽窗口派生的版本化特征集。"""
        content_hash = _content_hash(
            {"input_hash": input_hash, "snapshot": dict(snapshot)}
        )
        return self._evidence.record_derivation(
            EvidenceFeature(
                external_id=(
                    f"feature-set:{features.instrument}:{features.formula_version}:"
                    f"{features.window_start.isoformat()}"
                ),
                calculated_at=as_of,
                feature_type="FEATURE_SET",
                content_hash=content_hash,
                metadata=dict(snapshot),
                instrument="BTC-USDT-SWAP",
            ),
            source_refs,
        )

    def _record_candidate(
        self,
        rule_result: ShortCrowdingResult,
        snapshot: Mapping[str, JsonValue],
        feature_ref: EvidenceRef,
        as_of: datetime,
    ) -> EvidenceRef:
        """把规则配置、四项条件和候选键作为一个不可变派生实体记录。"""
        return self._evidence.record_derivation(
            EvidenceFeature(
                external_id=f"signal-candidate:{rule_result.idempotency_key}",
                calculated_at=as_of,
                feature_type="SIGNAL_CANDIDATE",
                content_hash=_content_hash(snapshot),
                metadata=dict(snapshot),
                instrument="BTC-USDT-SWAP",
            ),
            [feature_ref],
        )


def _validate_inputs(
    features: FeatureResult,
    rule_result: ShortCrowdingResult,
    rule_config: ShortCrowdingConfig,
    as_of: datetime,
) -> None:
    """拒绝非 UTC、未命中、版本漂移或不同窗口的候选材料。"""
    if as_of.tzinfo is None or as_of.utcoffset() != UTC.utcoffset(as_of):
        raise ValueError("as_of 必须使用 UTC")
    if not rule_result.matched or rule_result.candidate is None:
        raise ValueError("只有已命中的规则候选可以进入调查")
    if rule_result.rule_version != rule_config.version:
        raise ValueError("规则结果与配置版本不一致")
    if rule_result.instrument != features.instrument:
        raise ValueError("规则结果与特征标的不一致")
    if (
        rule_result.window_start != features.window_start
        or rule_result.window_end != features.window_end
    ):
        raise ValueError("规则结果与特征窗口不一致")


def _rebuild_features(
    rows: Sequence[MarketObservationRecord],
    expected: FeatureResult,
    as_of: datetime,
) -> FeatureResult:
    """从真实数据库槽重建 MarketSnapshot，并要求与上游纯函数结果逐字段一致。"""
    grouped: dict[datetime, dict[str, MarketObservationRecord]] = defaultdict(dict)
    for row in rows:
        slot = row.collection_slot_at
        if row.kind in grouped[slot]:
            raise FeatureCalculationError(f"WINDOW_SLOT_DUPLICATE_KIND: {row.kind}")
        grouped[slot][row.kind] = row
    snapshots: list[MarketSnapshot] = []
    required_kinds = {"PRICE", "VOLUME_24H", "OPEN_INTEREST", "FUNDING_RATE"}
    for slot, values in sorted(grouped.items()):
        if set(values) != required_kinds:
            missing = ",".join(sorted(required_kinds.difference(values)))
            raise FeatureCalculationError(f"MISSING_DATA: slot={slot.isoformat()}:{missing}")
        price = values["PRICE"]
        volume = values["VOLUME_24H"]
        open_interest = values["OPEN_INTEREST"]
        funding = values["FUNDING_RATE"]
        if any(
            row.numeric_value is None
            for row in (price, volume, open_interest, funding)
        ):
            raise FeatureCalculationError("MISSING_DATA: observation numeric_value 为空")
        assert price.numeric_value is not None
        assert volume.numeric_value is not None
        assert open_interest.numeric_value is not None
        assert funding.numeric_value is not None
        snapshots.append(
            MarketSnapshot(
                instrument=expected.instrument,
                price=price.numeric_value,
                volume_24h=volume.numeric_value,
                open_interest=open_interest.numeric_value,
                funding_rate=funding.numeric_value,
                price_observed_at=price.observed_at,
                open_interest_observed_at=open_interest.observed_at,
                funding_observed_at=funding.observed_at,
                collection_slot_at=slot,
            )
        )
    rebuilt = FeatureEngine(expected.formula_version).calculate(
        FeatureWindow(
            window_start=expected.window_start,
            window_end=expected.window_end,
            snapshots=tuple(snapshots),
            instrument=expected.instrument,
        ),
        as_of,
    )
    if rebuilt != expected:
        raise ValueError("数据库 observation 重建的 FeatureResult 与候选输入不一致")
    return rebuilt


def _investigation_request(
    candidate_key: str,
    as_of: datetime,
    observations: Sequence[MarketObservationRecord],
    observation_refs: Sequence[EvidenceRef],
    feature_ref: EvidenceRef,
    candidate_ref: EvidenceRef,
    features: FeatureResult,
    rule_result: ShortCrowdingResult,
) -> InvestigationRequest:
    """只从已写入 EvidencePort 的实体构造模型可见白名单包。"""
    items = [
        EvidencePackageItem(
            evidence_ref=ref.entity_id,
            evidence_kind="Observation",
            occurred_at=ref.occurred_at,
            content_hash=ref.content_hash,
            fact=_observation_fact(row),
            role="CONFIRMED",
            metadata={"collection_slot_at": row.collection_slot_at.isoformat()},
        )
        for row, ref in zip(observations, observation_refs, strict=True)
    ]
    items.append(
        EvidencePackageItem(
            evidence_ref=feature_ref.entity_id,
            evidence_kind="DerivedFeature",
            occurred_at=feature_ref.occurred_at,
            content_hash=feature_ref.content_hash,
            fact=_feature_fact(features),
            role="CONFIRMED",
        )
    )
    items.append(
        EvidencePackageItem(
            evidence_ref=candidate_ref.entity_id,
            evidence_kind="SignalCandidate",
            occurred_at=candidate_ref.occurred_at,
            content_hash=candidate_ref.content_hash,
            fact=_candidate_fact(rule_result),
            role="SUPPORTING",
        )
    )
    return InvestigationRequest(
        candidate_key=candidate_key,
        as_of=as_of,
        evidence_package=tuple(items),
    )


def _used_refs(
    result: InvestigationResult,
    request: InvestigationRequest,
    refs: Sequence[EvidenceRef],
) -> tuple[EvidenceRef, ...]:
    """按证据包顺序解析模型实际引用；无引用失败结果保底使用候选实体。"""
    cited_ids = {
        evidence_ref
        for claim in (
            *result.confirmed_facts,
            *result.supporting_evidence,
            *result.counter_evidence,
        )
        for evidence_ref in claim.evidence_refs
    }
    by_id = {ref.entity_id: ref for ref in refs}
    ordered = tuple(
        by_id[item.evidence_ref]
        for item in request.evidence_package
        if item.evidence_ref in cited_ids
    )
    return ordered or (refs[-1],)


def _evidence_decision(
    rule_result: ShortCrowdingResult,
    result: InvestigationResult,
    used_refs: Sequence[EvidenceRef],
    as_of: datetime,
) -> EvidenceDecision:
    """把通过验证的结果映射为稳定且可幂等重放的 AgentDecision。"""
    result_payload = cast(dict[str, JsonValue], result.model_dump(mode="json"))
    content_hash = _content_hash(
        {
            "candidate_key": rule_result.idempotency_key,
            "result": result_payload,
            "used_refs": [ref.entity_id for ref in used_refs],
        }
    )
    return EvidenceDecision(
        external_id=f"agent-decision:{rule_result.idempotency_key}",
        decided_at=as_of,
        outcome=result.decision,
        reasoning=result.explanation,
        content_hash=content_hash,
        confidence=result.confidence,
        metadata={
            "candidate_key": rule_result.idempotency_key,
            "rule_version": rule_result.rule_version,
            "investigation_result": result_payload,
        },
        instrument="BTC-USDT-SWAP",
    )


async def _finish(
    repository: SignalRepository,
    signal: SignalRecord,
    result: InvestigationResult,
    decision_ref: EvidenceRef | None,
    *,
    failure_type: str | None = None,
) -> SignalInvestigationOutcome:
    """在决策证据已安全落盘后，才通过状态机写入对应终态。"""
    target = {
        "NOTIFY": SignalStatus.NOTIFIED,
        "SUPPRESS": SignalStatus.SUPPRESSED,
        "INCONCLUSIVE": SignalStatus.INCONCLUSIVE,
    }[result.decision]
    snapshot = cast(dict[str, JsonValue], dict(signal.snapshot))
    snapshot["investigation_result"] = cast(
        dict[str, JsonValue], result.model_dump(mode="json")
    )
    if decision_ref is not None:
        snapshot["decision_ref"] = _ref_payload(decision_ref)
    if failure_type is not None:
        snapshot["investigation_failure_type"] = failure_type
    await repository.transition_status(signal, target, snapshot=snapshot)
    return SignalInvestigationOutcome(
        signal_id=signal.id,
        status=target,
        result=result,
        decision_ref=decision_ref,
    )


def _existing_outcome(signal: SignalRecord) -> SignalInvestigationOutcome | None:
    """从终态快照读回已有结果，使重试不再调用模型或重复写证据。"""
    status = SignalStatus(signal.status)
    if status not in _TERMINAL_STATUSES:
        return None
    raw_result = signal.snapshot.get("investigation_result")
    if not isinstance(raw_result, dict):
        raise RuntimeError("终态信号缺少 investigation_result 快照")
    result = InvestigationResult.model_validate(raw_result)
    raw_ref = signal.snapshot.get("decision_ref")
    decision_ref = _ref_from_payload(raw_ref) if isinstance(raw_ref, dict) else None
    return SignalInvestigationOutcome(signal.id, status, result, decision_ref)


def _require_same_candidate_snapshot(
    signal: SignalRecord,
    expected: Mapping[str, JsonValue],
) -> None:
    """拒绝同候选键在未完成重试期间悄悄更换特征、阈值或截止时间。"""
    mismatched_keys = [
        key for key, value in expected.items() if signal.snapshot.get(key) != value
    ]
    if mismatched_keys:
        raise ValueError(
            "候选幂等键对应的既有调查输入不一致："
            + ", ".join(sorted(mismatched_keys))
        )


def _failure_result(reason: str) -> InvestigationResult:
    """生成不伪造引用、不会触发通知的确定性基础设施失败结果。"""
    return InvestigationResult(
        confirmed_facts=[],
        supporting_evidence=[],
        counter_evidence=[],
        unknowns=["调查依据尚未完成可靠持久化或验证。"],
        explanation=f"{reason}：保留候选，当前不能发送依据完整的信号。",
        confidence=0.0,
        next_conditions=["修复依据链后在相同候选键下重试。"],
        decision="INCONCLUSIVE",
    )


def _base_signal_snapshot(
    features: FeatureResult,
    rule_result: ShortCrowdingResult,
    config: ShortCrowdingConfig,
    as_of: datetime,
) -> dict[str, JsonValue]:
    """持久化 Task 5 的特征、规则配置、条件、候选键和截止时间。"""
    return {
        "as_of": as_of.isoformat(),
        "feature": _feature_snapshot(features),
        "rule_config": _config_snapshot(config),
        "conditions": [_condition_snapshot(item) for item in rule_result.conditions],
        "candidate_key": rule_result.idempotency_key,
        "validation_status": rule_result.validation_status,
    }


def _feature_snapshot(features: FeatureResult) -> dict[str, JsonValue]:
    """把 Decimal 与 UTC 时间转换为稳定 JSON 特征快照。"""
    return cast(dict[str, JsonValue], _json_compatible(asdict(features)))


def _config_snapshot(config: ShortCrowdingConfig) -> dict[str, JsonValue]:
    """把显式规则阈值转换为可审计 JSON。"""
    return cast(dict[str, JsonValue], _json_compatible(asdict(config)))


def _condition_snapshot(condition: RuleCondition) -> dict[str, JsonValue]:
    """把一个不可变规则条件转换为 JSON。"""
    return cast(dict[str, JsonValue], _json_compatible(asdict(condition)))


def _rule_snapshot(
    rule_result: ShortCrowdingResult,
    config: ShortCrowdingConfig,
) -> dict[str, JsonValue]:
    """合并规则配置、全部条件和候选语义。"""
    candidate = rule_result.candidate
    assert candidate is not None
    return {
        "rule_config": _config_snapshot(config),
        "conditions": [_condition_snapshot(item) for item in rule_result.conditions],
        "candidate": cast(dict[str, JsonValue], _json_compatible(asdict(candidate))),
        "matched": rule_result.matched,
        "validation_status": rule_result.validation_status,
    }


def _observation_payload(row: MarketObservationRecord) -> dict[str, JsonValue]:
    """生成同时用于内容哈希和 Semantica metadata 的规范 observation。"""
    return {
        "database_id": str(row.id),
        "source": row.source,
        "instrument": row.instrument,
        "observed_at": row.observed_at.isoformat(),
        "collection_slot_at": row.collection_slot_at.isoformat(),
        "kind": row.kind,
        "numeric_value": str(row.numeric_value) if row.numeric_value is not None else None,
        "unit": row.unit,
        "snapshot": cast(dict[str, JsonValue], row.snapshot),
    }


def _observation_fact(row: MarketObservationRecord) -> str:
    """生成模型只能原样选择的当前 observation 事实。"""
    return (
        f"采集槽 {row.collection_slot_at.isoformat()} 的 {row.kind} 为 "
        f"{row.numeric_value} {row.unit or 'UNITLESS'}。"
    )


def _feature_fact(features: FeatureResult) -> str:
    """生成不含预测含义的窗口特征规范事实。"""
    return (
        f"窗口 {features.window_start.isoformat()} 至 {features.window_end.isoformat()}："
        f"OI 变化 {features.oi_change_pct}%，价格变化 {features.price_change_pct}%，"
        f"末尾连续负资金费率样本 {features.trailing_negative_funding_count}/"
        f"{features.funding_sample_count}。"
    )


def _candidate_fact(rule_result: ShortCrowdingResult) -> str:
    """生成明确非预测、非投资建议的候选规则事实。"""
    passed = sum(condition.passed for condition in rule_result.conditions)
    return (
        f"未验证演示规则 {rule_result.rule_version} 的 {passed}/"
        f"{len(rule_result.conditions)} 项当前条件通过，形成候选观察事件。"
    )


def _condition_score(rule_result: ShortCrowdingResult) -> float:
    """把通过条件比例映射到数据库既有 0..1 score 字段。"""
    if not rule_result.conditions:
        return 0.0
    return sum(condition.passed for condition in rule_result.conditions) / len(
        rule_result.conditions
    )


def _content_hash(value: object) -> str:
    """对 JSON 兼容领域内容计算确定性 SHA-256。"""
    canonical = json.dumps(
        _json_compatible(value),
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )
    return sha256(canonical.encode("utf-8")).hexdigest()


def _json_compatible(value: object) -> JsonValue:
    """递归规范 Decimal、UTC 时间、UUID 和枚举，避免哈希依赖 Python repr。"""
    if value is None or isinstance(value, str | int | float | bool):
        return value
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, Enum):
        return str(value.value)
    if isinstance(value, Mapping):
        return {str(key): _json_compatible(item) for key, item in value.items()}
    if isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        return [_json_compatible(item) for item in value]
    raise TypeError(f"不能规范为 JSON 的类型：{type(value).__name__}")


def _ref_payload(ref: EvidenceRef) -> dict[str, JsonValue]:
    """把领域 EvidenceRef 保存到信号快照，供幂等重试读回。"""
    return {
        "entity_id": ref.entity_id,
        "kind": ref.kind.value,
        "occurred_at": ref.occurred_at.isoformat(),
        "content_hash": ref.content_hash,
    }


def _ref_from_payload(payload: Mapping[str, object]) -> EvidenceRef:
    """从受数据库约束保护的信号快照恢复领域 EvidenceRef。"""
    from whysignal.evidence.models import EvidenceKind

    return EvidenceRef(
        entity_id=str(payload["entity_id"]),
        kind=EvidenceKind(str(payload["kind"])),
        occurred_at=datetime.fromisoformat(str(payload["occurred_at"])),
        content_hash=str(payload["content_hash"]),
    )
