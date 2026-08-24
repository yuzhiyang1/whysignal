"""EvidencePort 的应用层入口。"""

from collections.abc import Sequence
from pathlib import Path

from whysignal.evidence.models import (
    EvidenceDecision,
    EvidenceFeature,
    EvidenceLineage,
    EvidenceObservation,
    EvidenceRef,
    EvidenceRuleCondition,
    EvidenceSignalCandidate,
    ExportFormat,
    IntegrityResult,
)
from whysignal.evidence.port import EvidencePort


class EvidenceService:
    """为后续业务编排提供唯一且不依赖 Semantica 的证据入口。"""

    def __init__(self, port: EvidencePort) -> None:
        self._port = port

    def record_observation(self, observation: EvidenceObservation) -> EvidenceRef:
        """记录原始观察。"""
        return self._port.record_observation(observation)

    def record_derivation(
        self,
        feature: EvidenceFeature,
        source_refs: Sequence[EvidenceRef],
    ) -> EvidenceRef:
        """记录派生指标。"""
        return self._port.record_derivation(feature, source_refs)

    def record_rule_condition(
        self,
        condition: EvidenceRuleCondition,
        feature_ref: EvidenceRef,
    ) -> EvidenceRef:
        """记录规则条件及其 Feature 来源。"""
        return self._port.record_rule_condition(condition, feature_ref)

    def record_candidate(
        self,
        candidate: EvidenceSignalCandidate,
        feature_ref: EvidenceRef,
        condition_refs: Sequence[EvidenceRef],
    ) -> EvidenceRef:
        """记录由 Feature 与全部条件共同派生的候选。"""
        return self._port.record_candidate(candidate, feature_ref, condition_refs)

    def record_decision(
        self,
        decision: EvidenceDecision,
        parent_ref: EvidenceRef,
        used_refs: Sequence[EvidenceRef],
    ) -> EvidenceRef:
        """记录以 Candidate 为父实体且引用实际依据的 Agent 决策。"""
        return self._port.record_decision(decision, parent_ref, used_refs)

    def get_lineage(self, ref: EvidenceRef) -> EvidenceLineage:
        """读取依据链。"""
        return self._port.get_lineage(ref)

    def verify_integrity(self, ref: EvidenceRef) -> IntegrityResult:
        """校验证据完整性。"""
        return self._port.verify_integrity(ref)

    def export_bundle(
        self,
        root_ref: EvidenceRef,
        output: Path,
        format: ExportFormat,
    ) -> Path:
        """导出迁移证据包。"""
        return self._port.export_bundle(root_ref, output, format)

    def flush(self) -> None:
        """落盘待保存的本地决策状态。"""
        self._port.flush()
