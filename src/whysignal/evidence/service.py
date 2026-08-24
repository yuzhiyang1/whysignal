"""EvidencePort 的应用层入口。"""

from collections.abc import Sequence
from pathlib import Path

from whysignal.evidence.models import (
    EvidenceDecision,
    EvidenceFeature,
    EvidenceLineage,
    EvidenceObservation,
    EvidenceRef,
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

    def record_decision(
        self,
        decision: EvidenceDecision,
        used_refs: Sequence[EvidenceRef],
    ) -> EvidenceRef:
        """记录 Agent 决策。"""
        return self._port.record_decision(decision, used_refs)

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
