"""业务层使用的证据持久化端口。"""

from collections.abc import Sequence
from pathlib import Path
from typing import Protocol

from whysignal.evidence.models import (
    EvidenceDecision,
    EvidenceFeature,
    EvidenceLineage,
    EvidenceObservation,
    EvidenceRef,
    ExportFormat,
    IntegrityResult,
)


class EvidencePort(Protocol):
    """隔离业务代码与 Semantica 版本化 API。"""

    def record_observation(self, observation: EvidenceObservation) -> EvidenceRef:
        """持久化一条原始观察。"""
        ...

    def record_derivation(
        self,
        feature: EvidenceFeature,
        source_refs: Sequence[EvidenceRef],
    ) -> EvidenceRef:
        """持久化派生指标及其来源。"""
        ...

    def record_decision(
        self,
        decision: EvidenceDecision,
        used_refs: Sequence[EvidenceRef],
    ) -> EvidenceRef:
        """持久化 Agent 决策及其实际引用。"""
        ...

    def get_lineage(self, ref: EvidenceRef) -> EvidenceLineage:
        """读取证据的完整上游依据链。"""
        ...

    def verify_integrity(self, ref: EvidenceRef) -> IntegrityResult:
        """验证证据、哈希链与决策状态完整性。"""
        ...

    def export_bundle(
        self,
        root_ref: EvidenceRef,
        output: Path,
        format: ExportFormat,
    ) -> Path:
        """导出可迁移的证据包。"""
        ...

    def flush(self) -> None:
        """把本地决策状态以原子方式落盘。"""
        ...
