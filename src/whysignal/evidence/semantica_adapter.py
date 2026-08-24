"""Semantica 0.6.5 的 WhySignal 证据适配层。"""

from __future__ import annotations

import json
import os
import tempfile
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256
from importlib.metadata import version
from pathlib import Path
from typing import Any, cast
from uuid import uuid4

import numpy as np
from semantica.provenance.manager import ProvenanceManager  # type: ignore[import-untyped]

from whysignal.evidence.models import (
    EvidenceDecision,
    EvidenceFeature,
    EvidenceKind,
    EvidenceLineage,
    EvidenceObservation,
    EvidenceRef,
    EvidenceRelation,
    ExportFormat,
    IntegrityResult,
    JsonObject,
)


@dataclass(frozen=True, slots=True)
class _ProvenanceMapping:
    """集中保存领域语义到 Semantica PROV-O 字段的映射。"""

    activity_id: str
    agent_id: str
    parent_entity_id: str | None = None
    used_entities: tuple[str, ...] = ()


class SemanticaAdapter:
    """以稳定领域对象封装 Semantica 的 SQLite provenance 能力。"""

    def __init__(self, provenance_path: Path, state_path: Path) -> None:
        self._provenance_path = provenance_path
        self._state_path = state_path
        provenance_path.parent.mkdir(parents=True, exist_ok=True)
        self._provenance: Any = ProvenanceManager(storage_path=str(provenance_path))
        self._context_graph: Any | None = None
        self._faiss_store: Any | None = None
        self._decision_vectors: dict[str, dict[str, Any]] = {}
        if (state_path / "CURRENT").exists():
            self._load_decision_state()

    def record_observation(self, observation: EvidenceObservation) -> EvidenceRef:
        """用确定性外部 ID 将 Observation 写入固定 SQLite 文件。"""
        ref = _make_ref(
            EvidenceKind.OBSERVATION,
            observation.external_id,
            observation.observed_at,
            observation.content_hash,
        )
        mapping = self._map_provenance(EvidenceKind.OBSERVATION, ())
        metadata = self._metadata(
            observation.external_id,
            observation.observed_at,
            observation.content_hash,
            observation.instrument,
            observation.metadata,
        )
        source = _source_with_hash(observation.source, observation.content_hash, metadata)
        if self._has_idempotent_entry(ref, metadata, source, ()):
            return ref
        entry = self._provenance.track_entity(
            entity_id=ref.entity_id,
            source=source,
            metadata=metadata,
            entity_type=ref.kind.value,
            activity_id=mapping.activity_id,
            agent_id=mapping.agent_id,
            parent_entity_id=mapping.parent_entity_id,
            used_entities=list(mapping.used_entities),
            activity_started_at_time=observation.observed_at.isoformat(),
            activity_ended_at_time=observation.observed_at.isoformat(),
        )
        if entry is None:
            raise RuntimeError(f"Semantica 未能持久化 Observation：{ref.entity_id}")
        return ref

    def record_derivation(
        self,
        feature: EvidenceFeature,
        source_refs: Sequence[EvidenceRef],
    ) -> EvidenceRef:
        """持久化 DerivedFeature 及其来源。"""
        if not source_refs:
            raise ValueError("DerivedFeature 至少需要一个来源证据")
        self._require_existing_refs(source_refs)
        ref = _make_ref(
            EvidenceKind.DERIVED_FEATURE,
            feature.external_id,
            feature.calculated_at,
            feature.content_hash,
        )
        mapping = self._map_provenance(EvidenceKind.DERIVED_FEATURE, source_refs)
        metadata = self._metadata(
            feature.external_id,
            feature.calculated_at,
            feature.content_hash,
            feature.instrument,
            feature.metadata,
        )
        metadata["feature_type"] = feature.feature_type
        source = _source_with_hash(
            "whysignal:derived-feature",
            feature.content_hash,
            metadata,
        )
        if self._has_idempotent_entry(ref, metadata, source, source_refs):
            return ref
        entry = self._provenance.track_entity(
            entity_id=ref.entity_id,
            source=source,
            metadata=metadata,
            entity_type=ref.kind.value,
            activity_id=mapping.activity_id,
            agent_id=mapping.agent_id,
            parent_entity_id=mapping.parent_entity_id,
            used_entities=list(mapping.used_entities),
            activity_started_at_time=feature.calculated_at.isoformat(),
            activity_ended_at_time=feature.calculated_at.isoformat(),
        )
        if entry is None:
            raise RuntimeError(f"Semantica 未能持久化 DerivedFeature：{ref.entity_id}")
        return ref

    def record_decision(
        self,
        decision: EvidenceDecision,
        used_refs: Sequence[EvidenceRef],
    ) -> EvidenceRef:
        """持久化 AgentDecision 及本地决策状态。"""
        if not used_refs:
            raise ValueError("AgentDecision 至少需要一个实际使用的证据")
        self._require_existing_refs(used_refs)
        ref = _make_ref(
            EvidenceKind.AGENT_DECISION,
            decision.external_id,
            decision.decided_at,
            decision.content_hash,
        )
        mapping = self._map_provenance(EvidenceKind.AGENT_DECISION, used_refs)
        metadata = self._metadata(
            decision.external_id,
            decision.decided_at,
            decision.content_hash,
            decision.instrument,
            decision.metadata,
        )
        metadata.update(
            {
                "outcome": decision.outcome,
                "reasoning": decision.reasoning,
                "confidence": decision.confidence,
            }
        )
        source = _source_with_hash(
            "whysignal:agent-decision",
            decision.content_hash,
            metadata,
        )
        if self._has_idempotent_entry(ref, metadata, source, used_refs):
            state_failures = self._decision_state_failures(
                ref,
                self._provenance.get_lineage(ref.entity_id).get("lineage_chain", []),
            )
            if state_failures == ["decision_state_missing"]:
                self._record_local_decision_state(ref, decision, used_refs)
                self.flush()
            elif state_failures:
                raise RuntimeError(
                    f"现有决策 state 校验失败：{', '.join(state_failures)}"
                )
            return ref
        entry = self._provenance.track_entity(
            entity_id=ref.entity_id,
            source=source,
            metadata=metadata,
            entity_type=ref.kind.value,
            activity_id=mapping.activity_id,
            agent_id=mapping.agent_id,
            parent_entity_id=mapping.parent_entity_id,
            used_entities=list(mapping.used_entities),
            activity_started_at_time=decision.decided_at.isoformat(),
            activity_ended_at_time=decision.decided_at.isoformat(),
        )
        if entry is None:
            raise RuntimeError(f"Semantica 未能持久化 AgentDecision：{ref.entity_id}")

        self._record_local_decision_state(ref, decision, used_refs)
        self.flush()
        return ref

    def get_lineage(self, ref: EvidenceRef) -> EvidenceLineage:
        """把 Semantica lineage 转为不泄漏上游类型的领域对象。"""
        raw_lineage: dict[str, Any] = self._provenance.get_lineage(ref.entity_id)
        raw_entries = raw_lineage.get("lineage_chain", [])
        if not raw_entries:
            raise KeyError(f"证据不存在：{ref.entity_id}")

        refs = tuple(self._ref_from_entry(entry) for entry in raw_entries)
        root_ref = next((item for item in refs if item.entity_id == ref.entity_id), None)
        if root_ref is None:
            raise KeyError(f"lineage 中缺少根证据：{ref.entity_id}")
        relations = tuple(
            relation
            for entry in raw_entries
            for relation in self._relations_from_entry(entry)
        )
        return EvidenceLineage(root_ref=root_ref, refs=refs, relations=relations)

    def verify_integrity(self, ref: EvidenceRef) -> IntegrityResult:
        """验证证据行、全局哈希链和本地决策状态。"""
        raw_lineage: dict[str, Any] = self._provenance.get_lineage(ref.entity_id)
        raw_entries = raw_lineage.get("lineage_chain", [])
        failures: list[str] = []
        if not raw_entries:
            failures.append("missing_provenance")
        elif not raw_lineage.get("integrity_verified", False):
            failures.append("provenance_checksum_mismatch")
        if self._business_content_hash_mismatch(ref, raw_entries):
            failures.append("business_content_hash_mismatch")

        chain_result: dict[str, Any] = self._provenance.verify_chain()
        if not chain_result.get("valid", False):
            failures.append("provenance_hash_chain_broken")
        reference_result: dict[str, Any] = self._provenance.check(strict=True)
        if not reference_result.get("valid", False):
            failures.append("provenance_reference_missing")

        if ref.kind is EvidenceKind.AGENT_DECISION:
            failures.extend(self._decision_state_failures(ref, raw_entries))
        return IntegrityResult(
            ref=ref,
            valid=not failures,
            checked_entries=len(raw_entries),
            failures=tuple(failures),
        )

    def export_bundle(
        self,
        root_ref: EvidenceRef,
        output: Path,
        format: ExportFormat,
    ) -> Path:
        """导出可迁移证据包。"""
        if format is not ExportFormat.JSON:
            raise ValueError(f"不支持的证据导出格式：{format}")
        lineage = self.get_lineage(root_ref)
        integrity = self.verify_integrity(root_ref)
        semantica_jsonld = json.loads(self._provenance.export_prov(format="jsonld"))
        bundle = {
            "format": "whysignal-evidence-bundle-v1",
            "root_entity_id": root_ref.entity_id,
            "semantica_version": version("semantica"),
            "integrity": {
                "valid": integrity.valid,
                "checked_entries": integrity.checked_entries,
                "failures": list(integrity.failures),
            },
            "lineage": {
                "refs": [
                    {
                        "entity_id": item.entity_id,
                        "kind": item.kind.value,
                        "occurred_at": item.occurred_at.isoformat(),
                        "content_hash": item.content_hash,
                    }
                    for item in lineage.refs
                ],
                "relations": [
                    {
                        "type": relation.relation_type.value,
                        "subject_id": relation.subject_id,
                        "object_id": relation.object_id,
                    }
                    for relation in lineage.relations
                ],
            },
            "semantica_prov_jsonld": semantica_jsonld,
        }
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(
            json.dumps(bundle, ensure_ascii=False, indent=2, sort_keys=True),
            encoding="utf-8",
        )
        return output

    def flush(self) -> None:
        """原子保存 ContextGraph 与 FAISS 决策状态。"""
        if self._context_graph is None or self._faiss_store is None:
            return

        self._state_path.mkdir(parents=True, exist_ok=True)
        stage_path = Path(tempfile.mkdtemp(prefix=".stage-", dir=self._state_path))
        graph_path = stage_path / "context_graph.json"
        faiss_path = stage_path / "decisions.faiss"
        manifest_path = stage_path / "faiss_manifest.json"
        self._context_graph.save_to_file(str(graph_path))
        self._faiss_store.save_index(faiss_path)
        manifest_path.write_text(
            json.dumps(
                {
                    "format_version": 1,
                    "dimension": 32,
                    "record_order": list(self._decision_vectors),
                    "records": self._decision_vectors,
                },
                ensure_ascii=False,
                indent=2,
                sort_keys=True,
            ),
            encoding="utf-8",
        )

        generation_name = f"generation-{uuid4().hex}"
        generation_path = self._state_path / generation_name
        os.replace(stage_path, generation_path)
        pointer_temp = self._state_path / f".CURRENT-{uuid4().hex}"
        pointer_temp.write_text(generation_name, encoding="utf-8")
        os.replace(pointer_temp, self._state_path / "CURRENT")

    @staticmethod
    def _map_provenance(
        kind: EvidenceKind,
        source_refs: Sequence[EvidenceRef],
    ) -> _ProvenanceMapping:
        """集中映射 wasDerivedFrom、used、wasGeneratedBy、wasAttributedTo。"""
        source_ids = tuple(ref.entity_id for ref in source_refs)
        if kind is EvidenceKind.OBSERVATION:
            return _ProvenanceMapping(
                activity_id="whysignal:activity:market-observation",
                agent_id="whysignal:agent:public-market-collector",
            )
        if kind is EvidenceKind.DERIVED_FEATURE:
            return _ProvenanceMapping(
                activity_id="whysignal:activity:feature-calculation",
                agent_id="whysignal:agent:feature-engine",
                parent_entity_id=source_ids[0],
                used_entities=source_ids,
            )
        if kind is EvidenceKind.AGENT_DECISION:
            return _ProvenanceMapping(
                activity_id="whysignal:activity:agent-investigation",
                agent_id="whysignal:agent:market-investigator",
                parent_entity_id=source_ids[0],
                used_entities=source_ids,
            )
        raise ValueError(f"尚未支持的证据类型：{kind.value}")

    @staticmethod
    def _metadata(
        external_id: str,
        occurred_at: datetime,
        content_hash: str,
        instrument: str,
        metadata: JsonObject,
    ) -> dict[str, Any]:
        return {
            "external_id": external_id,
            "occurred_at": occurred_at.isoformat(),
            "content_hash": content_hash,
            "instrument": instrument,
            "payload": dict(metadata),
        }

    @staticmethod
    def _ref_from_entry(entry: dict[str, Any]) -> EvidenceRef:
        metadata = entry.get("metadata") or {}
        if not isinstance(metadata, dict):
            raise ValueError("Semantica metadata 不是 JSON 对象")
        return EvidenceRef(
            entity_id=str(entry["entity_id"]),
            kind=EvidenceKind(str(entry["entity_type"])),
            occurred_at=datetime.fromisoformat(str(metadata["occurred_at"])),
            content_hash=str(metadata["content_hash"]),
        )

    @staticmethod
    def _relations_from_entry(entry: dict[str, Any]) -> tuple[EvidenceRelation, ...]:
        """按 Semantica 0.6.5 的 export_prov 规则还原稳定关系。"""
        from whysignal.evidence.models import EvidenceRelationType

        subject_id = str(entry["entity_id"])
        parent_id = entry.get("parent_entity_id")
        used_ids = tuple(str(item) for item in (entry.get("used_entities") or []))
        relations: list[EvidenceRelation] = []
        if parent_id:
            relations.append(
                EvidenceRelation(
                    EvidenceRelationType.WAS_DERIVED_FROM,
                    subject_id,
                    str(parent_id),
                )
            )
        for used_id in used_ids:
            if used_id != parent_id:
                relations.append(
                    EvidenceRelation(
                        EvidenceRelationType.WAS_DERIVED_FROM,
                        subject_id,
                        used_id,
                    )
                )
            relations.append(
                EvidenceRelation(EvidenceRelationType.USED, subject_id, used_id)
            )
        activity_id = entry.get("activity_id")
        if activity_id and activity_id != "unknown":
            relations.append(
                EvidenceRelation(
                    EvidenceRelationType.WAS_GENERATED_BY,
                    subject_id,
                    str(activity_id),
                )
            )
        agent_id = entry.get("agent_id")
        if agent_id and agent_id != "unknown":
            relations.append(
                EvidenceRelation(
                    EvidenceRelationType.WAS_ATTRIBUTED_TO,
                    subject_id,
                    str(agent_id),
                )
            )
        return tuple(relations)

    def _require_existing_refs(self, refs: Sequence[EvidenceRef]) -> None:
        """在交给 Semantica 前拒绝悬空业务引用。"""
        missing = [
            ref.entity_id
            for ref in refs
            if not self._provenance.get_lineage(ref.entity_id)
        ]
        if missing:
            raise KeyError(f"来源证据不存在：{', '.join(missing)}")

    def _has_idempotent_entry(
        self,
        ref: EvidenceRef,
        expected_metadata: dict[str, Any],
        expected_source: str,
        expected_used_refs: Sequence[EvidenceRef],
    ) -> bool:
        """同一 external ID 只接受完全相同的重试，不创建 Semantica 历史副本。"""
        raw_lineage: dict[str, Any] = self._provenance.get_lineage(ref.entity_id)
        raw_entries = raw_lineage.get("lineage_chain", [])
        if not raw_entries:
            return False
        root_entry = next(
            (entry for entry in raw_entries if entry.get("entity_id") == ref.entity_id),
            None,
        )
        if root_entry is None:
            raise RuntimeError(f"Semantica lineage 缺少当前实体：{ref.entity_id}")
        expected_used_ids = [item.entity_id for item in expected_used_refs]
        same_payload = (
            self._ref_from_entry(root_entry) == ref
            and root_entry.get("metadata") == expected_metadata
            and root_entry.get("source_document") == expected_source
            and list(root_entry.get("used_entities") or []) == expected_used_ids
        )
        if not same_payload:
            raise ValueError(f"external ID 已绑定不同证据内容：{ref.entity_id}")
        if (
            not raw_lineage.get("integrity_verified", False)
            or self._business_content_hash_mismatch(ref, raw_entries)
        ):
            raise RuntimeError(f"现有 Semantica 证据完整性校验失败：{ref.entity_id}")
        return True

    def _record_local_decision_state(
        self,
        ref: EvidenceRef,
        decision: EvidenceDecision,
        used_refs: Sequence[EvidenceRef],
    ) -> None:
        """同步写入 Semantica ContextGraph 和 FAISS 内存状态。"""
        self._ensure_empty_decision_state()
        assert self._context_graph is not None
        assert self._faiss_store is not None

        from semantica.context.decision_models import Decision  # type: ignore[import-untyped]

        for used_ref in used_refs:
            self._context_graph.add_node(
                used_ref.entity_id,
                used_ref.kind.value,
                content=used_ref.entity_id,
                occurred_at=used_ref.occurred_at.isoformat(),
                content_hash=used_ref.content_hash,
            )
        semantica_decision = Decision(
            decision_id=ref.entity_id,
            category="market-signal-investigation",
            scenario=decision.external_id,
            reasoning=decision.reasoning,
            outcome=decision.outcome,
            confidence=decision.confidence,
            timestamp=decision.decided_at,
            decision_maker="whysignal:agent:market-investigator",
            metadata={
                "content_hash": decision.content_hash,
                "instrument": decision.instrument,
                "used_refs": [used_ref.entity_id for used_ref in used_refs],
                **dict(decision.metadata),
            },
        )
        self._context_graph.add_decision(semantica_decision)
        for used_ref in used_refs:
            self._context_graph.add_edge(
                ref.entity_id,
                used_ref.entity_id,
                edge_type="used",
            )

        vector = _decision_vector(decision.content_hash)
        vector_metadata = {
            "kind": ref.kind.value,
            "content_hash": decision.content_hash,
            "used_refs": [used_ref.entity_id for used_ref in used_refs],
        }
        self._faiss_store.add_vectors(
            np.asarray([vector], dtype=np.float32),
            ids=[ref.entity_id],
            metadata=[vector_metadata],
        )
        self._decision_vectors[ref.entity_id] = {
            "vector": vector,
            "metadata": vector_metadata,
        }

    def _ensure_empty_decision_state(self) -> None:
        """按需创建禁用高级分析的 Semantica 本地决策组件。"""
        if self._context_graph is not None and self._faiss_store is not None:
            return
        from semantica.context.context_graph import ContextGraph  # type: ignore[import-untyped]
        from semantica.vector_store.faiss_store import FAISSStore  # type: ignore[import-untyped]

        self._context_graph = ContextGraph(
            advanced_analytics=False,
            extract_entities=False,
            extract_relationships=False,
        )
        self._faiss_store = FAISSStore(dimension=32)
        self._faiss_store.create_index(index_type="flat", metric="L2")

    def _load_decision_state(self) -> None:
        """从 CURRENT 指向的完整 generation 恢复决策状态。"""
        current_name = (self._state_path / "CURRENT").read_text(encoding="utf-8").strip()
        if (
            not current_name.startswith("generation-")
            or Path(current_name).name != current_name
        ):
            raise RuntimeError("Semantica state 的 CURRENT 指针无效")
        generation_path = self._state_path / current_name
        graph_path = generation_path / "context_graph.json"
        faiss_path = generation_path / "decisions.faiss"
        manifest_path = generation_path / "faiss_manifest.json"
        missing_files = [
            path.name
            for path in (graph_path, faiss_path, manifest_path)
            if not path.is_file()
        ]
        if missing_files:
            raise RuntimeError(
                f"Semantica state generation 不完整：{', '.join(missing_files)}"
            )

        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        if not isinstance(manifest, dict):
            raise RuntimeError("Semantica FAISS manifest 不是 JSON 对象")
        if manifest.get("format_version") != 1 or manifest.get("dimension") != 32:
            raise RuntimeError("Semantica FAISS manifest 版本或维度不受支持")
        raw_records = manifest.get("records")
        raw_order = manifest.get("record_order")
        if not isinstance(raw_records, dict) or not isinstance(raw_order, list):
            raise RuntimeError("Semantica FAISS manifest 缺少 records 或 record_order")
        record_order = [str(item) for item in raw_order]
        if len(record_order) != len(set(record_order)) or set(record_order) != set(raw_records):
            raise RuntimeError("Semantica FAISS manifest 的 ID 顺序不完整")
        records = cast(dict[str, dict[str, Any]], raw_records)

        from semantica.context.context_graph import ContextGraph
        from semantica.vector_store.faiss_store import FAISSStore

        context_graph = ContextGraph(
            advanced_analytics=False,
            extract_entities=False,
            extract_relationships=False,
        )
        context_graph.load_from_file(str(graph_path))
        faiss_store = FAISSStore(dimension=32)
        loaded_index = faiss_store.load_index(faiss_path, index_type="flat")

        # 0.6.5 不会随 index 保存 vector_ids/metadata；manifest 兼容仅存在于 adapter 内。
        underlying_count = int(loaded_index.index.ntotal)
        if underlying_count != len(record_order):
            raise RuntimeError("Semantica FAISS index 与 manifest 的向量数量不一致")
        loaded_index.vector_ids = record_order
        loaded_index.metadata = {
            entity_id: cast(dict[str, Any], records[entity_id]["metadata"])
            for entity_id in record_order
        }

        for entity_id in record_order:
            if context_graph.find_node(entity_id) is None:
                raise RuntimeError(f"ContextGraph 缺少决策节点：{entity_id}")
            expected = np.asarray(records[entity_id]["vector"], dtype=np.float32)
            restored = faiss_store.get_vector(entity_id)
            if restored is None or not np.allclose(restored, expected):
                raise RuntimeError(f"FAISS 未恢复决策向量：{entity_id}")

        self._context_graph = context_graph
        self._faiss_store = faiss_store
        self._decision_vectors = {
            entity_id: records[entity_id]
            for entity_id in record_order
        }

    def _decision_state_failures(
        self,
        ref: EvidenceRef,
        raw_entries: Sequence[dict[str, Any]],
    ) -> list[str]:
        """验证 ContextGraph、FAISS 与 provenance 使用引用的一致性。"""
        if self._context_graph is None or self._faiss_store is None:
            return ["decision_state_missing"]
        node = self._context_graph.find_node(ref.entity_id)
        vector_metadata = self._faiss_store.get_metadata(ref.entity_id)
        restored_vector = self._faiss_store.get_vector(ref.entity_id)
        failures: list[str] = []
        if node is None:
            failures.append("context_graph_decision_missing")
        if vector_metadata is None or restored_vector is None:
            failures.append("faiss_decision_missing")
            return failures

        root_entry = next(
            (entry for entry in raw_entries if entry.get("entity_id") == ref.entity_id),
            None,
        )
        expected_used = tuple(
            str(item) for item in ((root_entry or {}).get("used_entities") or [])
        )
        node_metadata = (node or {}).get("metadata") or {}
        if tuple(node_metadata.get("used_refs") or ()) != expected_used:
            failures.append("context_graph_used_refs_mismatch")
        if tuple(vector_metadata.get("used_refs") or ()) != expected_used:
            failures.append("faiss_used_refs_mismatch")
        expected_vector = np.asarray(_decision_vector(ref.content_hash), dtype=np.float32)
        if not np.allclose(restored_vector, expected_vector):
            failures.append("faiss_vector_mismatch")
        return failures

    @staticmethod
    def _business_content_hash_mismatch(
        root_ref: EvidenceRef,
        raw_entries: Sequence[dict[str, Any]],
    ) -> bool:
        """补足 Semantica 0.6.5 checksum 未覆盖 metadata 的已知缺口。"""
        for entry in raw_entries:
            metadata = entry.get("metadata") or {}
            if not isinstance(metadata, dict):
                return True
            content_hash = metadata.get("content_hash")
            source_document = str(entry.get("source_document") or "")
            if not isinstance(content_hash, str):
                return True
            expected_suffix = (
                f"#sha256={content_hash}"
                f"&metadata_sha256={_metadata_hash(metadata)}"
            )
            if not source_document.endswith(expected_suffix):
                return True
            if (
                entry.get("entity_id") == root_ref.entity_id
                and content_hash != root_ref.content_hash
            ):
                return True
        return False


def _make_ref(
    kind: EvidenceKind,
    external_id: str,
    occurred_at: datetime,
    content_hash: str,
) -> EvidenceRef:
    """从业务幂等键生成跨进程稳定的外部实体 ID。"""
    digest = sha256(external_id.encode("utf-8")).hexdigest()
    return EvidenceRef(
        entity_id=f"whysignal:{kind.value.lower()}:{digest}",
        kind=kind,
        occurred_at=occurred_at,
        content_hash=content_hash,
    )


def _source_with_hash(
    source: str,
    content_hash: str,
    metadata: dict[str, Any],
) -> str:
    """把业务内容与 metadata 哈希放入 Semantica 实际参与校验的字段。"""
    return (
        f"{source}#sha256={content_hash}"
        f"&metadata_sha256={_metadata_hash(metadata)}"
    )


def _metadata_hash(metadata: dict[str, Any]) -> str:
    """计算可重复的业务 metadata SHA-256。"""
    canonical = json.dumps(
        metadata,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )
    return sha256(canonical.encode("utf-8")).hexdigest()


def _decision_vector(content_hash: str) -> list[float]:
    """生成可复现的 32 维指纹向量；它不表示语义相似度。"""
    return [byte / 255.0 for byte in bytes.fromhex(content_hash)]
