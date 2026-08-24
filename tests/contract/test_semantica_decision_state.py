"""Semantica ContextGraph 与 FAISS 决策状态的真实契约。"""

import json
import os
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from typing import Any

import pytest

import whysignal.evidence.semantica_adapter as semantica_adapter_module
from whysignal.evidence.models import (
    EvidenceDecision,
    EvidenceObservation,
    EvidenceRelationType,
)
from whysignal.evidence.semantica_adapter import SemanticaAdapter

_RESERVED_DECISION_METADATA_KEYS = (
    "content_hash",
    "instrument",
    "used_refs",
    "outcome",
    "reasoning",
    "confidence",
    "timestamp",
)


def test_agent_decision_keeps_all_used_refs(tmp_path: Path) -> None:
    adapter = SemanticaAdapter(tmp_path / "provenance.db", tmp_path / "agent_state")
    price_ref = adapter.record_observation(_observation("price", "64000.0"))
    funding_ref = adapter.record_observation(_observation("funding", "-0.0001"))

    decision_ref = adapter.record_decision(_decision(), [price_ref, funding_ref])
    lineage = adapter.get_lineage(decision_ref)

    assert lineage.related_ids(EvidenceRelationType.USED) == (
        price_ref.entity_id,
        funding_ref.entity_id,
    )


def test_decision_relations_use_activity_as_prov_o_used_subject(tmp_path: Path) -> None:
    adapter = SemanticaAdapter(tmp_path / "provenance.db", tmp_path / "agent_state")
    price_ref = adapter.record_observation(_observation("price", "64000.0"))
    funding_ref = adapter.record_observation(_observation("funding", "-0.0001"))

    decision_ref = adapter.record_decision(_decision(), [price_ref, funding_ref])
    lineage = adapter.get_lineage(decision_ref)
    activity_id = _decision_activity_id(decision_ref.entity_id)

    assert {
        (relation.subject_id, relation.object_id)
        for relation in lineage.relations
        if relation.relation_type is EvidenceRelationType.USED
    } == {
        (activity_id, price_ref.entity_id),
        (activity_id, funding_ref.entity_id),
    }
    assert {
        (relation.subject_id, relation.object_id)
        for relation in lineage.relations
        if relation.relation_type is EvidenceRelationType.WAS_DERIVED_FROM
        and relation.subject_id == decision_ref.entity_id
    } == {(decision_ref.entity_id, price_ref.entity_id)}
    assert (
        decision_ref.entity_id,
        activity_id,
    ) in {
        (relation.subject_id, relation.object_id)
        for relation in lineage.relations
        if relation.relation_type is EvidenceRelationType.WAS_GENERATED_BY
    }


def test_each_decision_activity_is_deterministic_and_isolates_used_refs(
    tmp_path: Path,
) -> None:
    adapter = SemanticaAdapter(tmp_path / "provenance.db", tmp_path / "agent_state")
    price_ref = adapter.record_observation(_observation("price", "64000.0"))
    funding_ref = adapter.record_observation(_observation("funding", "-0.0001"))
    first_decision_ref = adapter.record_decision(_decision(), [price_ref])
    dependent_decision = replace(
        _decision(),
        external_id="decision:dependent:2026-08-24T00:06:00Z",
        decided_at=datetime(2026, 8, 24, 0, 6, tzinfo=UTC),
        content_hash=sha256(b"dependent-decision").hexdigest(),
    )
    dependent_decision_ref = adapter.record_decision(
        dependent_decision,
        [first_decision_ref, funding_ref],
    )

    first_lineage = adapter.get_lineage(first_decision_ref)
    dependent_lineage = adapter.get_lineage(dependent_decision_ref)
    first_activity = _decision_activity_id(first_decision_ref.entity_id)
    dependent_activity = _decision_activity_id(dependent_decision_ref.entity_id)

    assert first_activity != dependent_activity
    assert first_lineage.related_ids(EvidenceRelationType.USED) == (
        price_ref.entity_id,
    )
    assert dependent_lineage.related_ids(EvidenceRelationType.USED) == (
        first_decision_ref.entity_id,
        funding_ref.entity_id,
    )
    assert {
        (relation.subject_id, relation.object_id)
        for relation in dependent_lineage.relations
        if relation.relation_type is EvidenceRelationType.USED
    } == {
        (first_activity, price_ref.entity_id),
        (dependent_activity, first_decision_ref.entity_id),
        (dependent_activity, funding_ref.entity_id),
    }


def test_restart_restores_lineage_context_graph_and_faiss(tmp_path: Path) -> None:
    provenance_path = tmp_path / "provenance.db"
    state_path = tmp_path / "agent_state"
    first_adapter = SemanticaAdapter(provenance_path, state_path)
    price_ref = first_adapter.record_observation(_observation("price", "64000.0"))
    decision_ref = first_adapter.record_decision(_decision(), [price_ref])
    first_adapter.flush()
    del first_adapter

    restarted_adapter = SemanticaAdapter(provenance_path, state_path)
    lineage = restarted_adapter.get_lineage(decision_ref)
    integrity = restarted_adapter.verify_integrity(decision_ref)

    assert lineage.root_ref == decision_ref
    assert lineage.related_ids(EvidenceRelationType.USED) == (price_ref.entity_id,)
    assert integrity.valid is True
    assert integrity.failures == ()


def test_decision_metadata_cannot_override_reserved_state(tmp_path: Path) -> None:
    adapter = SemanticaAdapter(tmp_path / "provenance.db", tmp_path / "agent_state")
    price_ref = adapter.record_observation(_observation("price", "64000.0"))

    for reserved_key in _RESERVED_DECISION_METADATA_KEYS:
        conflicting = replace(_decision(), metadata={reserved_key: "tampered"})
        with pytest.raises(ValueError, match="保留字段"):
            adapter.record_decision(conflicting, [price_ref])


@pytest.mark.parametrize(
    ("field", "tampered_value", "expected_failure"),
    [
        ("content_hash", "0" * 64, "context_graph_content_hash_mismatch"),
        ("instrument", "ETH-USDT-SWAP", "context_graph_instrument_mismatch"),
        ("outcome", "NOTIFY", "context_graph_outcome_mismatch"),
        ("reasoning", "tampered reasoning", "context_graph_reasoning_mismatch"),
        ("confidence", 0.99, "context_graph_confidence_mismatch"),
        ("timestamp", "2026-08-25T00:00:00+00:00", "context_graph_timestamp_mismatch"),
        ("used_refs", [], "context_graph_used_refs_mismatch"),
        ("category", "tampered-category", "context_graph_category_mismatch"),
        (
            "decision_maker",
            "whysignal:agent:tampered",
            "context_graph_decision_maker_mismatch",
        ),
        (
            "rule_version",
            "tampered.v2",
            "context_graph_business_metadata_mismatch",
        ),
    ],
)
def test_restart_detects_tampered_context_graph_decision_fields(
    tmp_path: Path,
    field: str,
    tampered_value: Any,
    expected_failure: str,
) -> None:
    provenance_path = tmp_path / "provenance.db"
    state_path = tmp_path / "agent_state"
    adapter = SemanticaAdapter(provenance_path, state_path)
    price_ref = adapter.record_observation(_observation("price", "64000.0"))
    decision_ref = adapter.record_decision(_decision(), [price_ref])
    del adapter
    _tamper_context_graph_field(state_path, decision_ref.entity_id, field, tampered_value)

    restarted_adapter = SemanticaAdapter(provenance_path, state_path)
    integrity = restarted_adapter.verify_integrity(decision_ref)

    assert integrity.valid is False
    assert expected_failure in integrity.failures


@pytest.mark.parametrize(
    "failure_boundary",
    ["sqlite_to_generation", "generation_to_current"],
)
def test_restart_replays_committed_decision_across_state_failure_boundaries(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure_boundary: str,
) -> None:
    provenance_path = tmp_path / "provenance.db"
    state_path = tmp_path / "agent_state"
    adapter = SemanticaAdapter(provenance_path, state_path)
    price_ref = adapter.record_observation(_observation("price", "64000.0"))
    adapter.record_decision(_decision(), [price_ref])
    committed_generation = (state_path / "CURRENT").read_text(encoding="utf-8")
    retried_decision = replace(
        _decision(),
        external_id="decision:retry:2026-08-24T00:06:00Z",
        decided_at=datetime(2026, 8, 24, 0, 6, tzinfo=UTC),
        content_hash=sha256(b"decision-retry").hexdigest(),
    )
    real_replace = os.replace

    def fail_at_boundary(source: str | Path, target: str | Path) -> None:
        target_path = Path(target)
        after_sqlite = (
            failure_boundary == "sqlite_to_generation"
            and target_path.parent == state_path
            and target_path.name.startswith("generation-")
        )
        before_current = (
            failure_boundary == "generation_to_current"
            and target_path == state_path / "CURRENT"
        )
        if after_sqlite or before_current:
            raise OSError(f"injected failure: {failure_boundary}")
        real_replace(source, target)

    with monkeypatch.context() as patcher:
        patcher.setattr(semantica_adapter_module.os, "replace", fail_at_boundary)
        with pytest.raises(OSError, match="injected failure"):
            adapter.record_decision(retried_decision, [price_ref])
    del adapter

    assert (state_path / "CURRENT").read_text(encoding="utf-8") == committed_generation
    restarted_adapter = SemanticaAdapter(provenance_path, state_path)
    retried_ref = restarted_adapter.record_decision(retried_decision, [price_ref])

    assert restarted_adapter.verify_integrity(retried_ref).valid is True
    assert restarted_adapter.get_lineage(retried_ref).related_ids(
        EvidenceRelationType.USED
    ) == (price_ref.entity_id,)


def test_same_process_retry_discards_uncommitted_in_memory_state(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    provenance_path = tmp_path / "provenance.db"
    state_path = tmp_path / "agent_state"
    adapter = SemanticaAdapter(provenance_path, state_path)
    price_ref = adapter.record_observation(_observation("price", "64000.0"))
    adapter.record_decision(_decision(), [price_ref])
    retried_decision = replace(
        _decision(),
        external_id="decision:same-process-retry:2026-08-24T00:07:00Z",
        decided_at=datetime(2026, 8, 24, 0, 7, tzinfo=UTC),
        content_hash=sha256(b"decision-same-process-retry").hexdigest(),
    )
    real_replace = os.replace

    def fail_before_current(source: str | Path, target: str | Path) -> None:
        if Path(target) == state_path / "CURRENT":
            raise OSError("injected failure: generation_to_current")
        real_replace(source, target)

    with monkeypatch.context() as patcher:
        patcher.setattr(semantica_adapter_module.os, "replace", fail_before_current)
        with pytest.raises(OSError, match="injected failure"):
            adapter.record_decision(retried_decision, [price_ref])

    retried_ref = adapter.record_decision(retried_decision, [price_ref])
    del adapter
    restarted_adapter = SemanticaAdapter(provenance_path, state_path)

    assert restarted_adapter.verify_integrity(retried_ref).valid is True


def _observation(kind: str, value: str) -> EvidenceObservation:
    occurred_at = datetime(2026, 8, 24, tzinfo=UTC)
    return EvidenceObservation(
        external_id=f"okx:{kind}:BTC-USDT-SWAP:{occurred_at.isoformat()}",
        observed_at=occurred_at,
        source="okx-public-api",
        content_hash=sha256(f"{kind}:{value}".encode()).hexdigest(),
        metadata={"kind": kind, "value": value},
    )


def _decision() -> EvidenceDecision:
    return EvidenceDecision(
        external_id="decision:short-crowding:2026-08-24T00:05:00Z",
        decided_at=datetime(2026, 8, 24, tzinfo=UTC) + timedelta(minutes=5),
        outcome="INCONCLUSIVE",
        reasoning="负资金费率与价格快照需要继续观察。",
        confidence=0.62,
        content_hash=sha256(b"decision-inconclusive").hexdigest(),
        metadata={"rule_version": "short_crowding.v1"},
    )


def _tamper_context_graph_field(
    state_path: Path,
    decision_id: str,
    field: str,
    value: Any,
) -> None:
    generation_name = (state_path / "CURRENT").read_text(encoding="utf-8").strip()
    graph_path = state_path / generation_name / "context_graph.json"
    graph = json.loads(graph_path.read_text(encoding="utf-8"))
    decision_node = next(node for node in graph["nodes"] if node["id"] == decision_id)
    decision_node["properties"][field] = value
    graph_path.write_text(
        json.dumps(graph, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )


def _decision_activity_id(decision_entity_id: str) -> str:
    digest = decision_entity_id.rsplit(":", maxsplit=1)[-1]
    return f"whysignal:activity:agent-investigation:{digest}"
