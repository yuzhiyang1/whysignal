"""Semantica SQLite provenance 的真实持久化契约。"""

import json
import sqlite3
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from hashlib import sha256
from pathlib import Path

import pytest
from rdflib import Graph, Namespace, URIRef
from semantica.provenance.manager import ProvenanceManager

from whysignal.evidence.models import (
    EvidenceDecision,
    EvidenceFeature,
    EvidenceKind,
    EvidenceObservation,
    EvidenceOutcome,
    EvidenceRef,
    EvidenceRelationType,
    EvidenceRuleCondition,
    EvidenceSignalCandidate,
    EvidenceUserFeedback,
    ExportFormat,
)
from whysignal.evidence.semantica_adapter import SemanticaAdapter
from whysignal.replay.service import calculate_citation_correctness


def test_observation_persists_across_adapter_restart(tmp_path: Path) -> None:
    provenance_path = tmp_path / "provenance.db"
    state_path = tmp_path / "agent_state"
    observation = _observation()

    first_adapter = SemanticaAdapter(provenance_path, state_path)
    ref = first_adapter.record_observation(observation)
    first_adapter.flush()
    del first_adapter
    restarted_adapter = SemanticaAdapter(provenance_path, state_path)

    lineage = restarted_adapter.get_lineage(ref)
    repeated_ref = restarted_adapter.record_observation(observation)
    repeated_lineage = restarted_adapter.get_lineage(ref)

    assert lineage.root_ref == ref
    assert tuple(item.entity_id for item in lineage.refs) == (ref.entity_id,)
    assert repeated_ref == ref
    assert tuple(item.entity_id for item in repeated_lineage.refs) == (ref.entity_id,)
    independent_ref = SemanticaAdapter(
        tmp_path / "independent.db",
        tmp_path / "independent-state",
    ).record_observation(observation)
    assert independent_ref.entity_id == ref.entity_id


def test_derived_feature_lineage_contains_observation(tmp_path: Path) -> None:
    adapter = SemanticaAdapter(tmp_path / "provenance.db", tmp_path / "agent_state")
    observation_ref = adapter.record_observation(_observation())

    feature_ref = adapter.record_derivation(_feature(), [observation_ref])
    lineage = adapter.get_lineage(feature_ref)

    assert observation_ref.entity_id in {
        item.entity_id for item in lineage.refs
    }
    assert lineage.related_ids(EvidenceRelationType.WAS_DERIVED_FROM) == (
        observation_ref.entity_id,
    )


def test_lineage_read_entries_expose_persisted_investigation_metadata(
    tmp_path: Path,
) -> None:
    """读取链必须返回真实 source、公式、规则和 Agent decision，不以 kind 代替。"""
    adapter = SemanticaAdapter(tmp_path / "provenance.db", tmp_path / "agent_state")
    observation_ref = adapter.record_observation(_observation())
    feature = replace(
        _feature(),
        metadata={"value": "3.1", "formula_version": "feature-formula.v1"},
    )
    feature_ref = adapter.record_derivation(feature, [observation_ref])
    decision_ref = adapter.record_decision(
        _decision(),
        [feature_ref, observation_ref],
    )

    lineage = adapter.get_lineage(decision_ref)
    entries = {entry.ref.entity_id: entry for entry in lineage.entries}

    assert entries[observation_ref.entity_id].source == "okx-public-api"
    assert entries[observation_ref.entity_id].formula_version is None
    assert entries[feature_ref.entity_id].source == "whysignal:derived-feature"
    assert entries[feature_ref.entity_id].formula_version == "feature-formula.v1"
    assert entries[decision_ref.entity_id].source == "whysignal:agent-decision"
    assert entries[decision_ref.entity_id].rule_version == "oi_investigation.v1"
    assert entries[decision_ref.entity_id].agent_decision == "INCONCLUSIVE"


def test_tampered_sqlite_copy_fails_integrity(tmp_path: Path) -> None:
    provenance_path = tmp_path / "provenance.db"
    adapter = SemanticaAdapter(provenance_path, tmp_path / "agent_state")
    ref = adapter.record_observation(_observation())
    tampered_path = tmp_path / "tampered-provenance.db"
    with sqlite3.connect(provenance_path) as source, sqlite3.connect(tampered_path) as target:
        source.backup(target)
    with sqlite3.connect(tampered_path) as connection:
        row = connection.execute(
            "SELECT metadata FROM provenance WHERE entity_id = ?",
            (ref.entity_id,),
        ).fetchone()
        assert row is not None
        metadata = json.loads(row[0])
        metadata["content_hash"] = sha256(b"tampered-content").hexdigest()
        connection.execute(
            "UPDATE provenance SET metadata = ? WHERE entity_id = ?",
            (json.dumps(metadata), ref.entity_id),
        )

    tampered_adapter = SemanticaAdapter(tampered_path, tmp_path / "tampered-state")
    integrity = tampered_adapter.verify_integrity(ref)

    assert integrity.valid is False
    assert "business_content_hash_mismatch" in integrity.failures


def test_citation_correctness_rejects_missing_tampered_and_future_refs(
    tmp_path: Path,
) -> None:
    """四种引用中只有一个边界内真实引用有效，比例必须精确为 25%。"""
    adapter = SemanticaAdapter(tmp_path / "provenance.db", tmp_path / "agent_state")
    valid = adapter.record_observation(_observation())
    tampered_source = replace(
        _observation(),
        external_id="okx:tampered-ref",
        content_hash=sha256(b"tampered-ref-source").hexdigest(),
    )
    persisted_tampered = adapter.record_observation(tampered_source)
    tampered = replace(persisted_tampered, content_hash="0" * 64)
    future_source = replace(
        _observation(),
        external_id="okx:future-ref",
        observed_at=datetime(2026, 8, 24, 0, 10, tzinfo=UTC),
        content_hash=sha256(b"future-ref-source").hexdigest(),
    )
    future = adapter.record_observation(future_source)
    missing_id = "whysignal:observation:" + "f" * 64

    result = calculate_citation_correctness(
        (valid.entity_id, tampered.entity_id, future.entity_id, missing_id),
        {
            valid.entity_id: valid,
            tampered.entity_id: tampered,
            future.entity_id: future,
        },
        adapter,
        as_of=datetime(2026, 8, 24, 0, 5, tzinfo=UTC),
    )

    assert result == Decimal("25.0000")


def test_json_export_contains_root_entity_id(tmp_path: Path) -> None:
    adapter = SemanticaAdapter(tmp_path / "provenance.db", tmp_path / "agent_state")
    observation_ref = adapter.record_observation(_observation())
    feature_ref = adapter.record_derivation(_feature(), [observation_ref])
    output = tmp_path / "feature-evidence.json"

    exported_path = adapter.export_bundle(feature_ref, output, ExportFormat.JSON)
    bundle = json.loads(exported_path.read_text(encoding="utf-8"))

    assert exported_path == output
    assert bundle["root_entity_id"] == feature_ref.entity_id
    assert bundle["semantica_prov_jsonld"]


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("kind", EvidenceKind.DERIVED_FEATURE),
        ("occurred_at", datetime(2026, 8, 24, tzinfo=UTC) + timedelta(seconds=1)),
        ("content_hash", "0" * 64),
    ],
)
def test_source_ref_must_match_persisted_kind_time_and_hash(
    tmp_path: Path,
    field: str,
    value: object,
) -> None:
    adapter = SemanticaAdapter(tmp_path / "provenance.db", tmp_path / "agent_state")
    observation_ref = adapter.record_observation(_observation())
    forged_ref = replace(observation_ref, **{field: value})

    with pytest.raises(ValueError, match="来源证据引用不匹配"):
        adapter.record_derivation(_feature(), [forged_ref])


def test_tampered_source_cannot_be_used_for_derivation(tmp_path: Path) -> None:
    provenance_path = tmp_path / "provenance.db"
    adapter = SemanticaAdapter(provenance_path, tmp_path / "agent_state")
    observation_ref = adapter.record_observation(_observation())
    with sqlite3.connect(provenance_path) as connection:
        row = connection.execute(
            "SELECT metadata FROM provenance WHERE entity_id = ?",
            (observation_ref.entity_id,),
        ).fetchone()
        assert row is not None
        metadata = json.loads(row[0])
        metadata["content_hash"] = "0" * 64
        connection.execute(
            "UPDATE provenance SET metadata = ? WHERE entity_id = ?",
            (json.dumps(metadata), observation_ref.entity_id),
        )

    with pytest.raises(RuntimeError, match="来源证据完整性校验失败"):
        adapter.record_derivation(_feature(), [observation_ref])


def test_real_semantica_jsonld_relations_match_raw_lineage(tmp_path: Path) -> None:
    provenance_path = tmp_path / "provenance.db"
    adapter = SemanticaAdapter(provenance_path, tmp_path / "agent_state")
    observation_ref = adapter.record_observation(_observation())
    feature_ref = adapter.record_derivation(_feature(), [observation_ref])
    decision_ref = adapter.record_decision(
        _decision(),
        [feature_ref, observation_ref],
    )
    dependent_decision = replace(
        _decision(),
        external_id="decision:follow-up:BTC-USDT-SWAP:2026-08-24T00:07:00Z",
        decided_at=datetime(2026, 8, 24, 0, 7, tzinfo=UTC),
        content_hash=sha256(b"follow-up-decision").hexdigest(),
    )
    dependent_decision_ref = adapter.record_decision(
        dependent_decision,
        [decision_ref],
    )
    output = adapter.export_bundle(
        dependent_decision_ref,
        tmp_path / "decision-evidence.json",
        ExportFormat.JSON,
    )
    bundle = json.loads(output.read_text(encoding="utf-8"))
    raw_graph = _parse_jsonld(bundle["semantica_raw_prov_jsonld"])
    normalized_graph = _parse_jsonld(bundle["semantica_prov_jsonld"])

    prov = Namespace("http://www.w3.org/ns/prov#")
    entity = _semantica_uri(decision_ref.entity_id)
    dependent_entity = _semantica_uri(dependent_decision_ref.entity_id)
    feature = _semantica_uri(feature_ref.entity_id)
    observation = _semantica_uri(observation_ref.entity_id)
    activity_id = _decision_activity_id(decision_ref.entity_id)
    dependent_activity_id = _decision_activity_id(dependent_decision_ref.entity_id)
    activity = _semantica_uri(activity_id)
    dependent_activity = _semantica_uri(dependent_activity_id)
    agent = _semantica_uri("whysignal:agent:market-investigator")

    assert set(raw_graph.objects(feature, prov.wasDerivedFrom)) == {observation}
    assert set(raw_graph.objects(activity, prov.used)) == {feature, observation}
    assert set(raw_graph.objects(dependent_activity, prov.used)) == {entity}
    assert set(raw_graph.objects(entity, prov.wasGeneratedBy)) == {activity}
    assert set(raw_graph.objects(dependent_entity, prov.wasGeneratedBy)) == {
        dependent_activity
    }
    assert set(raw_graph.objects(entity, prov.wasAttributedTo)) == {agent}
    assert set(raw_graph.objects(dependent_entity, prov.wasAttributedTo)) == {agent}
    assert set(raw_graph.objects(entity, prov.used)) == set()
    # 0.6.5 会把额外 used entity 同时导出为派生；兼容输出只保留显式 parent。
    assert set(normalized_graph.objects(entity, prov.wasDerivedFrom)) == {feature}
    assert set(normalized_graph.objects(activity, prov.used)) == {feature, observation}
    assert set(normalized_graph.objects(dependent_activity, prov.used)) == {entity}
    assert set(normalized_graph.objects(entity, prov.wasGeneratedBy)) == {activity}
    assert set(normalized_graph.objects(entity, prov.wasAttributedTo)) == {agent}

    raw_lineage = ProvenanceManager(storage_path=str(provenance_path)).get_lineage(
        dependent_decision_ref.entity_id
    )
    root_entry = next(
        item
        for item in raw_lineage["lineage_chain"]
        if item["entity_id"] == dependent_decision_ref.entity_id
    )
    domain_lineage = adapter.get_lineage(dependent_decision_ref)
    domain_used = {
        relation.object_id
        for relation in domain_lineage.relations
        if relation.relation_type is EvidenceRelationType.USED
        and relation.subject_id == dependent_activity_id
    }

    assert root_entry["parent_entity_id"] == decision_ref.entity_id
    assert set(root_entry["used_entities"]) == domain_used == {decision_ref.entity_id}
    assert root_entry["activity_id"] == dependent_activity_id
    assert root_entry["agent_id"] == "whysignal:agent:market-investigator"


def test_candidate_and_decision_keep_explicit_provenance_roles(tmp_path: Path) -> None:
    """Candidate 派生链和 Decision 实际使用引用必须保持不同 PROV-O 语义。"""
    adapter = SemanticaAdapter(tmp_path / "provenance.db", tmp_path / "agent_state")
    observation_ref = adapter.record_observation(_observation())
    feature_ref = adapter.record_derivation(_feature(), [observation_ref])
    condition = EvidenceRuleCondition(
        external_id="condition:oi-rise:candidate-a",
        evaluated_at=datetime(2026, 8, 24, 0, 5, tzinfo=UTC),
        name="OI_RISE",
        passed=True,
        content_hash=sha256(b"condition-oi-rise").hexdigest(),
    )
    condition_ref = adapter.record_rule_condition(condition, feature_ref)
    candidate = EvidenceSignalCandidate(
        external_id="candidate:a" * 1,
        created_at=datetime(2026, 8, 24, 0, 5, tzinfo=UTC),
        rule_version="signal-rule-v1",
        content_hash=sha256(b"candidate-a").hexdigest(),
    )
    candidate_ref = adapter.record_candidate(candidate, feature_ref, [condition_ref])
    decision_ref = adapter.record_decision(
        _decision(),
        candidate_ref,
        [feature_ref, condition_ref],
    )
    bundle_path = adapter.export_bundle(
        decision_ref,
        tmp_path / "candidate-decision.json",
        ExportFormat.JSON,
    )
    bundle = json.loads(bundle_path.read_text(encoding="utf-8"))
    normalized_graph = _parse_jsonld(bundle["semantica_prov_jsonld"])
    prov = Namespace("http://www.w3.org/ns/prov#")

    assert condition_ref.kind is EvidenceKind.RULE_CONDITION
    assert candidate_ref.kind is EvidenceKind.SIGNAL_CANDIDATE
    assert set(
        normalized_graph.objects(
            _semantica_uri(candidate_ref.entity_id), prov.wasDerivedFrom
        )
    ) == {
        _semantica_uri(feature_ref.entity_id),
        _semantica_uri(condition_ref.entity_id),
    }
    assert set(
        normalized_graph.objects(
            _semantica_uri(decision_ref.entity_id), prov.wasDerivedFrom
        )
    ) == {_semantica_uri(candidate_ref.entity_id)}
    assert set(
        normalized_graph.objects(
            _semantica_uri(_decision_activity_id(decision_ref.entity_id)), prov.used
        )
    ) == {
        _semantica_uri(feature_ref.entity_id),
        _semantica_uri(condition_ref.entity_id),
    }


def test_outcome_survives_restart_with_candidate_and_evaluation_window_lineage(
    tmp_path: Path,
) -> None:
    """Outcome 必须作为一等实体持久化，并派生自候选与实际价格窗口。"""
    provenance_path = tmp_path / "provenance.db"
    state_path = tmp_path / "agent_state"
    adapter = SemanticaAdapter(provenance_path, state_path)
    outcome, outcome_ref, candidate_ref, observation_refs = _record_outcome_graph(adapter)
    del adapter
    restarted = SemanticaAdapter(provenance_path, state_path)
    lineage = restarted.get_lineage(outcome_ref)
    outcome_entry = next(item for item in lineage.entries if item.ref == outcome_ref)

    assert outcome_ref.kind is EvidenceKind.OUTCOME
    assert lineage.related_ids(EvidenceRelationType.WAS_DERIVED_FROM) == (
        candidate_ref.entity_id,
        *(ref.entity_id for ref in observation_refs),
    )
    assert outcome_entry.metadata == {
        "candidate_key": "candidate-outcome",
        "outcome_id": "outcome-business-id",
        "signal_id": "signal-business-id",
        "evaluation_as_of": "2026-08-24T00:30:00+00:00",
        "evaluation_due_at": "2026-08-24T00:30:00+00:00",
        "direction": "DOWN",
        "realized_return_pct": "-1.4925",
        "max_abs_move_pct": "1.4925",
        "evaluation_version": "outcome.v1",
    }
    assert restarted.record_outcome(outcome, candidate_ref, observation_refs) == outcome_ref
    assert restarted.verify_integrity(outcome_ref).valid is True


def test_outcome_source_tamper_fails_integrity_and_idempotent_retry(
    tmp_path: Path,
) -> None:
    """Outcome 的 Semantica source 被篡改后，读取校验与重试都必须失败关闭。"""
    provenance_path = tmp_path / "provenance.db"
    adapter = SemanticaAdapter(provenance_path, tmp_path / "agent_state")
    outcome, outcome_ref, candidate_ref, observation_refs = _record_outcome_graph(adapter)
    with sqlite3.connect(provenance_path) as connection:
        row = connection.execute(
            "SELECT source_document FROM provenance WHERE entity_id = ?",
            (outcome_ref.entity_id,),
        ).fetchone()
        assert row is not None
        connection.execute(
            "UPDATE provenance SET source_document = ? WHERE entity_id = ?",
            (
                str(row[0]).replace("whysignal:signal-outcome", "tampered-source"),
                outcome_ref.entity_id,
            ),
        )

    restarted = SemanticaAdapter(provenance_path, tmp_path / "restarted-state")
    integrity = restarted.verify_integrity(outcome_ref)

    assert integrity.valid is False
    with pytest.raises(RuntimeError, match="完整性校验失败"):
        restarted.record_outcome(outcome, candidate_ref, observation_refs)


def test_user_feedback_survives_restart_as_post_decision_root(tmp_path: Path) -> None:
    """UserFeedback 必须以 AgentDecision 为父实体并保留真实业务 metadata。"""
    provenance_path = tmp_path / "provenance.db"
    state_path = tmp_path / "agent-state"
    adapter = SemanticaAdapter(provenance_path, state_path)
    observation_ref = adapter.record_observation(_observation())
    feature_ref = adapter.record_derivation(_feature(), [observation_ref])
    decision_ref = adapter.record_decision(
        _decision(),
        [feature_ref, observation_ref],
    )
    feedback = EvidenceUserFeedback(
        external_id="user-feedback:feedback-business-id",
        feedback_id="feedback-business-id",
        signal_id="signal-business-id",
        submitted_at=datetime(2026, 8, 24, 0, 10, tzinfo=UTC),
        feedback_type="EXPLANATION_ERROR",
        comment="反向证据解释不充分",
        content_hash=sha256(b"feedback-business-id").hexdigest(),
        metadata={"rule_version": "oi_investigation.v1"},
    )
    feedback_ref = adapter.record_feedback(feedback, decision_ref)
    del adapter

    restarted = SemanticaAdapter(provenance_path, state_path)
    lineage = restarted.get_lineage(feedback_ref)
    entry = next(item for item in lineage.entries if item.ref == feedback_ref)

    assert feedback_ref.kind is EvidenceKind.USER_FEEDBACK
    assert lineage.related_ids(EvidenceRelationType.WAS_DERIVED_FROM) == (
        decision_ref.entity_id,
    )
    assert entry.metadata["feedback_type"] == "EXPLANATION_ERROR"
    assert entry.metadata["comment"] == "反向证据解释不充分"
    assert restarted.verify_integrity(feedback_ref).valid is True
    assert restarted.record_feedback(feedback, decision_ref) == feedback_ref


def _record_outcome_graph(
    adapter: SemanticaAdapter,
) -> tuple[EvidenceOutcome, EvidenceRef, EvidenceRef, tuple[EvidenceRef, ...]]:
    """创建最小 Candidate → Outcome 真实 Semantica 图。"""
    start_ref = adapter.record_observation(_observation())
    end_ref = adapter.record_observation(
        replace(
            _observation(),
            external_id="okx:ticker:BTC-USDT-SWAP:2026-08-24T00:30:00Z",
            observed_at=datetime(2026, 8, 24, 0, 30, tzinfo=UTC),
            content_hash=sha256(b"btc-outcome-end").hexdigest(),
            metadata={"last_price": "63044.8"},
        )
    )
    feature_ref = adapter.record_derivation(_feature(), [start_ref])
    condition_ref = adapter.record_rule_condition(
        EvidenceRuleCondition(
            external_id="condition:oi-rise:candidate-outcome",
            evaluated_at=datetime(2026, 8, 24, 0, 5, tzinfo=UTC),
            name="OI_RISE",
            passed=True,
            content_hash=sha256(b"condition-outcome").hexdigest(),
        ),
        feature_ref,
    )
    candidate_ref = adapter.record_candidate(
        EvidenceSignalCandidate(
            external_id="candidate:outcome",
            created_at=datetime(2026, 8, 24, 0, 5, tzinfo=UTC),
            rule_version="short_crowding.v1",
            content_hash=sha256(b"candidate-outcome").hexdigest(),
        ),
        feature_ref,
        [condition_ref],
    )
    outcome = EvidenceOutcome(
        external_id="outcome:short-crowding:candidate-outcome:outcome.v1",
        outcome_id="outcome-business-id",
        signal_id="signal-business-id",
        evaluated_at=datetime(2026, 8, 24, 0, 30, tzinfo=UTC),
        evaluation_due_at=datetime(2026, 8, 24, 0, 30, tzinfo=UTC),
        direction="DOWN",
        realized_return_pct=Decimal("-1.4925"),
        max_abs_move_pct=Decimal("1.4925"),
        evaluation_version="outcome.v1",
        content_hash=sha256(b"outcome-content").hexdigest(),
        metadata={"candidate_key": "candidate-outcome"},
    )
    observation_refs = (start_ref, end_ref)
    return (
        outcome,
        adapter.record_outcome(outcome, candidate_ref, observation_refs),
        candidate_ref,
        observation_refs,
    )


def _observation() -> EvidenceObservation:
    return EvidenceObservation(
        external_id="okx:ticker:BTC-USDT-SWAP:2026-08-24T00:00:00Z",
        observed_at=datetime(2026, 8, 24, tzinfo=UTC),
        source="okx-public-api",
        content_hash=sha256(b"btc-observation").hexdigest(),
        metadata={"last_price": "64000.0"},
    )


def _feature() -> EvidenceFeature:
    return EvidenceFeature(
        external_id="feature:oi-change:BTC-USDT-SWAP:2026-08-24T00:00:00Z",
        calculated_at=datetime(2026, 8, 24, 0, 5, tzinfo=UTC),
        feature_type="oi_change_pct.v1",
        content_hash=sha256(b"oi-change-feature").hexdigest(),
        metadata={"value": "3.1", "unit": "percent"},
    )


def _decision() -> EvidenceDecision:
    return EvidenceDecision(
        external_id="decision:oi-investigation:BTC-USDT-SWAP:2026-08-24T00:06:00Z",
        decided_at=datetime(2026, 8, 24, 0, 6, tzinfo=UTC),
        outcome="INCONCLUSIVE",
        reasoning="持仓变化需要结合价格快照继续调查。",
        confidence=0.58,
        content_hash=sha256(b"oi-investigation-decision").hexdigest(),
        metadata={"rule_version": "oi_investigation.v1"},
    )


def _parse_jsonld(document: object) -> Graph:
    graph = Graph()
    graph.parse(data=json.dumps(document), format="json-ld")
    return graph


def _semantica_uri(identifier: str) -> URIRef:
    return URIRef(f"https://semantica.dev/ns#{identifier}")


def _decision_activity_id(decision_entity_id: str) -> str:
    digest = decision_entity_id.rsplit(":", maxsplit=1)[-1]
    return f"whysignal:activity:agent-investigation:{digest}"
