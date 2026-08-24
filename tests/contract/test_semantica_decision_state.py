"""Semantica ContextGraph 与 FAISS 决策状态的真实契约。"""

from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path

from whysignal.evidence.models import (
    EvidenceDecision,
    EvidenceObservation,
    EvidenceRelationType,
)
from whysignal.evidence.semantica_adapter import SemanticaAdapter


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
