"""Semantica SQLite provenance 的真实持久化契约。"""

import json
import sqlite3
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path

from whysignal.evidence.models import (
    EvidenceFeature,
    EvidenceObservation,
    EvidenceRelationType,
    ExportFormat,
)
from whysignal.evidence.semantica_adapter import SemanticaAdapter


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
