"""Unit tests for deterministic event_id generation and BigQuery MERGE idempotency."""

from datetime import UTC, datetime

from worker.idempotency import compute_event_id
from worker.schemas import EnrichedSCADAIncident
from worker.warehouse import InMemoryIncidentWarehouse, build_merge_sql


def test_compute_event_id_is_deterministic_across_json_key_ordering() -> None:
    payload_a = '{"incident_id": "INC-1", "asset_id": "PUMP-1", "raw_log": "Bearing temp 115C"}'
    payload_b = (
        '{\n  "raw_log": "Bearing temp 115C",\n  "asset_id": "PUMP-1",\n'
        '  "incident_id": "INC-1"\n}'
    )

    id_a = compute_event_id(payload_a, incident_id="INC-1")
    id_b = compute_event_id(payload_b, incident_id="INC-1")

    assert id_a == id_b
    assert len(id_a) == 64


def test_compute_event_id_differs_for_distinct_incidents() -> None:
    id_a = compute_event_id('{"raw_log": "Pump 104 bearing overheating at 118C"}', "INC-1")
    id_b = compute_event_id('{"raw_log": "Compressor 207 high discharge pressure"}', "INC-2")
    assert id_a != id_b


def test_in_memory_warehouse_prevents_duplicate_inserts() -> None:
    warehouse = InMemoryIncidentWarehouse()
    row = EnrichedSCADAIncident(
        event_id="a" * 64,
        pubsub_message_id="msg-1",
        source_uri="gs://bucket/incidents/inc-1.json",
        incident_timestamp=datetime.now(UTC),
        site_id="PLANT-01",
        asset_id="PUMP-CW-104",
        severity="CRITICAL",
        fault_category="THERMAL",
        root_cause_summary="Outboard bearing overheated due to lube oil loss.",
        recommended_action="Lock out pump and inspect bearing housing.",
        confidence_score=0.92,
        extraction_method="vertex_ai_gemini",
        model_name="gemini-2.5-flash",
        raw_payload='{"raw_log": "test payload"}',
    )

    first = warehouse.upsert_incident(row)
    second = warehouse.upsert_incident(row)

    assert first.inserted is True
    assert first.rows_affected == 1
    assert second.inserted is False
    assert second.rows_affected == 0
    assert len(warehouse.rows_by_event_id) == 1


def test_bigquery_merge_sql_enforces_event_id_deduplication() -> None:
    sql = build_merge_sql("my-proj.scada_analytics.enriched_incidents")
    assert "MERGE `my-proj.scada_analytics.enriched_incidents` AS T" in sql
    assert "ON T.event_id = S.event_id" in sql
    assert "WHEN NOT MATCHED THEN" in sql
    assert "INSERT (" in sql
