"""Unit tests for FastAPI Pub/Sub push handling, idempotency, and DLQ error routing."""

from __future__ import annotations

import base64
import json

from fastapi.testclient import TestClient

from worker.extractor import DeterministicSCADAExtractor, ExtractionResult
from worker.main import WorkerDependencies, create_app
from worker.schemas import RawSCADAIncident
from worker.warehouse import InMemoryIncidentWarehouse


class FakeGCSStorage:
    """In-memory stub for GCS object downloads."""

    def __init__(self, objects: dict[tuple[str, str], str]) -> None:
        self._objects = objects

    def download_text(self, bucket_name: str, object_name: str) -> str:
        return self._objects[(bucket_name, object_name)]


class CountingExtractor:
    """Wraps deterministic extractor and counts invocations to verify duplicate pre-check."""

    def __init__(self) -> None:
        self.calls = 0
        self._inner = DeterministicSCADAExtractor()

    def extract(self, incident: RawSCADAIncident) -> ExtractionResult:
        self.calls += 1
        return self._inner.extract(incident)


def _b64(text: str) -> str:
    return base64.b64encode(text.encode("utf-8")).decode("ascii")


def _make_gcs_push_envelope(
    bucket: str,
    name: str,
    message_id: str = "msg-001",
    event_type: str = "OBJECT_FINALIZE",
    delivery_attempt: int = 1,
) -> dict:
    gcs_meta = json.dumps({"bucket": bucket, "name": name, "generation": "1001"})
    return {
        "message": {
            "data": _b64(gcs_meta),
            "attributes": {
                "eventType": event_type,
                "payloadFormat": "JSON_API_V1",
                "bucketId": bucket,
                "objectId": name,
            },
            "messageId": message_id,
            "publishTime": "2026-12-09T06:20:00Z",
        },
        "subscription": "projects/demo/subscriptions/scada-enrichment-push-sub",
        "deliveryAttempt": delivery_attempt,
    }


def test_healthz_endpoint() -> None:
    app = create_app(
        WorkerDependencies(
            storage=FakeGCSStorage({}),
            extractor=CountingExtractor(),
            warehouse=InMemoryIncidentWarehouse(),
        )
    )
    client = TestClient(app)
    resp = client.get("/healthz")
    assert resp.status_code == 200
    assert resp.json()["status"] == "ok"


def test_valid_gcs_json_and_idempotent_redelivery() -> None:
    sample_json = json.dumps(
        {
            "incident_id": "SCADA-INC-2026-0042",
            "timestamp": "2026-12-09T06:15:00Z",
            "site_id": "PLANT-WINDSOR-01",
            "asset_id": "PUMP-CW-104",
            "alarm_code": "ALM-THERM-902",
            "raw_log": (
                "CRITICAL ALARM [PUMP-CW-104]: Cooling pump bearing temperature spiked to 118.4C "
                "causing automatic protective trip after lube oil pressure drop."
            ),
        }
    )
    storage = FakeGCSStorage({("scada-raw-bucket", "incidents/inc-042.json"): sample_json})
    extractor = CountingExtractor()
    warehouse = InMemoryIncidentWarehouse()
    client = TestClient(create_app(WorkerDependencies(storage, extractor, warehouse)))

    # First delivery -> processed and inserted
    first_resp = client.post(
        "/pubsub/push",
        json=_make_gcs_push_envelope("scada-raw-bucket", "incidents/inc-042.json", "msg-101"),
    )
    assert first_resp.status_code == 200
    body1 = first_resp.json()
    assert body1["status"] == "processed"
    assert body1["rows_inserted"] == 1
    assert body1["asset_id"] == "PUMP-CW-104"
    assert body1["severity"] == "CRITICAL"
    assert extractor.calls == 1
    assert len(warehouse.rows_by_event_id) == 1

    # Duplicate delivery -> ACKed as duplicate_skipped, 0 rows inserted, no redundant LLM call
    second_resp = client.post(
        "/pubsub/push",
        json=_make_gcs_push_envelope("scada-raw-bucket", "incidents/inc-042.json", "msg-102"),
    )
    assert second_resp.status_code == 200
    body2 = second_resp.json()
    assert body2["status"] == "duplicate_skipped"
    assert body2["event_id"] == body1["event_id"]
    assert body2["rows_inserted"] == 0
    assert extractor.calls == 1
    assert len(warehouse.rows_by_event_id) == 1


def test_valid_gcs_plain_text_log_is_enriched() -> None:
    sample_txt = (
        "2026-12-09T06:22:10Z | SITE=PLANT-WINDSOR-01 | ASSET=COMP-AIR-207 | ALARM=ALM-PRESS-411\n"
        "HIGH PRESSURE DIFFERENTIAL ALERT on COMP-AIR-207. Discharge pressure reached 9.4 bar."
    )
    storage = FakeGCSStorage({("scada-raw-bucket", "incidents/inc-207.txt"): sample_txt})
    warehouse = InMemoryIncidentWarehouse()
    client = TestClient(create_app(WorkerDependencies(storage, CountingExtractor(), warehouse)))

    resp = client.post(
        "/pubsub/push",
        json=_make_gcs_push_envelope("scada-raw-bucket", "incidents/inc-207.txt", "msg-201"),
    )
    assert resp.status_code == 200
    assert resp.json()["status"] == "processed"
    assert resp.json()["asset_id"] == "COMP-AIR-207"
    assert len(warehouse.rows_by_event_id) == 1


def test_non_finalize_gcs_event_is_ignored_cleanly() -> None:
    client = TestClient(
        create_app(
            WorkerDependencies(
                FakeGCSStorage({}),
                CountingExtractor(),
                InMemoryIncidentWarehouse(),
            )
        )
    )
    resp = client.post(
        "/pubsub/push",
        json=_make_gcs_push_envelope(
            "scada-raw-bucket",
            "incidents/old.json",
            message_id="msg-del",
            event_type="OBJECT_DELETE",
        ),
    )
    assert resp.status_code == 200
    assert resp.json()["status"] == "ignored_event_type"


def test_poison_pill_direct_pubsub_message_returns_422_for_dlq() -> None:
    warehouse = InMemoryIncidentWarehouse()
    client = TestClient(
        create_app(WorkerDependencies(FakeGCSStorage({}), CountingExtractor(), warehouse))
    )
    poison_envelope = {
        "message": {
            "data": _b64('{"corrupted": true, "unexpected_blob": "POISON_PILL"}'),
            "attributes": {},
            "messageId": "msg-poison-1",
        },
        "subscription": "projects/demo/subscriptions/scada-enrichment-push-sub",
        "deliveryAttempt": 5,
    }
    resp = client.post("/pubsub/push", json=poison_envelope)
    assert resp.status_code == 422
    assert "DLQ" in resp.json()["detail"]
    assert len(warehouse.rows_by_event_id) == 0


def test_invalid_base64_payload_returns_422_for_dlq() -> None:
    client = TestClient(
        create_app(
            WorkerDependencies(
                FakeGCSStorage({}),
                CountingExtractor(),
                InMemoryIncidentWarehouse(),
            )
        )
    )
    bad_b64_envelope = {
        "message": {
            "data": "!!!not-valid-base64!!!",
            "attributes": {},
            "messageId": "msg-bad-b64",
        },
        "subscription": "projects/demo/subscriptions/scada-enrichment-push-sub",
        "deliveryAttempt": 1,
    }
    resp = client.post("/pubsub/push", json=bad_b64_envelope)
    assert resp.status_code == 422


def test_malformed_gcs_json_object_returns_422_for_dlq() -> None:
    storage = FakeGCSStorage({("scada-raw-bucket", "incidents/broken.json"): "{invalid json:::"})
    client = TestClient(
        create_app(WorkerDependencies(storage, CountingExtractor(), InMemoryIncidentWarehouse()))
    )
    resp = client.post(
        "/pubsub/push",
        json=_make_gcs_push_envelope("scada-raw-bucket", "incidents/broken.json", "msg-broken"),
    )
    assert resp.status_code == 422


def test_malformed_outer_pubsub_envelope_returns_400() -> None:
    client = TestClient(
        create_app(
            WorkerDependencies(
                FakeGCSStorage({}),
                CountingExtractor(),
                InMemoryIncidentWarehouse(),
            )
        )
    )
    resp = client.post("/pubsub/push", json={"not_a_pubsub_envelope": True})
    assert resp.status_code == 400
