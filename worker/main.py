"""FastAPI Cloud Run worker for event-driven SCADA incident enrichment."""

from __future__ import annotations

import base64
import binascii
import json
import logging
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from fastapi import Depends, FastAPI, HTTPException, Request, status
from pydantic import ValidationError

from worker.config import Settings, get_settings
from worker.extractor import IncidentExtractor, VertexAIGeminiExtractor
from worker.idempotency import compute_event_id
from worker.schemas import (
    EnrichedSCADAIncident,
    GCSObjectNotification,
    PoisonPillError,
    PubSubPushEnvelope,
    PushProcessingResponse,
    RawSCADAIncident,
)
from worker.storage import GCSObjectStorageClient, ObjectStorageClient
from worker.warehouse import BigQueryIncidentWarehouse, IncidentWarehouse

logging.basicConfig(
    level=logging.INFO,
    format='{"severity":"%(levelname)s","logger":"%(name)s","message":"%(message)s"}',
)
logger = logging.getLogger(__name__)

TEXT_HEADER_TIMESTAMP = re.compile(r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:Z|[+-]\d{2}:\d{2}))")
TEXT_SITE_PATTERN = re.compile(r"SITE[=:\s]+([A-Z0-9_-]{2,40})", re.IGNORECASE)
TEXT_ASSET_PATTERN = re.compile(r"ASSET[=:\s]+([A-Z0-9_-]{2,40})", re.IGNORECASE)
TEXT_ALARM_PATTERN = re.compile(r"ALARM[=:\s]+([A-Z0-9_-]{2,40})", re.IGNORECASE)


@dataclass
class WorkerDependencies:
    """Injected runtime dependencies (overridable in pytest)."""

    storage: ObjectStorageClient
    extractor: IncidentExtractor
    warehouse: IncidentWarehouse


def decode_pubsub_data(encoded_data: str | None) -> str:
    """Decode base64 Pub/Sub message payload into UTF-8 text."""
    if not encoded_data:
        raise PoisonPillError("Pub/Sub message.data is empty or missing")
    try:
        raw_bytes = base64.b64decode(encoded_data, validate=True)
    except (binascii.Error, ValueError) as exc:
        raise PoisonPillError(f"Invalid base64 payload in Pub/Sub message: {exc}") from exc
    try:
        text = raw_bytes.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise PoisonPillError(f"Non-UTF-8 binary payload in Pub/Sub message: {exc}") from exc
    if not text.strip():
        raise PoisonPillError("Decoded Pub/Sub payload is empty")
    return text


def parse_scada_payload(raw_text: str, object_name: str | None = None) -> RawSCADAIncident:
    """Parse raw JSON or plain-text SCADA log into a validated RawSCADAIncident.

    Rejects malformed JSON, corrupted blobs, or objects lacking meaningful SCADA log text
    with PoisonPillError so Pub/Sub retries and routes the event to the DLQ.
    """
    stripped = raw_text.strip()
    if not stripped:
        raise PoisonPillError("SCADA incident payload is empty")

    is_json_file = bool(object_name and object_name.lower().endswith(".json"))
    looks_like_json = stripped.startswith("{") or stripped.startswith("[")

    if is_json_file or looks_like_json:
        try:
            parsed = json.loads(stripped)
        except json.JSONDecodeError as exc:
            raise PoisonPillError(f"Malformed JSON SCADA payload: {exc}") from exc

        if not isinstance(parsed, dict):
            raise PoisonPillError("SCADA JSON payload must be a JSON object")

        if parsed.get("corrupted") is True:
            raise PoisonPillError("Payload explicitly flagged as corrupted poison pill")

        # Accept raw_log or common industrial log field aliases
        log_text = (
            parsed.get("raw_log")
            or parsed.get("message")
            or parsed.get("description")
            or parsed.get("log_text")
        )
        if not isinstance(log_text, str) or len(log_text.strip()) < 10:
            raise PoisonPillError(
                "SCADA JSON payload missing required text field ('raw_log' or 'message')"
            )

        normalized = {**parsed, "raw_log": log_text}
        try:
            return RawSCADAIncident.model_validate(normalized)
        except ValidationError as exc:
            raise PoisonPillError(f"SCADA JSON schema validation failed: {exc}") from exc

    # Plain-text SCADA log handling (only allowed for .txt/.log GCS files or structured text logs)
    if object_name and not object_name.lower().endswith((".txt", ".log")):
        raise PoisonPillError(f"Unsupported non-JSON file extension for {object_name}")

    if not object_name:
        raise PoisonPillError("Direct Pub/Sub messages must be valid JSON SCADA payloads")

    ts_match = TEXT_HEADER_TIMESTAMP.search(stripped)
    site_match = TEXT_SITE_PATTERN.search(stripped)
    asset_match = TEXT_ASSET_PATTERN.search(stripped)
    alarm_match = TEXT_ALARM_PATTERN.search(stripped)

    try:
        return RawSCADAIncident(
            timestamp=ts_match.group(1) if ts_match else datetime.now(UTC),
            site_id=site_match.group(1).upper() if site_match else None,
            asset_id=asset_match.group(1).upper() if asset_match else None,
            alarm_code=alarm_match.group(1).upper() if alarm_match else None,
            raw_log=stripped,
        )
    except ValidationError as exc:
        raise PoisonPillError(f"Plain-text SCADA validation failed: {exc}") from exc


def build_default_dependencies(settings: Settings) -> WorkerDependencies:
    """Instantiate real GCP dependencies for Cloud Run execution."""
    return WorkerDependencies(
        storage=GCSObjectStorageClient(project_id=settings.gcp_project_id),
        extractor=VertexAIGeminiExtractor(
            project_id=settings.gcp_project_id,
            region=settings.gcp_region,
            model_name=settings.vertex_ai_model,
            enabled=settings.vertex_ai_enabled,
        ),
        warehouse=BigQueryIncidentWarehouse(
            project_id=settings.gcp_project_id,
            dataset_id=settings.bigquery_dataset,
            table_id=settings.bigquery_table,
        ),
    )


def create_app(deps: WorkerDependencies | None = None) -> FastAPI:
    """Create the FastAPI application with optional dependency overrides for testing."""
    app = FastAPI(
        title="SCADA Event-Driven AI Enrichment Worker",
        version="1.0.0",
        description=(
            "Private IAM-authenticated Cloud Run worker processing GCS -> Pub/Sub "
            "SCADA incident logs with Vertex AI Gemini enrichment and idempotent BigQuery writes."
        ),
    )

    state: dict[str, WorkerDependencies | None] = {"deps": deps}

    def get_deps() -> WorkerDependencies:
        if state["deps"] is None:
            state["deps"] = build_default_dependencies(get_settings())
        return state["deps"]

    @app.get("/healthz")
    def healthz() -> dict[str, str]:
        return {"status": "ok", "service": "scada-enrichment-worker"}

    @app.post("/pubsub/push", response_model=PushProcessingResponse)
    async def handle_pubsub_push(
        request: Request,
        worker_deps: WorkerDependencies = Depends(get_deps),
    ) -> PushProcessingResponse:
        # 1. Parse and validate the outer Pub/Sub push envelope
        try:
            body: Any = await request.json()
            envelope = PubSubPushEnvelope.model_validate(body)
        except Exception as exc:
            logger.error("Malformed Pub/Sub push envelope rejected: %s", exc)
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Invalid Pub/Sub push envelope: {exc}",
            ) from exc

        msg = envelope.message
        attrs = msg.attributes
        delivery_attempt = envelope.delivery_attempt

        # 2. Ignore non-OBJECT_FINALIZE GCS lifecycle events cleanly (HTTP 200 ACK)
        event_type = attrs.get("eventType")
        if event_type and event_type != "OBJECT_FINALIZE":
            logger.info(
                "Ignoring GCS eventType=%s message_id=%s",
                event_type,
                msg.message_id,
            )
            return PushProcessingResponse(
                status="ignored_event_type",
                pubsub_message_id=msg.message_id,
                rows_inserted=0,
            )

        # 3. Decode Pub/Sub payload and resolve either GCS object or direct JSON incident
        try:
            decoded_text = decode_pubsub_data(msg.data)
            is_gcs_notification = (
                event_type == "OBJECT_FINALIZE"
                or attrs.get("payloadFormat") == "JSON_API_V1"
                or ("bucketId" in attrs and "objectId" in attrs)
            )

            if is_gcs_notification:
                try:
                    gcs_event = GCSObjectNotification.model_validate_json(decoded_text)
                except ValidationError as exc:
                    raise PoisonPillError(f"Invalid GCS notification payload: {exc}") from exc

                source_uri = f"gs://{gcs_event.bucket}/{gcs_event.name}"
                try:
                    raw_incident_text = worker_deps.storage.download_text(
                        gcs_event.bucket, gcs_event.name
                    )
                except UnicodeDecodeError as exc:
                    raise PoisonPillError(
                        f"GCS object {source_uri} contains non-UTF-8 binary data: {exc}"
                    ) from exc
                incident = parse_scada_payload(raw_incident_text, object_name=gcs_event.name)
            else:
                source_uri = f"pubsub://{envelope.subscription}/{msg.message_id}"
                raw_incident_text = decoded_text
                incident = parse_scada_payload(raw_incident_text, object_name=None)

        except PoisonPillError as exc:
            logger.error(
                "Poison-pill message rejected for DLQ routing | message_id=%s "
                "delivery_attempt=%s error=%s",
                msg.message_id,
                delivery_attempt,
                exc,
            )
            raise HTTPException(
                status_code=422,
                detail=f"Malformed SCADA payload (routing to DLQ after retries): {exc}",
            ) from exc

        # 4. Compute deterministic event_id and fast-path deduplicate before LLM call
        event_id = compute_event_id(raw_incident_text, incident_id=incident.incident_id)
        if worker_deps.warehouse.event_exists(event_id):
            logger.info(
                "Duplicate event skipped via pre-check | event_id=%s message_id=%s",
                event_id,
                msg.message_id,
            )
            return PushProcessingResponse(
                status="duplicate_skipped",
                event_id=event_id,
                pubsub_message_id=msg.message_id,
                rows_inserted=0,
            )

        # 5. Enrich via Vertex AI Gemini (with strict Pydantic schema + deterministic fallback)
        extraction = worker_deps.extractor.extract(incident)
        enriched = EnrichedSCADAIncident(
            event_id=event_id,
            pubsub_message_id=msg.message_id,
            source_uri=source_uri,
            incident_timestamp=incident.timestamp,
            ingested_at=datetime.now(UTC),
            site_id=incident.site_id,
            asset_id=extraction.fields.asset_id,
            severity=extraction.fields.severity,
            fault_category=extraction.fields.fault_category,
            root_cause_summary=extraction.fields.root_cause_summary,
            recommended_action=extraction.fields.recommended_action,
            confidence_score=extraction.fields.confidence_score,
            extraction_method=extraction.extraction_method,
            model_name=extraction.model_name,
            raw_payload=raw_incident_text,
        )

        # 6. Atomic BigQuery MERGE (race-safe idempotency even under concurrent deliveries)
        upsert = worker_deps.warehouse.upsert_incident(enriched)
        if not upsert.inserted:
            logger.info(
                "Duplicate event skipped at BigQuery MERGE | event_id=%s message_id=%s",
                event_id,
                msg.message_id,
            )
            return PushProcessingResponse(
                status="duplicate_skipped",
                event_id=event_id,
                pubsub_message_id=msg.message_id,
                asset_id=enriched.asset_id,
                severity=enriched.severity,
                extraction_method=enriched.extraction_method,
                rows_inserted=0,
            )

        logger.info(
            "SCADA incident enriched and stored | event_id=%s asset_id=%s severity=%s method=%s",
            event_id,
            enriched.asset_id,
            enriched.severity,
            enriched.extraction_method,
        )
        return PushProcessingResponse(
            status="processed",
            event_id=event_id,
            pubsub_message_id=msg.message_id,
            asset_id=enriched.asset_id,
            severity=enriched.severity,
            extraction_method=enriched.extraction_method,
            rows_inserted=upsert.rows_affected,
        )

    return app


app = create_app()
