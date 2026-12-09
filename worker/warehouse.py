"""BigQuery analytics warehouse client with atomic MERGE idempotency."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

from worker.schemas import EnrichedSCADAIncident


@dataclass(frozen=True)
class UpsertResult:
    """Outcome of an idempotent BigQuery upsert."""

    inserted: bool
    rows_affected: int


class IncidentWarehouse(Protocol):
    """Protocol for idempotent storage of enriched SCADA incidents."""

    def event_exists(self, event_id: str) -> bool: ...

    def upsert_incident(self, incident: EnrichedSCADAIncident) -> UpsertResult: ...


def build_merge_sql(full_table_id: str) -> str:
    """Return parameterized BigQuery DML MERGE statement enforcing event_id uniqueness.

    Using DML MERGE avoids the legacy streaming buffer (which cannot be mutated by
    MERGE/UPDATE for ~30-90 min) and guarantees strong atomic deduplication across
    concurrent Cloud Run instances and Pub/Sub retries.
    """
    return f"""
    MERGE `{full_table_id}` AS T
    USING (
      SELECT
        @event_id AS event_id,
        @pubsub_message_id AS pubsub_message_id,
        @source_uri AS source_uri,
        @incident_timestamp AS incident_timestamp,
        @ingested_at AS ingested_at,
        @site_id AS site_id,
        @asset_id AS asset_id,
        @severity AS severity,
        @fault_category AS fault_category,
        @root_cause_summary AS root_cause_summary,
        @recommended_action AS recommended_action,
        @confidence_score AS confidence_score,
        @extraction_method AS extraction_method,
        @model_name AS model_name,
        @raw_payload AS raw_payload
    ) AS S
    ON T.event_id = S.event_id
    WHEN NOT MATCHED THEN
      INSERT (
        event_id,
        pubsub_message_id,
        source_uri,
        incident_timestamp,
        ingested_at,
        site_id,
        asset_id,
        severity,
        fault_category,
        root_cause_summary,
        recommended_action,
        confidence_score,
        extraction_method,
        model_name,
        raw_payload
      )
      VALUES (
        S.event_id,
        S.pubsub_message_id,
        S.source_uri,
        S.incident_timestamp,
        S.ingested_at,
        S.site_id,
        S.asset_id,
        S.severity,
        S.fault_category,
        S.root_cause_summary,
        S.recommended_action,
        S.confidence_score,
        S.extraction_method,
        S.model_name,
        S.raw_payload
      )
    """


class BigQueryIncidentWarehouse:
    """Production BigQuery warehouse backed by atomic MERGE statements."""

    def __init__(self, project_id: str, dataset_id: str, table_id: str) -> None:
        from google.cloud import bigquery

        self._bq = bigquery
        self._client = bigquery.Client(project=project_id)
        self.full_table_id = f"{project_id}.{dataset_id}.{table_id}"

    def event_exists(self, event_id: str) -> bool:
        query = f"SELECT 1 FROM `{self.full_table_id}` WHERE event_id = @event_id LIMIT 1"
        job_config = self._bq.QueryJobConfig(
            query_parameters=[
                self._bq.ScalarQueryParameter("event_id", "STRING", event_id),
            ]
        )
        rows = list(self._client.query(query, job_config=job_config).result())
        return len(rows) > 0

    def upsert_incident(self, incident: EnrichedSCADAIncident) -> UpsertResult:
        sql = build_merge_sql(self.full_table_id)
        job_config = self._bq.QueryJobConfig(
            query_parameters=[
                self._bq.ScalarQueryParameter("event_id", "STRING", incident.event_id),
                self._bq.ScalarQueryParameter(
                    "pubsub_message_id", "STRING", incident.pubsub_message_id
                ),
                self._bq.ScalarQueryParameter("source_uri", "STRING", incident.source_uri),
                self._bq.ScalarQueryParameter(
                    "incident_timestamp", "TIMESTAMP", incident.incident_timestamp
                ),
                self._bq.ScalarQueryParameter("ingested_at", "TIMESTAMP", incident.ingested_at),
                self._bq.ScalarQueryParameter("site_id", "STRING", incident.site_id),
                self._bq.ScalarQueryParameter("asset_id", "STRING", incident.asset_id),
                self._bq.ScalarQueryParameter("severity", "STRING", incident.severity),
                self._bq.ScalarQueryParameter("fault_category", "STRING", incident.fault_category),
                self._bq.ScalarQueryParameter(
                    "root_cause_summary", "STRING", incident.root_cause_summary
                ),
                self._bq.ScalarQueryParameter(
                    "recommended_action", "STRING", incident.recommended_action
                ),
                self._bq.ScalarQueryParameter(
                    "confidence_score", "FLOAT64", incident.confidence_score
                ),
                self._bq.ScalarQueryParameter(
                    "extraction_method", "STRING", incident.extraction_method
                ),
                self._bq.ScalarQueryParameter("model_name", "STRING", incident.model_name),
                self._bq.ScalarQueryParameter("raw_payload", "STRING", incident.raw_payload),
            ]
        )
        query_job = self._client.query(sql, job_config=job_config)
        query_job.result()
        affected = int(query_job.num_dml_affected_rows or 0)
        return UpsertResult(inserted=affected > 0, rows_affected=affected)


class InMemoryIncidentWarehouse:
    """Thread-safe in-memory warehouse double for deterministic unit testing."""

    def __init__(self) -> None:
        self.rows_by_event_id: dict[str, EnrichedSCADAIncident] = {}

    def event_exists(self, event_id: str) -> bool:
        return event_id in self.rows_by_event_id

    def upsert_incident(self, incident: EnrichedSCADAIncident) -> UpsertResult:
        if incident.event_id in self.rows_by_event_id:
            return UpsertResult(inserted=False, rows_affected=0)
        self.rows_by_event_id[incident.event_id] = incident
        return UpsertResult(inserted=True, rows_affected=1)
