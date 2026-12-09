# Architecture & Interview Notes — Event-Driven SCADA AI Pipeline

This document summarizes the key engineering trade-offs, security controls, idempotency guarantees, and failure-handling mechanisms implemented in `gcp-event-driven-ai-pipeline`.

---

## 1. Architecture Trade-Offs

### GCS Pub/Sub Notifications vs. Eventarc vs. Cloud Composer (Airflow)
- **Chosen**: Native **GCS -> Pub/Sub -> Push Subscription -> Cloud Run**.
  - **Why**: Sub-second event latency, zero idle scheduler overhead, native dead-letter topic (`dead_letter_policy`) with configurable `max_delivery_attempts` and exponential backoff, and clean separation between transport (Pub/Sub) and compute (Cloud Run).
  - **When to choose Eventarc**: When routing events from 100+ Audit Log sources or heterogeneous GCP services into a single CloudEvents contract. (Under the hood, Eventarc uses Pub/Sub anyway; configuring Pub/Sub directly gives explicit Terraform control over `retry_policy`, `dead_letter_policy`, and DLQ pull inspection.)
  - **When to choose Airflow/Composer**: Batch hourly/daily orchestrations with complex multi-DAG dependencies, backfills, or heavy Spark/dbt pipelines—not sub-second incident triage.

### BigQuery DML `MERGE` vs. Legacy Streaming Inserts (`insert_rows_json`)
- **Chosen**: Parameterized **BigQuery DML `MERGE`** (`ON T.event_id = S.event_id WHEN NOT MATCHED THEN INSERT`).
  - **The Streaming Buffer Gotcha**: Legacy `insert_rows_json` places rows in BigQuery's streaming buffer for ~30–90 minutes. During that window, DML `MERGE`/`UPDATE`/`DELETE` statements fail on buffered rows, and `insertId` deduplication is only **best-effort for ~1 minute**.
  - **Why `MERGE` wins for incident pipelines**: SCADA maintenance logs arrive at low-to-moderate volume (bursty during plant trips, not millions of rows/sec). DML `MERGE` commits directly to columnar storage, provides **100% atomic, strongly consistent deduplication** across concurrent Cloud Run containers and arbitrary retry windows, and returns exact `num_dml_affected_rows` (`1` vs `0`).
  - **Scaling Trade-Off**: At >50–100 events/sec sustained, BigQuery DML concurrency quotas on a single table would become a bottleneck. At that scale, the pattern evolves to: append via **BigQuery Storage Write API** (with `event_id`) + periodic deduplicating `MERGE` or a `QUALIFY ROW_NUMBER() OVER (PARTITION BY event_id ...)` view, or a Redis/Firestore idempotency lock table in front of the writer.

### Vertex AI Gemini Structured Outputs + Deterministic Fallback
- **Chosen**: `google-genai` SDK (`vertexai=True`) with `response_mime_type="application/json"` and `response_schema=ExtractedIncidentFields`, validated strictly through Pydantic (`extra="forbid"`), backed by `DeterministicSCADAExtractor`.
  - **Why**: LLMs are probabilistic and external endpoints can suffer transient 429/503 errors or quota exhaustion. Failing the entire SCADA alerting pipeline because an LLM endpoint is degraded is unacceptable in industrial operations.
  - **Auditability**: Every BigQuery row stores `extraction_method` (`vertex_ai_gemini` vs. `deterministic_fallback`) and `model_name`, allowing reliability teams to monitor fallback rates and backfill AI enrichment later if desired.

---

## 2. Security, IAM & Secret Management

### Private IAM-Authenticated Cloud Run
- `scada-enrichment-worker` has **no** `roles/run.invoker` grant for `allUsers` or `allAuthenticatedUsers`.
- Unauthenticated HTTP requests to the Cloud Run URL are rejected at the Google Front End (GFE) with `403 Forbidden` before reaching the FastAPI container.
- Pub/Sub authenticates using **OIDC identity tokens** minted by the Google-managed Pub/Sub Service Agent (`service-<PROJECT_NUMBER>@gcp-sa-pubsub.iam.gserviceaccount.com`) impersonating a dedicated `scada-pubsub-invoker` service account (`roles/iam.serviceAccountTokenCreator` scoped to that SA only).

### Least-Privilege Service Accounts
| Identity | Scope | Role(s) | Purpose |
| --- | --- | --- | --- |
| `scada-enrichment-worker` SA | Raw GCS bucket only | `roles/storage.objectViewer` | Read uploaded SCADA logs (no write/delete) |
| `scada-enrichment-worker` SA | `scada_analytics` dataset only | `roles/bigquery.dataEditor` | Execute `MERGE` into `enriched_incidents` |
| `scada-enrichment-worker` SA | Project | `roles/bigquery.jobUser`, `roles/aiplatform.user`, `roles/logging.logWriter` | Run BQ query jobs, call Vertex AI Gemini, emit logs |
| `scada-pubsub-invoker` SA | Cloud Run service only | `roles/run.invoker` | Deliver authenticated Pub/Sub push requests |
| GCS Service Agent | `scada-incidents-topic` only | `roles/pubsub.publisher` | Emit `OBJECT_FINALIZE` notifications |
| Pub/Sub Service Agent | `scada-incidents-dlq` / push sub | `roles/pubsub.publisher` / `roles/pubsub.subscriber` | Forward exhausted poison-pill events to DLQ |

### Credentials & Secret Manager Posture
- **Zero long-lived JSON keys**: All service-to-service authentication relies on GCP Application Default Credentials (ADC), Cloud Run attached service accounts, and short-lived OIDC JWTs.
- **When to add Secret Manager**: This pipeline uses purely GCP-native services (GCS, Vertex AI, BigQuery), so no static API keys are needed. If extended to push alerts to external systems (e.g., ServiceNow, PagerDuty, SAP PM, or Slack webhooks), those credentials should be stored in **Google Secret Manager**, granted via `roles/secretmanager.secretAccessor` to `scada-enrichment-worker`, and mounted as Cloud Run secret environment variables.
- **Public Repo Hygiene**: No real GCP project IDs, `.tfstate`, or service account keys are ever committed. All docs and examples use `<YOUR_GCP_PROJECT_ID>` and `var.project_id`.

---

## 3. Idempotency & At-Least-Once Delivery

Pub/Sub guarantees **at-least-once** delivery, meaning duplicate deliveries are normal during network blips, Cloud Run cold starts, or ack deadline expirations. Operators may also accidentally re-upload the same incident file.

Our two-layer idempotency design handles both:
1. **Deterministic `event_id`**: Canonicalizes JSON payloads (`sort_keys=True`, compact separators) or normalizes text line endings, then computes `SHA-256(seed)`. Re-delivery of the same Pub/Sub message *and* re-upload of the same SCADA file produce the exact same `event_id`.
2. **Pre-check + Atomic `MERGE`**:
   - Before invoking Vertex AI Gemini, the worker checks `event_exists(event_id)` in BigQuery. Duplicates return HTTP `200 OK` (`status: "duplicate_skipped"`) immediately—saving LLM cost and latency.
   - If two identical deliveries arrive simultaneously and both pass the pre-check, BigQuery's atomic `MERGE ... WHEN NOT MATCHED THEN INSERT` ensures strictly **1 row** is committed and the second delivery receives `rows_affected = 0` (`status: "duplicate_skipped"`).

---

## 4. Failure Handling, Retries & Poison-Pill DLQ Strategy

| Failure Class | Worker HTTP Response | Pub/Sub Action | Operational Outcome |
| --- | --- | --- | --- |
| **Non-`OBJECT_FINALIZE` GCS event** (`OBJECT_DELETE`, metadata update) | `200 OK` (`ignored_event_type`) | ACK immediately | Prevents irrelevant lifecycle noise from polluting DLQ |
| **Duplicate event** | `200 OK` (`duplicate_skipped`) | ACK immediately | Zero duplicate rows in BigQuery; no wasted LLM calls |
| **Poison pill** (corrupted JSON, invalid base64, missing required SCADA fields, binary garbage) | `422 Unprocessable Entity` | NACK -> retry with exponential backoff (`5s`–`15s`) up to 5 attempts -> route to `scada-incidents-dlq` | Isolates bad data without blocking healthy events; operators inspect/replay via `scada-incidents-dlq-sub` |
| **Vertex AI transient outage / bad LLM JSON** | `200 OK` (`processed`, `deterministic_fallback`) | ACK immediately | Graceful degradation preserves incident alerting SLA |
| **BigQuery / GCS transient 5xx outage** | `500 Internal Server Error` | NACK -> exponential backoff retry | Automatically recovers once upstream GCP service stabilizes |

### Operational Runbook for DLQ Triage
1. Monitor `pubsub.googleapis.com/subscription/num_undelivered_messages` on `scada-incidents-dlq-sub` with a Cloud Monitoring alert (> 0 messages).
2. Inspect dead-letter payloads and `CloudPubSubDeadLetterSourceDeliveryCount` attributes using `gcloud pubsub subscriptions pull scada-incidents-dlq-sub`.
3. Fix upstream producer schema or patch worker parsing logic, then republish valid messages back to `scada-incidents-topic` (safe because the worker is fully idempotent).
