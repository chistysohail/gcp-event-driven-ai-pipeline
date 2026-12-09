# GCP Event-Driven AI Pipeline — Industrial SCADA Incident Enrichment

A production-oriented, event-driven data & AI pipeline on **Google Cloud Platform (GCP)** that ingests raw industrial SCADA & maintenance incident logs (JSON or plain text), validates and enriches them with **Vertex AI Gemini** (with strict Pydantic schema validation and a graceful deterministic fallback), enforces **strong idempotency**, routes malformed/poison-pill payloads to a **Dead-Letter Queue (DLQ)**, and writes analytics-ready records to a partitioned and clustered **BigQuery** warehouse.

---

## How It Works (Layman's Airport Baggage Analogy)

Think of this pipeline like an automated airport baggage handling system—except instead of suitcases, it processes raw industrial SCADA incident reports end to end:

```mermaid
flowchart TD
    CHECKIN["1. Check-in Drop-Off<br/>Cloud Storage (GCS Bucket)<br/>Raw SCADA incident JSON uploaded"]
    BELT["2. Conveyor Belt<br/>Pub/Sub Topic & Push Subscription<br/>Queues events smoothly"]

    subgraph SCREEN["3. X-Ray Screening Room — Private Cloud Run Worker (OIDC Auth, scales to zero)"]
        WORKER["Authenticate & Validate Payload"]
        BARCODE{"Barcode Check<br/>SHA-256 event_id Idempotency"}
        SKIP["Skip Duplicate<br/>Already processed"]
    end

    XRAY["4. Smart X-Ray & Customs Form<br/>Vertex AI Gemini + Pydantic Schema<br/>with Deterministic Fallback<br/>Outputs structured JSON"]
    LEDGER["5. Airport Operations Ledger<br/>BigQuery enriched_incidents Table<br/>+ SQL Summary View"]
    DLQ["6. Damaged Bag Chute<br/>Pub/Sub Dead-Letter Queue (DLQ)<br/>Catches corrupted poison-pill payloads<br/>after 5 retries (HTTP 422)"]

    CHECKIN -->|"Raw SCADA JSON uploaded"| BELT
    BELT -->|"OIDC-authenticated push"| WORKER
    WORKER -->|"Valid payload"| BARCODE
    WORKER -.->|"Corrupted poison pill<br/>HTTP 422 x 5 retries"| DLQ
    BARCODE -->|"Duplicate event_id"| SKIP
    BARCODE -->|"New incident"| XRAY
    XRAY -->|"Structured JSON"| LEDGER
```

| Airport Analogy | GCP Service | Plain-English Role |
| --- | --- | --- |
| **Check-in Drop-Off** | Cloud Storage (GCS Bucket) | Raw SCADA incident JSON is uploaded, triggering an automatic event notification. |
| **Conveyor Belt** | Pub/Sub Topic & Push Subscription | Smoothly queues and delivers incident events without dropping messages during traffic spikes. |
| **X-Ray Screening Room + Barcode Check** | Private Cloud Run Worker (OIDC Auth, scales to zero) + SHA-256 `event_id` Idempotency | Only accepts authenticated Pub/Sub pushes, scales to zero when idle, and checks the SHA-256 `event_id` barcode to skip duplicates before running AI extraction. |
| **Smart X-Ray & Customs Form** | Vertex AI Gemini + Pydantic Schema (with deterministic fallback) | Reads the raw report and fills out a strict, structured JSON record—falling back to deterministic rules if the AI endpoint is unavailable. |
| **Airport Operations Ledger** | BigQuery `enriched_incidents` Table + SQL Summary View | Stores clean, deduplicated incident data for analytics and summary reporting. |
| **Damaged Bag Chute** | Pub/Sub Dead-Letter Queue (DLQ) | Catches corrupted poison-pill payloads after 5 retries (HTTP `422`) so bad files never jam the pipeline. |

---

## Architecture

```mermaid
flowchart LR
    subgraph Ingestion["1. Ingestion Layer"]
        RAW["SCADA / Maintenance Logs<br/>(JSON / TXT)"]
        GCS["Cloud Storage Bucket<br/>scada-raw-incidents-*"]
    end

    subgraph Messaging["2. Event Routing & Resilience"]
        TOPIC["Pub/Sub Topic<br/>scada-incidents-topic"]
        PUSH["Pub/Sub Push Subscription<br/>OIDC Auth + Retry Backoff"]
        DLQ["Dead-Letter Topic<br/>scada-incidents-dlq"]
        DLQSUB["DLQ Pull Subscription<br/>scada-incidents-dlq-sub"]
    end

    subgraph ComputeAI["3. Private Compute & AI Enrichment"]
        CR["Private Cloud Run Worker<br/>scada-enrichment-worker<br/>(FastAPI, IAM-only, max=2)"]
        VERTEX["Vertex AI Gemini<br/>(Structured JSON + Pydantic)"]
        FALLBACK["Deterministic SCADA<br/>Fallback Rules"]
    end

    subgraph Warehouse["4. Analytics Warehouse"]
        BQ["BigQuery Table<br/>scada_analytics.enriched_incidents<br/>(DAY Partition + Clustered<br/>Atomic MERGE Idempotency)"]
        VIEW["BigQuery SQL View<br/>v_severity_fault_summary"]
    end

    RAW -->|"Upload"| GCS
    GCS -->|"OBJECT_FINALIZE<br/>Notification"| TOPIC
    TOPIC --> PUSH
    PUSH -->|"HTTPS POST + OIDC JWT<br/>(scada-pubsub-invoker SA)"| CR
    CR -->|"Download raw object"| GCS
    CR -->|"Structured extraction"| VERTEX
    VERTEX -.->|"Endpoint unavailable /<br/>schema error"| FALLBACK
    CR -->|"Atomic MERGE on event_id"| BQ
    BQ --> VIEW
    CR -.->|"HTTP 422 on poison pill<br/>(NACK x5 attempts)"| PUSH
    PUSH -.->|"After 5 failed attempts"| DLQ
    DLQ --> DLQSUB
```

---

## Key Engineering Highlights

- **Event-Driven Ingestion**: Uploading a `.json` or `.txt` SCADA incident log to GCS automatically triggers an `OBJECT_FINALIZE` notification to `scada-incidents-topic`.
- **Private IAM-Authenticated Cloud Run**: `scada-enrichment-worker` has **no** `allUsers` binding. Only a dedicated `scada-pubsub-invoker` service account holds `roles/run.invoker`, invoked via Pub/Sub OIDC tokens.
- **Deterministic Idempotency (Zero Duplicates)**: Each payload maps to a canonical SHA-256 `event_id`. The worker performs a fast BigQuery existence check (skipping redundant Gemini calls) followed by an atomic **BigQuery DML `MERGE`** (`ON T.event_id = S.event_id WHEN NOT MATCHED THEN INSERT`), avoiding the legacy streaming buffer and guaranteeing race-safe deduplication across retries and concurrent instances.
- **Strict AI Schema Validation + Graceful Fallback**: Vertex AI Gemini (`gemini-2.5-flash`) generates JSON constrained to `ExtractedIncidentFields` (`asset_id`, `severity`, `fault_category`, `root_cause_summary`, `recommended_action`, `confidence_score`). If Vertex AI is unavailable or returns invalid output, the worker seamlessly falls back to a deterministic industrial SCADA rule engine so pipeline SLA is preserved.
- **Dead-Letter Queue (DLQ) for Poison Pills**: Malformed JSON, invalid base64, or corrupted payloads fail fast with HTTP `422`. Pub/Sub retries with exponential backoff (`5s`–`15s`) up to `max_delivery_attempts = 5` before forwarding the event to `scada-incidents-dlq`.
- **Analytics-Ready BigQuery Warehouse**: `scada_analytics.enriched_incidents` is daily time-partitioned on `incident_timestamp` and clustered by `severity, fault_category, asset_id`, paired with the `scada_analytics.v_severity_fault_summary` aggregation view.
- **Cost Guardrails**: Cloud Run `max_instance_count = 2`, `min_instance_count = 0` (scales to zero), Artifact Registry cleanup policy keeping 3 images, and 30-day GCS lifecycle expiration.

---

## Multi-Cloud Equivalents (GCP vs. Azure vs. AWS)

| Pipeline Layer | GCP (This Repo) | Azure Equivalent | AWS Equivalent |
| --- | --- | --- | --- |
| **Raw Object Landing** | Cloud Storage (GCS) | Azure Blob Storage (ADLS Gen2) | Amazon S3 |
| **Bucket Event Notification** | GCS Pub/Sub Notification | Event Grid System Topic | S3 Event Notifications / EventBridge |
| **Event Bus & DLQ** | Cloud Pub/Sub + Dead-Letter Topic | Azure Service Bus / Event Grid + Dead-Letter | Amazon SNS + SQS + SQS DLQ |
| **Serverless Private Worker** | Cloud Run (IAM-authenticated, OIDC) | Azure Container Apps / Functions (Managed Identity) | AWS Lambda / ECS Fargate (IAM Auth) |
| **Container Registry** | Artifact Registry | Azure Container Registry (ACR) | Amazon ECR |
| **Managed GenAI Extraction** | Vertex AI Gemini (`google-genai`) | Azure OpenAI / Azure AI Foundry | Amazon Bedrock (Claude / Nova) |
| **Analytics Warehouse** | BigQuery (Partitioned & Clustered) | Microsoft Fabric / Synapse / Snowflake | Amazon Redshift / Athena + Iceberg |
| **Infrastructure as Code** | Terraform (`hashicorp/google`) | Terraform (`azurerm`) / Bicep | Terraform (`aws`) / CDK |

---

## Repository Structure

```text
gcp-event-driven-ai-pipeline/
├── .github/workflows/ci.yml       # CI: ruff, pytest, terraform fmt & validate
├── cloudbuild.yaml                # Cloud Build pipeline for Artifact Registry image
├── data/                          # Sample SCADA JSON/TXT logs + poison-pill payload
├── docs/
│   ├── INTERVIEW_NOTES.md         # Trade-offs, security, idempotency, failure modes
│   └── evidence/                  # Real test logs, terraform plan, live E2E evidence
├── sql/
│   └── severity_fault_view.sql    # Reference SQL for BigQuery summary view
├── terraform/
│   ├── main.tf                    # GCS, Pub/Sub+DLQ, BigQuery, Artifact Registry, Cloud Run, IAM
│   ├── variables.tf               # Parameterized inputs (no hardcoded project IDs)
│   ├── outputs.tf                 # Resource outputs for verification scripts
│   ├── versions.tf                # Provider constraints
│   └── terraform.tfvars.example   # Template tfvars using <YOUR_GCP_PROJECT_ID>
├── tests/                         # Unit tests (schemas, extractor, idempotency, API/DLQ)
└── worker/                        # Python FastAPI Cloud Run enrichment worker + Dockerfile
```

---

## Quick Start & Deployment

### Prerequisites

- Python 3.12+
- Terraform >= 1.6
- Google Cloud SDK (`gcloud`, `gsutil`, `bq`) authenticated to `<YOUR_GCP_PROJECT_ID>`
- Enabled GCP APIs: `storage.googleapis.com`, `pubsub.googleapis.com`, `run.googleapis.com`, `artifactregistry.googleapis.com`, `cloudbuild.googleapis.com`, `bigquery.googleapis.com`, `aiplatform.googleapis.com`, `iam.googleapis.com`

### 1. Local Lint & Unit Tests

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

ruff check worker tests
pytest -v
```

### 2. Terraform Validation & Plan

```bash
cd terraform
terraform fmt -check -recursive
terraform init
terraform validate
terraform plan -var="project_id=<YOUR_GCP_PROJECT_ID>"
```

### 3. Bootstrap Artifact Registry, Build Worker Image & Deploy

```bash
export PROJECT_ID="<YOUR_GCP_PROJECT_ID>"

# Step A: Provision Artifact Registry first
cd terraform
terraform apply -auto-approve \
  -target=google_artifact_registry_repository.docker_repo \
  -var="project_id=${PROJECT_ID}"
cd ..

# Step B: Build and push container image via Cloud Build
gcloud builds submit \
  --project="${PROJECT_ID}" \
  --config=cloudbuild.yaml .

# Step C: Provision full event-driven pipeline (GCS, Pub/Sub+DLQ, BigQuery, Cloud Run, IAM)
cd terraform
terraform apply -auto-approve -var="project_id=${PROJECT_ID}"
```

### 4. End-to-End Live Verification

```bash
export PROJECT_ID="<YOUR_GCP_PROJECT_ID>"
export RAW_BUCKET=$(terraform -chdir=terraform output -raw raw_incidents_bucket)

# Test 1: Upload valid SCADA incident log to GCS -> verify row in BigQuery
gcloud storage cp data/sample_scada_incident.json "gs://${RAW_BUCKET}/incidents/sample_scada_incident.json"
sleep 15
bq query --project_id="${PROJECT_ID}" --use_legacy_sql=false \
  "SELECT event_id, asset_id, severity, fault_category, extraction_method, confidence_score
   FROM \`${PROJECT_ID}.scada_analytics.enriched_incidents\`"

# Test 2: Re-send the exact same event -> verify row count remains 1 (idempotency)
gcloud storage cp data/sample_scada_incident.json "gs://${RAW_BUCKET}/incidents/sample_scada_incident.json"
sleep 15
bq query --project_id="${PROJECT_ID}" --use_legacy_sql=false \
  "SELECT COUNT(*) AS total_rows, COUNT(DISTINCT event_id) AS unique_events
   FROM \`${PROJECT_ID}.scada_analytics.enriched_incidents\`"

# Test 3: Publish corrupted/poison-pill payload -> verify routing to DLQ after 5 retries
gcloud pubsub topics publish scada-incidents-topic \
  --project="${PROJECT_ID}" \
  --message='{"corrupted": true, "unexpected_blob": "!!!POISON_PILL_NO_SCADA_FIELDS!!!"}'
sleep 65
gcloud pubsub subscriptions pull scada-incidents-dlq-sub \
  --project="${PROJECT_ID}" \
  --limit=5 --auto-ack

# Query aggregated SQL view
bq query --project_id="${PROJECT_ID}" --use_legacy_sql=false \
  "SELECT * FROM \`${PROJECT_ID}.scada_analytics.v_severity_fault_summary\`"
```

---

## Verification Evidence

All sanitized command outputs and live test proofs are recorded in [`docs/evidence/`](docs/evidence/):

- [`docs/evidence/test_results.txt`](docs/evidence/test_results.txt) — `ruff check` and `pytest -v` unit test suite results
- [`docs/evidence/terraform_plan.txt`](docs/evidence/terraform_plan.txt) — `terraform fmt -check`, `terraform validate`, and `terraform plan` output
- [`docs/evidence/live_pipeline_evidence.txt`](docs/evidence/live_pipeline_evidence.txt) — Live GCP end-to-end tests (GCS upload -> BigQuery row, duplicate event idempotency check, poison-pill -> DLQ pull proof, and summary view output)
- [`docs/evidence/teardown.log`](docs/evidence/teardown.log) — `terraform destroy` output and post-teardown GCP zero-resource verification

---

## Cost Cleanup (Teardown)

Destroy all billable GCP resources cleanly when finished:

```bash
cd terraform
terraform destroy -auto-approve -var="project_id=<YOUR_GCP_PROJECT_ID>"
```
