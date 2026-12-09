data "google_project" "current" {
  project_id = var.project_id
}

data "google_storage_project_service_account" "gcs_account" {
  project = var.project_id
}

resource "random_id" "bucket_suffix" {
  byte_length = 4
}

locals {
  worker_image = (
    var.worker_image != ""
    ? var.worker_image
    : "${var.region}-docker.pkg.dev/${var.project_id}/${var.artifact_repo_id}/scada-enrichment-worker:latest"
  )
  pubsub_service_agent = "service-${data.google_project.current.number}@gcp-sa-pubsub.iam.gserviceaccount.com"
  common_labels = {
    project     = "gcp-event-driven-ai-pipeline"
    domain      = "scada-incidents"
    environment = var.environment
    managed_by  = "terraform"
  }
}

# ------------------------------------------------------------------------------
# Artifact Registry (Container Images)
# ------------------------------------------------------------------------------
resource "google_artifact_registry_repository" "docker_repo" {
  location      = var.region
  repository_id = var.artifact_repo_id
  description   = "Container images for the SCADA event-driven AI enrichment worker."
  format        = "DOCKER"
  labels        = local.common_labels

  cleanup_policies {
    id     = "keep-recent-versions"
    action = "KEEP"

    most_recent_versions {
      keep_count = 3
    }
  }
}

# ------------------------------------------------------------------------------
# Cloud Storage Ingestion Bucket
# ------------------------------------------------------------------------------
resource "google_storage_bucket" "raw_incidents" {
  name                        = "scada-raw-incidents-${var.environment}-${random_id.bucket_suffix.hex}"
  location                    = var.region
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = true
  labels                      = local.common_labels

  lifecycle_rule {
    condition {
      age = 30
    }
    action {
      type = "Delete"
    }
  }
}

# ------------------------------------------------------------------------------
# Pub/Sub Topics (Primary + Dead-Letter Queue) & GCS Notification
# ------------------------------------------------------------------------------
resource "google_pubsub_topic" "scada_incidents" {
  name                       = "scada-incidents-topic"
  message_retention_duration = "86400s"
  labels                     = local.common_labels
}

resource "google_pubsub_topic" "scada_incidents_dlq" {
  name                       = "scada-incidents-dlq"
  message_retention_duration = "604800s"
  labels                     = local.common_labels
}

resource "google_pubsub_subscription" "scada_incidents_dlq_sub" {
  name                       = "scada-incidents-dlq-sub"
  topic                      = google_pubsub_topic.scada_incidents_dlq.id
  ack_deadline_seconds       = 30
  message_retention_duration = "604800s"
  retain_acked_messages      = false
  labels                     = local.common_labels
}

resource "google_pubsub_topic_iam_member" "gcs_publisher" {
  topic  = google_pubsub_topic.scada_incidents.id
  role   = "roles/pubsub.publisher"
  member = "serviceAccount:${data.google_storage_project_service_account.gcs_account.email_address}"
}

resource "google_storage_notification" "scada_raw_notification" {
  bucket         = google_storage_bucket.raw_incidents.name
  payload_format = "JSON_API_V1"
  topic          = google_pubsub_topic.scada_incidents.id
  event_types    = ["OBJECT_FINALIZE"]

  depends_on = [google_pubsub_topic_iam_member.gcs_publisher]
}

# ------------------------------------------------------------------------------
# BigQuery Analytics Warehouse (Partitioned/Clustered Table + Summary View)
# ------------------------------------------------------------------------------
resource "google_bigquery_dataset" "scada_analytics" {
  dataset_id                 = "scada_analytics"
  friendly_name              = "SCADA Incident Analytics"
  description                = "Enriched industrial SCADA and maintenance incident logs."
  location                   = var.bigquery_location
  delete_contents_on_destroy = true
  labels                     = local.common_labels
}

resource "google_bigquery_table" "enriched_incidents" {
  dataset_id          = google_bigquery_dataset.scada_analytics.dataset_id
  table_id            = "enriched_incidents"
  description         = "Validated, AI-enriched SCADA maintenance incidents deduplicated by deterministic event_id."
  deletion_protection = false
  labels              = local.common_labels

  time_partitioning {
    type  = "DAY"
    field = "incident_timestamp"
  }

  clustering = ["severity", "fault_category", "asset_id"]

  schema = jsonencode([
    { name = "event_id", type = "STRING", mode = "REQUIRED", description = "Deterministic SHA-256 idempotency key." },
    { name = "pubsub_message_id", type = "STRING", mode = "NULLABLE", description = "Originating Pub/Sub message ID." },
    { name = "source_uri", type = "STRING", mode = "REQUIRED", description = "GCS URI or Pub/Sub source identifier." },
    { name = "incident_timestamp", type = "TIMESTAMP", mode = "REQUIRED", description = "UTC timestamp of the SCADA incident (partition column)." },
    { name = "ingested_at", type = "TIMESTAMP", mode = "REQUIRED", description = "UTC timestamp when enriched record was stored." },
    { name = "site_id", type = "STRING", mode = "NULLABLE", description = "Plant or substation identifier." },
    { name = "asset_id", type = "STRING", mode = "REQUIRED", description = "Normalized industrial equipment identifier." },
    { name = "severity", type = "STRING", mode = "REQUIRED", description = "CRITICAL, HIGH, MEDIUM, or LOW." },
    { name = "fault_category", type = "STRING", mode = "REQUIRED", description = "Standardized industrial fault taxonomy." },
    { name = "root_cause_summary", type = "STRING", mode = "REQUIRED", description = "Concise technical root cause summary." },
    { name = "recommended_action", type = "STRING", mode = "REQUIRED", description = "Actionable remediation guidance." },
    { name = "confidence_score", type = "FLOAT64", mode = "REQUIRED", description = "Extraction confidence score in [0.0, 1.0]." },
    { name = "extraction_method", type = "STRING", mode = "REQUIRED", description = "vertex_ai_gemini or deterministic_fallback." },
    { name = "model_name", type = "STRING", mode = "REQUIRED", description = "Gemini model or fallback rule engine version." },
    { name = "raw_payload", type = "STRING", mode = "REQUIRED", description = "Original raw SCADA incident log for auditability." }
  ])
}

resource "google_bigquery_table" "severity_fault_view" {
  dataset_id          = google_bigquery_dataset.scada_analytics.dataset_id
  table_id            = "v_severity_fault_summary"
  description         = "Aggregated incident metrics grouped by date, severity, and fault category."
  deletion_protection = false
  labels              = local.common_labels

  view {
    use_legacy_sql = false
    query          = <<-SQL
      SELECT
        DATE(incident_timestamp) AS incident_date,
        severity,
        fault_category,
        COUNT(*) AS incident_count,
        COUNT(DISTINCT asset_id) AS affected_assets,
        ROUND(AVG(confidence_score), 4) AS avg_confidence_score,
        COUNTIF(extraction_method = 'vertex_ai_gemini') AS ai_extracted_count,
        COUNTIF(extraction_method = 'deterministic_fallback') AS fallback_extracted_count,
        MAX(incident_timestamp) AS latest_incident_at
      FROM `${var.project_id}.${google_bigquery_dataset.scada_analytics.dataset_id}.${google_bigquery_table.enriched_incidents.table_id}`
      GROUP BY
        incident_date,
        severity,
        fault_category
    SQL
  }

  depends_on = [google_bigquery_table.enriched_incidents]
}

# ------------------------------------------------------------------------------
# Least-Privilege Service Accounts & IAM Bindings
# ------------------------------------------------------------------------------
resource "google_service_account" "worker_sa" {
  account_id   = "scada-enrichment-worker"
  display_name = "SCADA Enrichment Cloud Run Worker SA"
  description  = "Least-privilege runtime identity for reading raw SCADA logs, calling Vertex AI, and merging into BigQuery."
}

resource "google_service_account" "pubsub_invoker_sa" {
  account_id   = "scada-pubsub-invoker"
  display_name = "Pub/Sub Push Invoker SA for SCADA Worker"
  description  = "Dedicated identity used by Pub/Sub OIDC push subscription to invoke private Cloud Run worker."
}

# Worker SA: read-only access scoped ONLY to the raw SCADA ingestion bucket
resource "google_storage_bucket_iam_member" "worker_gcs_viewer" {
  bucket = google_storage_bucket.raw_incidents.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_service_account.worker_sa.email}"
}

# Worker SA: dataEditor scoped ONLY to the scada_analytics dataset
resource "google_bigquery_dataset_iam_member" "worker_bq_editor" {
  dataset_id = google_bigquery_dataset.scada_analytics.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.worker_sa.email}"
}

# Worker SA: jobUser (required to run BigQuery MERGE queries)
resource "google_project_iam_member" "worker_bq_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.worker_sa.email}"
}

# Worker SA: Vertex AI user (required for Gemini inference)
resource "google_project_iam_member" "worker_vertex_user" {
  project = var.project_id
  role    = "roles/aiplatform.user"
  member  = "serviceAccount:${google_service_account.worker_sa.email}"
}

# Worker SA: structured Cloud Logging writer
resource "google_project_iam_member" "worker_log_writer" {
  project = var.project_id
  role    = "roles/logging.logWriter"
  member  = "serviceAccount:${google_service_account.worker_sa.email}"
}

# Pub/Sub Google-managed service agent: mint OIDC tokens for pubsub_invoker_sa
resource "google_service_account_iam_member" "pubsub_token_creator" {
  service_account_id = google_service_account.pubsub_invoker_sa.name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = "serviceAccount:${local.pubsub_service_agent}"
}

# Pub/Sub Google-managed service agent: publish dead-letter messages to DLQ topic
resource "google_pubsub_topic_iam_member" "pubsub_dlq_publisher" {
  topic  = google_pubsub_topic.scada_incidents_dlq.id
  role   = "roles/pubsub.publisher"
  member = "serviceAccount:${local.pubsub_service_agent}"
}

# ------------------------------------------------------------------------------
# Private IAM-Authenticated Cloud Run Worker (max_instance_count = 2)
# ------------------------------------------------------------------------------
resource "google_cloud_run_v2_service" "enrichment_worker" {
  name                = "scada-enrichment-worker"
  location            = var.region
  ingress             = "INGRESS_TRAFFIC_ALL"
  deletion_protection = false
  labels              = local.common_labels

  template {
    service_account = google_service_account.worker_sa.email

    scaling {
      min_instance_count = 0
      max_instance_count = var.max_instance_count
    }

    containers {
      image = local.worker_image

      ports {
        container_port = 8080
      }

      resources {
        limits = {
          cpu    = "1"
          memory = "512Mi"
        }
        cpu_idle = true
      }

      env {
        name  = "GCP_PROJECT_ID"
        value = var.project_id
      }

      env {
        name  = "GCP_REGION"
        value = var.region
      }

      env {
        name  = "BIGQUERY_DATASET"
        value = google_bigquery_dataset.scada_analytics.dataset_id
      }

      env {
        name  = "BIGQUERY_TABLE"
        value = google_bigquery_table.enriched_incidents.table_id
      }

      env {
        name  = "VERTEX_AI_MODEL"
        value = var.vertex_ai_model
      }

      env {
        name  = "VERTEX_AI_ENABLED"
        value = tostring(var.vertex_ai_enabled)
      }

      startup_probe {
        http_get {
          path = "/healthz"
        }
        initial_delay_seconds = 2
        timeout_seconds       = 5
        period_seconds        = 10
        failure_threshold     = 3
      }
    }
  }

  depends_on = [
    google_artifact_registry_repository.docker_repo,
    google_storage_bucket_iam_member.worker_gcs_viewer,
    google_bigquery_dataset_iam_member.worker_bq_editor,
    google_project_iam_member.worker_bq_job_user,
    google_project_iam_member.worker_vertex_user,
  ]
}

# Private Cloud Run: grant roles/run.invoker ONLY to pubsub_invoker_sa (no allUsers!)
resource "google_cloud_run_v2_service_iam_member" "pubsub_run_invoker" {
  location = google_cloud_run_v2_service.enrichment_worker.location
  name     = google_cloud_run_v2_service.enrichment_worker.name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${google_service_account.pubsub_invoker_sa.email}"
}

# ------------------------------------------------------------------------------
# Pub/Sub Push Subscription (OIDC Auth + Exponential Retry + Dead-Letter Policy)
# ------------------------------------------------------------------------------
resource "google_pubsub_subscription" "scada_enrichment_push_sub" {
  name                 = "scada-enrichment-push-sub"
  topic                = google_pubsub_topic.scada_incidents.id
  ack_deadline_seconds = 60
  labels               = local.common_labels

  push_config {
    push_endpoint = "${google_cloud_run_v2_service.enrichment_worker.uri}/pubsub/push"

    oidc_token {
      service_account_email = google_service_account.pubsub_invoker_sa.email
      audience              = google_cloud_run_v2_service.enrichment_worker.uri
    }
  }

  retry_policy {
    minimum_backoff = "5s"
    maximum_backoff = "15s"
  }

  dead_letter_policy {
    dead_letter_topic     = google_pubsub_topic.scada_incidents_dlq.id
    max_delivery_attempts = 5
  }

  depends_on = [
    google_cloud_run_v2_service_iam_member.pubsub_run_invoker,
    google_service_account_iam_member.pubsub_token_creator,
    google_pubsub_topic_iam_member.pubsub_dlq_publisher,
  ]
}

# Pub/Sub Google-managed service agent: subscriber permission on push sub (required for DLQ ack/forwarding)
resource "google_pubsub_subscription_iam_member" "pubsub_dlq_subscriber" {
  subscription = google_pubsub_subscription.scada_enrichment_push_sub.id
  role         = "roles/pubsub.subscriber"
  member       = "serviceAccount:${local.pubsub_service_agent}"
}
