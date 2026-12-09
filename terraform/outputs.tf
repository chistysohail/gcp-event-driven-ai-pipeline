output "raw_incidents_bucket" {
  description = "Cloud Storage bucket receiving raw SCADA incident JSON/text logs."
  value       = google_storage_bucket.raw_incidents.name
}

output "pubsub_topic" {
  description = "Primary Pub/Sub topic triggered by GCS notifications."
  value       = google_pubsub_topic.scada_incidents.name
}

output "pubsub_push_subscription" {
  description = "Pub/Sub push subscription delivering events to the private Cloud Run worker."
  value       = google_pubsub_subscription.scada_enrichment_push_sub.name
}

output "pubsub_dlq_topic" {
  description = "Dead-letter Pub/Sub topic for malformed/poison-pill payloads."
  value       = google_pubsub_topic.scada_incidents_dlq.name
}

output "pubsub_dlq_subscription" {
  description = "Pull subscription attached to the DLQ topic for inspection and replay."
  value       = google_pubsub_subscription.scada_incidents_dlq_sub.name
}

output "cloud_run_worker_url" {
  description = "Private IAM-authenticated Cloud Run worker endpoint URL."
  value       = google_cloud_run_v2_service.enrichment_worker.uri
}

output "artifact_registry_repo" {
  description = "Artifact Registry Docker repository path."
  value       = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.docker_repo.repository_id}"
}

output "bigquery_table" {
  description = "Fully-qualified BigQuery destination table."
  value       = "${var.project_id}.${google_bigquery_dataset.scada_analytics.dataset_id}.${google_bigquery_table.enriched_incidents.table_id}"
}

output "bigquery_summary_view" {
  description = "Fully-qualified BigQuery severity/fault aggregation view."
  value       = "${var.project_id}.${google_bigquery_dataset.scada_analytics.dataset_id}.${google_bigquery_table.severity_fault_view.table_id}"
}

output "worker_service_account" {
  description = "Least-privilege Cloud Run worker service account email."
  value       = google_service_account.worker_sa.email
}

output "pubsub_invoker_service_account" {
  description = "Dedicated Pub/Sub push invoker service account email."
  value       = google_service_account.pubsub_invoker_sa.email
}
