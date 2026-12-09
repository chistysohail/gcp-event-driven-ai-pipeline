variable "project_id" {
  description = "GCP project ID for all provisioned resources (pass via -var or terraform.tfvars; never hardcode real IDs)."
  type        = string
}

variable "region" {
  description = "Primary GCP region for Cloud Run, GCS, and Artifact Registry."
  type        = string
  default     = "us-central1"
}

variable "bigquery_location" {
  description = "BigQuery dataset location."
  type        = string
  default     = "US"
}

variable "environment" {
  description = "Deployment environment label."
  type        = string
  default     = "dev"
}

variable "artifact_repo_id" {
  description = "Artifact Registry Docker repository ID."
  type        = string
  default     = "scada-pipeline"
}

variable "worker_image" {
  description = "Optional explicit container image URI for the Cloud Run worker. Defaults to Artifact Registry image."
  type        = string
  default     = ""
}

variable "vertex_ai_model" {
  description = "Vertex AI Gemini model name used for structured SCADA incident extraction."
  type        = string
  default     = "gemini-2.5-flash"
}

variable "vertex_ai_enabled" {
  description = "Toggle Vertex AI Gemini extraction (worker gracefully falls back to deterministic rules if disabled or unavailable)."
  type        = bool
  default     = true
}

variable "max_instance_count" {
  description = "Cost guardrail: maximum Cloud Run worker instances (strictly capped at 2)."
  type        = number
  default     = 2

  validation {
    condition     = var.max_instance_count >= 1 && var.max_instance_count <= 2
    error_message = "Cost guardrail: max_instance_count must be between 1 and 2."
  }
}
