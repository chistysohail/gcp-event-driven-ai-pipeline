"""Application configuration via Pydantic Settings."""

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime settings for the Cloud Run SCADA enrichment worker."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    gcp_project_id: str = "<YOUR_GCP_PROJECT_ID>"
    gcp_region: str = "us-central1"
    bigquery_dataset: str = "scada_analytics"
    bigquery_table: str = "enriched_incidents"
    vertex_ai_model: str = "gemini-2.5-flash"
    vertex_ai_enabled: bool = True
    log_level: str = "INFO"

    @property
    def full_bq_table_id(self) -> str:
        return f"{self.gcp_project_id}.{self.bigquery_dataset}.{self.bigquery_table}"


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached runtime settings."""
    return Settings()
