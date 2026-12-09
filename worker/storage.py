"""Cloud Storage object fetcher abstraction."""

from __future__ import annotations

from typing import Protocol


class ObjectStorageClient(Protocol):
    """Protocol for fetching raw SCADA incident payloads from GCS."""

    def download_text(self, bucket_name: str, object_name: str) -> str: ...


class GCSObjectStorageClient:
    """Real Google Cloud Storage client."""

    def __init__(self, project_id: str | None = None) -> None:
        from google.cloud import storage

        self._client = storage.Client(project=project_id)

    def download_text(self, bucket_name: str, object_name: str) -> str:
        bucket = self._client.bucket(bucket_name)
        blob = bucket.blob(object_name)
        raw_bytes = blob.download_as_bytes()
        return raw_bytes.decode("utf-8")
