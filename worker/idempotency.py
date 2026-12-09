"""Deterministic event_id computation and idempotency helpers."""

from __future__ import annotations

import hashlib
import json


def canonicalize_payload(raw_text: str) -> str:
    """Return a canonical string representation for deterministic hashing.

    JSON payloads are normalized with sorted keys and compact separators so
    semantically identical JSON documents produce identical hashes regardless
    of formatting or key ordering. Plain-text logs normalize line endings and
    outer whitespace.
    """
    stripped = raw_text.strip()
    try:
        parsed = json.loads(stripped)
        if isinstance(parsed, (dict, list)):
            return json.dumps(parsed, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    except (ValueError, TypeError):
        pass
    return stripped.replace("\r\n", "\n")


def compute_event_id(raw_text: str, incident_id: str | None = None) -> str:
    """Compute a deterministic 64-character SHA-256 event_id.

    Using canonical payload content ensures both Pub/Sub at-least-once
    redeliveries and accidental duplicate file uploads map to the exact same
    event_id, preventing duplicate rows in BigQuery.
    """
    canonical = canonicalize_payload(raw_text)
    if incident_id and incident_id.strip():
        seed = f"scada-incident:{incident_id.strip().upper()}:{canonical}"
    else:
        seed = f"scada-raw:{canonical}"
    return hashlib.sha256(seed.encode("utf-8")).hexdigest()
