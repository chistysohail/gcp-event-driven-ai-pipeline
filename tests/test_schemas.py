"""Unit tests for strict Pydantic schema validation."""

import pytest
from pydantic import ValidationError

from worker.schemas import (
    ExtractedIncidentFields,
    PubSubPushEnvelope,
    RawSCADAIncident,
)


def test_extracted_incident_fields_valid_and_normalizes_asset_id() -> None:
    fields = ExtractedIncidentFields(
        asset_id="  pump-cw-104 ",
        severity="CRITICAL",
        fault_category="THERMAL",
        root_cause_summary="Cooling pump outboard bearing overheated following lube oil drop.",
        recommended_action="Lock out pump immediately and inspect bearing and mechanical seal.",
        confidence_score=0.94,
    )
    assert fields.asset_id == "PUMP-CW-104"
    assert fields.severity == "CRITICAL"
    assert fields.confidence_score == 0.94


@pytest.mark.parametrize(
    "bad_kwargs",
    [
        {"severity": "EXTREME"},
        {"fault_category": "UNKNOWN_TYPE"},
        {"confidence_score": 1.25},
        {"confidence_score": -0.1},
        {"asset_id": "A"},
        {"root_cause_summary": "short"},
        {"unexpected_extra_field": "forbid_me"},
    ],
)
def test_extracted_incident_fields_rejects_invalid_values(bad_kwargs: dict) -> None:
    base = {
        "asset_id": "PUMP-CW-104",
        "severity": "HIGH",
        "fault_category": "MECHANICAL",
        "root_cause_summary": "Bearing vibration spiked above alert limit on cooling pump.",
        "recommended_action": "Schedule immediate vibration analysis and bearing check.",
        "confidence_score": 0.88,
    }
    base.update(bad_kwargs)
    with pytest.raises(ValidationError):
        ExtractedIncidentFields.model_validate(base)


def test_raw_scada_incident_rejects_short_or_blank_log() -> None:
    with pytest.raises(ValidationError):
        RawSCADAIncident(raw_log="   tiny  ")


def test_pubsub_push_envelope_parses_camel_case_fields() -> None:
    envelope = PubSubPushEnvelope.model_validate(
        {
            "message": {
                "data": "eyJ0ZXN0IjogMX0=",
                "attributes": {"eventType": "OBJECT_FINALIZE"},
                "messageId": "msg-12345",
                "publishTime": "2026-12-09T06:15:00Z",
            },
            "subscription": "projects/demo/subscriptions/scada-enrichment-push-sub",
            "deliveryAttempt": 2,
        }
    )
    assert envelope.message.message_id == "msg-12345"
    assert envelope.delivery_attempt == 2
