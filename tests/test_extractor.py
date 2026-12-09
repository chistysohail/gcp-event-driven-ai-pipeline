"""Unit tests for Vertex AI Gemini extractor and deterministic fallback."""

from types import SimpleNamespace

from worker.extractor import DeterministicSCADAExtractor, VertexAIGeminiExtractor
from worker.schemas import RawSCADAIncident


class FakeGenAIClient:
    """Stub for google.genai.Client to test Gemini structured output & error fallback."""

    def __init__(self, response_text: str | None = None, error: Exception | None = None) -> None:
        self._response_text = response_text
        self._error = error
        self.calls = 0

        class _Models:
            def __init__(self, outer: FakeGenAIClient) -> None:
                self._outer = outer

            def generate_content(self, **kwargs):
                self._outer.calls += 1
                if self._outer._error:
                    raise self._outer._error
                return SimpleNamespace(text=self._outer._response_text)

        self.models = _Models(self)


def _sample_incident() -> RawSCADAIncident:
    return RawSCADAIncident(
        incident_id="SCADA-INC-2026-0042",
        site_id="PLANT-WINDSOR-01",
        asset_id="PUMP-CW-104",
        alarm_code="ALM-THERM-902",
        raw_log=(
            "CRITICAL ALARM [PUMP-CW-104]: Cooling water pump outboard bearing temperature "
            "spiked to 118.4C with 9.2 mm/s vibration. PLC-04 initiated automatic protective trip "
            "after lubrication oil pressure dropped to 0.4 bar."
        ),
    )


def test_vertex_ai_extractor_parses_valid_structured_json() -> None:
    gemini_json = """{
      "asset_id": "PUMP-CW-104",
      "severity": "CRITICAL",
      "fault_category": "THERMAL",
      "root_cause_summary": "Bearing hit 118.4C and tripped after lube oil pressure loss.",
      "recommended_action": "Perform LOTO on PUMP-CW-104 and inspect lube system and bearing.",
      "confidence_score": 0.96
    }"""
    fake_client = FakeGenAIClient(response_text=gemini_json)
    extractor = VertexAIGeminiExtractor(
        project_id="demo-project",
        region="us-central1",
        model_name="gemini-2.5-flash",
        enabled=True,
        client=fake_client,
    )

    result = extractor.extract(_sample_incident())

    assert fake_client.calls == 1
    assert result.extraction_method == "vertex_ai_gemini"
    assert result.model_name == "gemini-2.5-flash"
    assert result.fields.asset_id == "PUMP-CW-104"
    assert result.fields.severity == "CRITICAL"
    assert result.fields.fault_category == "THERMAL"
    assert result.fields.confidence_score == 0.96


def test_vertex_ai_extractor_falls_back_on_endpoint_unavailable() -> None:
    fake_client = FakeGenAIClient(error=RuntimeError("503 Vertex AI endpoint unavailable"))
    extractor = VertexAIGeminiExtractor(
        project_id="demo-project",
        region="us-central1",
        model_name="gemini-2.5-flash",
        enabled=True,
        client=fake_client,
    )

    result = extractor.extract(_sample_incident())

    assert fake_client.calls == 1
    assert result.extraction_method == "deterministic_fallback"
    assert result.model_name == DeterministicSCADAExtractor.MODEL_NAME
    assert result.fields.asset_id == "PUMP-CW-104"
    assert result.fields.severity == "CRITICAL"
    assert 0.5 <= result.fields.confidence_score <= 0.85


def test_vertex_ai_extractor_falls_back_on_invalid_llm_schema() -> None:
    bad_llm_json = """{
      "asset_id": "PUMP-CW-104",
      "severity": "INVALID_SEVERITY",
      "fault_category": "THERMAL",
      "root_cause_summary": "Overheating detected on cooling pump.",
      "recommended_action": "Inspect pump bearings immediately.",
      "confidence_score": 4.2
    }"""
    fake_client = FakeGenAIClient(response_text=bad_llm_json)
    extractor = VertexAIGeminiExtractor(
        project_id="demo-project",
        region="us-central1",
        enabled=True,
        client=fake_client,
    )

    result = extractor.extract(_sample_incident())

    assert result.extraction_method == "deterministic_fallback"
    assert result.fields.severity == "CRITICAL"


def test_deterministic_extractor_parses_plain_text_pressure_incident() -> None:
    incident = RawSCADAIncident(
        raw_log=(
            "HIGH PRESSURE DIFFERENTIAL ALERT on COMP-AIR-207. Discharge pressure fluctuated "
            "between 6.1 bar and 9.4 bar while intake filter differential reached 1.8 bar."
        )
    )
    result = DeterministicSCADAExtractor().extract(incident)
    assert result.fields.asset_id == "COMP-AIR-207"
    assert result.fields.severity == "HIGH"
    assert result.fields.fault_category == "PRESSURE_HYDRAULIC"
    assert "COMP-AIR-207" in result.fields.recommended_action
