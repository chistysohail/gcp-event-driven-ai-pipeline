"""Vertex AI Gemini structured incident extractor with graceful deterministic fallback."""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from typing import Protocol

from pydantic import ValidationError

from worker.schemas import (
    ExtractedIncidentFields,
    ExtractionMethod,
    FaultCategory,
    RawSCADAIncident,
    SeverityLevel,
)

logger = logging.getLogger(__name__)

ASSET_ID_PATTERN = re.compile(
    r"\b(?:PUMP|COMP|TURB|GEN|VALVE|MOTOR|XFMR|BOILER|PLC|RTU|HVAC|CHILLER|CONV|FAN|TANK)-[A-Z0-9-]{2,20}\b",
    re.IGNORECASE,
)

EXTRACTION_SYSTEM_PROMPT = """You are a senior industrial SCADA reliability engineer.
Analyze the SCADA / maintenance incident log and extract structured fields matching the schema.

Rules:
- asset_id: Uppercase equipment tag (e.g., PUMP-CW-104, COMP-AIR-207), or UNKNOWN-ASSET.
- severity: One of CRITICAL, HIGH, MEDIUM, LOW.
  - CRITICAL: Safety hazard, protective trip/shutdown, bearing seizure, fire, catastrophic failure.
  - HIGH: Urgent degradation, high temp/pressure near trip, surge risk, redundant failover.
  - MEDIUM: Abnormal drift, intermittent sensor/PLC warning, scheduled maintenance required soon.
  - LOW: Informational alert, minor calibration notice, routine check.
- fault_category: THERMAL, MECHANICAL, ELECTRICAL, INSTRUMENTATION, PRESSURE_HYDRAULIC,
  CONTROL_PLC, NETWORK_SCADA, or OTHER.
- root_cause_summary: Concise 1-2 sentence technical root-cause summary grounded in the log.
- recommended_action: Concrete, actionable maintenance next step for plant technicians.
- confidence_score: Float between 0.0 and 1.0 reflecting extraction certainty.
"""


@dataclass(frozen=True)
class ExtractionResult:
    """Wrapper holding validated extracted fields plus extraction provenance."""

    fields: ExtractedIncidentFields
    extraction_method: ExtractionMethod
    model_name: str


class IncidentExtractor(Protocol):
    """Protocol for SCADA incident extractors (enables clean dependency injection in tests)."""

    def extract(self, incident: RawSCADAIncident) -> ExtractionResult: ...


class DeterministicSCADAExtractor:
    """Rule-based SCADA extractor used as graceful fallback when Vertex AI is unavailable."""

    MODEL_NAME = "deterministic-scada-rules-v1"

    def extract(self, incident: RawSCADAIncident) -> ExtractionResult:
        text = incident.raw_log
        lowered = text.lower()

        asset_id = self._extract_asset_id(incident)
        severity = self._classify_severity(lowered)
        fault_category = self._classify_fault_category(lowered)
        root_cause_summary = self._build_root_cause(asset_id, fault_category, text)
        recommended_action = self._build_recommended_action(asset_id, fault_category, severity)
        confidence_score = self._estimate_confidence(incident, asset_id, fault_category)

        fields = ExtractedIncidentFields(
            asset_id=asset_id,
            severity=severity,
            fault_category=fault_category,
            root_cause_summary=root_cause_summary,
            recommended_action=recommended_action,
            confidence_score=confidence_score,
        )
        return ExtractionResult(
            fields=fields,
            extraction_method="deterministic_fallback",
            model_name=self.MODEL_NAME,
        )

    @staticmethod
    def _extract_asset_id(incident: RawSCADAIncident) -> str:
        if incident.asset_id and len(incident.asset_id.strip()) >= 2:
            return incident.asset_id.strip().upper()
        match = ASSET_ID_PATTERN.search(incident.raw_log)
        if match:
            return match.group(0).upper()
        kv_match = re.search(r"ASSET[=:\s]+([A-Z0-9_-]{2,32})", incident.raw_log, re.IGNORECASE)
        if kv_match:
            return kv_match.group(1).upper()
        return "UNKNOWN-ASSET"

    @staticmethod
    def _classify_severity(lowered: str) -> SeverityLevel:
        critical_keywords = (
            "critical",
            "emergency",
            "protective trip",
            "automatic trip",
            "shutdown",
            "burning odor",
            "fire",
            "seizure",
            "rupture",
            "catastrophic",
        )
        high_keywords = (
            "high",
            "urgent",
            "surge",
            "overheat",
            "spiked",
            "threshold exceeded",
            "failure",
            "fault",
            "vibration",
            "drop",
        )
        medium_keywords = (
            "warning",
            "warn",
            "drift",
            "degraded",
            "intermittent",
            "fluctuated",
            "inspection required",
        )
        if any(kw in lowered for kw in critical_keywords):
            return "CRITICAL"
        if any(kw in lowered for kw in high_keywords):
            return "HIGH"
        if any(kw in lowered for kw in medium_keywords):
            return "MEDIUM"
        return "LOW"

    @staticmethod
    def _classify_fault_category(lowered: str) -> FaultCategory:
        rules: list[tuple[FaultCategory, tuple[str, ...]]] = [
            ("THERMAL", ("temperature", "thermal", "overheat", "burning", "cooling", "temp")),
            (
                "PRESSURE_HYDRAULIC",
                ("pressure", "bar", "psi", "hydraulic", "surge", "differential", "lubrication oil"),
            ),
            ("MECHANICAL", ("bearing", "vibration", "seal", "shaft", "impeller", "belt", "gear")),
            ("ELECTRICAL", ("voltage", "current", "breaker", "short circuit", "winding", "phase")),
            ("CONTROL_PLC", ("plc", "interlock", "pid", "setpoint", "actuator", "guide vanes")),
            ("INSTRUMENTATION", ("sensor", "transmitter", "calibration", "thermocouple", "gauge")),
            ("NETWORK_SCADA", ("modbus", "opc", "telemetry", "timeout", "scada link", "rtu")),
        ]
        scores: dict[FaultCategory, int] = {}
        for category, keywords in rules:
            score = sum(1 for kw in keywords if kw in lowered)
            if score > 0:
                scores[category] = score
        if not scores:
            return "OTHER"
        return max(scores, key=lambda cat: scores[cat])

    @staticmethod
    def _build_root_cause(asset_id: str, fault_category: FaultCategory, text: str) -> str:
        condensed = " ".join(text.split())
        snippet = condensed[:220] + ("..." if len(condensed) > 220 else "")
        return f"Detected {fault_category.lower()} anomaly on {asset_id}: {snippet}"

    @staticmethod
    def _build_recommended_action(
        asset_id: str,
        fault_category: FaultCategory,
        severity: SeverityLevel,
    ) -> str:
        actions: dict[FaultCategory, str] = {
            "THERMAL": (
                f"Isolate {asset_id}, verify cooling/lubrication flow, and inspect bearings "
                "and mechanical seals before restart."
            ),
            "PRESSURE_HYDRAULIC": (
                f"Inspect intake filters, relief valves, and pressure transmitters on {asset_id}; "
                "verify discharge pressure stability."
            ),
            "MECHANICAL": (
                f"Lock out {asset_id} and perform vibration analysis, bearing clearance check, "
                "and shaft alignment inspection."
            ),
            "ELECTRICAL": (
                f"De-energize {asset_id}, test insulation resistance, and inspect motor starter "
                "and breaker protection settings."
            ),
            "CONTROL_PLC": (
                f"Audit PLC ladder logic, interlock history, and actuator feedback loops "
                f"controlling {asset_id}."
            ),
            "INSTRUMENTATION": (
                f"Verify transmitter wiring and perform two-point field calibration on {asset_id} "
                "instrumentation."
            ),
            "NETWORK_SCADA": (
                f"Check industrial Ethernet/Modbus links, RTU polling timeouts, and SCADA gateway "
                f"health for {asset_id}."
            ),
            "OTHER": (
                f"Dispatch maintenance technician to inspect {asset_id} and review SCADA trends."
            ),
        }
        urgency_prefix = "IMMEDIATE LOTO: " if severity == "CRITICAL" else ""
        return f"{urgency_prefix}{actions[fault_category]}"

    @staticmethod
    def _estimate_confidence(
        incident: RawSCADAIncident,
        asset_id: str,
        fault_category: FaultCategory,
    ) -> float:
        score = 0.65
        if asset_id != "UNKNOWN-ASSET":
            score += 0.08
        if incident.alarm_code:
            score += 0.04
        if fault_category != "OTHER":
            score += 0.05
        return round(min(score, 0.85), 2)


class VertexAIGeminiExtractor:
    """Extracts structured SCADA incident fields via Vertex AI Gemini + Pydantic validation."""

    def __init__(
        self,
        project_id: str,
        region: str,
        model_name: str = "gemini-2.5-flash",
        enabled: bool = True,
        client: object | None = None,
    ) -> None:
        self.project_id = project_id
        self.region = region
        self.model_name = model_name
        self.enabled = enabled
        self._client = client
        self._fallback = DeterministicSCADAExtractor()

    def _get_client(self):
        if self._client is None:
            from google import genai

            self._client = genai.Client(
                vertexai=True,
                project=self.project_id,
                location=self.region,
            )
        return self._client

    def _build_prompt(self, incident: RawSCADAIncident) -> str:
        context_lines = [
            f"Incident ID: {incident.incident_id or 'N/A'}",
            f"Timestamp: {incident.timestamp.isoformat()}",
            f"Site ID: {incident.site_id or 'N/A'}",
            f"Asset Hint: {incident.asset_id or 'N/A'}",
            f"Alarm Code: {incident.alarm_code or 'N/A'}",
            f"Raw SCADA Log:\n{incident.raw_log}",
        ]
        return "\n".join(context_lines)

    def extract(self, incident: RawSCADAIncident) -> ExtractionResult:
        if not self.enabled or not self.project_id or self.project_id == "<YOUR_GCP_PROJECT_ID>":
            logger.info(
                "Vertex AI disabled or unconfigured; using deterministic SCADA fallback.",
                extra={"model_name": self._fallback.MODEL_NAME},
            )
            return self._fallback.extract(incident)

        try:
            from google.genai import types

            client = self._get_client()
            response = client.models.generate_content(
                model=self.model_name,
                contents=self._build_prompt(incident),
                config=types.GenerateContentConfig(
                    system_instruction=EXTRACTION_SYSTEM_PROMPT,
                    temperature=0.1,
                    response_mime_type="application/json",
                    response_schema=ExtractedIncidentFields,
                ),
            )

            raw_json = getattr(response, "text", None)
            if not raw_json:
                raise ValueError("Empty response text returned from Vertex AI Gemini")

            validated = ExtractedIncidentFields.model_validate_json(raw_json)
            return ExtractionResult(
                fields=validated,
                extraction_method="vertex_ai_gemini",
                model_name=self.model_name,
            )
        except (ValidationError, Exception) as exc:
            logger.warning(
                "Vertex AI Gemini extraction failed (%s: %s); falling back to deterministic rules.",
                type(exc).__name__,
                exc,
            )
            return self._fallback.extract(incident)
