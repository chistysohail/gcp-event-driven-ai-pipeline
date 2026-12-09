-- Reference SQL for BigQuery view: scada_analytics.v_severity_fault_summary
-- Provisioned via Terraform (google_bigquery_table.severity_fault_view)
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
FROM `<YOUR_GCP_PROJECT_ID>.scada_analytics.enriched_incidents`
GROUP BY
  incident_date,
  severity,
  fault_category
ORDER BY
  incident_date DESC,
  incident_count DESC;
