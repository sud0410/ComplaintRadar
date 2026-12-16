-- Upsert alerts from a loaded temp table. alert_id is deterministic, so re-scoring the
-- same week with the same model version updates rows instead of duplicating them.
MERGE `${marts}.fact_alert` AS t
USING (
  SELECT
    FARM_FINGERPRINT(CONCAT(CAST(week_start AS STRING), '|', company, '|', product_group, '|',
                            alert_type, '|', model_version)) AS alert_id,
    week_start, FARM_FINGERPRINT(company) AS company_id, FARM_FINGERPRINT(product_group) AS product_id,
    company, product_group, alert_type, observed, baseline_median, baseline_mad, expected,
    product_trend_ratio, score, reason, model_version, SAFE.PARSE_JSON(params) AS params
  FROM `${marts}.${load_table}`
) AS s
ON t.alert_id = s.alert_id
WHEN MATCHED THEN UPDATE SET
  observed = s.observed, baseline_median = s.baseline_median, baseline_mad = s.baseline_mad,
  expected = s.expected, product_trend_ratio = s.product_trend_ratio, score = s.score,
  reason = s.reason, params = s.params, created_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT ROW;
