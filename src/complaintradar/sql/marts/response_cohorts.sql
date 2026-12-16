-- Share of each sent-week cohort still "In progress" @age_days after being sent.
-- A complaint counts only if a status-history row covers that moment, i.e. we really
-- observed its state then. Complaints first seen already closed (bulk backfill) drop out.
-- Params: @run_date DATE, @age_days INT64
DELETE FROM `${marts}.agg_response_cohort_week` WHERE age_days = @age_days;

INSERT INTO `${marts}.agg_response_cohort_week`
SELECT
  DATE_TRUNC(f.date_sent, ISOWEEK) AS cohort_week,
  f.company_id,
  f.product_id,
  @age_days AS age_days,
  COUNT(*) AS n_observable,
  COUNTIF(h.company_response = 'In progress') AS n_open_at_age,
  CURRENT_TIMESTAMP() AS computed_at
FROM `${marts}.fact_complaint` AS f
JOIN `${marts}.complaint_status_history` AS h
  ON h.complaint_id = f.complaint_id
 AND TIMESTAMP(DATE_ADD(f.date_sent, INTERVAL @age_days DAY)) >= h.valid_from
 AND (h.valid_to IS NULL OR TIMESTAMP(DATE_ADD(f.date_sent, INTERVAL @age_days DAY)) < h.valid_to)
WHERE f.date_received >= DATE_SUB(@run_date, INTERVAL 400 DAY)
  AND DATE_ADD(f.date_sent, INTERVAL @age_days DAY) <= @run_date
GROUP BY cohort_week, company_id, product_id;
