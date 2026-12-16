-- Ingest one batch (one backfill month, or the daily API window) atomically:
--   1. normalise + hash the batch, dedupe within it
--   2. keep only rows that are new or whose hash differs from staging (change detection)
--   3. append those rows to raw
--   4. close/open status-history rows for status changes
--   5. MERGE them into staging (typed, seed-mapped)
--   6. (daily only, guarded) mark complaints missing from a complete window as removed
-- One transaction: a failure anywhere leaves raw, history and staging untouched, so a
-- retry can never append raw rows twice. Re-running a batch finds equal hashes -> no-op.
--
-- Template vars: ${raw} ${staging} ${marts} ${load_table}
-- Params: @batch_id STRING, @source STRING, @prune_start DATE, @prune_end DATE,
--         @detect_removals BOOL, @window_start DATE, @window_end DATE
BEGIN
  BEGIN TRANSACTION;

  CREATE TEMP TABLE batch AS
  SELECT
    l.*,
    SAFE.PARSE_DATE('%F', SUBSTR(l.date_received, 1, 10)) AS d_received,
    SAFE.PARSE_DATE('%F', SUBSTR(l.date_sent_to_company, 1, 10)) AS d_sent,
    FARM_FINGERPRINT(TO_JSON_STRING(STRUCT(
      l.complaint_id, SUBSTR(l.date_received, 1, 10) AS date_received, l.product, l.sub_product,
      l.issue, l.sub_issue, l.company_public_response, l.company, l.state, l.zip_code, l.tags,
      l.submitted_via, SUBSTR(l.date_sent_to_company, 1, 10) AS date_sent_to_company,
      l.company_response, l.timely
    ))) AS row_hash
  FROM `${raw}.${load_table}` AS l
  WHERE SAFE_CAST(l.complaint_id AS INT64) IS NOT NULL
  QUALIFY ROW_NUMBER() OVER (PARTITION BY l.complaint_id ORDER BY l.date_received DESC) = 1;

  CREATE TEMP TABLE changed AS
  SELECT
    b.*,
    s.complaint_id IS NULL AS is_new,
    s.company_response AS prev_company_response,
    s.company_public_response AS prev_company_public_response,
    s.timely AS prev_timely
  FROM batch AS b
  LEFT JOIN `${staging}.complaints` AS s
    ON s.complaint_id = SAFE_CAST(b.complaint_id AS INT64)
   AND s.date_received BETWEEN @prune_start AND @prune_end      -- partition pruning
  WHERE s.complaint_id IS NULL OR s.row_hash != b.row_hash OR s.is_removed;

  INSERT INTO `${raw}.complaints`
    (complaint_id, date_received, product, sub_product, issue, sub_issue, company_public_response,
     company, state, zip_code, tags, submitted_via, date_sent_to_company, company_response, timely,
     source, batch_id, loaded_at, row_hash)
  SELECT complaint_id, date_received, product, sub_product, issue, sub_issue, company_public_response,
         company, state, zip_code, tags, submitted_via, date_sent_to_company, company_response, timely,
         @source, @batch_id, CURRENT_TIMESTAMP(), row_hash
  FROM changed;

  -- Status history. Seeded only with what we actually observe: every complaint first seen
  -- via the daily API, plus complaints still open when the backfill saw them. A complaint
  -- already closed in the bulk file has no observable history.
  UPDATE `${marts}.complaint_status_history` AS h
  SET valid_to = CURRENT_TIMESTAMP(), is_current = FALSE
  FROM changed AS c
  WHERE h.complaint_id = SAFE_CAST(c.complaint_id AS INT64)
    AND h.is_current
    AND NOT c.is_new
    AND (h.company_response IS DISTINCT FROM c.company_response
         OR h.company_public_response IS DISTINCT FROM c.company_public_response
         OR h.timely IS DISTINCT FROM (c.timely = 'Yes'));

  INSERT INTO `${marts}.complaint_status_history`
    (complaint_id, company_response, company_public_response, timely, valid_from, valid_to, is_current, batch_id)
  SELECT SAFE_CAST(complaint_id AS INT64), company_response, company_public_response, timely = 'Yes',
         CURRENT_TIMESTAMP(), NULL, TRUE, @batch_id
  FROM changed
  WHERE (is_new AND (@source = 'api' OR company_response = 'In progress'))
     OR (NOT is_new AND (prev_company_response IS DISTINCT FROM company_response
                         OR prev_company_public_response IS DISTINCT FROM company_public_response
                         OR prev_timely IS DISTINCT FROM (timely = 'Yes')));

  MERGE `${staging}.complaints` AS t
  USING (
    SELECT
      SAFE_CAST(c.complaint_id AS INT64) AS complaint_id,
      c.d_received AS date_received,
      c.d_sent AS date_sent,
      c.product AS product_raw,
      c.sub_product,
      COALESCE(pe.product_group, pd.product_group, 'Unmapped') AS product_group,
      FARM_FINGERPRINT(COALESCE(pe.product_group, pd.product_group, 'Unmapped')) AS product_id,
      c.issue, c.sub_issue,
      c.company AS company_raw,
      COALESCE(cm.company, c.company) AS company,
      FARM_FINGERPRINT(COALESCE(cm.company, c.company)) AS company_id,
      c.state, c.zip_code, c.submitted_via, c.company_response, c.company_public_response,
      c.timely = 'Yes' AS timely,
      REGEXP_CONTAINS(IFNULL(c.tags, ''), r'Older American') AS tag_older_american,
      REGEXP_CONTAINS(IFNULL(c.tags, ''), r'Servicemember') AS tag_servicemember,
      IFNULL(c.d_sent < c.d_received, FALSE) AS has_date_anomaly,
      c.row_hash
    FROM changed AS c
    LEFT JOIN `${staging}.seed_product_map` AS pe
      ON pe.product = c.product AND pe.sub_product = IFNULL(c.sub_product, '')
    LEFT JOIN `${staging}.seed_product_map` AS pd
      ON pd.product = c.product AND pd.sub_product = '*'
    LEFT JOIN `${staging}.seed_company_name_map` AS cm
      ON cm.company_raw = c.company
    WHERE c.d_received IS NOT NULL
  ) AS s
  ON t.complaint_id = s.complaint_id
 AND t.date_received BETWEEN @prune_start AND @prune_end
  WHEN MATCHED THEN UPDATE SET
    date_received = s.date_received, date_sent = s.date_sent, product_raw = s.product_raw,
    sub_product = s.sub_product, product_group = s.product_group, product_id = s.product_id,
    issue = s.issue, sub_issue = s.sub_issue, company_raw = s.company_raw, company = s.company,
    company_id = s.company_id, state = s.state, zip_code = s.zip_code, submitted_via = s.submitted_via,
    company_response = s.company_response, company_public_response = s.company_public_response,
    timely = s.timely, tag_older_american = s.tag_older_american, tag_servicemember = s.tag_servicemember,
    has_date_anomaly = s.has_date_anomaly, row_hash = s.row_hash,
    last_changed_at = CURRENT_TIMESTAMP(), is_removed = FALSE
  WHEN NOT MATCHED THEN INSERT (
    complaint_id, date_received, date_sent, product_raw, sub_product, product_group, product_id, issue,
    sub_issue, company_raw, company, company_id, state, zip_code, submitted_via, company_response,
    company_public_response, timely, tag_older_american, tag_servicemember, has_date_anomaly, row_hash,
    first_seen_at, last_changed_at, is_removed)
  VALUES (
    s.complaint_id, s.date_received, s.date_sent, s.product_raw, s.sub_product, s.product_group,
    s.product_id, s.issue, s.sub_issue, s.company_raw, s.company, s.company_id, s.state, s.zip_code,
    s.submitted_via, s.company_response, s.company_public_response, s.timely, s.tag_older_american,
    s.tag_servicemember, s.has_date_anomaly, s.row_hash, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP(), FALSE);

  -- Removals: only when the caller verified the window is complete (guard in ingest.py),
  -- otherwise a partial extract would "remove" thousands of live complaints.
  UPDATE `${staging}.complaints` AS t
  SET is_removed = TRUE, last_changed_at = CURRENT_TIMESTAMP()
  WHERE @detect_removals
    AND t.date_received BETWEEN @window_start AND @window_end
    AND NOT t.is_removed
    AND t.complaint_id NOT IN (SELECT SAFE_CAST(complaint_id AS INT64) FROM batch);

  COMMIT TRANSACTION;
EXCEPTION WHEN ERROR THEN
  ROLLBACK TRANSACTION;
  RAISE USING MESSAGE = @@error.message;
END;

SELECT
  (SELECT COUNT(*) FROM batch) AS rows_in,
  (SELECT COUNTIF(is_new) FROM changed) AS rows_new,
  (SELECT COUNTIF(NOT is_new) FROM changed) AS rows_changed;
