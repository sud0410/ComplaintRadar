-- Phase 3 storage gate: logical vs physical bytes, including billed time-travel and
-- fail-safe bytes (charged under physical billing). Compare the total with 10 GiB.
SELECT
  table_schema,
  table_name,
  total_rows,
  ROUND(total_logical_bytes / POW(1024, 3), 3) AS logical_gib,
  ROUND(active_physical_bytes / POW(1024, 3), 3) AS active_physical_gib,
  ROUND(long_term_physical_bytes / POW(1024, 3), 3) AS long_term_physical_gib,
  ROUND(time_travel_physical_bytes / POW(1024, 3), 3) AS time_travel_gib,
  ROUND(fail_safe_physical_bytes / POW(1024, 3), 3) AS fail_safe_gib
FROM `${project}.region-${location_lower}.INFORMATION_SCHEMA.TABLE_STORAGE`
WHERE table_schema IN ('${raw_name}', '${staging_name}', '${marts_name}', '${ops_name}')
ORDER BY total_logical_bytes DESC;
