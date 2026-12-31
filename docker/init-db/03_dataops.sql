CREATE SCHEMA IF NOT EXISTS gold;

-- The collector marks live messages active. Backfills and demo rows have
-- artificial delays and must not distort the streaming measurements.
CREATE OR REPLACE VIEW gold.aq_daily_stream AS
SELECT processed_at::date AS day, COUNT(*) AS inserted_rows,
       COUNT(*) FILTER (WHERE is_anomaly) AS anomalies,
       ROUND(AVG(EXTRACT(EPOCH FROM (processed_at - timestamp)))::numeric, 2) AS avg_latency_s,
       ROUND((PERCENTILE_CONT(0.95) WITHIN GROUP (
           ORDER BY EXTRACT(EPOCH FROM (processed_at - timestamp))
       ))::numeric, 2) AS p95_latency_s
FROM public.air_quality_measurements
WHERE status = 'active' AND processed_at IS NOT NULL
GROUP BY 1;
