-- Airflow 2.9 metadata. A mapped task has one row per map_index.
CREATE OR REPLACE VIEW public.aq_task_metrics AS
SELECT dag_id, run_id, task_id, map_index, state, start_date, end_date, duration,
       try_number, GREATEST(try_number - 1, 0) AS retries
FROM public.task_instance;

CREATE OR REPLACE VIEW public.aq_run_metrics AS
SELECT r.dag_id, r.run_id, r.state, r.start_date, r.end_date,
       EXTRACT(EPOCH FROM (r.end_date - r.start_date)) AS duration_s,
       COALESCE(t.retries, 0) AS retries
FROM public.dag_run r
LEFT JOIN (
    SELECT dag_id, run_id, SUM(retries) AS retries
    FROM public.aq_task_metrics GROUP BY dag_id, run_id
) t USING (dag_id, run_id);

-- Exclude queued and running DAGs from both denominators.
CREATE OR REPLACE VIEW public.aq_daily_runs AS
SELECT (start_date AT TIME ZONE 'UTC')::date AS day, dag_id,
       COUNT(*) AS finished, SUM(retries) AS retries,
       ROUND(100.0 * COUNT(*) FILTER (WHERE state = 'success') / COUNT(*), 2) AS success_pct,
       ROUND(100.0 * COUNT(*) FILTER (WHERE state = 'failed') / COUNT(*), 2) AS failure_pct
FROM public.aq_run_metrics
WHERE state IN ('success', 'failed') AND start_date IS NOT NULL
GROUP BY 1, 2;
