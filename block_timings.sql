-- CERRA block and stage timing report.
-- Marco Miani - The Cyprus Institute - 2026
-- Incomplete blocks may have a start timestamp and no elapsed total yet.
-- Wall time from the recorded block start through cleanup.
SELECT id, start_date, end_date, status, slurm_job_id,
       started_at, completed_at,
       completed_at - started_at AS block_elapsed
FROM blocks
ORDER BY start_date;

-- Stage history, including retries and failures recorded by the worker.
SELECT block_id, slurm_job_id, attempt, step, status,
       started_at, completed_at,
       round(duration_seconds::numeric, 1) AS elapsed_seconds
FROM pipeline_events
ORDER BY block_id, started_at, id;
