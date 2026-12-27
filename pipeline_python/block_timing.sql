-- Lateral query for block b. CDS wait and transfer events overlap the download.
SELECT COUNT(*) FILTER (WHERE e.step='CDS_ERROR' AND e.status='FAILED') AS cds_failures,
       SUM(e.duration_seconds) FILTER (WHERE e.step<>'CDS_ERROR' AND e.status='COMPLETED') AS stage_seconds,
       SUM(e.duration_seconds) FILTER (WHERE e.step<>'CDS_ERROR' AND e.status='FAILED') AS failed_stage_seconds,
       EXTRACT(EPOCH FROM NOW() - MAX(e.started_at) FILTER (
           WHERE e.status IN ('STARTED','RUNNING') AND e.completed_at IS NULL
             AND e.step=b.status AND e.slurm_job_id=b.slurm_job_id
       ))::bigint AS open_step_seconds
FROM pipeline_events e
WHERE e.block_id=b.id
  AND e.step IN ('DOWNLOADING_ANALYSIS','DOWNLOADING_FORECAST',
    'DOWNLOADING_PREVIOUS_FORECAST','VALIDATING_GRIB','INTERPOLATING',
    'MERGING','VALIDATING_NETCDF','ARCHIVING','CLEANING','CDS_ERROR')
