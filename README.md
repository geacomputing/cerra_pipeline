# CERRA hourly processing

The dispatcher reads PostgreSQL and submits one month at a time. Each completed run produces a compressed hourly NetCDF on CERRA's native 5.5 km Lambert grid. Source GRIBs stay in the block directory by default.

## Operator guide

All pipeline settings, including CDS request limits, live in [config.json](config.json). The period is used only when registering dates. The dispatcher never populates the queue on its own.

| Task | Command on front02 |
| --- | --- |
| Preview configured dates | `python pipeline_python/initialize_blocks.py` |
| Add nonoverlapping dates | `python pipeline_python/initialize_blocks.py --apply` |
| Preview next Slurm submission | `./dispatch.sh --dry-run` |
| Resume automatic scheduling | `systemctl --user start cerra-dispatch.timer` |
| Pause new submissions | `systemctl --user stop cerra-dispatch.timer` |
| Read recent dispatcher output | `tail logs/dispatcher_systemd.log` |

Activate the configured Conda environment for Python commands. The Slurm script loads CDO and ecCodes. Keep CDS credentials in ~/.cdsapirc and PostgreSQL credentials in ~/.pgpass. PostgreSQL environment variables override the database connection defaults. The installed timer runs dispatch.sh with --apply. Pausing leaves an existing job running.

The Telegram command /start shows scheduling, coverage and waiting dates. /status adds live details. Use /transfers for download speed, /errors for recent failures and /dispatch_status to inspect the timer. /dispatch_stop and /dispatch_start control new submissions.

## Retry behavior

A database lock and Slurm queue check prevent duplicate workers. The dispatcher selects eligible unfinished work with the fewest attempts, then earliest date. A failed worker returns its month to PENDING for the next eligible tick after the configured delay. There is no attempt limit. A killed job can leave its last stage recorded. Once Slurm and the worker lock are clear, that run is eligible again. COMPLETED and manually BLOCKED rows are excluded.

The worker rechecks local GRIBs and resumes partial transfers when the remote asset identity matches. After three stalled download attempts it requests a fresh asset. Processing starts again from verified GRIBs. Failed data checks stop publication. Repeated deterministic failures require inspection of logs/cerra_JOBID.out and .err. Pause scheduling before investigating or changing configuration. Watch available disk space because retained source data accumulates.

## Scientific checks

1. Check each original message against the requested variable, cycle, lead, valid time and accumulation origin. Reject missing, duplicate and unexpected records. Check the native grid and stress basis.
2. Crop each product in a single CDO operation, preserving its shared time axis. Sort all fields together. The historical database stage INTERPOLATING now means native cropping.
3. For this CERRA single-level product, treat tisnmf as grid X and tisemf as grid Y, then rotate to geographical east and north. This empirical component convention was tested against wind. It must be rechecked if the provider changes encoding. Version 2 files record the order and basis.
4. Use analyses at three-hour boundaries and forecast leads 1 and 2 in between. Difference accumulations within cycles and divide by 3600. Midnight uses the previous day's 21 UTC cycle. Rates describe the preceding hour.
5. Check source GRIB and cropped NetCDF units before converting accumulations to hourly rates; never silently relabel a different physical unit. Output metadata explicitly distinguishes instantaneous states from hourly mean rates at the UTC interval end. Check every output value for finiteness, all field units, dimensions, coordinates, UTC hours, and state variable bounds. Compare all 16 fields at every hour and every point of the cropped grid against the original raw GRIB. Byte offsets are indexed during inventory and the comparison reads at most one day per output variable (two for stress), not the complete month. It incurs additional raw GRIB decoding and I/O; actual elapsed time and peak RAM must be measured on Slurm. The reference derives local orientation from neighboring spherical grid points and differences raw stress before rotating.
6. In the Mediterranean control region (33–34°N, 20–34.5°E), require at least 100 point-hours with hourly endpoint mean wind speed ≥5 m/s and stress magnitude >0.01 N/m². At least 95% must agree within 20°. This regional check needs revisiting for a new domain. It does not validate the receiving model's boundary sign.
7. Before publication, validate the headers, grid, units, hourly timestamps and interval conventions of any already archived adjacent block; reject overlapping date ranges. Missing neighboring blocks are allowed and checked when they are produced. Older adjacent files may pass with the original interval-end convention if no contradictory time method is present. If an archive declares an incompatible method (e.g. time: sum for a rate), investigate/reprocess it; files are never silently modified. Copy through a temporary archive, compare SHA-256, publish atomically and recheck before cleanup. Keep source GRIBs unless execution.delete_grib_after_validation explicitly enables deletion. INVALIDATED directories are outside the queue.

## Local checks

With the configured environment and CDO module active, run `python -m unittest discover -s pipeline_python`, `(cd webvisualizer && python manage.py test)`, and `~/venvs/cerra-telegram/bin/python -m unittest discover -s telegram_controller`. Tests use local fixtures and mocked Telegram calls.

## File log rotation

On front02, install both files from systemd/ in ~/.config/systemd/user/, run `systemctl --user daemon-reload` and enable `systemctl --user enable --now cerra-logrotate.timer`. The timer checks every 30 seconds. Nonempty PostgreSQL, dispatcher, Telegram and Slurm output/error logs rotate at 200,000 bytes or two hours from first observed content, whichever comes first. Five compressed copies per filename are retained. Empty files are skipped. The timer runs independently of downloads.

The host logrotate utility uses copytruncate to keep active writers attached. A write during the brief copy/truncate interval could be lost. Slurm must use append mode. The check interval allows short overshoots. System journals and archived diagnostics are outside this policy.

## Memory report

The pipeline maintains one compact `logs/memory_report.json` with monthly block IDs, dates and job attempts. For each attempt it records the requested RAM and observed peak in MiB, measurement method, UTC observation time and outcome. When available, the Linux Slurm job cgroup's peak includes the job's processes, including CDO, and memory charged by the kernel (which may include file cache). Otherwise it records a sampled cgroup value or the summed RSS of the pipeline process tree, explicitly labelled. The latter is an estimate, may count shared pages more than once, and does not include unrelated Slurm steps. The report is atomically updated on a new peak; an abruptly killed/OOM job may retain status running and its last observation rather than the final peak. No new dependencies, database changes or launch options are required. The report is not rotated by the existing log rotation. Schema version 2 identifies each block by the combination `block_id:start_date:end_date`, not by database ID alone: a database reset can therefore reuse an ID without mixing different months. Existing valid version 1 reports are migrated atomically on the next write, preserving all recorded attempts and peaks. Already-misattributed attempts cannot be reconstructed from version 1 alone. Malformed or unknown reports are left untouched with a warning; monitoring is skipped, but scientific processing continues.
