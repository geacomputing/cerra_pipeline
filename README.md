# CERRA · Hourly atmospheric forcing

**The Cyprus Institute** · Marco Miani · 2026

[Run the pipeline](#run-the-pipeline) · [Field guide](#field-guide) · [Validation](#validation-before-publication) · [Telegram](telegram_controller/README.md) · [Web monitor](webvisualizer/README.md)

This pipeline turns CERRA single-level reanalysis into monthly NetCDF files for the eastern Mediterranean. It combines three-hourly analyses with short forecasts to produce **16 hourly fields on the native 5.5 km Lambert grid**.

| Setting | Current configuration |
| --- | --- |
| Requested area | 19.5–37° E, 30.5–37.5° N |
| Coordinates | Projected `x` and `y` in metres, with two-dimensional `lon` and `lat` |
| Output | Compressed NetCDF4, float32, dimensions `(time, y, x)` |
| Example | `cerra_20260401_20260430.nc` contains 720 UTC hours |
| Source retention | GRIB files stay in the block directory by default |

## Run the pipeline

On `front02`, start in the repository root with the [Conda environment](environment.yml) active. The deployment uses PostgreSQL, Slurm, CDO, ecCodes and a systemd user timer. Keep CDS credentials in `~/.cdsapirc` and PostgreSQL credentials in `~/.pgpass`. Standard PostgreSQL environment variables override the [configuration](config.json).

**PostgreSQL holds the live queue.** The `period` in `config.json` supplies dates for the registration command. Editing the file alone leaves the queue unchanged.

### Preview first

```bash
python pipeline_python/initialize_blocks.py
./dispatch.sh --dry-run
```

The first command prints configured dates. The second previews the next eligible database run, which can differ from the configured dates.

| Task | Shell | Telegram |
| --- | --- | --- |
| Inspect the schedule | `systemctl --user list-timers cerra-dispatch.timer` | `/dispatch_status` |
| Register dates | `python pipeline_python/initialize_blocks.py --apply` | `/add 2026-04` |
| Check work | `./count_blocks.sh` | `/queue` |
| Pause new submissions | `systemctl --user stop cerra-dispatch.timer` | `/dispatch_stop` |
| Resume submissions | `systemctl --user start cerra-dispatch.timer` | `/dispatch_start` |

Pausing leaves running jobs alone. When the timer is active, confirmed changes can take effect at the next check. See [Manage months](telegram_controller/README.md#manage-months) for withdrawal and reprocessing.

## From request to archive

```mermaid
flowchart TD
    A[PostgreSQL queue] --> B[Dispatcher selects one eligible run]
    B --> C[Slurm worker retrieves and verifies GRIBs]
    C --> D[Crop each product and rotate stress]
    D --> E[Assemble UTC hours and calculate hourly rates]
    E --> F{Scientific checks pass?}
    F -->|Yes| G[Verify archive copy and publish]
    G --> H[Verify checksum and clean staging files]
    F -->|No| I[Record failure and wait for retry]
    I --> A
```

The [dispatcher](pipeline_python/dispatcher.py) checks Slurm and PostgreSQL locks to prevent duplicate workers. It prefers the fewest attempts, then the earliest date. The [Slurm script](pipeline.slurm) starts the [worker](pipeline_python/pipeline.py) for one block.

Each product is cropped in one operation. All its variables share a time axis and are sorted together, so out-of-order forecast cycles cannot separate stress from the other fields. The database retains the historical stage name `INTERPOLATING` for this native crop. Edge cells can extend beyond the requested bounds.

## Field guide

| NetCDF variables | Meaning | Units |
| --- | --- | --- |
| `si10`, `wdir10` | 10 m wind speed and direction **from** true north, clockwise | m/s, degrees |
| `t2m`, `skt` | 2 m air and skin temperatures | K |
| `r2`, `sp` | 2 m relative humidity and surface pressure | %, Pa |
| `ssrd`, `strd` | Downward shortwave and longwave radiation | W/m² |
| `ssr`, `str` | Net shortwave and longwave radiation | W/m² |
| `slhf`, `sshf` | Latent and sensible heat fluxes | W/m² |
| `ewss`, `nsss` | Geographic eastward and northward stress | N/m² |
| `tp`, `eva` | Precipitation and evaporation rates | kg/m²/s |

### Reading a timestamp

The six instantaneous fields use analyses at 00, 03, 06 UTC and subsequent three-hour boundaries. Forecast leads +1 and +2 fill the gaps. The other ten fields are means over the **hour ending at the timestamp**.

| UTC label | Instantaneous fields | Hourly rate from cumulative forecast values |
| --- | --- | --- |
| 00:00 | 00 UTC analysis | Previous day's 21 UTC cycle, `(A3 − A2) / 3600` |
| 01:00 | 00 UTC forecast +1 | `A1 / 3600` |
| 02:00 | 00 UTC forecast +2 | `(A2 − A1) / 3600` |
| 03:00 | 03 UTC analysis | `(A3 − A2) / 3600` from the 00 UTC cycle |

### Stress convention

Version 2 uses `tisnmf` as native X and `tisemf` as native Y before rotating to geographic east and north. This is an empirical correction for the tested CERRA single-level product. Recheck it if the provider changes the encoding. The [rotation code](pipeline_python/cerra_stress.py) records the version, component order and basis in the file.

> **For ocean modelling** — Check the receiving model's boundary-flux signs and grid orientation separately. The wind comparison checks the geographic vector direction.

## Validation before publication

| Scope | Checks |
| --- | --- |
| Every GRIB message | Variable, cycle, lead, valid time, accumulation origin, inventory completeness, duplicates and grid consistency |
| Every output field | Units, dimensions, coordinates, hourly coverage, finite values and physical bounds for state variables |
| All 16 variables, every hour | Independent comparison with raw GRIB at every cropped grid point. The reference derives orientation from neighbouring grid points and differences raw stress before rotating. |
| Open-water direction | At least 100 qualifying point-hours in 33–34° N, 20–34.5° E. At least 95% must agree within 20° for mean wind speed ≥5 m/s and stress magnitude >0.01 N/m². |
| Source units and time | Check GRIB and cropped NetCDF units before conversion. Distinguish instantaneous states from hourly means ending at the UTC timestamp. |
| Adjacent archives | Reject overlaps and check neighbouring grids, units, timestamps and interval conventions. Older files may omit interval metadata if nothing contradicts the expected convention. Missing neighbours are checked when published. |
| Archive | SHA-256 verification before atomic publication and again before cleanup |

The full-grid comparison indexes GRIB byte offsets during inventory and reads daily output slices, pairing stress components. Allow for additional decoding and I/O.

The [scientific checks](pipeline_python/scientific_checks.py) use a regional control area. Review it before changing the domain. During [reprocessing](pipeline_python/validate_cerra.py), the previous file remains available until its replacement passes validation. A database recording failure triggers restoration of the previous file.

## Retries and troubleshooting

The timer retries unfinished work without an attempt limit. Failed workers return to `PENDING` after a configured delay. An interrupted job may still display its last stage until Slurm and the worker lock are clear. `COMPLETED` and `BLOCKED` rows are excluded.

| Symptom | First check |
| --- | --- |
| No new job | Inspect the timer, `squeue -u "$USER"` and `./dispatch.sh --dry-run`. |
| Transfer stopped | Check `/transfers` and free space. Matching partial files can resume. Three stalled attempts trigger a fresh CDS request. |
| Repeated validation failure | Inspect `logs/cerra_JOBID.out` and `.err`. Pause scheduling while investigating a persistent mismatch. |
| High storage use | Check retained GRIBs. `execution.delete_grib_after_validation` controls deletion after successful verification. |

### File log rotation

On `front02`, install the [rotation service and timer](systemd/) once.

```bash
mkdir -p ~/.config/systemd/user
install -m 644 systemd/cerra-logrotate.* ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now cerra-logrotate.timer
```

The timer checks nonempty PostgreSQL, dispatcher, Telegram and Slurm file logs every 30 seconds. Rotation starts at **200,000 bytes or two hours**, whichever comes first. Five compressed copies are kept per filename. The check interval allows brief overshoots. `copytruncate` keeps append writers connected but can miss a write during truncation. Journals and historical diagnostics are outside this policy.

## Tests

Run from the repository root with the configured CDO module, Python dependencies and Telegram environment available.

```bash
python -m unittest discover -s pipeline_python
(cd webvisualizer && python manage.py test)
~/venvs/cerra-telegram/bin/python -m unittest discover -s telegram_controller
```

The [Telegram test guide](telegram_controller/README.md#tests) describes the optional PostgreSQL integration tests.

## Memory report

The pipeline maintains one compact `logs/memory_report.json` with monthly block IDs, dates and job attempts. For each attempt it records the requested RAM and observed peak in MiB, measurement method, UTC observation time and outcome. When available, the Linux Slurm job cgroup's peak includes the job's processes, including CDO, and memory charged by the kernel (which may include file cache). Otherwise it records a sampled cgroup value or the summed RSS of the pipeline process tree, explicitly labelled. The latter is an estimate, may count shared pages more than once, and does not include unrelated Slurm steps. The report is atomically updated on a new peak; an abruptly killed/OOM job may retain status running and its last observation rather than the final peak. No new dependencies, database changes or launch options are required. The report is not rotated by the existing log rotation. Schema version 2 identifies each block by the combination `block_id:start_date:end_date`, not by database ID alone: a database reset can therefore reuse an ID without mixing different months. Existing valid version 1 reports are migrated atomically on the next write, preserving all recorded attempts and peaks. Already-misattributed attempts cannot be reconstructed from version 1 alone. Malformed or unknown reports are left untouched with a warning; monitoring is skipped, but scientific processing continues.
