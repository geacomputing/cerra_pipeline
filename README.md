# CERRA hourly processing pipeline

Marco Miani - The Cyprus Institute - 2026

The pipeline prepares hourly, regional NetCDF files from Copernicus European Regional Reanalysis (CERRA) single-level data. It combines three-hourly analyses with short forecasts, puts all variables on a common latitude–longitude grid, and checks each file before publishing it. PostgreSQL records progress and timing so a long export can be inspected and resumed by block.

## What it produces

The example configuration covers August 2026 in five inclusive date blocks. It produces one NetCDF file per block with hourly UTC timestamps on a 0.05° grid spanning 30–37°E and 29.5–37.5°N. The configured fields include six state variables and ten accumulated variables. Forecast-based rates are labelled at the end of the accumulation interval.

## Repository layout

| Path | Purpose |
| --- | --- |
| `config.json` | Date range, target grid, variables, file paths, database defaults, and Slurm settings |
| `dispatch.sh`, `pipeline.slurm` | Login-node launcher and compute-node job |
| `pipeline_python/` | Block registration, dispatch, download, remapping, hourly merge, validation, and cleanup |
| `environment.yml` | Conda environment for Python, CDO, and ecCodes |
| `schema.sql`, `block_timings.sql` | PostgreSQL schema for a new database and a read-only timing report |
| `grib/`, `tmp/`, `netcdf/`, `logs/` | Runtime directories for inputs, intermediate data, final files, and logs |

The runtime directories, local database files, and common credential files are ignored by Git. Paths under `paths.root` are relative to that root. A relative root is resolved from the directory containing `config.json`. Use a filesystem accessible from both login and compute nodes.

## Setup

You need Conda, the Slurm client commands, and a PostgreSQL client (`psql`).

1. Create the Conda environment on the shared filesystem and activate it.

   ```bash
   conda env create -f environment.yml
   conda activate wrf-web
   ```

2. Set up your CDS account, accept the CERRA dataset terms, and configure your own `~/.cdsapirc` using the [CDS API setup instructions](https://cds.climate.copernicus.eu/how-to-api). Keep credentials outside the checkout.
3. Set `PGHOST`, `PGPORT`, `PGDATABASE`, and `PGUSER` for the PostgreSQL instance and role you can access. These variables override `config.json`. If neither `PGUSER` nor `database.user` is set, PostgreSQL uses your operating-system username. Arrange the database and role with your administrator and put any password in `~/.pgpass` with permissions `0600`. Use a separate database for an independent deployment since its tables track one set of blocks and outputs. A fresh database owner can initialize an empty database with:

   ```bash
   psql -X -v ON_ERROR_STOP=1 -f schema.sql
   python pipeline_python/database.py
   ```

4. Review the date range, data paths, and Slurm account and partition in `config.json`. The shipped cluster defaults are `climate` and `milan`, and the default CDO module is `CDO/2.0.6-gompi-2022a`. Set `CERRA_CDO_MODULE` to your cluster's module name, or export it empty to use CDO and ecCodes from the Conda environment. Make Conda available on your login and compute nodes via `PATH` or `CONDA_EXE`. The database must accept connections from the compute nodes.

## Run and monitor

Each `dispatch.sh` invocation, including a dry run, checks the managed PostgreSQL endpoint before running the dispatcher. If the server is stopped, the launcher starts the existing `pgdata` on `front02` and waits for it to accept connections. Launches from other nodes use strict SSH host-key verification and the dedicated `~/.ssh/cerra_postgres_recovery` key. The key is authorized on `front02` with a forced `dispatch.sh --ensure-postgres` command as the database owner. The recovery settings are under `database.managed_server` in `config.json`. Set that field to `null` for an independently managed database. A `PGHOST` or `PGPORT` override that selects a different endpoint bypasses automatic startup.

For a fresh database, register the calendar-month blocks:

```bash
python pipeline_python/initialize_blocks.py --apply
./dispatch.sh --dry-run
```

For an existing deployment, first ensure the dispatcher and workers are idle, including queued jobs. Review and back up the target database. Apply the schema migration, preview the weekly-to-monthly changes, and then apply the plan:

```bash
psql -X -v ON_ERROR_STOP=1 -f recovery.sql
python pipeline_python/initialize_blocks.py --migrate-pending
python pipeline_python/initialize_blocks.py --migrate-pending --apply
./dispatch.sh --dry-run
```

The migration keeps completed and started blocks, rows with stage history or CDS IDs, and blocks with working files or archives. It replaces only pristine pending rows within the configured range. The new blocks fill gaps in calendar-month intervals, so a month can contain several smaller ranges around preserved work. An existing overlapping set of preserved ranges requires operator review.

Use the existing periodic `cerra-dispatch.timer` on this deployment. On another installation, schedule `./dispatch.sh --apply` periodically from the checkout. The dispatcher checks the live Slurm queue, PostgreSQL eligibility, and the previous Slurm allocation before submitting a single worker. The dispatcher and worker take PostgreSQL advisory locks to enforce serial execution.

PostgreSQL stores the last verified block checkpoint, the worker retry deadline, and any hold reason separately. CDS retry deadlines remain on individual requests. The effective retry deadline is the latest applicable deadline. With `execution.stop_on_failure` set to `false`, the dispatcher skips held or cooling-down blocks and submits the newest eligible block. A held block can show `PENDING` with its hold reason. With the setting set to `true`, an ineligible newest block pauses dispatch. Resolve the cause before releasing a held block. Clear its `hold_reason` and set its status to `PENDING`. Reset the worker attempt count if exhausted, and resolve any terminal CDS request while preserving a recoverable CDS ID.

The worker handles artifact reconciliation, verifies checkpoints and issues or recovers CDS requests. Use `logs/cerra_<jobid>.out` and `logs/cerra_<jobid>.err` for worker details, `sacct -j <jobid> -X -o JobID,State,Elapsed,Timelimit` for Slurm timing, and `psql -X -f block_timings.sql` for stage timings. `CDS_WAIT` measures submission, lookup and readiness wait. `CDS_TRANSFER` records streaming time and observed versus expected bytes in its event message.

### CDS policy

The ECMWF limits table lists **90,000 fields per request** for CERRA single levels and gives no dataset-specific maximum byte volume. The 31-day configuration requests 1,488 analysis fields, 11,904 forecast fields, and 30 fields for the previous 21:00 forecast, for 13,422 fields across three requests. A request is counted from its own variable, date, cycle and lead selections. The preceding forecast can fall in the previous month or year. The CDS catalogue documents coverage from September 1984 and updates monthly. Confirm the latest available date before extending the configured period. ECMWF can adjust its limits. [CDS limits table](https://confluence.ecmwf.int/spaces/CKB/pages/174856258/Climate%2BData%2BStore%2BCDS%2Bdocumentation) · [CERRA catalogue](https://cds.climate.copernicus.eu/datasets/reanalysis-cerra-single-levels?tab=overview)

`cds_limits.json` holds the documented limits and the local policy. Local defaults allow one active request, a 30-second minimum interval between submissions, and up to five retries per request after the first failure. Retry delays grow exponentially, with a configurable cap and a server-provided `Retry-After` taking precedence when it requires a longer wait. CDS events include the request key and ID, operation, status, retry attempt and deadline, configured action, and exit code. The exact result size, when provided by CDS, is checked against free space before transfer.

Set `execution.retain_failed_block_files` to `false` to start with a clean workspace whenever reconciliation determines a download is required. The worker clears that block’s GRIB and staging directories and any partial archive copy before downloading the full request set. CDS request IDs and retry state are retained. The default `true` reuses verified per-product files. Both settings resume from a complete, verified checkpoint when one is available.

The pipeline uses ECMWF's Data Stores client for asynchronous submission and lookup with the existing CDS credentials. PostgreSQL records the request ID before polling or downloading. Restarting a transfer may download the asset again from the same CDS job. Expired or deleted jobs can be replaced after backoff. If a submission response is lost, the pipeline searches recent job receipts under the same account for one matching request. CDS does not provide a documented idempotency key or guarantee indefinite result retention. An unresolved or ambiguous receipt is retried as a lookup and eventually requires operator review. [Data Stores client API](https://ecmwf.github.io/ecmwf-datastores-client/_api/datastores/Client.html) · [CDS API setup](https://cds.climate.copernicus.eu/en/how-to-api)

### Checkpoints and adaptive walltime

| Checkpoint | Recovery evidence |
| --- | --- |
| `DOWNLOADED` | Readable GRIB inventory matching each request, or a stronger verified remap for that product |
| `INTERPOLATED` | All remapped products have the expected grid, variables, times and readable data |
| `MERGED` | Readable hourly staging output from merging and deaccumulation |
| `VERIFIED` | Scientific validation completed and staging SHA-256 recorded in the existing stage event |
| `VALIDATED` | Archive copy matches its SHA-256 and is recorded in `outputs` |
| `COMPLETED` | Archive verified and configured cleanup completed |

Spatial subsetting and interpolation are combined in the CDO remap. Merging and deaccumulation publish one hourly NetCDF. Recovery can reuse a finished per-product remap, or promote a fully verified partial when termination occurred between writing and renaming it. Known incomplete staging products are replaced or removed by their owning stage. Validating the NetCDF checks its time axis, grid, variable dimensions, infinite values, empty hourly fields, selected physical bounds, and missing-data fractions. Cleanup verifies the archived bytes before removing working files. The dispatcher preserves completed coverage. A direct dry run of the worker for a completed block verifies its recorded archive.

The adaptive estimator uses matching stage timings from up to ten recent completed blocks. Download time scales with request count and GRIB fields, remapping with fields, and other stages with block days. A stage needs at least three eligible samples by default. Configuration sets the safety multiplier, startup allowance, and timeout increase. Resumed estimates cover remaining stages. An earlier timeout raises the limit if the interrupted stage is still pending. Set `slurm.adaptive_time` to `false` for a fixed limit.

### Local tests and HPC rollout

Run the isolated tests with native CDO and ecCodes available on `PATH` and the library search path. The suite creates and stops its own Unix-socket PostgreSQL instance.

```bash
module load CDO/2.0.6-gompi-2022a
CERRA_TEST_PGBIN=/path/to/postgresql/bin python -m unittest discover -s pipeline_python -v
```

The suite uses mocked Slurm and CDS, synthetic GRIB and NetCDF files, and a real killed process. It covers interrupted transfer, remap, merge, validation, archive copy and cleanup, as well as retry persistence, schema migration and monthly planning. Production PostgreSQL, Slurm submission, and live CDS downloads are outside the test suite.

Before enabling production processing:

- [ ] Review the queued CERRA allocation and the existing periodic timer. Apply the schema migration and review the monthly plan with the deployment idle.
- [ ] Verify login and compute node access to PostgreSQL, CDO, ecCodes, the current CDS account, staging and the archive filesystem. Confirm that Slurm accounting can return allocation-level states.
- [ ] Check the actual home quota and peak storage requirements. The configured 50 GiB quota is distinct from the mount free-space report. Use suitably sized staging if needed and preserve any existing staged data.
- [ ] Run one small CERRA block with the previous-day forecast. Compare the returned variable names, cycles and lead times to the requested inventory. An earlier production request returned 24 of 30 expected messages and the reason is unresolved.
- [ ] Confirm the native CERRA remap and the midnight rate, validate the archive checksum, and exercise a real Slurm timeout and a killed worker. Verify reuse of an accepted CDS ID across allocations.
- [ ] Run a full month and a partial or leap-month block. Measure peak disk use, memory, walltime, and archive throughput. Check subsequent sequential dispatch and the dashboard.
