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

From the checkout, initialize the configured blocks, preview the next submission, and then submit it:

```bash
python pipeline_python/initialize_blocks.py --apply
./dispatch.sh --dry-run
./dispatch.sh --apply
```

The dispatcher checks the controller and partition, checks for an existing pipeline job, and submits one block at a time, starting with the newest and working back toward the oldest. Run it again after a block completes to pick up the next block. A failed block needs reconciliation before the dispatcher proceeds. Changing dates or block size requires reviewing the existing database block ranges before initializing the new plan. Settings such as the Slurm wall time are read from JSON at submission.

Use `logs/cerra_<jobid>.out` and `logs/cerra_<jobid>.err` for details from the worker. Use `sacct -j <jobid> -X -o JobID,State,Elapsed,Timelimit` for Slurm timing and `psql -X -f block_timings.sql` for database stage and block timing.

With `slurm.adaptive_time` enabled, the dispatcher starts at `slurm.time` (three hours in the example) and estimates subsequent limits from the elapsed times of up to five recent comparable completed blocks. It scales CDS time by request and GRIB message counts and remaining pipeline time by block length. It takes the highest estimate, adds 30% plus 15 minutes for variability and startup, and rounds up to the next 15-minute boundary. Runs from before workload tagging can supply initial history. Resumed blocks use the configured time. Set `slurm.adaptive_time` to `false` to use a fixed limit.

The first end-to-end run is still pending. An earlier CDS request for the previous evening’s forecast returned 24 of 30 expected GRIB messages. If that happens again, inspect the returned fields and lead times before changing the requested inventory.

## Processing stages

1. **Download.** Request GRIB analyses, short forecasts, and the previous evening’s forecast for the first midnight interval. Check message counts before promoting partial downloads.
2. **Remap.** Use CDO for bilinear interpolation. Remap wind direction as sine and cosine components to handle the wraparound at north.
3. **Merge.** Use analyses at the three-hour marks and forecasts in between. Turn forecast accumulations into hourly rates and reconstruct wind direction from the remapped components.
4. **Validate and publish.** Check the expected variables, exact hourly time axis, coordinate grid, and field readability. Publish the NetCDF file and record its SHA-256 checksum.
5. **Clean up.** Recheck the published output and remove tracked source GRIBs if cleanup is enabled.
