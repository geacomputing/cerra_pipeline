# CERRA Pipeline Monitor

A read-only Django dashboard for the CERRA processing domain, PostgreSQL block and stage records, Slurm queue and accounting, dispatcher schedule, and storage. The monitoring panel refreshes every 30 seconds and preserves the map view.

## 1. Start Django on the HPC

```bash
cd /nvme/h/mmiani/cerra_pipeline/webvisualizer
conda activate wrf-web
DJANGO_DEBUG=1 python manage.py runserver 127.0.0.1:8000
```

## 2. Open the SSH tunnel on your laptop

```bash
ssh -N -T -o ExitOnForwardFailure=yes -L 127.0.0.1:18080:127.0.0.1:8000 mmiani@cyclone.hpcf.cyi.ac.cy
```

Keep both commands running and open [http://127.0.0.1:18080/](http://127.0.0.1:18080/) on your laptop. The SSH connection must reach the HPC node where Django is running.

## Install dependencies

Run on a node that can reach the pipeline PostgreSQL server and read the pipeline filesystem. For Slurm status, run as the dispatcher account on a node with `squeue` and `sacct` on its path. To show the systemd timer status, run Django as the dispatcher account on the node hosting `cerra-dispatch.timer`.

```bash
cd /nvme/h/mmiani/cerra_pipeline/webvisualizer
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

If you use this virtual environment, run the Django command in step 1 with `.venv` active. This development server has no application login.

The browser loads Leaflet and Proj4js from CDNs. Django serves the bundled public-domain Natural Earth 1:50 million country polygons, version 5.1.1, clipped to a broad region around CERRA. The basemap requires no tile service or API key. [Natural Earth country boundaries](https://www.naturalearthdata.com/downloads/50m-cultural-vectors/50m-admin-0-countries-2/)

The map uses the native CERRA Lambert Conformal Conic projection. The blue dashed square traces the outer grid points of the 1069 × 1069 grid at 5.5 km spacing. The green outline follows the configured output domain's latitude and longitude boundaries. Cursor coordinates are shown in degrees. Use the buttons below the map to zoom to either grid. [ECMWF CERRA product user guide, §5.1.5](https://confluence.ecmwf.int/spaces/CKB/pages/272323672/Copernicus%2BEuropean%2BRegional%2BReAnalysis%2BCERRA%2Bproduct%2Buser%2Bguide)

## Data sources and settings

- Django reads the parent checkout's `config.json` by default. Set `CERRA_CONFIG` to an absolute path for another pipeline configuration. The domain, resolution, monitored paths, and expected output parameters come from this file.
- PostgreSQL connection settings follow the pipeline's `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, and `PGCONNECT_TIMEOUT` overrides. Use a PostgreSQL role with SELECT privileges on `blocks`, `downloads`, `outputs`, and `pipeline_events` if one is available. Use `~/.pgpass` or `PGPASSFILE` for credentials. Every snapshot runs in a read-only PostgreSQL transaction. Django requires neither migrations nor a separate database.
- Slurm is queried as the current operating-system user by default. Set `CERRA_SLURM_USER` to monitor another user's queue if permitted. Dashboard timestamps are shown in Nicosia time (EET or EEST). The dispatcher scheduler shows the systemd timer's active state, enablement, and next check.
- Storage shows free, used, and total filesystem space for the GRIB, temporary, and output paths, grouping paths on the same filesystem. PostgreSQL file sizes reflect tracked records. The project estimates final storage from validated bytes per day where available and otherwise reports uncompressed field volume.
- Block progress shows registered coverage and flags gaps or overlaps within the configured dates. A failed allocation can leave its block eligible for automatic recovery. **Failed Slurm runs** counts failed allocations recorded for the current plan, including earlier attempts on the same block. **Blocked blocks** counts PostgreSQL blocks that require intervention. Expand either the failed-run history or block details to see the associated job IDs.
- The Climate Data Store panel reads `cds_limits.json` alongside the pipeline configuration. It shows official request limits, local retry settings, and recorded CDS IDs, retry deadlines, and errors for unfinished blocks. The recovery history lists checkpoint changes, Slurm timeouts, and preflight rejections.
- Processing duration sums recorded completed processing stages across attempts. The projection uses stage time per day from completed blocks and the number of registered days in unfinished blocks. Queue delays are excluded.

## API

`GET /api/v1/snapshot/` returns the same read-only snapshot as JSON for a future React client. It contains the domain and relevant configuration, block counts and records, stage statistics, failed Slurm runs, recovery events, CDS request state, storage estimates, dispatcher timer status, the latest dispatch attempt, queued worker jobs, and a list of unavailable sources. Sources with available data remain visible if PostgreSQL or Slurm is unavailable.
