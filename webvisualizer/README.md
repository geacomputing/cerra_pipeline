# CERRA · Pipeline monitor

[Pipeline guide](../README.md) · [Telegram controller](../telegram_controller/README.md) · [Map guide](#read-the-map) · [Snapshot API](#snapshot-api)

The read-only Django dashboard brings together the native CERRA grid, PostgreSQL run history, Slurm activity, dispatcher schedule and storage. The monitoring panel refreshes every **30 seconds** while preserving the map view.

> **Access** — The development server has no application login. Keep it bound to loopback and use an SSH tunnel from your laptop.

## Open the dashboard

### 1. Start Django on the HPC

Choose a node that can read the pipeline files and reach PostgreSQL. Use the dispatcher account on `front02` to see its systemd user timer. Slurm monitoring uses `squeue` and `sacct`.

```bash
cd /nvme/h/mmiani/cerra_pipeline/webvisualizer
conda activate wrf-web
python manage.py runserver 127.0.0.1:8000
```

<details>
<summary>First installation or a separate Python environment</summary>

From the `webvisualizer` directory, install the [dashboard dependencies](requirements.txt) and run Django in the new environment.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python manage.py runserver 127.0.0.1:8000
```

Django reads the existing CERRA database. No separate database or migrations are needed.

</details>

### 2. Open a tunnel on your laptop

```bash
ssh -N -T -o ExitOnForwardFailure=yes -L 127.0.0.1:18080:127.0.0.1:8000 mmiani@cyclone.hpcf.cyi.ac.cy
```

Keep both terminals open and visit **[the dashboard](http://127.0.0.1:18080/)**. The SSH session must land on the same host as Django. If your login address distributes sessions across nodes, connect to the specific host through your usual SSH route.

## Read the map

| Map feature | Meaning |
| --- | --- |
| Blue dashed outline | Outer grid points of the full 1069 × 1069 CERRA grid at 5.5 km spacing |
| Green rectangle | Outer grid points of the native crop used for hourly NetCDF output |
| Cursor readout | Geographic longitude and latitude in degrees |
| Grid controls | Fit the view to the full grid or to the crop |

The map uses the native Lambert conformal conic projection. The crop follows grid rows and columns, so its edges can extend beyond the geographic bounds in [config.json](../config.json). See the [grid calculations](dashboard/native_grid.py) and [ECMWF CERRA product guide](https://confluence.ecmwf.int/spaces/CKB/pages/272323672/Copernicus%2BEuropean%2BRegional%2BReAnalysis%2BCERRA%2Bproduct%2Buser%2Bguide).

The browser loads Leaflet and Proj4js from CDNs. Django serves the bundled public-domain [Natural Earth country boundaries](https://www.naturalearthdata.com/downloads/50m-cultural-vectors/50m-admin-0-countries-2/) at 1:50 million scale, version 5.1.1. The basemap needs no tile service or API key.

## Interpret the panels

| Panel | What to look for |
| --- | --- |
| Coverage | Registered days, gaps and overlaps within the configured period. Telegram can register months outside that period. |
| Queue and dispatcher | Timer state, next scheduled check and live jobs. A paused timer can coexist with a running job. |
| Runs and stages | Completed and failed stage time across attempts. Nested transfer events are excluded to avoid counting the same work twice. |
| Climate Data Store | Request limits, CDS IDs and recorded transfer failures. Retries continue while scheduling is active. |
| Storage | Filesystem capacity, tracked output sizes and projected storage. Paths on the same filesystem share its free-space figure. |

**Time estimates** use processing time per day from completed blocks and the remaining registered days. They exclude queue delays. Storage estimates use validated bytes per day where available and otherwise fall back to uncompressed field volume.

The dashboard displays local Nicosia time. NetCDF timestamps remain UTC. Queue changes happen through the [Telegram controller](../telegram_controller/README.md#manage-months) or the pipeline commands.

## Configuration

| Setting | Purpose |
| --- | --- |
| `CERRA_CONFIG` | Absolute path to a different configuration. The default is the parent checkout's `config.json`. |
| `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, `PGCONNECT_TIMEOUT` | Override the pipeline's PostgreSQL connection settings. |
| `PGPASSFILE` | Specify a private password file instead of the default `~/.pgpass`. |
| `CERRA_SLURM_USER` | Monitor another Slurm account if permitted. |
| `DJANGO_ALLOWED_HOSTS` | Comma-separated hostnames. Defaults to local addresses. |

Each [PostgreSQL snapshot](dashboard/postgres.py) uses a read-only transaction. A role with `SELECT` on `blocks`, `downloads`, `outputs` and `pipeline_events` is sufficient.

## Snapshot API

| Route | Response |
| --- | --- |
| [`/`](http://127.0.0.1:18080/) | Complete dashboard and map |
| [`/health`](http://127.0.0.1:18080/health) | Django process health only |
| [`/monitor/`](http://127.0.0.1:18080/monitor/) | HTML fragment used for panel refreshes |
| [`/api/v1/snapshot/`](http://127.0.0.1:18080/api/v1/snapshot/) | JSON with domain, blocks, stages, jobs, storage, timer and unavailable sources |

If a panel is empty, check the [snapshot](dashboard/snapshot.py) for unavailable sources. A healthy Django process can still have a missing PostgreSQL connection, unavailable Slurm commands or an inaccessible systemd user session.

## Local checks

Run these commands from `webvisualizer` with the dashboard environment active.

```bash
python manage.py check
python manage.py test
```
