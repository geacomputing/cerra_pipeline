import json
import logging
import re
import shutil
import subprocess
from collections import Counter
from datetime import date, datetime
from statistics import mean

import psycopg
from django.conf import settings
from django.core.cache import cache
from django.utils.timezone import localtime

from . import postgres, slurm
from .native_grid import native_footprint

LOG = logging.getLogger(__name__)
CHECKPOINTS = {"PENDING", "DOWNLOADED", "INTERPOLATED", "MERGED", "VALIDATED"}
ACTIVE_JOBS = {"RUNNING", "COMPLETING", "CONFIGURING", "SUSPENDED", "RESIZING", "STAGE_OUT"}


def available(label, operation, errors, fallback=None):
    try:
        return operation()
    except (OSError, ValueError, psycopg.Error, subprocess.SubprocessError) as exc:
        LOG.warning("%s unavailable (%s)", label, type(exc).__name__)
        errors.append(label)
        return fallback


def filesystems(config):
    root = settings.CONFIG_PATH.resolve().parent / config["paths"]["root"]
    mounts = {}
    for key in ("grib", "temporary", "output"):
        path = (root / config["paths"][key]).resolve()
        existing = next(p for p in (path, *path.parents) if p.exists())
        device = existing.stat().st_dev
        if device not in mounts:
            usage = shutil.disk_usage(existing)
            mounts[device] = {
                "directories": {},
                "total": usage.total,
                "used": usage.used,
                "free": usage.free,
            }
        mounts[device]["directories"][key] = str(path)
    return list(mounts.values())


def storage_estimate(config, data):
    if data and data["blocks"]:
        days = sum(block["duration_days"] for block in data["blocks"])
    else:
        period = config["period"]
        days = (date.fromisoformat(period["end_date"]) - date.fromisoformat(period["start_date"])).days
        days += int(period["end_date_inclusive"])
    if data and data["outputs"]["days"]:
        output = data["outputs"]
        return {"bytes": round(output["bytes"] / output["days"] * days),
                "basis": "Projected from validated NetCDF bytes per day"}
    domain, processing, cds = (config[key] for key in ("domain", "processing", "cds"))
    dtype = re.fullmatch(r"(?:float|u?int)(8|16|32|64)", processing["output_dtype"])
    if not dtype:
        return None
    cols = round((domain["east"] - domain["west"]) / domain["resolution_degrees"]) + 1
    rows = round((domain["north"] - domain["south"]) / domain["resolution_degrees"]) + 1
    variables = set(cds["state_variables"].values()) | set(cds["accumulated_variables"].values())
    hours = (24 * days + processing["output_frequency_hours"] - 1) // processing["output_frequency_hours"]
    volume = hours * cols * rows * len(variables) * (int(dtype[1]) // 8)
    return {"bytes": volume, "basis": "Uncompressed field data before NetCDF metadata and compression"}


def block_statistics(blocks, parallel_blocks):
    counts = dict.fromkeys(("total", "completed", "pending", "running", "failed"), 0)
    counts["total"] = len(blocks)
    durations = []
    walltimes = []
    for block in blocks:
        status = block["status"]
        job = block["job"]
        if status in {"COMPLETED", "FAILED"}:
            category = status.lower()
        elif job and job["state"] in ACTIVE_JOBS:
            category = "running"
        elif not job and status not in CHECKPOINTS:
            category = "running"
        else:
            category = "pending"
        block["category"] = category
        block["processing_seconds"] = None
        counts[category] += 1
        if status == "COMPLETED" and block["requested_walltime_seconds"] is not None:
            walltimes.append(block["requested_walltime_seconds"])
        if status == "COMPLETED" and block["started_at"] and block["completed_at"]:
            elapsed = (block["completed_at"] - block["started_at"]).total_seconds()
            if elapsed > 0:
                block["processing_seconds"] = elapsed
                durations.append(elapsed)
    average = mean(durations) if durations else None
    remaining = counts["total"] - counts["completed"]
    return {
        **counts,
        "percent": round(100 * counts["completed"] / counts["total"], 1) if blocks else 0,
        "average_seconds": average,
        "samples": len(durations),
        "average_walltime_seconds": mean(walltimes) if walltimes else None,
        "walltime_samples": len(walltimes),
        "remaining_seconds": (average * remaining / max(1, parallel_blocks) if remaining else 0)
        if average is not None else None,
    }


def latest_dispatch_attempt(config):
    root = settings.CONFIG_PATH.resolve().parent / config["paths"]["root"]
    path = root / config["paths"]["logs"] / "dispatcher_systemd.log"
    try:
        with path.open("rb") as log:
            log.seek(max(0, log.seek(0, 2) - 65536))
            contents = log.read().decode("utf-8", errors="replace")
    except FileNotFoundError:
        return None

    starts = list(re.finditer(r"^CERRA dispatch started (\S+)$", contents, re.MULTILINE))
    if not starts:
        return None
    start = starts[-1]
    output = contents[start.end():]
    submitted = re.search(r"^Submitted job (\d+)$", output, re.MULTILINE)
    finished = re.search(r"^CERRA dispatch finished (\S+)$", output, re.MULTILINE)
    if finished and finished[1] != "success":
        status = "Dispatcher failed"
    elif submitted:
        status = "Submitted"
    elif "CERRA job already queued or active:" in output:
        status = "Skipped submission because a CERRA job was already queued or active"
    elif "All blocks completed" in output:
        status = "All blocks completed"
    elif re.search(r"^BLOCKED:", output, re.MULTILINE):
        status = "Blocked pending manual reconciliation"
    elif "Another dispatcher is active" in output:
        status = "Skipped submission because another dispatcher was active"
    else:
        status = "Finished" if finished else "In progress"
    return {
        "started_at": datetime.fromisoformat(start[1]),
        "status": status,
        "job_id": submitted[1] if submitted else None,
    }


def build_snapshot():
    errors = []
    config = available("Pipeline configuration", lambda: json.loads(settings.CONFIG_PATH.read_text()), errors)
    data = available("PostgreSQL", lambda: postgres.read_pipeline(config["database"]), errors) if config else None
    queue = available("Slurm queue", slurm.queue, errors, {})
    attempt = available("Dispatcher attempt", lambda: latest_dispatch_attempt(config), errors) if config else None
    schedules = available("Dispatcher schedule", slurm.schedule, errors)
    names = {entry["options"].get("job_name", "cerra_dispatcher") for entry in schedules or []}
    names.add("cerra_dispatcher")
    dispatchers = [job for job in queue.values() if job["name"] in names]
    workers = [job for job in queue.values() if job["name"] == "cerra_pipeline"]
    ids = {job["id"] for job in dispatchers}
    if data:
        ids.update(str(block["slurm_job_id"]) for block in data["blocks"] if block["slurm_job_id"])
    history = available("Slurm accounting", lambda: slurm.history(ids), errors, {})
    for job in dispatchers:
        job["history"] = history.get(job["id"])
    if data:
        for block in data["blocks"]:
            key = str(block["slurm_job_id"])
            block["job"] = queue.get(key) or history.get(key)
            block["requested_walltime_seconds"] = slurm.walltime_seconds(queue.get(key), history.get(key))
        data["summary"] = block_statistics(data["blocks"], config["slurm"]["parallel_blocks"])
    public_groups = ("period", "domain", "processing", "slurm", "execution", "validation")
    return {
        "updated_at": localtime(),
        "errors": errors,
        "configuration": {group: config[group] for group in public_groups} if config else {},
        "dataset_id": config["cds"]["dataset"] if config else None,
        "native_grid": native_footprint(),
        "pipeline": data,
        "filesystems": available("Disk usage", lambda: filesystems(config), errors, []) if config else [],
        "storage_estimate": storage_estimate(config, data) if config else None,
        "dispatcher_schedules": schedules,
        "dispatcher_attempt": attempt,
        "dispatcher_jobs": dispatchers,
        "worker_jobs": workers,
    }


def get_snapshot():
    key = f"cerra-dashboard:{settings.CONFIG_PATH}"
    snapshot = cache.get(key)
    if snapshot is None:
        snapshot = build_snapshot()
        cache.set(key, snapshot, 10)
    return snapshot
