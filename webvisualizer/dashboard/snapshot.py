"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

import json
import logging
import os
import re
import shutil
import stat
import subprocess
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from statistics import mean

import psycopg
from django.conf import settings
from django.core.cache import cache
from django.utils.timezone import localtime

from . import postgres, slurm
from .native_grid import native_footprint, output_footprint

LOG = logging.getLogger(__name__)
FAILED_JOBS = {"FAILED", "BOOT_FAIL", "DEADLINE", "NODE_FAIL", "OUT_OF_MEMORY",
               "PREEMPTED", "REVOKED", "SPECIAL_EXIT", "TIMEOUT"}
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


def output_storage(config):
    root = settings.CONFIG_PATH.resolve().parent / config["paths"]["root"]
    output = (root / config["paths"]["output"]).resolve()

    def scan_error(exc):
        raise exc

    folders = []
    seen_files = set()
    for directory, subfolders, filenames in os.walk(output, onerror=scan_error):
        path = Path(directory)
        subfolders.sort()
        files = allocated = 0
        for filename in sorted(filenames):
            try:
                info = (path / filename).lstat()
            except FileNotFoundError:
                # The worker may have published or cleaned up a file during the scan.
                continue
            if not stat.S_ISREG(info.st_mode):
                continue
            files += 1
            identity = (info.st_dev, info.st_ino)
            if info.st_nlink == 1 or identity not in seen_files:
                allocated += info.st_blocks * 512
                if info.st_nlink > 1:
                    seen_files.add(identity)
        folders.append({"name": path.relative_to(output).as_posix(), "files": files, "bytes": allocated})
    return {
        "path": str(output),
        "folders": folders,
        "folder_count": len(folders) - 1,
        "file_count": sum(folder["files"] for folder in folders),
        "bytes": sum(folder["bytes"] for folder in folders),
    }


def temporal_coverage(config, blocks):
    """Count registered days and detect gaps or overlaps in the configured period."""
    period = config["period"]
    first = date.fromisoformat(period["start_date"])
    last = date.fromisoformat(period["end_date"]) - timedelta(days=not period["end_date_inclusive"])
    changes = Counter({first: 0, last + timedelta(days=1): 0})
    for block in blocks:
        start = max(first, block["start_date"])
        end = min(last, block["end_date"])
        if start <= end:
            changes[start] += 1
            changes[end + timedelta(days=1)] -= 1
    counts = Counter()
    coverage, previous = 0, first
    for boundary, change in sorted(changes.items()):
        counts[min(coverage, 2)] += (boundary - previous).days
        coverage += change
        previous = boundary
    return {"start": first, "end": last, "days": counts[1] + counts[2],
            "gap_days": counts[0], "overlap_days": counts[2], "unit": period["block_unit"]}


def job_state(job):
    return job["state"].split()[0].rstrip("+") if job and job["state"].strip() else None


def failed_slurm_runs(allocations, history):
    failed = []
    for row in allocations:
        job = history.get(str(row["slurm_job_id"]))
        if job_state(job) in FAILED_JOBS:
            failed.append(dict(job, block_id=row["block_id"]))
    return failed


def block_statistics(blocks, parallel_blocks):
    counts = dict.fromkeys(("total", "completed", "pending", "queued", "running",
                            "recovering", "blocked", "failed"), 0)
    counts["total"] = len(blocks)
    durations = []
    walltimes = []
    sample_days = 0
    for block in blocks:
        status = block["status"]
        job = block["job"]
        state = job_state(job)
        if status == "COMPLETED":
            category = "completed"
        elif status == "BLOCKED" or block.get("hold_reason"):
            category = "blocked"
        elif state in ACTIVE_JOBS:
            category = "running"
        elif state == "PENDING" and block.get("job_in_queue"):
            category = "queued"
        elif status == "FAILED" or state in FAILED_JOBS or block.get("eligible_at") or (
                state and status not in {"PENDING", "DOWNLOADED", "INTERPOLATED", "MERGED", "VERIFIED", "VALIDATED"}):
            category = "recovering"
        else:
            category = "pending"
        block["category"] = category
        badge_state, label = {
            "completed": ("COMPLETED", "Completed"),
            "blocked": ("BLOCKED", "On hold"),
            "running": ("RUNNING", "Running"),
            "queued": ("PENDING", "Queued"),
            "recovering": ("RETRY", "Retry scheduled" if block.get("eligible_at") else "Ready to retry"),
            "pending": ("PENDING", "Pending"),
        }[category]
        block["badge_state"] = badge_state
        block["status_label"] = label
        detail = block.get("hold_reason") or block.get("error_message")
        diagnostic = postgres.cds_error(detail)
        if diagnostic and diagnostic["description"]:
            detail = diagnostic["description"]
            if diagnostic["operation"]:
                detail += f" during {diagnostic['operation']}"
        block["status_detail"] = detail
        block["processing_seconds"] = block.get("stage_seconds")
        recorded = [seconds for seconds in (block["processing_seconds"], block.get("failed_stage_seconds"))
                    if seconds is not None]
        block["recorded_step_seconds"] = sum(recorded) if recorded else None
        live = block.get("open_step_seconds") if category == "running" else None
        block["current_step_seconds"] = live
        block["total_step_seconds"] = sum(recorded) + live if live is not None else block["recorded_step_seconds"]
        counts[category] += 1
        if status == "COMPLETED":
            if block["requested_walltime_seconds"] is not None:
                walltimes.append(block["requested_walltime_seconds"])
            if block["processing_seconds"] is not None:
                durations.append(block["processing_seconds"])
                sample_days += block["duration_days"]
    # Preserve the snapshot's failed count for clients of the v1 API.
    counts["failed"] = counts["blocked"] + sum(b["status"] == "FAILED" and b["category"] != "blocked" for b in blocks)
    remaining_days = sum(b["duration_days"] for b in blocks if b["status"] != "COMPLETED")
    return {
        **counts,
        "percent": round(100 * counts["completed"] / counts["total"], 1) if blocks else 0,
        "average_seconds": mean(durations) if durations else None,
        "samples": len(durations),
        "average_walltime_seconds": mean(walltimes) if walltimes else None,
        "walltime_samples": len(walltimes),
        "remaining_seconds": sum(durations) / sample_days * remaining_days / max(1, parallel_blocks)
        if sample_days else None,
    }


def cds_policy():
    policy = json.loads(settings.CONFIG_PATH.read_text())["cds_limits"]
    return {"official": policy["official"], "local": policy["local"]}


def dispatcher_timer():
    env = dict(os.environ, LC_ALL="C", TZ="UTC")
    env.setdefault("XDG_RUNTIME_DIR", f"/run/user/{os.getuid()}")
    command = subprocess.run(
        ["systemctl", "--user", "show", "cerra-dispatch.timer",
         "-p", "LoadState", "-p", "ActiveState", "-p", "UnitFileState", "-p", "NextElapseUSecRealtime"],
        text=True, capture_output=True, timeout=4, check=True, env=env,
    )
    fields = dict(line.split("=", 1) for line in command.stdout.splitlines() if "=" in line)
    next_run = fields.get("NextElapseUSecRealtime")
    return {
        "state": fields["ActiveState"] if fields["LoadState"] == "loaded" else fields["LoadState"],
        "enabled": fields.get("UnitFileState"),
        "next_run": datetime.strptime(next_run, "%a %Y-%m-%d %H:%M:%S UTC").replace(tzinfo=timezone.utc)
        if next_run and next_run != "n/a" else None,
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

    starts = list(re.finditer(r"^CERRA dispatch(?:er check)? started (\S+)$", contents, re.MULTILINE))
    if not starts:
        return None
    start = starts[-1]
    output = re.sub(r"^\[\d{4}-\d{2}-\d{2}T[^\]\s]+\] ", "", contents[start.end():], flags=re.MULTILINE)
    submitted = re.search(r"^Submitted job (\d+)$", output, re.MULTILINE)
    finished = re.search(r"^CERRA dispatch(?:er check)? finished (?:with service result: )?(\S+)$", output, re.MULTILINE)
    check_ended = "CERRA dispatcher check ended." in output
    retry = re.search(r"retry deferred until ([^\n]+)", output)
    detail = None
    if "Slurm preflight failed:" in output:
        status = "Slurm preflight failed"
        detail = output.rsplit("Slurm preflight failed:", 1)[-1].splitlines()[0].strip()
    elif finished and finished[1] != "success":
        status = "Dispatcher failed"
    elif submitted:
        status = "Submitted"
    elif (
        "Submission skipped. Existing CERRA jobs (ID and Slurm state):" in output
        or "CERRA job already queued or active:" in output
    ):
        status = "Submission skipped because a CERRA job was already queued or running."
    elif "All blocks completed" in output:
        status = "All blocks completed"
    elif retry:
        status = "Waiting for retry"
        detail = retry[1]
    elif "waiting for the configured worker retry interval" in output:
        status = "Waiting for worker retry"
    elif re.search(r"^BLOCKED:|^Block \d+(?: rejected| held):", output, re.MULTILINE):
        status = "Block requires intervention"
    elif "Another CERRA worker is active" in output:
        status = "Skipped submission because a worker was active"
    elif "Another dispatcher is active" in output:
        status = "Skipped submission because another dispatcher was active"
    else:
        status = "Finished" if finished or check_ended else "In progress"
    return {
        "started_at": datetime.fromisoformat(start[1]),
        "status": status,
        "job_id": submitted[1] if submitted else None,
        "detail": detail,
    }


def build_snapshot():
    errors = []
    config = available("Pipeline configuration", lambda: json.loads(settings.CONFIG_PATH.read_text()), errors)
    data = available("PostgreSQL", lambda: postgres.read_pipeline(config["database"]), errors) if config else None
    queue = available("Slurm queue", slurm.queue, errors, {})
    attempt = available("Dispatcher attempt", lambda: latest_dispatch_attempt(config), errors) if config else None
    timer = available("Dispatcher timer", dispatcher_timer, errors)
    workers = [job for job in queue.values() if job["name"] == "cerra_pipeline"]
    ids = {str(row["slurm_job_id"]) for row in data["allocations"]} if data else set()
    history = available("Slurm accounting", lambda: slurm.history(ids), errors)
    if data:
        allocations = data.pop("allocations")
        data["failed_runs"] = failed_slurm_runs(allocations, history) if history is not None else None
        history = history or {}
        allocation_counts = Counter(row["block_id"] for row in allocations)
        retry_deadlines = {}
        now = datetime.now(timezone.utc)
        for request in data["requests"]:
            deadline = request["retry_at"]
            block_id = request["block_id"]
            if deadline and deadline > now:
                retry_deadlines[block_id] = max(deadline, retry_deadlines.get(block_id, deadline))
        for block in data["blocks"]:
            block["slurm_submissions"] = allocation_counts[block["id"]]
            key = str(block["slurm_job_id"])
            block["job"] = queue.get(key) or history.get(key)
            block["job_in_queue"] = key in queue
            block["retry_at"] = retry_deadlines.get(block["id"])
            deadlines = (block.get("dispatch_after"), block["retry_at"])
            block["eligible_at"] = max((deadline for deadline in deadlines
                                        if deadline and deadline > now), default=None)
            block["requested_walltime_seconds"] = slurm.walltime_seconds(queue.get(key), history.get(key))
        data["summary"] = block_statistics(data["blocks"], 1)
        data["summary"]["failed_runs"] = len(data["failed_runs"]) if data["failed_runs"] is not None else None
        data["coverage"] = temporal_coverage(config, data["blocks"])
    public_groups = ("period", "domain", "processing", "slurm", "execution")
    return {
        "updated_at": localtime(),
        "errors": errors,
        "configuration": {group: config[group] for group in public_groups} if config else {},
        "dataset_id": config["cds"]["dataset"] if config else None,
        "native_grid": native_footprint(),
        "output_grid": available("Output grid", lambda: output_footprint(config), errors) if config else None,
        "pipeline": data,
        "cds_policy": available("CDS policy", cds_policy, errors),
        "filesystems": available("Disk usage", lambda: filesystems(config), errors, []) if config else [],
        "output_storage": available("Output storage", lambda: output_storage(config), errors) if config else None,
        "dispatcher_timer": timer,
        "dispatcher_attempt": attempt,
        "worker_jobs": workers,
    }


def get_snapshot():
    key = f"cerra-dashboard:{settings.CONFIG_PATH}"
    snapshot = cache.get(key)
    if snapshot is None:
        snapshot = build_snapshot()
        cache.set(key, snapshot, 10)
    return snapshot
