"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

# Calendar-month queue operations for the private Telegram controller.

from calendar import monthrange
from collections import defaultdict
from datetime import date, timedelta
import json
import re
from urllib.request import urlopen

import cerra_db as db
from database import DISPATCH_LOCK

REMOVED = "Removed from Telegram queue"
ACTIONS = ("add", "remove", "reprocess")
CATALOGUE = (
    "https://cds.climate.copernicus.eu/api/catalogue/v1/collections/reanalysis-cerra-single-levels"
)


def months(args):
    if not 1 <= len(args) <= 2 or not all(
        re.fullmatch(r"[1-9][0-9]{3}(-(?:0[1-9]|1[0-2]))?", a) for a in args
    ):
        raise db.UserError("Use YYYY-MM or YYYY, optionally followed by an end month or year.")

    def index(arg, default):
        return int(arg[:4]) * 12 + (int(arg[5:]) if len(arg) > 4 else default) - 1

    first, last = index(args[0], 1), index(args[-1], 12)
    if first > last or last - first >= 600:
        raise db.UserError("Choose a chronological range of up to 50 years.")
    result = []
    for i in range(first, last + 1):
        year, m = i // 12, i % 12 + 1
        result.append((date(year, m, 1), date(year, m, monthrange(year, m)[1])))
    return result


def check_coverage(period):
    try:
        with urlopen(CATALOGUE, timeout=4) as response:
            first, last = json.load(response)["extent"]["temporal"]["interval"][0]
        first, last = date.fromisoformat(first[:10]), date.fromisoformat(last[:10])
    except (OSError, ValueError, TypeError, KeyError, IndexError) as exc:
        raise db.UserError("CDS coverage unavailable. Try again later.") from exc
    if period[0][0] <= first or period[-1][1] > last:
        raise db.UserError(
            f"CDS covers {first} through {last}. Select full months with a preceding forecast day."
        )


def compact(dates):
    groups = []
    for d in dates:
        if groups and (d.year * 12 + d.month) - (groups[-1][1].year * 12 + groups[-1][1].month) == 1:
            groups[-1][1] = d
        else:
            groups.append([d, d])
    return ", ".join(f"{a:%Y-%m}" + (f" to {b:%Y-%m}" if b != a else "") for a, b in groups)


def inventory(config, start, end, ident):
    paths = config["paths"]
    root = db.ROOT / paths["root"]
    folder = root / paths["grib"] / f"block_{ident:06d}"
    prev = start - timedelta(days=1)
    suffix = f"{start:%Y%m%d}_{end:%Y%m%d}"
    names = [f"previous_forecast_{prev:%Y%m%d}_{prev:%Y%m%d}", "analysis_" + suffix, "forecast_" + suffix]
    files = [root / paths["output"] / f"cerra_{suffix}.nc"] + [folder / (key + ".grib") for key in names]
    return [p.is_file() and not p.is_symlink() and p.stat().st_size > 0 for p in files]


def plan(conn, action, period, jobs):
    config = db.configuration()
    rows = conn.execute(
        """
        SELECT id,start_date,end_date,status,slurm_job_id,attempts,hold_reason,
               EXISTS(SELECT 1 FROM outputs WHERE block_id=b.id),
               EXISTS(SELECT 1 FROM downloads WHERE block_id=b.id)
               OR EXISTS(SELECT 1 FROM pipeline_events WHERE block_id=b.id), xmin::text, error_message IS NOT NULL
        FROM blocks b WHERE start_date<=%s AND end_date>=%s ORDER BY start_date
    """,
        (period[-1][1], period[0][0]),
    ).fetchall()
    changes, skipped = [], defaultdict(list)
    for start, end in period:
        matches = [r for r in rows if r[1] <= end and r[2] >= start]
        if not matches:
            if action == "add":
                if inventory(config, start, end, 0)[0]:
                    skipped["Unregistered archive protected"].append(start)
                else:
                    changes.append(["insert", str(start), str(end), None, None, []])
            else:
                skipped["Not registered"].append(start)
            continue
        if len(matches) != 1 or matches[0][1:3] != (start, end):
            skipped["Overlapping dates"].append(start)
            continue
        ident, _, _, status, job, attempts, hold, output, history, version, failed = matches[0]
        removed = status == "BLOCKED" and hold == REMOVED
        op = None
        if job and (jobs is None or str(job) in jobs):
            reason = "Slurm status unknown" if jobs is None else "Queued or running"
        elif action == "add":
            if removed:
                op = "restore"
            reason = "Already registered"
        elif action == "remove":
            if status in ("PENDING", "FAILED") and not output:
                op = "delete" if not (attempts or job or history) else "withdraw"
            reason = "Protected or inactive"
        else:
            if status in ("COMPLETED", "FAILED") or (status == "PENDING" and failed):
                op = "rebuild"
            reason = "Already queued, active or on hold"
        if op:
            files = inventory(config, start, end, ident) if op == "rebuild" else []
            changes.append([op, str(start), str(end), ident, version, files])
        else:
            skipped[reason].append(start)
    return changes, skipped


def preview(action, args, jobs):
    period = months(args)
    if action != "remove":
        check_coverage(period)
    with db.connect() as conn:
        changes, skipped = plan(conn, action, period, jobs)
    lines = [f"{action.capitalize()} · {len(changes)} of {len(period)} months"]
    if changes:
        dates = [date.fromisoformat(r[1]) for r in changes]
        lines.append(compact(dates))
        if action == "remove":
            lines.append("Files stay in place. Runs with history are put on hold.")
        else:
            available = sum(sum(r[5][1:]) for r in changes)
            if action == "reprocess":
                lines.append(
                    f"Existing NetCDFs: {sum(r[5][0] for r in changes)}. Replace only after validation."
                )
                lines.append(f"GRIB files found: {available}/{3*len(changes)}. Reuse after verification.")
                lines.append("Download missing or invalid inputs. Keep processing history.")
            lines.append(
                f"Estimated output {1.8*len(changes):.1f} GB · GRIBs ~{26*len(changes)} GB before reuse"
            )
    for reason, dates in skipped.items():
        lines.append(f"{reason} ({len(dates)}) · {compact(dates)}")
    if len("\n".join(lines)) > 3400:
        raise db.UserError("Too many separate ranges to show safely. Choose a shorter period.")
    if not changes:
        return {"text": "\n".join(lines + ["Nothing to change."])}
    lines.append("Confirm within 5 minutes. Scheduling stays unchanged.")
    return {"text": "\n".join(lines), "proposal": [action, args, changes]}


def apply(proposal, jobs):
    action, args, expected = proposal
    period = months(args)
    if action not in ACTIONS or not expected:
        raise db.UserError("Invalid request.")
    with db.connect() as conn:
        conn.execute("SET LOCAL lock_timeout='2s'")
        if not conn.execute("SELECT pg_try_advisory_xact_lock(%s::bigint)", (DISPATCH_LOCK,)).fetchone()[
            0
        ]:
            raise db.UserError("Dispatcher busy. Request a fresh preview.")
        live = jobs()
        # The dispatcher and date registrar share DISPATCH_LOCK. Lock only the
        # requested months so an unrelated worker can keep recording progress.
        conn.execute(
            """SELECT id FROM blocks WHERE start_date<=%s AND end_date>=%s FOR UPDATE""",
            (period[-1][1], period[0][0]),
        )
        changes, _ = plan(conn, action, period, live)
        if changes != expected:
            raise db.UserError("Queue or files changed. Nothing applied. Request a fresh preview.")
        for op, start, end, ident, _, _ in changes:
            if op == "insert":
                conn.execute("INSERT INTO blocks(start_date,end_date) VALUES (%s,%s)", (start, end))
            elif op == "delete":
                conn.execute("DELETE FROM blocks WHERE id=%s", (ident,))
            else:
                paused = op == "withdraw"
                if op == "rebuild":
                    # Retain the previous digest after the outputs row is updated.
                    conn.execute(
                        """INSERT INTO pipeline_events(block_id,step,status,completed_at,message)
                        SELECT block_id,'PREVIOUS_OUTPUT','COMPLETED',now(),
                               json_build_object('file',file_path,'bytes',file_size,'sha256',checksum)::text
                        FROM outputs WHERE block_id=%s AND validated""",
                        (ident,),
                    )
                conn.execute(
                    """UPDATE blocks SET status=%s,hold_reason=%s,checkpoint='PENDING',
                    slurm_job_id=NULL,dispatch_after=NULL,error_message=NULL,started_at=NULL,
                    completed_at=NULL WHERE id=%s""",
                    ("BLOCKED" if paused else "PENDING", REMOVED if paused else None, ident),
                )
                conn.execute(
                    """INSERT INTO pipeline_events(block_id,step,status,completed_at,message)
                    VALUES (%s,%s,'COMPLETED',now(),%s)""",
                    (ident, "TELEGRAM_" + action.upper(), op),
                )
    return {
        "text": f"Queue updated · /{action}\n{compact([date.fromisoformat(r[1]) for r in changes])}\nScheduling unchanged."
    }


def show(year, jobs):
    blocks, _, _ = db.snapshot()
    if year and not re.fullmatch(r"[1-9][0-9]{3}", year):
        raise db.UserError("Use /calendar YYYY.")
    lines = [f"CERRA · {year}" if year else "CERRA queue"]
    groups = defaultdict(list)
    for row in reversed(blocks):
        d = row["start_date"]
        if year and d.year != int(year):
            continue
        status = row["status"]
        if row["hold_reason"] == REMOVED:
            continue
        job = str(row["slurm_job_id"])
        if jobs and job in jobs:
            status = jobs[job]
        elif status == "PENDING" and row["submissions"]:
            status = "RETRY"
        groups[status].append(d)
    if year:
        known = {d.month for dates in groups.values() for d in dates}
        groups["UNREGISTERED"] = [d for d, _ in months([year]) if d.month not in known]
    for status, dates in groups.items():
        if dates:
            lines.append(f"{status.replace('_',' ').capitalize()} ({len(dates)}) · {compact(dates)}")
    if len(lines) == 1:
        lines.append("No registered months.")
    return {"text": "\n".join(lines), "dashboard": not year}
