"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

# Registry and locally executed CERRA command handlers.

from calendar import monthrange
from html import escape
from datetime import datetime
import getpass
import json
import os
import shutil
import socket
import subprocess
import sys
import textwrap

import cerra_db as db
import monitors
import months
from memory_monitor import REPORT_NAME
from formatting import duration, label, progress_bar, size


def command(handler, description, *arguments, timeout=8):
    return dict(executor="local", handler=handler, description=description,
                arguments=arguments, timeout=timeout)


MENU = [
    ("📌 Start here", "start status transfers errors"),
    ("📆 Manage months", "queue calendar add remove reprocess"),
    ("📅 Queue", "progress jobs vram ram stages dispatch_status"),
    ("📁 Files", "downloads download footprint getfile"),
    ("⏯ Scheduling", "dispatch_start dispatch_stop"),
    ("More", "help dashboard cerra timeline bars growth report config time ping"),
]


def scheduler_summary():
    try:
        state = subprocess.run(
            ["systemctl", "--user", "show", "cerra-dispatch.timer", "-p", "ActiveState", "--value"],
            capture_output=True, text=True, timeout=3, check=True).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return "Scheduling unknown · /dispatch_status"
    if state == "inactive":
        return "⏸ Scheduling paused · /dispatch_start to resume"
    if state == "active":
        return "▶ Scheduling active · /dispatch_stop to pause new jobs"
    return "Check scheduling · /dispatch_status"


def help_text():
    sections = ["Month examples · /add 2026-03 · /remove 2025 · /reprocess 2025-01 2025-12",
                "Use /start for the queue and /status for live details.",
                "Pausing stops new submissions. Running jobs can finish."]
    for title, names in MENU:
        lines = [f"<b>{title}</b>"]
        for name in names.split():
            spec = COMMANDS[name]
            usage = " ".join((f"/{name}", *spec["arguments"]))
            lines.append(f"{usage}  ·  {spec['description']}")
        sections.append("\n".join(lines))
    return {"text": "\n\n".join(sections), "html": True}


def coverage(blocks):
    days = sum((row["end_date"] - row["start_date"]).days + 1 for row in blocks)
    finished = [row for row in blocks if row["status"] == "COMPLETED"]
    done = sum((row["end_date"] - row["start_date"]).days + 1 for row in finished)
    if not days:
        return "No registered blocks"
    return (f"{progress_bar(done, days)} of data days\n"
            f"{done}/{days} days  ·  Runs complete {len(finished)}/{len(blocks)}")


def progress():
    blocks, _, _ = db.snapshot()
    blocks = [r for r in blocks if r["hold_reason"] != months.REMOVED]
    return {"text": "📊 <b>Data coverage</b>\n" + coverage(blocks), "html": True}


def queue_states():
    try:
        result = subprocess.run(["squeue", "-h", "-u", getpass.getuser(), "-o", "%i|%T"],
                                check=True, capture_output=True, text=True, timeout=3)
    except (OSError, subprocess.SubprocessError):
        return None
    return dict(line.strip().split("|") for line in result.stdout.splitlines() if line.count("|") == 1)


def block_card(row, state, details, transfer=None):
    start, end = row["start_date"], row["end_date"]
    period = (f"{start:%B %Y}" if start.day == 1 and start.replace(day=monthrange(start.year, start.month)[1]) == end
              else f"{start:%d %b %Y} – {end:%d %b %Y}")
    active = state in {"RUNNING", "COMPLETING", "CONFIGURING", "SUSPENDED", "RESIZING", "STAGE_OUT"}
    live = row["open_step_seconds"] if active and not row["hold_reason"] else None
    status = {"INTERPOLATING": "Cropping the native grid",
              "MERGING": "Building hourly fields", "VALIDATING_NETCDF": "Checking hourly data against GRIB",
              "ARCHIVING": "Copying and verifying the archive",
              "CLEANING": "Finishing the month"}.get(row["status"], label(row["status"]))
    if row["hold_reason"]:
        heading = "🛑 On hold"
    elif state == "PENDING":
        heading = "🕓 Queued"
    elif active:
        heading = "🔵 " + status
    elif row["status"] == "FAILED":
        heading = "🔴 Failed"
    elif row["status"] == "PENDING":
        heading = "🟠 Awaiting retry" if row["submissions"] else "⚪ Pending"
    else:
        heading = "⚪ " + status
    icon, description = heading.split(" ", 1)
    lines = [f"{icon} <b>Block {row['id']} · {period}</b>", description]
    if details and row["slurm_job_id"]:
        lines[1] += f"  ·  Job <code>{row['slurm_job_id']}</code>"
        if state != "RUNNING":
            lines[1] += f"  ·  {label(state)}"
    if transfer and active and not row["hold_reason"]:
        lines.extend([*transfer, ""])
    if row["eligible_at"] and row["eligible_at"] > datetime.now().astimezone() and not active:
        lines.append(f"Retry after {moment(row['eligible_at'])}")
    times = [live, row["stage_seconds"], row["failed_stage_seconds"]]
    if not details:
        if any(t is not None for t in times):
            lines.append(f"Processing time  ·  {duration(sum(t or 0 for t in times))}")
        return "\n".join(lines)
    if any(t is not None for t in times):
        total = sum(t for t in times if t is not None)
        lines.append(f"⏱ Processing time  ·  {duration(total)}")
        if live is not None:
            lines.append(f"In progress   {duration(live)}")
        past = [f"{title} {duration(seconds)}" for title, seconds in
                (("🟢 Done", times[1]), ("🔴 Failed", times[2])) if seconds is not None]
        if past:
            lines.append("  ·  ".join(past))
    lines.append(f"Attempts  ·  {row['submissions']}")
    if not active and row["submissions"] and row["status"] == "PENDING":
        lines.append("Automatic retry when scheduling is active · /errors")
    if row["open_step_seconds"] is not None and live is None:
        lines.append("Current step excluded · running job unconfirmed")
    if details and row["step"]:
        lines.append(f"Last event · {label(row['step'])} ({label(row['event_status'])}) · {moment(row['event_at'])}")
    return "\n".join(lines)


def overview(details=False):
    blocks, outputs, _ = db.snapshot()
    blocks = [r for r in blocks if r["hold_reason"] != months.REMOVED]
    queue = queue_states() if any(row["slurm_job_id"] for row in blocks) else {}
    sections = [scheduler_summary(), f"📊 <b>CERRA  ·  {'Status' if details else 'Overview'}</b>\n{coverage(blocks)}"]
    transfers, sampled = monitors.block_transfers() if details else ({}, None)
    pending = []
    cards = []
    for row in blocks:
        if row["status"] == "COMPLETED":
            continue
        if row["status"] == "PENDING" and not any(row[k] for k in
                ("submissions", "hold_reason", "eligible_at", "cds_failures", "step")):
            pending.append(row)
            continue
        state = "UNAVAILABLE" if queue is None else queue.get(str(row["slurm_job_id"]), "NOT_IN_QUEUE")
        transfer = transfers.get((str(row["id"]), row["status"]))
        card = block_card(row, state, details, transfer)
        if details:
            card = "━━━━━━━━━━━━━━━━━━\n" + card
        cards.append((state != "RUNNING", card))
    ordered = sorted(cards, key=lambda pair: pair[0])
    sections.extend(card for _, card in ordered[:5])
    if len(ordered) > 5:
        sections.append(f"{len(ordered)-5} more months · /progress")
    if pending:
        sections.append(f"⚪ <b>Waiting to start · {len(pending)}</b>\n"
                        f"{min(r['start_date'] for r in pending):%d %b %Y} – {max(r['end_date'] for r in pending):%d %b %Y}")
    sections[1] += f"\n📦 {outputs['files']} validated files  ·  {size(outputs['bytes'])}"
    if details:
        sections.insert(1, monitors.output_progress(blocks))
        if sampled and transfers:
            sections[1] += f"\n<i>Transfer sample · {sampled}</i>"
        load = " / ".join(f"{n:.2f}" for n in os.getloadavg())
        sections.append(f"🖥 <b>{escape(socket.gethostname().split('.')[0])}</b>\n"
                        f"Load (1/5/15 min)  {load}\nFree space  {size(shutil.disk_usage(db.ROOT).free)}")
    sections.append(f"<i>Updated {moment(datetime.now())}</i>")
    return {"text": "\n\n".join(sections), "html": True, "dashboard": True}


def local_time():
    return datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S %Z (UTC%z)")


def moment(value):
    return value.astimezone().strftime("%d %b %H:%M %Z") if value else "—"


def status():
    return overview(details=True)


def jobs():
    result = subprocess.run(
        ["squeue", "-h", "-u", getpass.getuser(), "-o", "%i | %j | %T | %R"],
        check=True, capture_output=True, text=True, timeout=4,
    )
    cards = []
    for line in result.stdout.splitlines()[:25]:
        job, name, state, location = line.split(" | ", 3)
        cards.append(f"<b>{escape(name)}</b>  ·  <code>{escape(job)}</code>\n"
                     f"{label(state)}  ·  {escape(location[:120])}")
    return {"text": "⚙️ <b>Slurm jobs · up to 25</b>\n\n" +
            ("\n\n".join(cards) or "No current Slurm jobs."), "html": True}


def vram():
    """Show Slurm GPU high-water marks without confusing virtual memory with VRAM."""
    try:
        result = subprocess.run(
            ["sacct", "-nP", "-u", getpass.getuser(), "--name=cerra_pipeline",
             "-S", "now-7days", "-o", "JobID,JobName,State,TRESUsageInMax"],
            check=True, capture_output=True, text=True, timeout=5,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise db.UserError("Slurm accounting is unavailable. Try /vram again later.") from exc
    jobs = {}
    for line in result.stdout.splitlines():
        if not line.strip():
            continue
        step, name, state, usage = line.split("|", 3)
        job = step.partition(".")[0]
        if name == "cerra_pipeline" and step == job:
            jobs[job] = {"job": job, "state": state, "peak_gpu_memory_by_step": {}}
        if job in jobs:
            for item in usage.split(","):
                key, _, value = item.partition("=")
                if key == "gres/gpumem" and value:
                    jobs[job]["peak_gpu_memory_by_step"][step] = value
    recent = list(reversed(list(jobs.values())[-5:]))
    report = {"source": "Slurm sacct TRESUsageInMax", "window_days": 7, "jobs": recent}
    if not any(j["peak_gpu_memory_by_step"] for j in recent):
        report["note"] = ("No GPU memory reported for these jobs." if recent else "No recent CERRA jobs.")
    report["system_ram"] = "/ram"
    return json.dumps(report, indent=2)


def ram():
    paths = db.configuration()["paths"]
    source = db.ROOT / paths["root"] / paths["logs"] / REPORT_NAME
    try:
        with os.fdopen(os.open(source, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
            content = stream.read(db.UPLOAD_LIMIT + 1)
        if len(content) > db.UPLOAD_LIMIT:
            return "The RAM report exceeds the Telegram upload limit."
        report = json.loads(content)
        if not isinstance(report, dict) or not isinstance(report.get("blocks"), dict):
            raise ValueError("Invalid memory report")
    except FileNotFoundError:
        return "No RAM report yet. The next monitored CERRA job will create memory_report.json."
    except (OSError, ValueError) as exc:
        raise db.UserError("The RAM report is unreadable or invalid.") from exc
    # The dispatcher runs this handler in a private per-command directory.
    with open(REPORT_NAME, "xb") as snapshot:
        snapshot.write(content)
    return {"document": "ram", "name": REPORT_NAME}


def dispatch_status():
    def show(unit, *properties):
        result = subprocess.run(
            ["systemctl", "--user", "show", unit, *(f"--property={key}" for key in properties)],
            check=True, capture_output=True, text=True, timeout=3,
        )
        return dict(line.split("=", 1) for line in result.stdout.splitlines() if "=" in line)

    try:
        timer = show("cerra-dispatch.timer", "ActiveState", "UnitFileState", "NextElapseUSecRealtime")
        service = show("cerra-dispatch.service", "ActiveState", "Result", "ExecMainExitTimestamp")
    except (OSError, subprocess.SubprocessError) as exc:
        raise db.UserError("Could not read the CERRA dispatcher status.") from exc

    timer_state = {"active": "Active", "inactive": "Paused"}.get(
        timer.get("ActiveState"), timer.get("ActiveState") or "Unknown")
    service_state = {"activating": "Running", "active": "Running", "inactive": "Idle"}.get(
        service.get("ActiveState"), service.get("ActiveState") or "Unknown")
    lines = ["⚙️ Dispatcher", "", f"CERRA dispatcher timer: {timer_state} ({timer.get('UnitFileState') or 'enablement unknown'})",
             f"Dispatcher service: {service_state}"]
    next_check = timer.get("NextElapseUSecRealtime")
    if next_check and next_check != "n/a":
        lines.append(f"Next scheduled check: {next_check}")
    last_exit = service.get("ExecMainExitTimestamp")
    if last_exit and last_exit != "n/a":
        lines.append(f"Last check finished: {last_exit} ({service.get('Result') or 'result unknown'})")
    return "\n".join(lines)


def set_dispatch_timer(*, running):
    action, expected = ("start", "active") if running else ("stop", "inactive")
    systemctl = ["systemctl", "--user"]
    timer = "cerra-dispatch.timer"
    try:
        subprocess.run([*systemctl, action, timer], check=True, capture_output=True, timeout=5)
        result = subprocess.run(
            [*systemctl, "show", "--property=ActiveState", "--value", timer],
            check=True, capture_output=True, text=True, timeout=4,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise db.UserError(f"Could not {action} and verify the CERRA dispatcher timer.") from exc
    if result.stdout.strip() != expected:
        raise db.UserError(f"Could not verify that the CERRA dispatcher timer is {expected}.")
    if running:
        return "CERRA dispatcher timer is active. Only eligible blocks can be submitted."
    return "CERRA dispatcher timer is stopped. Any dispatch check or Slurm job already underway can finish."


def download_line(row):
    return f"#{row['id']} {row['product_type']} · block {row['block_id']} · {row['status']} · {size(row['file_size'])}"


def downloads():
    cards = []
    for row in db.downloads():
        product = row["product_type"].split("_20", 1)[0]
        icon = {"COMPLETED": "🟢", "FAILED": "🔴", "DOWNLOADING": "🔵"}.get(row["status"], "⚪")
        cards.append(f"{icon} <b>{label(product)}</b>  ·  Block {row['block_id']}\n"
                     f"{label(row['status'])}  ·  {size(row['file_size'])}  ·  ID {row['id']}")
    return {"text": "📥 <b>Recent downloads</b>\n\n" +
            ("\n\n".join(cards) or "No recorded downloads."), "html": True}


def event_detail(row):
    # Do not expose signed CDS URLs or credentials in exception text.
    if row["status"] != "FAILED":
        return ""
    step = row["step"]
    if step.startswith("DOWNLOADING"):
        return "Transfer interrupted. Reusable downloads are kept."
    if step.startswith("VALIDATING"):
        return "Data checks failed. Publication stopped."
    return "See the Slurm log for details."


def event_line(row):
    detail = event_detail(row)
    return f"{moment(row['started_at'])} · {row['step']} {row['status']}" + (f" · {detail}" if detail else "")


def download(name):
    row, history = db.download(name)
    return "\n".join(["📥 Download", download_line(row), "", f"Retries {row['retry_count']} · retry after {moment(row['retry_at'])}",
                      f"CDS request {row['cds_request_id'] or '—'}", "", "🕓 Recent product events",
                      *(event_line(event) for event in history)])


def errors():
    cards = []
    for row in db.errors():
        detail = event_detail(row)
        cards.append(f"<b>Block {row['block_id']}  ·  {label(row['step'])}</b>\n"
                     f"{moment(row['started_at'])}  ·  {label(row['status'])}"
                     + (f"  ·  {escape(detail)}" if detail else ""))
    return {"text": "⚠️ <b>Recent failures</b>\n\n" +
            ("\n\n".join(cards) or "No recorded failures."), "html": True}


def footprint():
    config = db.configuration()
    root = db.ROOT / config["paths"]["root"]
    locations = {"GRIB workspace": root / config["paths"]["grib"],
                 "Staging¹": root / config["paths"]["temporary"],
                 "Published output": db.output_path(config),
                 "Pipeline logs": root / config["paths"]["logs"]}
    lines = ["💾 <b>Storage</b>", ""]
    for label, path in locations.items():
        if not path.exists():
            lines.append(f"{label} · absent")
            continue
        result = subprocess.run(["du", "-sb", "--", str(path.resolve())],
                                check=True, capture_output=True, text=True, timeout=4)
        lines.append(f"{label} · {size(int(result.stdout.split()[0]))}")
    lines.extend(["", "<i>¹ Staging may be included in GRIB.</i>"])
    return {"text": "\n".join(lines), "html": True}


def config():
    source = db.configuration()
    keys = {
        "period": ("start_date", "end_date", "block_size", "block_unit"),
        "domain": ("west", "east", "south", "north", "resolution_degrees", "resolution_metres"),
        "processing": ("output_frequency_hours", "compression_level", "deaccumulate"),
        "slurm": ("cpus_per_task", "memory", "time", "adaptive_time", "parallel_blocks"),
        "execution": ("resume", "max_attempts", "retry_delay_seconds", "stop_on_failure",
                      "retain_failed_block_files", "minimum_free_space_gb"),
    }
    sections = []
    for group, fields in keys.items():
        lines = [f"<b>{label(group)}</b>"]
        for key in fields:
            if key in source[group]:
                lines.append(f"{label(key)}  ·  {escape(str(source[group][key]))}")
        sections.append("\n".join(lines))
    return {"text": "⚙️ <b>Settings</b>\n\n" + "\n\n".join(sections), "html": True}


def getfile(name):
    with db.completed_file(name):
        return {"document": "archive", "name": name}


def dashboard():
    return overview()


def report():
    from reportlab.pdfgen import canvas

    blocks, outputs, stages = db.snapshot(include_stages=True)
    pdf = canvas.Canvas("cerra-report.pdf", pageCompression=1)
    pdf.setTitle("CERRA pipeline report")
    lines = [f"CERRA pipeline report — {local_time()}", "",
             f"{sum(row['status'] == 'COMPLETED' for row in blocks)} of {len(blocks)} blocks completed",
             f"{outputs['files']} validated output files / {size(outputs['bytes'])}", "",
             "Block coverage and latest events"]
    for row in blocks:
        lines.append(f"#{row['id']} {row['start_date']} to {row['end_date']}  {row['status']}  "
                     f"{row['step'] or 'no events'} {row['event_status'] or ''}")
    lines.extend(["", "Stage statistics", "Stage / status / sample count / mean elapsed seconds"])
    for row in stages:
        elapsed = f"{row['seconds']:.1f}" if row["seconds"] is not None else "—"
        lines.append(f"{row['step']} / {row['status']} / {row['samples']} / {elapsed}")

    y = 790
    for line in lines:
        for part in textwrap.wrap(line, width=96) or [""]:
            if y < 55:
                pdf.showPage()
                y = 790
            pdf.setFont("Helvetica", 10)
            pdf.drawString(45, y, part)
            y -= 15
    pdf.save()
    return {"document": "report", "name": "cerra-report.pdf"}


def manage(action, *args):
    if action in months.ACTIONS:
        result = months.preview(action, list(args), queue_states())
    else:
        result = months.show(args[0] if args else None, queue_states())
    result["text"] += "\n\n" + scheduler_summary()
    return result


COMMANDS = {
    "queue": command(lambda: manage("queue"), "Registered months by status"),
    "calendar": command(lambda year: manage("calendar",year), "Coverage for a year", "YYYY"),
    "add": command(lambda *args: manage("add",*args), "Preview new months", "YYYY-MM", "[END]", timeout=15),
    "remove": command(lambda *args: manage("remove",*args), "Withdraw waiting months and keep files", "YYYY-MM", "[END]", timeout=15),
    "reprocess": command(lambda *args: manage("reprocess",*args), "Rebuild completed or failed months", "YYYY-MM", "[END]", timeout=15),
    "start": command(overview, "Queue, scheduling and validated files"),
    "help": command(help_text, "List commands and arguments"),
    "ping": command(lambda: "Pong", "Check connectivity"),
    "status": command(status, "Current stage, transfer speed and runtime"),
    "time": command(local_time, "Show front node local time"),
    "jobs": command(jobs, "List current Slurm jobs"),
    "dispatch_status": command(dispatch_status, "Show the CERRA dispatcher state and next check"),
    "dispatch_start": command(lambda: set_dispatch_timer(running=True), "Resume automatic submissions and retries", timeout=12),
    "dispatch_stop": command(lambda: set_dispatch_timer(running=False), "Pause new submissions and let active jobs finish", timeout=12),
    "cerra": command(overview, "Summarize CERRA blocks and outputs"),
    "downloads": command(downloads, "List recent downloads"),
    "download": command(download, "Show a download and its event history", "NAME"),
    "bars": command(monitors.bars, "Progress bars for every download"),
    "timeline": command(monitors.timeline, "Chart download speed over the last five minutes"),
    "growth": command(monitors.disk_growth, "Disk history, download and write speeds"),
    "transfers": command(monitors.transfers, "Partial files, speed and estimated time left"),
    "stages": command(monitors.stages, "Compare pipeline stage timings"),
    "progress": command(progress, "Show completion by covered days"),
    "errors": command(errors, "List recent pipeline failures"),
    "footprint": command(footprint, "Show CERRA storage use", timeout=20),
    "config": command(config, "Show allowed pipeline settings"),
    "getfile": command(getfile, "Retrieve a completed archive by basename", "NAME"),
    "vram": command(vram, "GPU memory peaks from Slurm (JSON, last 5 jobs in 7 days)"),
    "ram": command(ram, "Download the system RAM report (JSON)"),
    "report": command(report, "Generate a pipeline PDF report", timeout=15),
    "dashboard": command(dashboard, "Open the interactive CERRA dashboard"),
}


def execute(name, arguments):
    spec = COMMANDS.get(name)
    if spec is None:
        raise db.UserError("Unknown command. Use /help.")
    if spec["executor"] != "local":
        raise db.UserError("This executor is unavailable.")
    if name == "bars" and len(arguments) == 1:
        return monitors.bars(arguments[0])
    if name not in months.ACTIONS and len(arguments) != len(spec["arguments"]):
        usage = " ".join((f"/{name}", *spec["arguments"]))
        raise db.UserError(f"Usage: {usage}")
    result = spec["handler"](*arguments)
    return {"text": result} if isinstance(result, str) else result


if __name__ == "__main__":
    try:
        print(json.dumps(execute(sys.argv[1], sys.argv[2:])))
    except db.UserError as exc:
        print(json.dumps({"text": str(exc), "failed": True}))
    except Exception:
        raise SystemExit(1) from None
