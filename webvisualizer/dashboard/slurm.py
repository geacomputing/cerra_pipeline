"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

import getpass
import os
import re
import subprocess
from datetime import datetime

from django.conf import settings


QUEUE_FIELDS = ("id", "name", "state", "start", "account", "partition",
                "cpus", "memory", "limit", "reason")
HISTORY_FIELDS = ("id", "name", "state", "start", "end", "elapsed", "exit_code", "limit_minutes")


def query(*args):
    env = dict(os.environ, TZ=settings.TIME_ZONE, SLURM_TIME_FORMAT="%Y-%m-%dT%H:%M:%S%z")
    return subprocess.run(args, text=True, capture_output=True, timeout=4, check=False, env=env)


def rows(output, fields):
    for line in output.splitlines():
        values = line.split("|")
        if len(values) == len(fields):
            yield dict(zip(fields, values))


def queue():
    user = os.environ.get("CERRA_SLURM_USER", getpass.getuser())
    command = query("squeue", "-h", "-u", user, "-o", "%i|%j|%T|%S|%a|%P|%C|%m|%l|%R")
    command.check_returncode()
    return {row["id"]: row for row in rows(command.stdout, QUEUE_FIELDS)}


def history(job_ids):
    if not job_ids:
        return {}
    command = query("sacct", "-n", "-P", "-X", "-D", "-j", ",".join(sorted(job_ids)),
                    "-o", "JobIDRaw,JobName,State%32,Start,End,Elapsed,ExitCode,TimelimitRaw")
    command.check_returncode()
    records = {}
    for row in rows(command.stdout, HISTORY_FIELDS):
        previous = records.get(row["id"])
        if not previous or accounting_date(row) >= accounting_date(previous):
            row["ended_at"] = datetime.fromisoformat(row["end"]) if row["end"][:4].isdigit() else None
            records[row["id"]] = row
    return records


def accounting_date(row):
    # A recurring job can have a new pending record and several prior executions.
    return max(timestamp(row["end"]), timestamp(row["start"]))


def timestamp(value):
    if value[:4].isdigit():
        return datetime.fromisoformat(value).timestamp()
    return float("-inf")


def walltime_seconds(queued, accounting):
    if queued:
        # squeue prints minutes:seconds, hours:minutes:seconds, or days-hours:minutes:seconds.
        match = re.fullmatch(r"(?:(\d+)-)?(?:(\d+):)?(\d+):(\d{2})", queued["limit"])
        if match:
            days, hours, minutes, seconds = (int(value or 0) for value in match.groups())
            return days * 86400 + hours * 3600 + minutes * 60 + seconds
    if accounting and accounting["limit_minutes"].isdigit():
        return int(accounting["limit_minutes"]) * 60
    return None
