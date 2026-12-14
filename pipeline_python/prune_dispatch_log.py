"""Keep recent systemd dispatcher checks together in the log."""

import os
import re
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

RETENTION_MINUTES = 90
TIMESTAMP = re.compile(r"^\[\d{4}-\d{2}-\d{2}T[^\]\s]+\] ")
START = re.compile(r"^CERRA dispatch(?:er check)? started (\S+)$", re.MULTILINE)


def prune(path):
    cutoff = datetime.now(timezone.utc) - timedelta(minutes=RETENTION_MINUTES)
    contents = path.read_text(errors="replace") if path.exists() else ""
    starts = list(START.finditer(contents))
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as output:
        temporary = Path(output.name)
        try:
            output.write(f"CERRA dispatcher log retention: {RETENTION_MINUTES} minutes\n\n")
            for index, start in enumerate(starts):
                if datetime.fromisoformat(start[1]) >= cutoff:
                    end = starts[index + 1].start() if index + 1 < len(starts) else len(contents)
                    record = contents[start.start():end].rstrip("\n").splitlines()
                    output.write(record[0] + "\n")
                    for line in record[1:]:
                        output.write(line + "\n" if TIMESTAMP.match(line) else f"[{start[1]}] {line}\n")
            output.close()
            permissions = path.stat().st_mode & 0o777 if path.exists() else 0o644
            temporary.chmod(permissions)
            os.replace(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)


if __name__ == "__main__":
    if sys.argv[1] == "--timestamp":
        for line in sys.stdin:
            timestamp = datetime.now().astimezone().isoformat(timespec="seconds")
            print(f"[{timestamp}] {line}", end="", flush=True)
    else:
        prune(Path(sys.argv[1]))
