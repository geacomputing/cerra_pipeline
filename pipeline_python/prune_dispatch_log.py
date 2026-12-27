"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

# Rotate file logs while keeping open append descriptors valid.

from datetime import datetime
import fcntl
import json
from pathlib import Path
import stat
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
MAX_BYTES = 200_000
MAX_AGE = 7200


def rotate(root, now):
    logs = root / 'logs'
    state = logs / '.rotation.json'
    with (logs / '.rotation.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        previous = json.loads(state.read_text()) if state.exists() else {}
        current = {}
        due = []
        paths = [root / 'postgres.log', root / 'telegram_controller/state/dispatcher.log']
        for pattern in ('*.log', 'cerra_*.out', 'cerra_*.err'):
            paths.extend(logs.glob(pattern))
        for path in paths:
            try:
                info = path.lstat()
            except FileNotFoundError:
                continue
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or not info.st_size:
                continue
            key = f'{info.st_dev}:{info.st_ino}'
            start = previous.get(key, min(info.st_mtime, now))
            if info.st_size >= MAX_BYTES or now-start >= MAX_AGE:
                due.append(path)
            else:
                current[key] = start
        if due:
            with tempfile.NamedTemporaryFile(mode='w', dir=logs) as config:
                for path in due:
                    print(json.dumps(str(path)), '{', file=config)
                    print('    copytruncate\n    compress\n    rotate 5\n    notifempty\n    missingok\n}', file=config)
                config.flush()
                subprocess.run(['/usr/sbin/logrotate', '-f', '-s', '/dev/null', config.name], check=True)
        if current != previous:
            temp = state.with_suffix('.tmp')
            temp.write_text(json.dumps(current))
            temp.replace(state)


if __name__ == '__main__':
    if sys.argv[1:] == ['--timestamp']:
        for line in sys.stdin:
            timestamp = datetime.now().astimezone().isoformat(timespec='seconds')
            print(f'[{timestamp}] {line}', end='', flush=True)
    else:
        rotate(ROOT, time.time())
