"""Small, durable memory report for each CERRA monthly Slurm job."""
import json
import math
import os
import re
import sys
import tempfile
import threading
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath

MIB = 1024**2
REPORT_NAME = 'memory_report.json'
SCHEMA_VERSION = 2


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec='seconds')


def mib_ceil(value):
    return math.ceil(value / MIB) if value is not None else None


def requested_mib(config, env=None):
    """Use Slurm's actual allocation request; config is only a fallback."""
    env = os.environ if env is None else env
    for key in ('SLURM_MEM_PER_NODE', 'SLURM_MEM_PER_CPU'):
        try:
            value = int(env[key])
            if value <= 0:
                continue
            if key == 'SLURM_MEM_PER_CPU':
                value *= int(env['SLURM_CPUS_PER_TASK'])
            return value, key
        except (KeyError, ValueError):
            pass
    match = re.fullmatch(r'(\d+(?:\.\d+)?)([KMGT]?)', str(config['slurm']['memory']).upper())
    if not match:
        return None, 'unavailable'
    amount, suffix = match.groups()
    scale = {'K': 1/1024, '': 1, 'M': 1, 'G': 1024, 'T': 1024**2}[suffix]
    value = math.ceil(float(amount) * scale)
    return (value if value > 0 else None), 'config'


def read_int(path):
    try:
        return int(path.read_text().strip())
    except (OSError, ValueError):
        return None


def unescape_mount(value):
    return re.sub(r'\\([0-7]{3})', lambda m: chr(int(m.group(1), 8)), value)


def job_cgroup(job, cgroup_text, mountinfo):
    """Resolve the Slurm job ancestor, not a node/user/step-wide substitute."""
    if not job or not str(job).isdigit():
        return None
    for line in cgroup_text.splitlines():
        try:
            _, controllers, raw_path = line.split(':', 2)
        except ValueError:
            continue
        v2 = not controllers
        if not v2 and 'memory' not in controllers.split(','):
            continue
        path = PurePosixPath(raw_path)
        ancestor = next((p for p in (path, *path.parents)
                         if p.name in (f'job_{job}', f'job_{job}.scope')), None)
        if ancestor is None:
            continue
        for line in mountinfo.splitlines():
            if ' - ' not in line:
                continue
            left, right = line.split(' - ', 1)
            fields, fs = left.split(), right.split()
            if len(fields) < 5 or len(fs) < 3:
                continue
            if v2 and fs[0] != 'cgroup2':
                continue
            if not v2 and (fs[0] != 'cgroup' or 'memory' not in fs[2].split(',')):
                continue
            root = PurePosixPath(unescape_mount(fields[3]))
            try:
                relative = ancestor.relative_to(root)
            except ValueError:
                continue
            folder = Path(unescape_mount(fields[4])) / relative
            peak = folder / ('memory.peak' if v2 else 'memory.max_usage_in_bytes')
            current = folder / ('memory.current' if v2 else 'memory.usage_in_bytes')
            if read_int(peak) is not None:
                return peak, 'slurm_job_cgroup_peak'
            if read_int(current) is not None:
                return current, 'slurm_job_cgroup_sampled'
    return None


def process_tree_rss(pid):
    """Fallback: sampled sum of process RSS; shared pages may be counted twice."""
    children, rss = {}, {}
    try:
        # Some kernels or procfs mounts do not expose task/children.
        # PPid works across both cases; never read other processes' command lines.
        for folder in Path('/proc').iterdir():
            if not folder.name.isdigit():
                continue
            try:
                fields = {}
                for line in (folder / 'status').read_text().splitlines():
                    if line.startswith(('PPid:', 'VmRSS:')):
                        key, value = line.split(':', 1)
                        fields[key] = int(value.split()[0])
                child = int(folder.name)
                children.setdefault(fields['PPid'], []).append(child)
                if 'VmRSS' in fields:
                    rss[child] = fields['VmRSS'] * 1024
            except (OSError, ValueError, KeyError):
                continue
    except OSError:
        return None
    pending, seen, total, found = [pid], set(), 0, False
    while pending:
        child = pending.pop()
        if child in seen:
            continue
        seen.add(child)
        if child in rss:
            total += rss[child]
            found = True
        pending.extend(children.get(child, ()))
    return total if found else None


def make_reader(job):
    try:
        result = job_cgroup(job, Path('/proc/self/cgroup').read_text(),
                            Path('/proc/self/mountinfo').read_text())
    except OSError:
        result = None
    if result:
        path, method = result
        return lambda: read_int(path), method
    return lambda: process_tree_rss(os.getpid()), 'sampled_process_tree_rss'


def atomic_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    name = None
    try:
        with tempfile.NamedTemporaryFile(mode='w', dir=path.parent, prefix='.memory-',
                                         suffix='.tmp', delete=False) as out:
            name = Path(out.name)
            json.dump(data, out, separators=(',', ':'), allow_nan=False)
            out.write('\n')
            out.flush()
            os.fsync(out.fileno())
        name.replace(path)
    finally:
        if name is not None:
            name.unlink(missing_ok=True)


def block_key(block_id, start_date, end_date):
    # The database may be recreated and issue the same ID for a different month.
    return f'{block_id}:{start_date}:{end_date}'


def invalid_constant(value):
    raise ValueError(f'invalid JSON constant: {value}')


def load_report(path):
    if not path.exists():
        return {'schema_version': SCHEMA_VERSION, 'blocks': {}}
    data = json.loads(path.read_text(), parse_constant=invalid_constant)
    if (not isinstance(data, dict) or type(data.get('schema_version')) is not int
            or data['schema_version'] not in (1, SCHEMA_VERSION)
            or not isinstance(data.get('blocks'), dict)):
        raise ValueError('unsupported memory report format')

    legacy = data['schema_version'] == 1
    blocks = {}
    for key, block in data['blocks'].items():
        if (not isinstance(block, dict)
                or not isinstance(block.get('start_date'), str)
                or not isinstance(block.get('end_date'), str)
                or not isinstance(block.get('attempts'), dict)):
            raise ValueError(f'invalid memory report block: {key}')
        block_id = key if legacy else block.get('block_id')
        if not isinstance(block_id, str):
            raise ValueError(f'invalid memory report block ID: {key}')
        identity = block_key(block_id, block['start_date'], block['end_date'])
        if (not legacy and key != identity) or identity in blocks:
            raise ValueError(f'inconsistent memory report block identity: {key}')
        for attempt, record in block['attempts'].items():
            if (not isinstance(record, dict)
                    or not isinstance(record.get('measurement'), str)
                    or 'peak_used_mib' not in record
                    or (record['peak_used_mib'] is not None
                        and (type(record['peak_used_mib']) is not int
                             or record['peak_used_mib'] < 0))):
                raise ValueError(f'invalid memory report attempt: {key}/{attempt}')
        blocks[identity] = {**block, 'block_id': block_id}

    # Migrate only in memory. Malformed files are never overwritten, and a valid
    # report will be written atomically on the next recorded job.
    return {**data, 'schema_version': SCHEMA_VERSION, 'blocks': blocks}


class MemoryMonitor:
    """One bounded JSON report; update only on a new MiB peak or status change."""

    def __init__(self, path, config, block_id, job_id, start_date, end_date, interval=1):
        self.path = Path(path)
        self.interval = interval
        self.stop = threading.Event()
        self.thread = None
        self.data = self.record = None
        self.warned = False
        self.block_id = str(block_id)
        self.job_id = str(job_id) if job_id else None
        self.start_date, self.end_date = str(start_date), str(end_date)
        self.requested, self.request_source = requested_mib(config)
        self.reader, self.method = make_reader(self.job_id)

    def warn(self, exc):
        if not self.warned:
            print(f'Memory report unavailable: {exc}', file=sys.stderr, flush=True)
            self.warned = True

    def save(self):
        try:
            atomic_json(self.path, self.data)
        except (OSError, ValueError) as exc:
            self.warn(exc)

    def sample(self):
        if self.record is None:
            return False
        try:
            value = mib_ceil(self.reader())
        except (OSError, ValueError) as exc:
            self.warn(exc)
            return False
        old = self.record['peak_used_mib']
        if value is not None and (old is None or value > old):
            self.record['peak_used_mib'] = value
            self.record['peak_observed_at_utc'] = utc_now()
            return True
        return False

    def loop(self):
        while not self.stop.wait(self.interval):
            if self.sample():
                self.save()

    def __enter__(self):
        try:
            self.data = load_report(self.path)
            key = block_key(self.block_id, self.start_date, self.end_date)
            block = self.data['blocks'].setdefault(key, {
                'block_id': self.block_id, 'start_date': self.start_date,
                'end_date': self.end_date, 'attempts': {}})
            attempt = self.job_id or f'manual-{utc_now()}'
            # Keep distinct retries; do not silently erase a higher saved peak for a repeated job ID.
            self.record = block['attempts'].setdefault(attempt, {
                'job_id': self.job_id, 'requested_mib': self.requested,
                'request_source': self.request_source, 'peak_used_mib': None,
                'peak_observed_at_utc': None, 'measurement': self.method,
                'started_at_utc': utc_now(), 'status': 'running'})
            if self.record['measurement'] != self.method:
                raise ValueError('memory measurement changed within the same job')
            self.record['status'] = 'running'
            self.record.pop('finished_at_utc', None)
            self.sample()
            self.save()
            self.thread = threading.Thread(target=self.loop, name='cerra-memory', daemon=True)
            self.thread.start()
        except (OSError, ValueError, TypeError, KeyError) as exc:
            self.record = None
            self.warn(exc)
        return self

    def __exit__(self, exc_type, exc, tb):
        self.stop.set()
        if self.thread is not None:
            self.thread.join()
        if self.record is not None:
            self.sample()
            self.record['status'] = 'failed' if exc_type is not None else 'completed'
            self.record['finished_at_utc'] = utc_now()
            self.save()
        return False
