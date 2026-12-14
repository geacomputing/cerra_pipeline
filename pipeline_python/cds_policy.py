"""CERRA request limits and durable CDS error policy."""

import hashlib
import json
from datetime import date, datetime, timezone
from email.utils import parsedate_to_datetime
from math import prod

from requests import exceptions

from database import CONFIG


def load_policy():
    policy = json.loads(CONFIG.with_name('cds_limits.json').read_text())
    if policy['local']['max_concurrent_requests'] != 1:
        raise ValueError('CERRA requires exactly one concurrent CDS request')
    return policy


def fields(payload):
    return prod(len(payload[key]) for key in ('variable', 'day', 'time')) * len(
        payload.get('leadtime_hour', [0])
    )


def fingerprint(dataset, payload):
    normalized = {name: sorted(map(str, value if isinstance(value, list) else [value]))
                  for name, value in payload.items()}
    return hashlib.sha256(json.dumps([dataset, normalized], sort_keys=True).encode()).hexdigest()


def validate_requests(dataset, plan, policy):
    official = policy['official']
    if dataset != official['dataset'] or not plan:
        raise ValueError(f'No CERRA request policy for {dataset}')
    for _, key, payload in plan:
        if (len(payload['year']) != 1 or len(payload['month']) != 1 or
                payload['data_type'] != ['reanalysis'] or payload['data_format'] != 'grib'):
            raise ValueError(f'{key}: expected one CERRA reanalysis month in GRIB format')
        for name in ('variable', 'day', 'time', 'leadtime_hour'):
            if name in payload and (not payload[name] or len(set(payload[name])) != len(payload[name])):
                raise ValueError(f'{key}: empty or duplicate {name} selections')
        for day in payload['day']:
            requested = date(int(payload['year'][0]), int(payload['month'][0]), int(day))
            if requested < date.fromisoformat(official['first_available_date']):
                raise ValueError(f'{key}: {requested} precedes CERRA coverage')
        if not 0 < fields(payload) <= official['max_fields_per_request']:
            raise ValueError(f"{key}: {fields(payload)} fields exceeds {official['max_fields_per_request']}")


def error_code(exc):
    response = getattr(exc, 'response', None)
    if response is not None and response.status_code:
        return str(response.status_code)
    if isinstance(exc, exceptions.SSLError):
        return 'unknown'
    if isinstance(exc, (exceptions.Timeout, TimeoutError)):
        return 'timeout'
    if isinstance(exc, (exceptions.ConnectionError, exceptions.ChunkedEncodingError)):
        return 'connection'
    return 'unknown'


def retry_delay(policy, rule, attempt, headers, now=None):
    local = policy['local']
    delay = min(local['max_backoff_seconds'],
                rule['retry_delay_seconds'] * local['backoff_multiplier'] ** (attempt - 1))
    value = headers.get('Retry-After')
    if value is not None:
        try:
            server = int(value)
        except ValueError:
            try:
                server = (parsedate_to_datetime(value) - (now or datetime.now(timezone.utc))).total_seconds()
            except (ValueError, TypeError, OverflowError):
                server = 0
        delay = max(delay, server)
    return delay


class CDSFailure(RuntimeError):
    def __init__(self, message, exit_code, retry=False):
        super().__init__(message)
        self.exit_code = exit_code
        self.retry = retry
