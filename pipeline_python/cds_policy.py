"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

# CERRA request limits and request identities.

import hashlib
import json
from datetime import date
from math import prod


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
