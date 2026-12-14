"""Submit CDS jobs with durable identities and recover their results."""

from contextlib import contextmanager
import hashlib
import json
import re
import shutil
import time

import requests
from datetime import datetime, timedelta, timezone

from cds_policy import CDSFailure, error_code, fingerprint, retry_delay
from database import connect


class CDSConfigurationError(ValueError):
    """The local CDS credentials or API URL are missing or invalid."""


def client_for(policy):
    from cdsapi.api import get_url_key_verify
    from ecmwf.datastores import Client

    try:
        url, key, verify = get_url_key_verify(None, None, None)
    except Exception as exc:
        raise CDSConfigurationError('Check CDS credentials in ~/.cdsapirc') from exc
    if not key or ':' in key:
        raise CDSConfigurationError('A current CDS personal access token is required')
    return Client(url=url, key=key, verify=verify, cleanup=False, maximum_tries=1,
                  timeout=policy['local']['network_timeout_seconds'])


def pending_request(conn, block_id, key):
    return conn.execute("""
        SELECT cds_request_id, status, retry_count, retry_at, last_submission_at
        FROM downloads WHERE block_id=%s AND product_type=%s
    """, (block_id, key)).fetchone()


def persist_failure(block_id, key, policy, code, operation, exc, clear_id=False,
                    uncertain=False, diagnostic=None):
    """Commit retry state and its event together, before returning to Slurm."""
    rule = policy['errors'].get(code, policy['errors']['unknown'])
    response = getattr(exc, 'response', None)
    with connect() as conn:
        request_id, _, previous, _, _ = pending_request(conn, block_id, key)
        attempt = previous + 1
        retry = rule['retry'] and attempt <= policy['local']['max_retry_attempts']
        delay = retry_delay(policy, rule, attempt, response.headers if response is not None else {})
        deadline = datetime.now(timezone.utc) + timedelta(seconds=delay) if retry else None
        details = dict(code=code, description=rule['description'], request_key=key,
                       request_id=request_id, operation=operation, retry_attempt=attempt,
                       retry_after=deadline.isoformat() if deadline else None,
                       recovery_strategy=rule['recovery_strategy'], exit_code=rule['exit_code'],
                       exception_type=type(exc).__name__, http_status=response.status_code if response is not None else None,
                       retry_delay_seconds=delay if retry else None, diagnostic=diagnostic)
        if uncertain:
            details['recovery_strategy'] = 'Look up the original submission before retrying'
        message = json.dumps({name: details[name] for name in rule['record']})
        status = ('SUBMITTING' if uncertain else 'RETRY') if retry else 'TERMINAL'
        conn.execute("""
            UPDATE downloads SET status=%s, retry_count=%s, retry_at=%s,
                cds_request_id=CASE WHEN %s THEN NULL ELSE cds_request_id END
            WHERE block_id=%s AND product_type=%s
        """, (status, attempt, deadline, clear_id, block_id, key))
        conn.execute("""
            INSERT INTO pipeline_events (block_id, step, status, message, variable, slurm_job_id)
            SELECT id, 'CDS_ERROR', 'FAILED', %s, %s, slurm_job_id FROM blocks WHERE id=%s
        """, (message, key, block_id))
    # Do not log exceptions that might contain credentials or signed download URLs.
    print(f"{rule['terminal_message']}: {message}", flush=True)
    return CDSFailure(f"{rule['terminal_message']}: {message}", rule['exit_code'], retry)


def find_submission(client, dataset, payload, submitted_at):
    """Find an unambiguous CDS acknowledgement lost between POST and commit."""
    matches = []
    expected = fingerprint(dataset, payload)
    for request_id in client.get_jobs(limit=30, sortby='-created').request_ids:
        try:
            remote = client.get_remote(request_id)
            if remote.created_at < submitted_at - timedelta(seconds=15):
                continue
            if remote.collection_id == dataset and fingerprint(dataset, remote.request) == expected:
                matches.append(remote)
        except requests.HTTPError as exc:
            if error_code(exc) not in ('404', '410'):
                raise
    return matches[0] if len(matches) == 1 else None


@contextmanager
def measure_cds_stage(block_id, key, step):
    started_at = datetime.now(timezone.utc)
    started = time.monotonic()
    status = 'FAILED'
    metrics = {}
    try:
        yield metrics
        status = 'COMPLETED'
    finally:
        elapsed = time.monotonic() - started
        with connect() as conn:
            conn.execute("""
                INSERT INTO pipeline_events (block_id, step, status, variable, slurm_job_id,
                    started_at, completed_at, duration_seconds, message)
                SELECT id, %s, %s, %s, slurm_job_id, %s, NOW(), %s, %s
                FROM blocks WHERE id=%s
            """, (step, status, key, started_at, elapsed, json.dumps(metrics), block_id))


def retrieve(client, block_id, key, dataset, payload, partial, policy, minimum_free):
    """Reuse an existing job or persist a new CDS ID before polling for its result."""
    from ecmwf.datastores.processing import DownloadError, ProcessingFailedError
    from requests.exceptions import ConnectTimeout

    with connect() as conn:
        request_id, status, _, retry_at, submitted_at = pending_request(conn, block_id, key)
    if status == 'TERMINAL':
        raise CDSFailure(f'{key}: CDS request requires intervention', 65)
    now = datetime.now(timezone.utc)
    if retry_at and retry_at > now:
        raise CDSFailure(f'{key}: CDS retry deferred until {retry_at}', 75, retry=True)

    operation = 'recover' if status == 'SUBMITTING' and not request_id else 'lookup'
    try:
        with measure_cds_stage(block_id, key, 'CDS_WAIT'):
            if operation == 'recover':
                remote = find_submission(client, dataset, payload, submitted_at)
                if remote is None:
                    raise TimeoutError('No unique CDS acknowledgement found')
                request_id = remote.request_id
            elif request_id:
                remote = client.get_remote(request_id)
            else:
                operation = 'submit'
                with connect() as conn:
                    last = conn.execute('SELECT max(last_submission_at) FROM downloads').fetchone()[0]
                if last:
                    delay = (last - now).total_seconds() + policy['local']['min_submission_interval_seconds']
                    if delay > 0:
                        time.sleep(delay)
                with connect() as conn:
                    conn.execute("""
                        UPDATE downloads SET status='SUBMITTING', retry_at=NULL, last_submission_at=NOW()
                        WHERE block_id=%s AND product_type=%s
                    """, (block_id, key))
                remote = client.submit(dataset, payload)
                request_id = remote.request_id
            with connect() as conn:
                conn.execute("""
                    UPDATE downloads SET cds_request_id=%s, status='DOWNLOADING', retry_at=NULL
                    WHERE block_id=%s AND product_type=%s
                """, (request_id, block_id, key))

            operation = 'poll'
            while not remote.results_ready:
                time.sleep(policy['local']['poll_interval_seconds'])
            result = remote.get_results()
        operation = 'download'
        cap = policy['official']['max_download_bytes']
        if cap is not None and result.content_length > cap:
            raise CDSFailure(f'{key}: result exceeds documented CDS volume limit', 65)
        if shutil.disk_usage(partial.parent).free < minimum_free + result.content_length:
            raise CDSFailure(f'{key}: insufficient free disk space for CDS result', 75)
        partial.unlink(missing_ok=True)
        metadata = result.asset.get('file:checksum')
        expected_digest = None
        if isinstance(metadata, str):
            # STAC commonly supplies a hex-encoded SHA-256 multihash.
            checksum_match = re.fullmatch(r'(?:1220|sha256:)?([a-fA-F0-9]{64})', metadata)
            if checksum_match:
                expected_digest = checksum_match.group(1).lower()
        digest = hashlib.sha256() if expected_digest else None
        # Stream the signed asset directly so the central policy receives HTTP errors.
        with measure_cds_stage(block_id, key, 'CDS_TRANSFER') as metrics:
            metrics.update(bytes=0, expected_bytes=result.content_length)
            with requests.get(result.location, stream=True,
                              timeout=policy['local']['network_timeout_seconds']) as response:
                response.raise_for_status()
                with partial.open('xb') as output:
                    for chunk in response.iter_content(chunk_size=8 * 1024 * 1024):
                        output.write(chunk)
                        metrics['bytes'] += len(chunk)
                        if digest is not None:
                            digest.update(chunk)
            if partial.stat().st_size != result.content_length:
                raise DownloadError('Transfer length differs from CDS result metadata')
            if digest is not None and digest.hexdigest() != expected_digest:
                raise DownloadError('Transfer checksum differs from CDS result metadata')
    except CDSFailure:
        raise
    except Exception as exc:
        code = error_code(exc)
        expired = operation in ('lookup', 'poll') and code in ('404', '410')
        # A CDN 404 can be a stale asset URL while the CDS request still exists.
        if operation == 'download' and code in ('403', '404', '410'):
            code = 'transfer'
        if isinstance(exc, ProcessingFailedError):
            remote_status = getattr(remote, 'last_status', None)
            expired = remote_status in ('deleted', 'dismissed')
            code = 'processing'
        if isinstance(exc, DownloadError):
            code = 'transfer'
        uncertain = operation == 'recover' or (
            operation == 'submit' and code in ('408', '500', '502', '503', '504', 'timeout', 'connection', 'unknown')
            and not isinstance(exc, ConnectTimeout)
        )
        raise persist_failure(block_id, key, policy, 'expired' if expired else code,
                              operation, exc, clear_id=expired, uncertain=uncertain) from None
