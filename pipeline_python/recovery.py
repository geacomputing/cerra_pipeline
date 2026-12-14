"""Reconcile stage checkpoints against CERRA working files and the archive."""

from pathlib import Path

from cds_policy import fingerprint
from download_cerra import download_folder, prepare_download, record_complete, requests
from merge_cerra import verify_grib
from process_cerra import verify_remap
from validate_cerra import (check_archived_stress, checksum, inspect_file, output_paths,
                            record_output, validated_digest)
from database import CONFIG

CHECKPOINTS = ('PENDING', 'DOWNLOADED', 'INTERPOLATED', 'MERGED', 'VERIFIED', 'VALIDATED', 'COMPLETED')


def verified_candidate(target, partial, check):
    """Prefer a verified published file, then a completed but unpromoted partial."""
    for path in (target, partial):
        if path.is_symlink():
            raise ValueError(f'Expected a regular checkpoint file at {path}')
        if not path.exists():
            continue
        if not path.is_file():
            raise ValueError(f'Expected a regular checkpoint file at {path}')
        try:
            return path, check(path)
        except (FileNotFoundError, ValueError, EOFError, KeyError) as exc:
            if path.exists():
                print(f'Invalid checkpoint {path}: {exc}', flush=True)
        except OSError as exc:
            # NetCDF decoding failures may have no errno or a library error code.
            if exc.errno is not None and exc.errno > 0:
                raise
            print(f'Unreadable checkpoint {path}: {exc}', flush=True)
    return None, None


def reconcile(conn, config, block_id, start, end, status, *, apply=False):
    """Return the strongest verified checkpoint and keys needing CDS access."""
    root = (CONFIG.parent / config['paths']['root']).resolve()
    staging = root / config['paths']['temporary'] / f'block_{block_id:06d}'
    hourly, archive = output_paths(config, block_id, start, end)
    grib = download_folder(config, block_id)
    if staging.is_symlink() or grib.is_symlink():
        raise ValueError(f'Unexpected working directory symlink for block {block_id}')
    db_output = conn.execute('SELECT block_id, file_size, checksum, validated FROM outputs WHERE file_path=%s',
                             (str(archive),)).fetchone()
    if db_output and db_output[0] != block_id:
        raise ValueError(f'Archive path owned by another block: {archive}')

    staged_digest = validated_digest(conn, block_id, config)

    def final_digest(path):
        check_archived_stress(path, config)
        actual = None
        if db_output and db_output[3]:
            digest = db_output[2]
            actual = checksum(path)
            if path.stat().st_size == db_output[1] and digest == actual:
                return digest
            if not staged_digest:
                raise ValueError('Archive differs from its validated checksum')
        if staged_digest:
            if (actual or checksum(path)) != staged_digest:
                raise ValueError('Archive differs from the verified staging checksum')
            return staged_digest
        return inspect_file(path, config, start, end)

    source, digest = verified_candidate(archive, archive.with_suffix('.part.nc'), final_digest)
    missing = []
    output_already_recorded = (source == archive and db_output and db_output[3]
                               and db_output[2] == digest and archive.stat().st_size == db_output[1])
    if source:
        checkpoint = 'COMPLETED' if status == 'COMPLETED' else 'VALIDATED'
        if apply and not output_already_recorded:
            if source != archive:
                source.replace(archive)
            record_output(conn, block_id, archive, digest)
    elif status == 'COMPLETED':
        # Completed coverage is kept in the plan even if its archive needs operator repair.
        raise RuntimeError(f'Completed block {block_id} has no verified archive')
    else:
        def staged_checkpoint(path):
            check_archived_stress(path, config)
            if staged_digest and checksum(path) == staged_digest:
                return 'VERIFIED'
            inspect_file(path, config, start, end)
            return 'MERGED'

        source, checkpoint = verified_candidate(hourly, hourly.with_suffix('.part.nc'), staged_checkpoint)
        if source:
            if apply and source != hourly:
                source.replace(hourly)
        else:
            plan = list(requests(config, start, end))
            remapped = {}
            for _, key, payload in plan:
                target = staging / f'{key}.nc'
                candidate, _ = verified_candidate(
                    target, staging / f'{key}.part.nc',
                    lambda path: verify_remap(path, config, payload),
                )
                if candidate:
                    remapped[key] = candidate
                    if apply and candidate != target:
                        candidate.replace(target)
            if len(remapped) == len(plan):
                checkpoint = 'INTERPOLATED'
            else:
                dataset = config['cds']['dataset']
                for _, key, payload in plan:
                    if key in remapped:
                        continue
                    target = grib / f'{key}.grib'
                    candidate, _ = verified_candidate(
                        target, target.with_suffix('.grib.part'),
                        lambda path: verify_grib(path, payload, config),
                    )
                    if candidate and apply:
                        prepare_download(block_id, dataset, key, payload, target)
                        if candidate != target:
                            candidate.replace(target)
                        record_complete(block_id, key, target)
                    elif not candidate:
                        missing.append((key, payload))
                checkpoint = 'PENDING' if missing else 'DOWNLOADED'
                if missing and not config['execution'].get('retain_failed_block_files', True):
                    missing = [(key, payload) for _, key, payload in plan]

    if apply and checkpoint != status:
        message = f'{status} -> {checkpoint}'
        print(f'Block {block_id} reconciled {message}', flush=True)
        conn.execute('UPDATE blocks SET status=%s, error_message=NULL WHERE id=%s', (checkpoint, block_id))
        conn.execute("""
            INSERT INTO pipeline_events (block_id, step, status, message)
            VALUES (%s, 'RECONCILING', 'COMPLETED', %s)
        """, (block_id, message))
    return checkpoint, missing


def cds_candidates(conn, block_id, dataset, missing):
    """Check durable identity, terminal status, and retry deadlines for missing GRIBs."""
    for key, payload in missing:
        row = conn.execute("""
            SELECT request_fingerprint, cds_request_id, status, retry_at, retry_at > NOW(),
                   last_submission_at
            FROM downloads WHERE block_id=%s AND product_type=%s
        """, (block_id, key)).fetchone()
        if row is None:
            continue
        identity, request_id, status, deadline, deferred, submitted_at = row
        if identity and identity != fingerprint(dataset, payload):
            raise ValueError(f'{key}: configured request differs from the tracked CDS request')
        yield key, request_id, status, deadline if deferred else None, submitted_at, payload
