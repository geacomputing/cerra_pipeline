"""Verify published CERRA outputs and clean up their working files.

Marco Miani - The Cyprus Institute - 2026
"""

import argparse
import errno
import json
import shutil
from pathlib import Path
from database import connect, start_step, fail_step
from download_cerra import download_folder, requests
from validate_cerra import check_archived_stress, checksum as file_checksum, output_paths

CONFIG = Path(__file__).resolve().parents[1] / 'config.json'


def clear_download_workspace(block_id, config, start, end):
    """Remove only this block's working directories and unpublished archive copy."""
    hourly, archive = output_paths(config, block_id, start, end)
    partial = archive.with_suffix('.part.nc')
    folders = (download_folder(config, block_id), hourly.parent)
    for folder in folders:
        if folder.is_symlink() or archive.resolve().is_relative_to(folder.resolve()):
            raise RuntimeError(f'Unsafe retry cleanup directory: {folder}')
    if partial.is_symlink():
        raise RuntimeError(f'Unsafe retry cleanup path: {partial}')
    for folder in folders:
        if folder.exists():
            shutil.rmtree(folder)
            print(f'Cleared retry directory: {folder}', flush=True)
    partial.unlink(missing_ok=True)


def cleanup_block(block_id, config, dry_run=False):
    """Verify the published file and clear this block’s processing intermediates."""
    root = (CONFIG.parent / config['paths']['root']).resolve()
    folder = root / config['paths']['grib'] / f'block_{block_id:06d}'
    if folder.is_symlink():
        raise RuntimeError(f'Unsafe download directory: {folder}')
    # Read the block, its validated output record, and the original download inventory.
    with connect() as conn:
        block = conn.execute('SELECT start_date,end_date,status FROM blocks WHERE id=%s', (block_id,)).fetchone()
        outputs = conn.execute('SELECT file_path,file_size,checksum FROM outputs WHERE block_id=%s AND validated=TRUE', (block_id,)).fetchall()
        downloads = conn.execute('SELECT file_path FROM downloads WHERE block_id=%s', (block_id,)).fetchall()
    if not block or block[2] not in ('VALIDATED','CLEANING'):
        raise RuntimeError(f'Block not ready: {block}')
    start,end,_ = block
    target = root / config['paths']['output'] / f'cerra_{start:%Y%m%d}_{end:%Y%m%d}.nc'
    # Require a single validated output at the expected date-based path.
    if len(outputs) != 1 or Path(outputs[0][0]).resolve() != target.resolve():
        raise RuntimeError('Missing or ambiguous validated output')
    _, size, checksum = outputs[0]
    if not target.is_file() or target.stat().st_size != size or not checksum:
        raise RuntimeError('Output missing or size/checksum metadata invalid')
    check_archived_stress(target, config)
    if file_checksum(target) != checksum:
        raise RuntimeError('Output checksum mismatch')
    # Restrict cleanup to tracked GRIB files inside this block’s download directory.
    paths = set()
    for (filename,) in downloads:
        if not filename:
            continue
        path = Path(filename)
        if path.is_symlink() or path.resolve().parent != folder.resolve() or path.suffix != '.grib':
            raise RuntimeError(f'Unsafe cleanup path: {path}')
        paths.add(path)
    staging = root / config['paths']['temporary'] / f'block_{block_id:06d}'
    if staging.is_symlink():
        raise RuntimeError(f'Unsafe staging directory: {staging}')
    intermediates = [staging / 'hourly.nc', staging / 'hourly.part.nc']
    intermediates.append(target.with_suffix('.part.nc'))
    for _, key, _ in requests(config, start, end):
        grib = folder / f'{key}.grib'
        if grib.is_symlink():
            raise RuntimeError(f'Unsafe download path: {grib}')
        if grib.is_file():
            paths.add(grib)
        intermediates.append(folder / f'{key}.grib.part')
        for suffix in ('.nc', '.part.nc', '.ordinary.nc', '.wind.nc', '.stress.nc', '.stress.grib'):
            intermediates.append(staging / (key + suffix))
    intermediates = [path for path in intermediates if path.exists() or path.is_symlink()]
    if target.resolve() in {path.resolve() for path in intermediates}:
        raise RuntimeError('Published output overlaps a processing intermediate')
    # Show which files would be kept or deleted, including during a dry run.
    enabled = config['execution']['delete_grib_after_validation']
    for path in sorted(paths):
        print(f'{"DELETE" if enabled else "KEEP"}: {path}', flush=True)
    for path in intermediates:
        print(f'DELETE: {path}', flush=True)
    if dry_run:
        for directory in (staging, folder):
            print(f'REMOVE IF EMPTY: {directory}', flush=True)
        return
    event = start_step(block_id,'CLEANING')
    try:
        if enabled:
            for path in sorted(paths):
                # Allow missing source files so interrupted cleanup can resume.
                path.unlink(missing_ok=True)
                with connect() as conn:
                    conn.execute("UPDATE downloads SET status='DELETED' WHERE block_id=%s AND file_path=%s", (block_id,str(path)))
        for path in intermediates:
            path.unlink(missing_ok=True)
        for directory in (staging, folder):
            try:
                directory.rmdir()
            except FileNotFoundError:
                continue
            except OSError as exc:
                if exc.errno not in (errno.ENOTEMPTY, errno.EEXIST):
                    raise
            else:
                print(f'REMOVED EMPTY DIRECTORY: {directory}', flush=True)
        # Commit stage completion and block completion together.
        with connect() as conn:
            conn.execute("UPDATE pipeline_events SET status='COMPLETED',completed_at=NOW(),progress=100,duration_seconds=EXTRACT(EPOCH FROM NOW()-started_at) WHERE id=%s", (event,))
            conn.execute("UPDATE blocks SET status='COMPLETED',completed_at=NOW(),error_message=NULL WHERE id=%s", (block_id,))
    except Exception as exc:
        fail_step(event,exc)
        raise


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--block-id',type=int,required=True)
    parser.add_argument('--dry-run',action='store_true')
    args = parser.parse_args()
    cleanup_block(args.block_id,json.loads(CONFIG.read_text()),args.dry_run)
