"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

# Receive a CDS asset without losing progress on an interrupted HTTP response.

from dataclasses import asdict, dataclass
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
from tempfile import NamedTemporaryFile
from uuid import uuid4

import requests
from ecmwf.datastores.processing import DownloadError



RANGE_BYTES = 1024 * 1024
READ_BYTES = 64 * 1024


class AssetIntegrityError(DownloadError):
    """Fixed diagnostic text for a result that cannot safely be appended."""


@dataclass(frozen=True)
class ResumeState:
    request_id: str
    size: int
    checksum: str | None
    etag: str | None


def metadata_path(partial):
    return partial.with_name(f'{partial.name}.json')


def load_state(partial):
    path = metadata_path(partial)
    if path.is_symlink() or partial.is_symlink():
        raise ValueError(f'Unexpected symlink in CDS partial: {partial}')
    try:
        state = ResumeState(**json.loads(path.read_text()))
    except (FileNotFoundError, UnicodeError, ValueError, TypeError):
        return None
    if (not isinstance(state.request_id, str) or type(state.size) is not int or state.size <= 0
            or (state.checksum is not None and parse_checksum(state.checksum) != state.checksum)
            or (state.etag is not None and not strong_etag(state.etag))):
        return None
    return state


def strong_etag(value):
    return isinstance(value, str) and re.fullmatch(r'"[^"\r\n]+"', value) is not None


def parse_checksum(value):
    """Normalize ECMWF's legacy MD5 and SHA-256 (including STAC multihash)."""
    if not isinstance(value, str):
        return None
    for algorithm, pattern in (('sha256', r'(?:1220|sha256:)?([a-fA-F0-9]{64})'),
                               ('md5', r'(?:md5:)?([a-fA-F0-9]{32})')):
        match = re.fullmatch(pattern, value)
        if match:
            return f'{algorithm}:{match[1].lower()}'
    return None


CDS_PART_BYTES = 50 * 1024 * 1024


def matches_checksum(partial, checksum, etag=None):
    if checksum is None:
        return True
    algorithm, expected = checksum.split(':', 1)
    # CDS can report the digest portion of the multipart ETag as file:checksum.
    # Only use this interpretation when both the digest and part count agree.
    count = (partial.stat().st_size + CDS_PART_BYTES - 1) // CDS_PART_BYTES
    if algorithm == 'md5' and count > 0 and etag == f'"{expected}-{count}"':
        combined = hashlib.md5(usedforsecurity=False)
        with partial.open('rb') as stream:
            while part := stream.read(CDS_PART_BYTES):
                combined.update(hashlib.md5(part, usedforsecurity=False).digest())
        return combined.hexdigest() == expected
    with partial.open('rb') as stream:
        return hashlib.file_digest(stream, lambda: hashlib.new(
            algorithm, usedforsecurity=False,
        )).hexdigest() == expected


def write_state(partial, state):
    path = metadata_path(partial)
    # Publish identity before appending any bytes. An interrupted metadata write leaves
    # either the old identity or the new one, never a truncated JSON sidecar.
    with NamedTemporaryFile(mode='w', dir=path.parent, prefix=f'.{path.name}.',
                            delete=False) as stream:
        staging = Path(stream.name)
        try:
            json.dump(asdict(state), stream)
            stream.flush()
            os.fsync(stream.fileno())
            staging.replace(path)
        finally:
            staging.unlink(missing_ok=True)


def preserve_unverified(partial):
    """Keep unknown or invalid bytes out of the active retry path."""
    path = metadata_path(partial)
    if partial.is_symlink() or path.is_symlink():
        raise ValueError(f'Unexpected symlink in CDS partial: {partial}')
    if not partial.exists() or partial.stat().st_size == 0:
        partial.unlink(missing_ok=True)
        path.unlink(missing_ok=True)
        return
    retained = partial.with_name(f'{partial.name}.unverified-{uuid4().hex}')
    partial.replace(retained)
    if path.exists():
        path.replace(metadata_path(retained))
    print(f'Preserved unverified CDS bytes at {retained}', flush=True)


def reusable_partial(partial):
    """Allow recovery to inspect legacy files or a complete, validated tracked partial."""
    state = load_state(partial)
    if state is None:
        return not metadata_path(partial).exists()
    if not partial.is_file() or partial.stat().st_size != state.size:
        return False
    return matches_checksum(partial, state.checksum, state.etag)


def response_extent(response, offset, end, size, state):
    """Return the validated last byte and strong validator before any write."""
    tag = response.headers.get('ETag')
    etag = tag if strong_etag(tag) else None
    if response.headers.get('Content-Encoding', 'identity').lower() != 'identity':
        raise AssetIntegrityError('CDS result returned an unexpected content encoding')
    if response.status_code == 206:
        expected = f'bytes {offset}-{end}/{size}'
        if (etag is None or response.headers.get('Content-Range') != expected
                or (state is not None and etag != state.etag)):
            raise AssetIntegrityError('CDS range response has the wrong ETag or Content-Range')
    elif response.status_code == 200 and offset == 0 and state is None:
        end = size - 1
    else:
        raise AssetIntegrityError('CDS did not honor the requested resume offset')
    length = response.headers.get('Content-Length')
    if length is not None and length != str(end + 1 - offset):
        raise AssetIntegrityError('CDS result advertised an unexpected response length')
    return end, etag


def transfer_asset(result, request_id, partial, metrics, *, bounded, timeout, minimum_free):
    """Use bounded ranges for the previous-day product and all resumable transfers."""
    size = result.content_length
    if type(size) is not int or size <= 0:
        raise AssetIntegrityError('CDS result has an invalid asset size')
    checksum = parse_checksum(result.asset.get('file:checksum'))
    state = load_state(partial)
    offset = 0
    if partial.exists():
        if not stat.S_ISREG(partial.stat().st_mode):
            raise ValueError(f'Expected a regular CDS partial: {partial}')
        offset = partial.stat().st_size
    compatible = (state is not None and (state.request_id, state.size, state.checksum)
                  == (request_id, size, checksum))
    if offset and (not compatible or offset > size or (offset < size and state.etag is None)):
        preserve_unverified(partial)
        state, offset = None, 0
    elif not offset and (not compatible or state.etag is None):
        state = None

    bounded = bounded or state is not None
    metrics.update(bytes=0, expected_bytes=size, resumed_at=offset, ranges=0)
    if offset < size and shutil.disk_usage(partial.parent).free < minimum_free + size - offset:
        raise OSError('Insufficient free disk space for the remaining CDS result')
    with requests.Session() as session:
        while offset < size:
            end = min(offset + RANGE_BYTES, size) - 1 if bounded else size - 1
            headers = {'Accept-Encoding': 'identity'}
            if bounded or offset:
                headers['Range'] = f'bytes={offset}-{end}'
            if state is not None:
                headers['If-Range'] = state.etag
            with session.get(result.location, headers=headers, stream=True, timeout=timeout) as response:
                metrics['http_status'] = response.status_code
                response.raise_for_status()
                end, etag = response_extent(response, offset, end, size, state)
                if state is None:
                    state = ResumeState(request_id, size, checksum, etag)
                    write_state(partial, state)
                if response.status_code == 206:
                    metrics['ranges'] += 1
                with partial.open('ab' if offset else 'wb') as stream:
                    try:
                        for chunk in response.iter_content(chunk_size=READ_BYTES):
                            if len(chunk) > end + 1 - offset:
                                raise AssetIntegrityError('CDS sent bytes outside the validated response range')
                            stream.write(chunk)
                            offset += len(chunk)
                            metrics['bytes'] += len(chunk)
                    finally:
                        stream.flush()
                        os.fsync(stream.fileno())
                if offset != end + 1:
                    raise requests.exceptions.ChunkedEncodingError('CDS result ended before its response boundary')
    if partial.stat().st_size != size or not matches_checksum(partial, checksum, state.etag):
        preserve_unverified(partial)
        raise AssetIntegrityError('CDS result size or provider checksum mismatch')
