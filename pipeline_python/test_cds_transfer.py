"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

# Regression cases for a truncated response and invalid resume validators.

from contextlib import contextmanager
import hashlib
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
import tempfile
from threading import Thread
from types import SimpleNamespace
import unittest

import requests
from ecmwf.datastores.processing import DownloadError

from cds_transfer import (
    READ_BYTES, RANGE_BYTES, ResumeState, load_state, metadata_path, parse_checksum,
    reusable_partial, transfer_asset, write_state,
)


@contextmanager
def asset_server(payload, *, interrupt=False, invalid_resume=None):
    observed = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            requested = self.headers.get('Range')
            observed.append((requested, self.headers.get('If-Range')))
            first, last = (map(int, requested.removeprefix('bytes=').split('-'))
                           if requested else (0, len(payload) - 1))
            wrong = invalid_resume if first else None
            self.send_response(206 if requested and wrong != 'full' else 200)
            self.send_header('ETag', '"different"' if wrong == 'etag' else '"original"')
            self.send_header('Content-Length', str(last - first + 1))
            if requested:
                advertised_first = 0 if wrong == 'range' else first
                self.send_header('Content-Range', f'bytes {advertised_first}-{last}/{len(payload)}')
            self.end_headers()
            if interrupt and len(observed) == 1:
                last = first + READ_BYTES * 2 - 1
            try:
                self.wfile.write(payload[first:last + 1])
            except (BrokenPipeError, ConnectionResetError):
                return

        def log_message(self, *_):
            pass

    with HTTPServer(('127.0.0.1', 0), Handler) as server:
        worker = Thread(target=server.serve_forever, kwargs={'poll_interval': 0.01}, daemon=True)
        worker.start()
        asset = SimpleNamespace(
            location=f'http://127.0.0.1:{server.server_port}',
            content_length=len(payload),
            asset={'file:checksum': hashlib.md5(payload, usedforsecurity=False).hexdigest()},
        )
        try:
            yield asset, observed
        finally:
            server.shutdown()
            worker.join()


class CDSTransferTests(unittest.TestCase):
    def test_multipart_checksum(self):
        from unittest.mock import patch
        payload = b'abcdefg'
        digest = hashlib.md5(b''.join(hashlib.md5(chunk).digest()
                                      for chunk in (b'abcd', b'efg'))).hexdigest()
        with tempfile.TemporaryDirectory() as folder, patch('cds_transfer.CDS_PART_BYTES', 4):
            path = Path(folder) / 'asset.part'
            path.write_bytes(payload)
            for count in (3, 2):
                write_state(path, ResumeState('id', 7, 'md5:' + digest, f'"{digest}-{count}"'))
                self.assertEqual(reusable_partial(path), count == 2)
            path.write_bytes(b'abcdefX')
            self.assertFalse(reusable_partial(path))

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.partial = Path(directory.name) / 'product.grib.part'
        self.payload = bytes(range(256)) * 8200

    def transfer(self, asset, *, bounded=True):
        metrics = {}
        transfer_asset(asset, 'existing-request', self.partial, metrics, bounded=bounded,
                       timeout=2, minimum_free=0)
        return metrics

    def test_resumes_exact_byte_after_interrupted_range_and_checks_md5(self):
        with asset_server(self.payload, interrupt=True) as (asset, calls):
            with self.assertRaises(requests.exceptions.ChunkedEncodingError):
                self.transfer(asset)
            offset = 2 * READ_BYTES
            self.assertEqual(self.partial.stat().st_size, offset)
            self.assertEqual(load_state(self.partial).etag, '"original"')
            self.assertFalse(reusable_partial(self.partial))
            metrics = self.transfer(asset)
            self.assertEqual(calls[:2], [(f'bytes=0-{RANGE_BYTES - 1}', None),
                                         (f'bytes={offset}-{offset + RANGE_BYTES - 1}', '"original"')])
            self.assertEqual(metrics['resumed_at'], offset)
            self.assertEqual(metrics['bytes'], len(self.payload) - offset)
            self.assertEqual(self.partial.read_bytes(), self.payload)
            self.assertTrue(reusable_partial(self.partial))

    def test_rejects_bad_range_or_etag_without_touching_existing_bytes(self):
        for bad in ('range', 'etag', 'full'):
            with self.subTest(bad=bad), asset_server(self.payload, interrupt=True, invalid_resume=bad) as (asset, _):
                self.partial.unlink(missing_ok=True)
                metadata_path(self.partial).unlink(missing_ok=True)
                with self.assertRaises(requests.exceptions.ChunkedEncodingError):
                    self.transfer(asset)
                saved = self.partial.read_bytes()
                with self.assertRaises(DownloadError):
                    self.transfer(asset)
                self.assertEqual(self.partial.read_bytes(), saved)

    def test_changed_request_preserves_old_prefix_and_starts_at_zero(self):
        with asset_server(self.payload, interrupt=True) as (asset, calls):
            with self.assertRaises(requests.exceptions.ChunkedEncodingError):
                self.transfer(asset)
            saved = self.partial.read_bytes()
            transfer_asset(asset, 'different-request', self.partial, {}, bounded=True,
                           timeout=2, minimum_free=0)
            self.assertEqual(calls[0], calls[1])
            self.assertEqual(self.partial.read_bytes(), self.payload)
            self.assertEqual(load_state(self.partial).request_id, 'different-request')
            preserved = list(self.partial.parent.glob('product.grib.part.unverified-*'))
            self.assertTrue(any(path.read_bytes() == saved for path in preserved))

    def test_regular_forecast_starts_with_full_get_then_resumes_in_bounded_ranges(self):
        with asset_server(self.payload, interrupt=True) as (asset, calls):
            with self.assertRaises(requests.exceptions.ChunkedEncodingError):
                self.transfer(asset, bounded=False)
            offset = self.partial.stat().st_size
            self.transfer(asset, bounded=False)
            expected = [(None, None)]
            for start in range(offset, len(self.payload), RANGE_BYTES):
                end = min(start + RANGE_BYTES, len(self.payload)) - 1
                expected.append((f'bytes={start}-{end}', '"original"'))
            self.assertEqual(calls, expected)
            self.assertEqual(self.partial.read_bytes(), self.payload)

    def test_interruption_before_first_byte_still_retries_in_bounded_ranges(self):
        with asset_server(self.payload) as (asset, calls):
            self.partial.touch()
            write_state(self.partial, ResumeState(
                'existing-request', len(self.payload), parse_checksum(asset.asset['file:checksum']), '"original"',
            ))
            self.transfer(asset, bounded=False)
            self.assertEqual(calls[0], (f'bytes=0-{RANGE_BYTES - 1}', '"original"'))
            self.assertEqual(self.partial.read_bytes(), self.payload)

    def test_mismatching_provider_checksum_is_quarantined(self):
        with asset_server(self.payload) as (asset, _):
            asset.asset['file:checksum'] = '0' * 64
            with self.assertRaisesRegex(DownloadError, 'checksum mismatch'):
                self.transfer(asset)
            self.assertFalse(self.partial.exists())
            self.assertFalse(metadata_path(self.partial).exists())
            preserved = list(self.partial.parent.glob('product.grib.part.unverified-*'))
            self.assertTrue(any(path.read_bytes() == self.payload for path in preserved))
