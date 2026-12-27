"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

from datetime import date, datetime, timezone

from django.test import SimpleTestCase

from .snapshot import block_statistics, failed_slurm_runs, temporal_coverage


class RecoveryStatisticsTests(SimpleTestCase):
    def test_failed_allocation_remains_visible_after_reconciliation_and_resubmission(self):
        allocations = [{"block_id": 80, "slurm_job_id": 502}, {"block_id": 80, "slurm_job_id": 501}]
        history = {"502": {"id": "502", "state": "PENDING"}, "501": {"id": "501", "state": "FAILED"}}
        block = {"status": "PENDING", "job": history["501"], "duration_days": 31,
                 "requested_walltime_seconds": None}
        stats = block_statistics([block], 1)
        self.assertEqual(stats["recovering"], 1)
        self.assertEqual(stats["blocked"], 0)

        block.update(job=history["502"], job_in_queue=True)
        self.assertEqual(block_statistics([block], 1)["queued"], 1)
        self.assertEqual(failed_slurm_runs(allocations, history),
                         [{"id": "501", "state": "FAILED", "block_id": 80}])

    def test_held_block_and_failed_retry_have_distinct_statuses(self):
        failed_job = {"id": "502", "state": "FAILED"}
        deadline = datetime(2026, 12, 14, tzinfo=timezone.utc)
        common = {"job": failed_job, "duration_days": 31, "requested_walltime_seconds": None,
                  "error_message": '{"description":"Connection error","operation":"download"}',
                  "stage_seconds": None, "failed_stage_seconds": 190}
        held = dict(common, status="PENDING", hold_reason=common["error_message"])
        retry = dict(common, status="FAILED", eligible_at=deadline)
        stats = block_statistics([held, retry], 1)
        self.assertEqual((stats["blocked"], stats["recovering"], stats["pending"]), (1, 1, 0))
        self.assertEqual((held["status_label"], retry["status_label"]), ("On hold", "Retry scheduled"))
        self.assertEqual(retry["status_detail"], "Connection error during download")
        self.assertEqual(retry["failed_stage_seconds"], 190)
        self.assertIsNone(stats["average_seconds"])

    def test_monthly_coverage_counts_unique_days_and_overlaps(self):
        config = {"period": {"start_date": "2024-02-01", "end_date": "2024-02-29",
                             "end_date_inclusive": True, "block_unit": "months"}}
        blocks = [{"start_date": date(2024, 2, 1), "end_date": date(2024, 2, 14)},
                  {"start_date": date(2024, 2, 14), "end_date": date(2024, 2, 28)}]
        coverage = temporal_coverage(config, blocks)
        self.assertEqual((coverage["days"], coverage["gap_days"], coverage["overlap_days"]), (28, 1, 1))

    def test_recorded_step_time_includes_retries_and_preserves_missing_times(self):
        common = {"status": "PENDING", "job": {}, "duration_days": 31,
                  "requested_walltime_seconds": None}
        blocks = [dict(common, stage_seconds=success, failed_stage_seconds=failure)
                  for success, failure in [(1980, 4200), (None, 190), (0, None), (None, None)]]
        block_statistics(blocks, 1)
        self.assertEqual([block["recorded_step_seconds"] for block in blocks], [6180, 190, 0, None])
        self.assertEqual(blocks[0]["processing_seconds"], 1980)

    def test_only_active_job_adds_open_step_to_total(self):
        block = dict(status="DOWNLOADING_ANALYSIS", job={"state": "RUNNING"}, duration_days=31,
                     requested_walltime_seconds=None, stage_seconds=100, failed_stage_seconds=20,
                     open_step_seconds=35)
        block_statistics([block], 1)
        self.assertEqual(block["total_step_seconds"], 155)
        self.assertEqual(block["recorded_step_seconds"], 120)
        block["job"]["state"] = "FAILED"
        block_statistics([block], 1)
        self.assertEqual(block["total_step_seconds"], 120)
        self.assertIsNone(block["current_step_seconds"])


class LambertMapTests(SimpleTestCase):
    def test_output_is_aligned_to_native_grid(self):
        from .native_grid import PROJECTION, native_footprint, output_footprint

        native = native_footprint()
        output = output_footprint({"domain": dict(west=19.5, east=37, south=30.5, north=37.5)})
        self.assertEqual(native["properties"]["proj4"], output["properties"]["proj4"])
        origin = PROJECTION(*native["geometry"]["coordinates"][0][0])
        for grid, corners in (
            (native, [(0, 0), (1068, 0), (1068, 1068), (0, 1068)]),
            (output, [(722, 149), (1053, 149), (1053, 370), (722, 370)]),
        ):
            ring = grid["geometry"]["coordinates"][0]
            self.assertEqual(ring[0], ring[-1])
            for point, (i, j) in zip(ring[:-1], corners, strict=True):
                x, y = PROJECTION(*point)
                self.assertAlmostEqual(x, origin[0] + i * 5500)
                self.assertAlmostEqual(y, origin[1] + j * 5500)
