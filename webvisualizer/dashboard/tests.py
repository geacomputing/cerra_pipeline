from datetime import date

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

    def test_monthly_coverage_counts_unique_days_and_overlaps(self):
        config = {"period": {"start_date": "2024-02-01", "end_date": "2024-02-29",
                             "end_date_inclusive": True, "block_unit": "months"}}
        blocks = [{"start_date": date(2024, 2, 1), "end_date": date(2024, 2, 14)},
                  {"start_date": date(2024, 2, 14), "end_date": date(2024, 2, 28)}]
        coverage = temporal_coverage(config, blocks)
        self.assertEqual((coverage["days"], coverage["gap_days"], coverage["overlap_days"]), (28, 1, 1))
