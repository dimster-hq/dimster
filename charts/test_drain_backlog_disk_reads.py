import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(__file__))
import generate_drain_backlog_charts as charts

START = "2026-10-28T10:00:00.000Z"
END = "2026-10-28T10:00:10Z"


def _result(*drains):
    return {"scenarioResults": [{"name": "s", "tests": [
        {"label": f"t{i}", "drain": d} for i, d in enumerate(drains)]}]}


class DiskReadsTest(unittest.TestCase):
    """Drain disk reads come from drain-disk-reads.json, written by the metrics export."""

    def test_drains_are_matched_by_their_window(self):
        with tempfile.TemporaryDirectory() as run_dir:
            with open(os.path.join(run_dir, charts.DISK_READS_FILE), "w") as fh:
                json.dump({"drains": [{"drainStartTime": START, "drainEndTime": END,
                                       "diskReadBytes": 2000}]}, fh)
            result = os.path.join(run_dir, "w-drain-backlog.json")
            data = _result({"drainStartTime": START, "drainEndTime": END, "backlogSizeBytes": 4000},
                           {"drainStartTime": END, "drainEndTime": END, "backlogSizeBytes": 4000},
                           {"backlogSizeBytes": 4000})

            reads = charts.load_disk_reads(charts.find_disk_reads_file(result, run_dir))

            self.assertEqual(charts.measure_disk_reads(data, reads), {(0, 0): (2000, 0.5)})

    def test_measured_drains_get_the_chart_and_column(self):
        data = _result({"drainStartTime": START, "drainEndTime": END, "backlogSizeBytes": 4_000_000})
        disk_reads = charts.measure_disk_reads(data, {(START, END): 2_000_000})
        configs, counts = charts.build_chart_configs(data, disk_reads)
        self.assertIn("Disk Read Fraction", str(configs))
        self.assertIn("2 MB (50%)", charts.build_scenario_sections(data["scenarioResults"], counts, disk_reads))

    def test_no_disk_reads_file_means_no_disk_reads(self):
        with tempfile.TemporaryDirectory() as run_dir:
            self.assertIsNone(charts.find_disk_reads_file(os.path.join(run_dir, "r.json"), run_dir))
        data = _result({"drainStartTime": START, "drainEndTime": END, "backlogSizeBytes": 1})
        configs, _ = charts.build_chart_configs(data, charts.measure_disk_reads(data, None))
        self.assertNotIn("Disk Read Fraction", str(configs))


class BuildCellTest(unittest.TestCase):
    """The build column: the build time on a backlog's first recorded drain,
    and which test point a reused backlog was first drained by."""

    def test_first_drain_shows_the_build(self):
        self.assertEqual(charts.build_cell({"buildDurationMs": 72_400}), "72.4s")

    def test_first_drain_after_the_warm_up_says_so(self):
        self.assertEqual(charts.build_cell({"buildDurationMs": 72_400, "drainedByWarmUp": True}),
                         "72.4s (warm-up drained it first)")

    def test_reuse_names_the_first_drain(self):
        self.assertEqual(charts.build_cell({"buildDurationMs": 0, "reusedBacklogFrom": 0}),
                         "reused (test point 1)")

    def test_a_kept_topic_has_no_build(self):
        self.assertEqual(charts.build_cell({"buildDurationMs": 0, "reusedTopic": True}), "kept topic")


class DrainCellTest(unittest.TestCase):
    """The drain time says when the drain did not end on its record count."""

    def test_a_drain_that_ended_on_its_count_shows_the_time(self):
        self.assertEqual(charts.drain_cell({"drainDurationMs": 72_400, "endedBy": "RECORDS"}), "72.4s")

    def test_results_from_before_endedBy_show_the_time(self):
        self.assertEqual(charts.drain_cell({"drainDurationMs": 72_400}), "72.4s")

    def test_an_idle_end_is_timed_to_the_last_message(self):
        self.assertEqual(charts.drain_cell({"drainDurationMs": 72_400, "endedBy": "IDLE"}),
                         "72.4s (to last message)")

    def test_a_timed_out_drain_says_so(self):
        self.assertEqual(charts.drain_cell({"drainDurationMs": 600_000, "endedBy": "TIMEOUT"}),
                         "600.0s (timed out)")


if __name__ == "__main__":
    unittest.main()
