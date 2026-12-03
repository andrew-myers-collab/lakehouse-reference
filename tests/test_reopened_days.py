import contextlib
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT))

import demo  # noqa: E402
from lakehouse import incremental as inc  # noqa: E402

BATCH2_DAYS = ["2026-01-01", "2026-01-02", "2026-01-03", "2026-01-04", "2026-01-05",
               "2026-01-07", "2026-01-08", "2026-01-09", "2026-01-10", "2026-01-11"]


class ReopenedDaysTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        with contextlib.redirect_stdout(io.StringIO()):
            cls.summary = demo.main(["--out", cls.tmp.name])
        cls.saved = json.loads(
            (Path(cls.tmp.name) / "reopened_days.json").read_text(encoding="utf-8"))

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def test_function_sorts_and_dedupes(self):
        stats = {"reopened_dates": ["2026-01-05", "2026-01-02", "2026-01-05"]}
        self.assertEqual(inc.reopened_days(stats), ["2026-01-02", "2026-01-05"])
        self.assertEqual(inc.reopened_days({}), [])
        self.assertEqual(inc.reopened_days({"reopened_dates": None}), [])

    def test_batch2_matches_demo_dates(self):
        self.assertEqual(self.saved["batch2"], BATCH2_DAYS)

    def test_replays_and_first_load_give_none(self):
        for name in ("batch1", "replay batch2", "full replay"):
            self.assertEqual(self.saved[name], [], name)

    def test_file_matches_merge_stats(self):
        # Every date is an ISO date, and the count never exceeds the late rows.
        late = {r["counts"]["batch"]: r["counts"]["late_rows"] for r in self.summary["runs"]}
        for name, days in self.saved.items():
            self.assertEqual(days, sorted(set(days)))
            self.assertLessEqual(len(days), late[name])
            for d in days:
                self.assertRegex(d, r"^\d{4}-\d{2}-\d{2}$")


if __name__ == "__main__":
    unittest.main()
