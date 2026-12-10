"""把验收矩阵接进 unittest：任何一项失败都让测试失败。"""
import os
import tempfile
import unittest
from pathlib import Path

from lake_project import acceptance, core
from lake_project.verify import verify


class AcceptanceMatrix(unittest.TestCase):
    def test_matrix_has_no_failures(self):
        with tempfile.TemporaryDirectory() as tmp:
            os.environ["LAKE_RUNS_DIR"] = tmp
            try:
                report = verify(keep_dir=Path(tmp) / "evidence")
            finally:
                os.environ.pop("LAKE_RUNS_DIR", None)
        failed = [r["name"] for r in report["results"] if r["status"] == "失败"]
        self.assertEqual(failed, [], f"失败项：{failed}")
        self.assertTrue(report["passed"])
        # 至少 17 项真正通过，跳过和未实测不能冒充通过
        passed = [r for r in report["results"] if r["status"] == "通过"]
        self.assertGreaterEqual(len(passed), 17)


class Baseline(unittest.TestCase):
    def test_demo_pipeline_matches_independent_expectations(self):
        from lake_project.fixtures import hotel_batch, sales_batch
        with tempfile.TemporaryDirectory() as tmp:
            core.run_pipeline(tmp, sales_batch() + hotel_batch())
            sales_daily, hotel_daily = core.daily_reports(tmp)
            self.assertEqual(sales_daily, acceptance.EXPECTED_SALES_DAILY)
            self.assertEqual(sum(sales_daily.values()), acceptance.EXPECTED_SALES_TOTAL)
            self.assertEqual(hotel_daily, acceptance.EXPECTED_HOTEL_NIGHTS)
            # 两种错误去重都必须得到 14,900，证明基线能区分对错
            wrong = core.wrong_totals(tmp)
            self.assertTrue(all(v == acceptance.EXPECTED_WRONG_TOTAL for v in wrong.values()), wrong)


if __name__ == "__main__":
    unittest.main()
