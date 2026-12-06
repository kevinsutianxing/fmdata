"""fetch_trading_calendar.py 的单元测试。

用 pyarrow 在临时目录里现写两张日历 parquet，样例数值全部现编；美股与
交叉核对三个函数用桩替掉（tearDown 里恢复），桩返回的也是现编日期。
"""

import datetime
import importlib.util
import io
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

SCRIPTS_DIR = Path(os.environ.get("TRADING_CAL_SCRIPTS_DIR") or "/data/fmdata/store/scripts")
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

MODULE_PATH = SCRIPTS_DIR / "fetch_trading_calendar.py"
_spec = importlib.util.spec_from_file_location("fetch_trading_calendar_under_test", MODULE_PATH)
fetch = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(fetch)

TODAY = datetime.date(2026, 11, 27)  # 现编基准日（周五），所有用例显式传 --today

EARLY_DAYS = (datetime.date(2026, 7, 3), datetime.date(2026, 12, 24))  # 现编两个提前收盘日


def _weekdays(start, end):
    """现编：[start, end] 内的工作日，升序。"""
    out = []
    d = start
    while d <= end:
        if d.weekday() < 5:
            out.append(d)
        d += datetime.timedelta(days=1)
    return out


# 正常 fixture：2026-01-01..2027-12-31 的工作日（2026 年约 261 个开市日，
# 末日 2027-12-31 晚于 2026-11-27+180 天，除特别说明的用例外全部校验可过）
BASE_DAYS = _weekdays(datetime.date(2026, 1, 1), datetime.date(2027, 12, 31))
assert EARLY_DAYS[0] in BASE_DAYS and EARLY_DAYS[1] in BASE_DAYS

PRE_START_DAY = datetime.date(1999, 12, 31)  # 早于默认 --start=2000-01-01 的现编日期
OTHER_VENUE_DAY = datetime.date(2026, 1, 3)  # 现编的周六，只挂非目标 venue_tag


def _write_parquet(root, dataset, rows):
    """rows: [(date, venue_tag), ...] -> <root>/<dataset>/snapshot/part-current.parquet"""
    snap = Path(root) / dataset / "snapshot"
    snap.mkdir(parents=True, exist_ok=True)
    table = pa.table(
        {
            "calendar_day": pa.array([d for d, _ in rows], type=pa.date32()),
            "venue_tag": pa.array([t for _, t in rows], type=pa.string()),
        }
    )
    pq.write_table(table, snap / "part-current.parquet")


class FetchTradingCalendarTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.gfclaw = self.root / "gfclaw"
        self.out_dir = self.root / "out"
        self.out_dir.mkdir()
        self.out = self.out_dir / "trading_calendar.csv"
        self._stubs = []

    def tearDown(self):
        for name, original in reversed(self._stubs):
            setattr(fetch, name, original)
        self._tmp.cleanup()

    def _stub(self, name, replacement):
        self._stubs.append((name, getattr(fetch, name)))
        setattr(fetch, name, replacement)

    def _stub_us_and_crosscheck(self, a_days=None, hk_days=None, us_days=None, us_early=None):
        a_days = BASE_DAYS if a_days is None else a_days
        hk_days = BASE_DAYS if hk_days is None else hk_days
        us_days = BASE_DAYS if us_days is None else us_days
        us_early = set(EARLY_DAYS) if us_early is None else us_early
        self._stub("us_sessions_and_early_closes", lambda start, end: (list(us_days), set(us_early)))
        self._stub("xshg_sessions", lambda start, end: [d for d in a_days if d <= end])
        self._stub("xhkg_sessions", lambda start, end: [d for d in hk_days if d <= end])

    def _write_gfclaw(self, a_days=None, hk_days=None, extra_a=(), extra_h=()):
        """按日期列表写两张 parquet；行序打乱，extra_* 混入干扰行。"""
        a_days = BASE_DAYS if a_days is None else a_days
        hk_days = BASE_DAYS if hk_days is None else hk_days
        a_rows = [(d, "SSE") for d in reversed(a_days)] + list(extra_a)
        h_rows = [(d, "HKEX") for d in reversed(hk_days)] + list(extra_h)
        _write_parquet(self.gfclaw, "mkt_ashare_calendar", a_rows)
        _write_parquet(self.gfclaw, "mkt_hk_calendar", h_rows)

    def _run(self, *extra):
        argv = [
            "--out", str(self.out),
            "--gfclaw-root", str(self.gfclaw),
            "--today", TODAY.isoformat(),
        ] + list(extra)
        out_buf, err_buf = io.StringIO(), io.StringIO()
        with redirect_stdout(out_buf), redirect_stderr(err_buf):
            rc = fetch.main(argv)
        return rc, out_buf.getvalue(), err_buf.getvalue()

    # ---- 正常生成 ----

    def test_normal_generation(self):
        self._write_gfclaw()
        self._stub_us_and_crosscheck()
        rc, stdout, stderr = self._run()
        self.assertEqual(rc, 0)
        self.assertEqual(stderr, "")
        n = len(BASE_DAYS)
        expected_summary = (
            f"trading_calendar: A_SHARE {n} rows 2026-01-01..2027-12-31"
            f" | HK {n} rows 2026-01-01..2027-12-31"
            f" | US {n} rows 2026-01-01..2027-12-31"
            " (early_close 2 in 2026)"
        )
        self.assertEqual(stdout.strip(), expected_summary)
        content = self.out.read_text(encoding="utf-8")
        lines = content.split("\n")
        self.assertTrue(content.endswith("\n"))
        self.assertEqual(lines[0], "market,date,early_close")
        rows = [ln.split(",") for ln in lines[1:] if ln]
        self.assertEqual(len(rows), 3 * n)
        # 列名与排序：先 A_SHARE、再 HK、再 US，各段内日期升序
        self.assertEqual(rows[0], ["A_SHARE", "2026-01-01", "0"])
        self.assertEqual(rows[n - 1], ["A_SHARE", "2027-12-31", "0"])
        self.assertEqual(rows[n], ["HK", "2026-01-01", "0"])
        self.assertEqual(rows[2 * n - 1], ["HK", "2027-12-31", "0"])
        self.assertEqual(rows[2 * n], ["US", "2026-01-01", "0"])
        self.assertEqual(rows[-1], ["US", "2027-12-31", "0"])
        # early_close：只有美股那两天是 1
        flagged = [(r[0], r[1]) for r in rows if r[2] == "1"]
        self.assertEqual(flagged, [("US", "2026-07-03"), ("US", "2026-12-24")])
        # 无临时文件残留
        self.assertEqual(sorted(os.listdir(self.out_dir)), ["trading_calendar.csv"])

    # ---- venue_tag 与起点过滤 ----

    def test_filters_other_venue_and_pre_start_rows(self):
        self._write_gfclaw(
            extra_a=[(PRE_START_DAY, "SSE"), (OTHER_VENUE_DAY, "SZSE")],
            extra_h=[(PRE_START_DAY, "HKEX"), (OTHER_VENUE_DAY, "OTHER")],
        )
        self._stub_us_and_crosscheck()
        rc, stdout, stderr = self._run()
        self.assertEqual(rc, 0)
        content = self.out.read_text(encoding="utf-8")
        self.assertNotIn(PRE_START_DAY.isoformat(), content)
        self.assertNotIn(OTHER_VENUE_DAY.isoformat(), content)
        n = len(BASE_DAYS)
        self.assertIn(f"A_SHARE {n} rows", stdout)
        self.assertIn(f"HK {n} rows", stdout)

    # ---- 校验失败各情形 ----

    def test_too_few_sessions_in_current_year(self):
        few = _weekdays(datetime.date(2026, 1, 1), datetime.date(2026, 3, 31))
        few += _weekdays(datetime.date(2027, 1, 1), datetime.date(2027, 12, 31))
        self._write_gfclaw(a_days=few)
        self._stub_us_and_crosscheck(a_days=few)  # 交叉核对基准与 parquet 同源，只剩校验1失败
        self.out.write_text("OLD,CONTENT\n", encoding="utf-8")
        rc, stdout, stderr = self._run()
        self.assertEqual(rc, 1)
        self.assertIn("校验1失败", stderr)
        self.assertIn("A_SHARE", stderr)
        self.assertEqual(stdout, "")  # 失败不打印摘要
        # 旧 CSV 不变、无临时文件残留
        self.assertEqual(self.out.read_text(encoding="utf-8"), "OLD,CONTENT\n")
        self.assertEqual(sorted(os.listdir(self.out_dir)), ["trading_calendar.csv"])

    def test_last_session_too_close(self):
        short = _weekdays(datetime.date(2026, 1, 1), datetime.date(2026, 12, 31))
        self._write_gfclaw()
        self._stub_us_and_crosscheck(us_days=short)
        rc, stdout, stderr = self._run()
        self.assertEqual(rc, 1)
        self.assertIn("校验2失败", stderr)
        self.assertIn("2026-12-31", stderr)
        self.assertFalse(self.out.exists())

    def test_duplicate_dates(self):
        self._write_gfclaw(extra_a=[(BASE_DAYS[0], "SSE")])  # 同一天在 parquet 里出现两次
        self._stub_us_and_crosscheck()
        rc, stdout, stderr = self._run()
        self.assertEqual(rc, 1)
        self.assertIn("校验3失败", stderr)
        self.assertIn(BASE_DAYS[0].isoformat(), stderr)
        self.assertFalse(self.out.exists())

    def test_weekend_session(self):
        self._write_gfclaw(extra_a=[(OTHER_VENUE_DAY, "SSE")])  # 周六混进 SSE 开市日
        self._stub_us_and_crosscheck()
        rc, stdout, stderr = self._run()
        self.assertEqual(rc, 1)
        self.assertIn("校验4失败", stderr)
        self.assertIn(OTHER_VENUE_DAY.isoformat(), stderr)
        self.assertFalse(self.out.exists())

    def test_crosscheck_mismatch(self):
        trimmed = [d for d in BASE_DAYS if d != datetime.date(2026, 6, 15)]  # 现编抽掉一天
        self._write_gfclaw(a_days=BASE_DAYS)
        self._stub_us_and_crosscheck(a_days=trimmed)
        rc, stdout, stderr = self._run()
        self.assertEqual(rc, 1)
        self.assertIn("校验5失败", stderr)
        self.assertIn("XSHG", stderr)
        self.assertIn("2026-06-15", stderr)
        self.assertFalse(self.out.exists())

    # ---- dry-run ----

    def test_dry_run_writes_nothing(self):
        self._write_gfclaw()
        self._stub_us_and_crosscheck()
        rc, stdout, stderr = self._run("--dry-run")
        self.assertEqual(rc, 0)
        self.assertEqual(stderr, "")
        self.assertTrue(stdout.strip().endswith("(dry-run，未写文件)"))
        self.assertIn("(early_close 2 in 2026)", stdout)
        self.assertFalse(self.out.exists())
        self.assertEqual(sorted(os.listdir(self.out_dir)), [])


if __name__ == "__main__":
    unittest.main()
