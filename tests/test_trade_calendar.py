"""trade_calendar.py 的单元测试。

样例数值一律现编，不抄任何真实数据文件。既能在 pytest 下全量跑，也能在
隔离模式下直接跑：/usr/bin/python3 -I -B tests/test_trade_calendar.py
（-I 模式不自动加脚本目录，所以这里自己把生产脚本目录放进 sys.path；环境变量 TRADING_CAL_SCRIPTS_DIR 可指到别处）。
"""

import datetime
import os
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS_DIR = Path(os.environ.get("TRADING_CAL_SCRIPTS_DIR") or "/data/fmdata/store/scripts")
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import trade_calendar as tc  # noqa: E402

NY = datetime.timezone(datetime.timedelta(hours=-5))  # 1 月的美东 = EST (UTC-5)
SH = datetime.timezone(datetime.timedelta(hours=8))  # 上海（1 月无夏令时）


def _standard_lines():
    """现编的三市场日历（2026-01-05..09 那周；A股 01-06 休市；美股 01-08 提前收盘）。"""
    return [
        "market,date,early_close",
        "A_SHARE,2026-01-05,0",
        "A_SHARE,2026-01-07,0",
        "A_SHARE,2026-01-08,0",
        "A_SHARE,2026-01-09,0",
        "HK,2026-01-05,0",
        "HK,2026-01-06,0",
        "HK,2026-01-07,0",
        "HK,2026-01-08,0",
        "HK,2026-01-09,0",
        "US,2026-01-05,0",
        "US,2026-01-06,0",
        "US,2026-01-07,0",
        "US,2026-01-08,1",
        "US,2026-01-09,0",
    ]


class TradeCalendarTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self._old_env = os.environ.get("TRADING_CALENDAR_CSV")

    def tearDown(self):
        if self._old_env is None:
            os.environ.pop("TRADING_CALENDAR_CSV", None)
        else:
            os.environ["TRADING_CALENDAR_CSV"] = self._old_env
        tc.reload()
        self._tmp.cleanup()

    def _use_csv(self, name, lines):
        """写到临时目录里的指定文件名并把环境变量指过去（每个用例不同文件名）。"""
        path = Path(self._tmp.name) / name
        path.write_text("\n".join(lines) + "\n", encoding="utf-8")
        os.environ["TRADING_CALENDAR_CSV"] = str(path)
        tc.reload()
        return path

    def _use_missing(self, name):
        os.environ["TRADING_CALENDAR_CSV"] = str(Path(self._tmp.name) / name)
        tc.reload()

    # ---- 文件不存在 ----

    def test_missing_file(self):
        self._use_missing("no-such-calendar.csv")
        self.assertFalse(tc.available())
        now = datetime.datetime(2026, 1, 7, 20, 0, tzinfo=NY)
        self.assertIsNone(tc.coverage("A_SHARE"))
        self.assertIsNone(tc.trading_days("A_SHARE"))
        self.assertIsNone(tc.is_trading_day("A_SHARE", "2026-01-07"))
        self.assertIsNone(tc.last_trading_day("A_SHARE", "2026-01-07"))
        self.assertIsNone(tc.prev_trading_day("A_SHARE", "2026-01-07"))
        self.assertIsNone(tc.next_trading_day("A_SHARE", "2026-01-07"))
        self.assertIsNone(tc.last_closed_session("US", now))

    # ---- 表头不对 / 某市场没有行 ----

    def test_bad_header(self):
        self._use_csv(
            "cal-bad-header.csv",
            ["market,date", "A_SHARE,2026-01-05", "HK,2026-01-05", "US,2026-01-05"],
        )
        self.assertFalse(tc.available())
        self.assertIsNone(tc.trading_days("A_SHARE"))

    def test_market_without_rows(self):
        lines = [ln for ln in _standard_lines() if not ln.startswith("US,")]
        self._use_csv("cal-no-us.csv", lines)
        self.assertFalse(tc.available())
        self.assertIsNone(tc.trading_days("US"))
        self.assertIsNone(tc.coverage("US"))
        self.assertIsNone(tc.is_trading_day("US", "2026-01-06"))

    # ---- 覆盖范围内外的区分 ----

    def test_in_and_out_of_coverage(self):
        self._use_csv("cal-coverage.csv", _standard_lines())
        self.assertTrue(tc.available())
        self.assertTrue(tc.is_trading_day("A_SHARE", "2026-01-07"))
        self.assertFalse(tc.is_trading_day("A_SHARE", "2026-01-06"))  # 范围内休市
        self.assertIsNone(tc.is_trading_day("A_SHARE", "2026-01-12"))  # 范围外（之后）
        self.assertIsNone(tc.is_trading_day("A_SHARE", "2026-01-02"))  # 范围外（之前）
        self.assertIsNone(tc.is_trading_day("JP", "2026-01-07"))  # 市场不认识

    def test_coverage(self):
        self._use_csv("cal-cov-range.csv", _standard_lines())
        self.assertEqual(tc.coverage("A_SHARE"), ("2026-01-05", "2026-01-09"))
        self.assertEqual(tc.coverage("HK"), ("2026-01-05", "2026-01-09"))
        self.assertEqual(tc.coverage("US"), ("2026-01-05", "2026-01-09"))
        self.assertIsNone(tc.coverage("JP"))

    def test_markets_constant(self):
        self.assertEqual(tc.MARKETS, ("A_SHARE", "HK", "US"))

    # ---- trading_days ----

    def test_trading_days_inclusive_and_sorted(self):
        self._use_csv("cal-days.csv", _standard_lines())
        self.assertEqual(
            tc.trading_days("A_SHARE", "2026-01-05", "2026-01-09"),
            ["2026-01-05", "2026-01-07", "2026-01-08", "2026-01-09"],
        )
        self.assertEqual(tc.trading_days("A_SHARE", "20260106", "20260107"), ["2026-01-07"])
        self.assertEqual(tc.trading_days("A_SHARE"), ["2026-01-05", "2026-01-07", "2026-01-08", "2026-01-09"])
        self.assertEqual(tc.trading_days("A_SHARE", "2026-01-07", "2026-01-05"), [])
        self.assertIsNone(tc.trading_days("JP"))

    # ---- last_trading_day ----

    def test_last_trading_day(self):
        self._use_csv("cal-last.csv", _standard_lines())
        self.assertEqual(tc.last_trading_day("A_SHARE", "2026-01-07"), "2026-01-07")  # 当天开市
        self.assertEqual(tc.last_trading_day("A_SHARE", "2026-01-06"), "2026-01-05")  # 当天休市
        self.assertEqual(tc.last_trading_day("A_SHARE", "2026-01-04"), None)  # 早于覆盖起点
        self.assertEqual(tc.last_trading_day("A_SHARE", "2026-01-10"), "2026-01-09")  # 超出终点往下找

    # ---- prev / next ----

    def test_prev_and_next(self):
        self._use_csv("cal-prevnext.csv", _standard_lines())
        self.assertEqual(tc.prev_trading_day("A_SHARE", "2026-01-08"), "2026-01-07")
        self.assertEqual(tc.prev_trading_day("A_SHARE", "2026-01-07"), "2026-01-05")  # 跳过休市日
        self.assertIsNone(tc.prev_trading_day("A_SHARE", "2026-01-05"))  # 越过起点
        self.assertEqual(tc.next_trading_day("A_SHARE", "2026-01-06"), "2026-01-07")
        self.assertEqual(tc.next_trading_day("A_SHARE", "2026-01-07"), "2026-01-08")
        self.assertIsNone(tc.next_trading_day("A_SHARE", "2026-01-09"))  # 越过终点
        self.assertIsNone(tc.prev_trading_day("JP", "2026-01-07"))

    # ---- last_closed_session ----

    def test_last_closed_session_us(self):
        self._use_csv("cal-lcs-us.csv", _standard_lines())
        # 常规交易日收盘前一分钟 -> 前一个交易日
        self.assertEqual(
            tc.last_closed_session("US", datetime.datetime(2026, 1, 7, 15, 59, tzinfo=NY)),
            "2026-01-06",
        )
        # 收盘后一分钟 -> 当天
        self.assertEqual(
            tc.last_closed_session("US", datetime.datetime(2026, 1, 7, 16, 1, tzinfo=NY)),
            "2026-01-07",
        )
        # 提前收盘日（early_close=1）的 13:30 美东 -> 当天（13:00 已收盘）
        self.assertEqual(
            tc.last_closed_session("US", datetime.datetime(2026, 1, 8, 13, 30, tzinfo=NY)),
            "2026-01-08",
        )
        # 周六早上 -> 周五
        self.assertEqual(
            tc.last_closed_session("US", datetime.datetime(2026, 1, 10, 9, 0, tzinfo=NY)),
            "2026-01-09",
        )

    def test_last_closed_session_a_share(self):
        self._use_csv("cal-lcs-cn.csv", _standard_lines())
        self.assertEqual(
            tc.last_closed_session("A_SHARE", datetime.datetime(2026, 1, 7, 14, 59, tzinfo=SH)),
            "2026-01-05",
        )
        self.assertEqual(
            tc.last_closed_session("A_SHARE", datetime.datetime(2026, 1, 7, 15, 0, tzinfo=SH)),
            "2026-01-07",
        )

    def test_last_closed_session_hk(self):
        self._use_csv("cal-lcs-hk.csv", _standard_lines())
        self.assertEqual(
            tc.last_closed_session("HK", datetime.datetime(2026, 1, 9, 15, 59, tzinfo=SH)),
            "2026-01-08",
        )
        self.assertEqual(
            tc.last_closed_session("HK", datetime.datetime(2026, 1, 9, 16, 0, tzinfo=SH)),
            "2026-01-09",
        )

    # ---- 输入格式等价 ----

    def test_input_formats_equivalent(self):
        self._use_csv("cal-formats.csv", _standard_lines())
        for func in (tc.is_trading_day, tc.last_trading_day, tc.prev_trading_day, tc.next_trading_day):
            a = func("A_SHARE", "20260107")
            b = func("A_SHARE", "2026-01-07")
            c = func("A_SHARE", datetime.date(2026, 1, 7))
            self.assertEqual(a, b)
            self.assertEqual(b, c)
        self.assertEqual(
            tc.trading_days("A_SHARE", "20260107", datetime.date(2026, 1, 9)),
            tc.trading_days("A_SHARE", "2026-01-07", "2026-01-09"),
        )
        self.assertEqual(tc.to_yyyymmdd("2026-01-07"), "20260107")
        self.assertEqual(tc.to_yyyymmdd(datetime.date(2026, 1, 7)), "20260107")
        self.assertEqual(tc.to_iso("20260107"), "2026-01-07")
        self.assertEqual(tc.to_iso(datetime.date(2026, 1, 7)), "2026-01-07")

    # ---- 缓存与 reload ----

    def test_cache_and_reload(self):
        path = Path(self._tmp.name) / "cal-cache.csv"
        path.write_text(
            "\n".join(
                [
                    "market,date,early_close",
                    "A_SHARE,2026-01-05,0",
                    "HK,2026-01-05,0",
                    "US,2026-01-05,0",
                ]
            )
            + "\n",
            encoding="utf-8",
        )
        os.environ["TRADING_CALENDAR_CSV"] = str(path)
        tc.reload()
        self.assertEqual(tc.last_trading_day("A_SHARE", "2026-01-09"), "2026-01-05")
        # 同一路径改文件后，未 reload 仍读缓存里的旧结果
        path.write_text(
            "\n".join(
                [
                    "market,date,early_close",
                    "A_SHARE,2026-01-07,0",
                    "HK,2026-01-07,0",
                    "US,2026-01-07,0",
                ]
            )
            + "\n",
            encoding="utf-8",
        )
        self.assertEqual(tc.last_trading_day("A_SHARE", "2026-01-09"), "2026-01-05")
        tc.reload()
        self.assertEqual(tc.last_trading_day("A_SHARE", "2026-01-09"), "2026-01-07")


if __name__ == "__main__":
    unittest.main()
