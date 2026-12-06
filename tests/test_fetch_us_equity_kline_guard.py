#!/usr/bin/env python3
"""美股K线抓取链「拆股护栏」测试（2026-11-26, X-007）。全程离线打桩, 零网络请求。

覆盖:
  - 主源 fetch_us_equity_kline_westock.py:
      ① -50% CBOE 同向 + gfclaw 调整后≈0 → 拒绝(错误串含 SPLIT_SUSPECT:);
      ② +40% gfclaw 同向 → 放行; ③ -28% CBOE 同向 → 放行(老行为不变);
      ④ ≥35% 两源都无数据 → 拒绝; ⑤ 35% 边界用 >= 且跳过 CBOE。
  - 包装器 fetch_us_equity_kline_cron.sh (复制到临时目录, FUEK_CMD / FALLBACK_CMD
    均替换为桩, LASTLOG/FB_LOG 指向临时目录, 不碰生产文件与 /tmp 固定路径):
      ⑥ SPLIT_SUSPECT + 备选链 noop → exit 2 且有「疑似拆股未入库」行;
      ⑦ 备选链 [fill] → exit 0 且有「不告警」行;
      ⑧ 回归: rc=2→重跑成功→0; 备选链 stop→2; 全 noop→0。

跑法: cd /data/fmdata && python3 -m pytest tests/test_fetch_us_equity_kline_guard.py -v
  (unittest 也兼容: python3 -m unittest tests.test_fetch_us_equity_kline_guard)
"""
import contextlib
import csv
import importlib.util
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import types
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

import pandas as pd

WESTOCK_SCRIPT = os.environ.get("FUEK_SCRIPT") or "/data/fmdata/scripts/fetch_us_equity_kline_westock.py"
CRON_WRAP = "/data/fmdata/scripts/fetch_us_equity_kline_cron.sh"
SYM = "NVDA"
ANCHOR = "20261124"
CUR_ISO = "2026-11-25"
# ④ 的错误串与任务规格逐字一致（reason=无第二源确认）
ERR_EXACT_NO_SOURCE = ("疑似拆股或异常波动 2026-11-25 r=-50.00% (无第二源确认) 即停; "
                       "SPLIT_SUSPECT: NVDA 2026-11-25 -50.00%")


def load_westock():
    """从文件路径加载主源脚本 (不执行 main; 不触碰 OUT/CBOE_CSV: 测试只打内存桩)。"""
    spec = importlib.util.spec_from_file_location("fuek_westock_under_test", WESTOCK_SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def bars(pairs):
    """westock 棒: [(iso_date, close)]; OHLC 由 close 派生, 足够 build_rows 用。"""
    return [{"date": d, "open": c * 0.99, "high": c * 1.01, "low": c * 0.98,
             "last": c, "volume": 1000.0, "amount": 12345.0} for d, c in pairs]


def gf_df(mark_day, day_last_px, prior_close_px):
    """gfclaw 桩返回: prior_close_px 是除权调整后的前收盘（真拆股时 r≈0）。"""
    return pd.DataFrame([{"mark_day": mark_day, "day_last_px": float(day_last_px),
                          "prior_close_px": float(prior_close_px)}])


class WestockSplitGuardTest(unittest.TestCase):
    """主源 build_rows 的拆股护栏。CBOE 走 mod._CBOE_CACHE 内存桩,
    gfclaw 走注入 sys.modules 的假 fetch_us_equity_kline_fallback 模块。"""

    def setUp(self):
        self.mod = load_westock()

    def run_build(self, closes, cboe_map, gf_frame=None, gf_in_map=True):
        self.mod._CBOE_CACHE = dict(cboe_map)  # 非空 dict 即绕过文件读取
        fake = types.ModuleType("fetch_us_equity_kline_fallback")
        fake.GF_MAP = {SYM: "NVDA.O"} if gf_in_map else {}
        fake._gfclaw_bars = lambda sym, s, e: (gf_frame if gf_frame is not None
                                               else pd.DataFrame())
        old = sys.modules.get("fetch_us_equity_kline_fallback")
        sys.modules["fetch_us_equity_kline_fallback"] = fake
        self.addCleanup(lambda: (None if old is None else sys.modules.__setitem__(
            "fetch_us_equity_kline_fallback", old),
            sys.modules.pop("fetch_us_equity_kline_fallback", None)))
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rows, err = self.mod.build_rows(SYM, bars(closes), ANCHOR, 100.0, "英伟达")
        return rows, err, buf.getvalue()

    # ① -50%: CBOE 同向会"确认", 但 gfclaw 调整后收益 ≈0 → 跳过 CBOE 后拒绝
    def test_1_minus50_cboe_agrees_gfclaw_flat_rejected(self):
        rows, err, out = self.run_build(
            [("2026-11-24", 100.0), ("2026-11-25", 50.0)],
            cboe_map={(SYM, "2026-11-24"): 100.0, (SYM, "2026-11-25"): 50.0},
            gf_frame=gf_df("2026-11-25", 50.0, 49.6))   # 除权口径 r=+0.8%
        self.assertIsNone(rows)
        self.assertIn("SPLIT_SUSPECT: NVDA 2026-11-25 -50.00%", err)
        self.assertIn("疑似拆股或异常波动 2026-11-25 r=-50.00%", err)
        self.assertIn("gfclaw偏差过大", err)
        self.assertNotIn("cross-verified", out)

    # ② +40%: gfclaw 调整后同向 → 放行并打 cross-verified
    def test_2_plus40_gfclaw_confirms_allowed(self):
        rows, err, out = self.run_build(
            [("2026-11-24", 100.0), ("2026-11-25", 140.0)],
            cboe_map={},
            gf_frame=gf_df("2026-11-25", 140.0, 100.0))
        self.assertIsNone(err)
        self.assertEqual(len(rows), 1)
        self.assertAlmostEqual(rows[0]["close"], 140.0, places=6)
        # X-007 余项: build_rows 默认标签改为 westock_qfq(前复权口径)
        self.assertEqual(rows[0]["source"], "westock_qfq")
        self.assertIn("[cross-verified:gfclaw:40.00%] NVDA 2026-11-25 r=40.00%", out)

    # ③ -28% (<35%): CBOE 同向 → 放行, 老行为不变
    def test_3_minus28_cboe_confirms_old_path(self):
        rows, err, out = self.run_build(
            [("2026-11-24", 100.0), ("2026-11-25", 72.0)],
            cboe_map={(SYM, "2026-11-24"): 100.0, (SYM, "2026-11-25"): 72.0},
            gf_in_map=False)   # CBOE 确认成功即返回, 不应再碰 gfclaw
        self.assertIsNone(err)
        self.assertEqual(len(rows), 1)
        self.assertAlmostEqual(rows[0]["close"], 72.0, places=6)
        self.assertIn("[cross-verified:cboe:-28.00%] NVDA 2026-11-25 r=-28.00%", out)

    # ④ ≥35% 且两源都无数据 → 拒绝, 错误串与规格逐字一致
    def test_4_both_sources_missing_rejected(self):
        rows, err, _ = self.run_build(
            [("2026-11-24", 100.0), ("2026-11-25", 50.0)],
            cboe_map={}, gf_in_map=False)
        self.assertIsNone(rows)
        self.assertEqual(err, ERR_EXACT_NO_SOURCE)

    # ⑤ 35% 边界用 >=: CBOE 同向也必须被跳过(CBOE 若被查会放行), gfclaw 无数据 → 拒绝
    def test_5_boundary_35pct_is_ge_and_skips_cboe(self):
        rows, err, _ = self.run_build(
            [("2026-11-24", 100.0), ("2026-11-25", 135.0)],
            cboe_map={(SYM, "2026-11-24"): 100.0, (SYM, "2026-11-25"): 135.0},
            gf_in_map=False)
        self.assertIsNone(rows)
        self.assertIn("SPLIT_SUSPECT: NVDA 2026-11-25 +35.00%", err)
        self.assertIn("(无第二源确认)", err)

    # 老行为回归: <25% 的正常棒不触发任何确认
    def test_6_small_move_no_confirmation(self):
        rows, err, out = self.run_build(
            [("2026-11-24", 100.0), ("2026-11-25", 110.0)], cboe_map={}, gf_in_map=False)
        self.assertIsNone(err)
        self.assertEqual(len(rows), 1)
        self.assertNotIn("cross-verified", out)


class CronWrapSplitGuardTest(unittest.TestCase):
    """包装器: 复制到临时目录, FUEK_CMD/FALLBACK_CMD/LASTLOG/FB_LOG 全部桩化。"""

    def setUp(self):
        self.base = Path(tempfile.mkdtemp(prefix="fuek-wrap-test-"))
        self.addCleanup(self._cleanup)
        src = Path(CRON_WRAP).read_text()
        src = src.replace('FALLBACK_CMD="python3 /home/ubuntu/fmdata/scripts/fetch_us_equity_kline_fallback.py"',
                          'FALLBACK_CMD="${FUEK_FALLBACK_CMD:?}"')
        src = src.replace("LASTLOG=/tmp/fuek_last_run.log",
                          f"LASTLOG={self.base}/fuek_last_run.log")
        src = src.replace("FB_LOG=/tmp/fuek_fallback_last.log",
                          f"FB_LOG={self.base}/fuek_fallback_last.log")
        # 三处替换必须全部生效, 否则测试会打到生产文件 → 直接失败
        self.assertNotIn('FALLBACK_CMD="python3', src)
        self.assertNotIn("/tmp/fuek_last_run.log", src)
        self.assertNotIn("/tmp/fuek_fallback_last.log", src)
        self.wrap = self.base / "wrap.sh"
        self.wrap.write_text(src)
        self.wrap.chmod(0o755)

    def _cleanup(self):
        for p in self.base.rglob("*"):
            try:
                p.chmod(0o755)
            except OSError:
                pass
        import shutil
        shutil.rmtree(self.base, ignore_errors=True)

    def run_wrap(self, main_script_lines, fb_stub_text):
        """主源桩: 每次调用按剧本执行一行(含 exit 码); 备选链桩: 固定输出+rc。"""
        script = self.base / "main_script.txt"
        script.write_text("\n".join(main_script_lines) + "\n")
        stub = self.base / "stub_main.sh"
        stub.write_text(
            "#!/bin/bash\n"
            f'n=$(cat "{self.base}/count" 2>/dev/null || echo 0)\n'
            "n=$((n+1))\n"
            f'echo "$n" > "{self.base}/count"\n'
            f'eval "$(sed -n "${{n}}p" "{script}")"\n')
        stub.chmod(0o755)
        fb = self.base / "stub_fb.sh"
        fb.write_text(fb_stub_text)
        fb.chmod(0o755)
        env = dict(os.environ)
        env["FUEK_CMD"] = str(stub)
        env["FUEK_FALLBACK_CMD"] = str(fb)
        return subprocess.run(["bash", str(self.wrap)], capture_output=True,
                              text=True, env=env, timeout=120)

    FAIL_LINE = ('echo "[fail] NVDA: 疑似拆股或异常波动 2026-11-25 r=-50.00% '
                 '(无第二源确认) 即停; SPLIT_SUSPECT: NVDA 2026-11-25 -50.00%"; '
                 'echo "FAILED_SYMBOLS: NVDA"; exit 2')

    # ⑥ 拆股未被备选链补上 → exit 2 且有「疑似拆股未入库」行(进告警正文)
    def test_6_split_suspect_unfilled_exit2(self):
        r = self.run_wrap([self.FAIL_LINE, self.FAIL_LINE],
                          'echo "[noop] NVDA: 已最新(gfclaw 也无新棒)"; '
                          'echo "[done] fallback appended=0 symbols=0 failed=无"; exit 0\n')
        self.assertEqual(r.returncode, 2)
        self.assertIn("⚠ 疑似拆股未入库: NVDA 2026-11-25 -50.00%", r.stdout)
        self.assertIn("疑似拆股未入库, 透传告警", r.stdout)
        self.assertIn("SPLIT_SUSPECT: NVDA", r.stdout)  # 主源的原始标记也在日志里

    # ⑦ 备选链已按除权口径补上([fill]) → exit 0 且有「不告警」行
    def test_7_split_suspect_filled_exit0(self):
        r = self.run_wrap([self.FAIL_LINE, self.FAIL_LINE],
                          'echo "[fill] NVDA: 补 1 根 20261125..20261125"; '
                          'echo "[done] fallback appended=1 symbols=1 failed=无"; exit 0\n')
        self.assertEqual(r.returncode, 0)
        self.assertIn("[cron-wrap] NVDA 疑似拆股：gfclaw 已按除权口径补上，不告警", r.stdout)
        self.assertNotIn("疑似拆股未入库", r.stdout)

    # ⑧ 回归: rc=2 → 重跑成功 → exit 0
    def test_8a_rerun_success_exit0(self):
        r = self.run_wrap(['echo "[fail] NVDA: 代理超时"; echo "FAILED_SYMBOLS: NVDA"; exit 2',
                           'echo "[ok:1棒] NVDA 20261124→20261125"; exit 0'],
                          'echo "[fill] NVDA: 补 1 根 20261125..20261125"; exit 0\n')
        self.assertEqual(r.returncode, 0)
        self.assertIn("重跑补洞成功, 不告警", r.stdout)

    # ⑧ 回归: 备选链 stop → 透传 exit 2
    def test_8b_fallback_stop_exit2(self):
        r = self.run_wrap(['echo "[fail] NVDA: 代理超时"; echo "FAILED_SYMBOLS: NVDA"; exit 2',
                           'echo "[fail] NVDA: 代理超时"; echo "FAILED_SYMBOLS: NVDA"; exit 2'],
                          'echo "[stop] NVDA: gfclaw 无数据"; exit 0\n')
        self.assertEqual(r.returncode, 2)
        self.assertIn("gfclaw 备选未完全收口", r.stdout)

    # ⑧ 回归: 主源一把成功, 备选链不触发 → exit 0
    def test_8c_all_ok_exit0(self):
        r = self.run_wrap(['echo "[latest] NVDA 已最新"; exit 0'],
                          'echo "不应被调用"; exit 1\n')
        self.assertEqual(r.returncode, 0)
        self.assertIn("[latest] NVDA 已最新", r.stdout)
        self.assertNotIn("不应被调用", r.stdout)


if __name__ == "__main__":
    unittest.main()


class FallbackRawBridgeSplitGuardTest(unittest.TestCase):
    """2026-11-26 (X-007 余项): 备选链 prior_close 缺失、退化为「原始价桥接」时,
    ≥35% 的变动不再由 CBOE(同为不复权)确认——两源会互相把拆股「确认」进表。"""

    def setUp(self):
        spec = importlib.util.spec_from_file_location(
            "fuek_fallback_under_test", "/data/fmdata/scripts/fetch_us_equity_kline_fallback.py")
        self.mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.mod)
        self.existing = pd.DataFrame([{"ts_code": SYM, "trade_date": ANCHOR, "close": 100.0}])

    def run_fill(self, day_last, prior_close, cboe_confirms=True):
        frame = pd.DataFrame([
            {"mark_day": "2026-11-24", "day_last_px": 100.0, "prior_close_px": 99.0,
             "day_first_px": 99.0, "day_peak_px": 101.0, "day_floor_px": 98.0, "deal_unit_qty": 1.0},
            {"mark_day": CUR_ISO, "day_last_px": float(day_last), "prior_close_px": prior_close,
             "day_first_px": float(day_last), "day_peak_px": float(day_last),
             "day_floor_px": float(day_last), "deal_unit_qty": 1.0},
        ])
        old = (self.mod._gfclaw_bars, self.mod._cboe_confirms)
        self.mod._gfclaw_bars = lambda sym, s, e: frame
        self.mod._cboe_confirms = lambda *a, **k: cboe_confirms
        try:
            return self.mod.fill_symbol(SYM, self.existing, {SYM: "英伟达"}, dry_run=True)
        finally:
            self.mod._gfclaw_bars, self.mod._cboe_confirms = old

    def test_raw_bridge_split_stops_even_if_cboe_agrees(self):
        status, rows = self.run_fill(50.0, float("nan"), cboe_confirms=True)
        self.assertTrue(status.startswith("[stop]"), status)
        self.assertIn("疑似拆股", status)
        self.assertIsNone(rows)

    def test_raw_bridge_real_crash_also_stops_fail_safe(self):
        status, _ = self.run_fill(60.0, float("nan"), cboe_confirms=True)   # -40%
        self.assertTrue(status.startswith("[stop]"), status)

    def test_adjusted_prior_is_immune_to_split(self):
        status, rows = self.run_fill(50.0, 50.0, cboe_confirms=True)        # 拆股日 prior 已除权
        self.assertTrue(status.startswith("[dry]"), status)
        self.assertEqual(len(rows), 1)
        self.assertAlmostEqual(float(rows["close"].iloc[0]), 100.0)

    def test_raw_bridge_under_35pct_keeps_cboe_confirmation(self):
        status, rows = self.run_fill(70.0, float("nan"), cboe_confirms=True)   # -30%, 真实暴跌
        self.assertTrue(status.startswith("[dry]"), status)
        self.assertAlmostEqual(float(rows["close"].iloc[0]), 70.0)


# =====================================================================
# X-007 余项 (2026-11-26): 前复权口径 + gfclaw 全收益复核 + 文本级原子改写
# =====================================================================

def run_build_stubbed(test, mod, closes, label, cboe_map=None, gf_frame=None,
                      gf_in_map=False):
    """build_rows 全桩跑法(CBOE 内存桩 + 注入假 fallback 模块), 可指定 source_label。"""
    mod._CBOE_CACHE = dict(cboe_map or {})
    fake = types.ModuleType("fetch_us_equity_kline_fallback")
    fake.GF_MAP = {SYM: "NVDA.O"} if gf_in_map else {}
    fake._gfclaw_bars = lambda s, a, b: (gf_frame if gf_frame is not None else pd.DataFrame())
    old = sys.modules.get("fetch_us_equity_kline_fallback")
    sys.modules["fetch_us_equity_kline_fallback"] = fake
    test.addCleanup(lambda: (None if old is None else sys.modules.__setitem__(
        "fetch_us_equity_kline_fallback", old),
        sys.modules.pop("fetch_us_equity_kline_fallback", None)))
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        rows, err = mod.build_rows(SYM, bars(closes), ANCHOR, 100.0, "英伟达",
                                   source_label=label)
    return rows, err, buf.getvalue()


def mk_rows(tail_source, closes, anchor_close=100.0, anchor_date="20261120",
            tail_dates=("20261121", "20261122")):
    """复核用行序列: 锚行(不可复核标签) + 尾部两行指定标签, 升序。"""
    rows = [{"ts_code": SYM, "trade_date": anchor_date, "open": 99.0, "high": 101.0,
             "low": 98.0, "close": anchor_close, "volume": 1.0, "amount": "",
             "name": "英伟达", "source": "gfclaw_return_chained"}]
    prev = anchor_close
    for d, c in zip(tail_dates, closes):
        rows.append({"ts_code": SYM, "trade_date": d, "open": round(prev * 0.99, 6),
                     "high": round(prev * 1.01, 6), "low": round(prev * 0.98, 6),
                     "close": c, "volume": 1.0, "amount": "", "name": "英伟达",
                     "source": tail_source})
        prev = c
    return rows


def gf_ret_df(ymds, rets):
    """gfclaw_returns 桩的返回形态: DataFrame(ymd, ret)。"""
    return pd.DataFrame({"ymd": ymds, "ret": rets})


class X007QfqModeTest(unittest.TestCase):
    """T1-T4: fq 请求参数 / price_mode / 除息日与拆股日两种口径。"""

    def setUp(self):
        self.mod = load_westock()

    # T1: fq="qfq" → 参数含 fq=qfq、limit=120、无 count; TSM 走 bfq
    def test_t1_westock_kline_request_params(self):
        captured = []

        class FakeResp:
            def __init__(self, payload):
                self._p = payload

            def read(self):
                return self._p

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

        def fake_urlopen(req, timeout=None):
            captured.append(req)
            return FakeResp(b'{"ok":1}' if len(captured) == 1 else b'{"data":[]}')

        with mock.patch("urllib.request.urlopen", side_effect=fake_urlopen):
            self.assertEqual(self.mod.westock_kline("usAAPL"), [])
        self.assertEqual(len(captured), 2)
        self.assertTrue(captured[0].full_url.endswith("/fetch/westock_query"))
        p = json.loads(captured[0].data.decode())["params"]
        self.assertEqual(p["tool"], "data_kline")
        self.assertEqual(p["codes"], "usAAPL")
        self.assertEqual(p["fq"], "qfq")
        self.assertEqual(p["limit"], 120)
        self.assertNotIn("count", p)
        captured.clear()
        with mock.patch("urllib.request.urlopen", side_effect=fake_urlopen):
            fq_tsm, _label = self.mod.price_mode("TSM")      # 生产路径: fq 取自 price_mode
            self.mod.westock_kline("usTSM", fq=fq_tsm)
        p2 = json.loads(captured[0].data.decode())["params"]
        # 不复权必须显式传: 省略 fq 时上游默认值会变(11-25 前不复权, 11-26 实测前复权)
        self.assertEqual(p2["fq"], "bfq")
        self.assertNotIn("count", p2)

    # T2: price_mode 的三分支
    def test_t2_price_mode(self):
        self.assertEqual(self.mod.price_mode("AAPL"), ("qfq", "westock_qfq"))
        self.assertEqual(self.mod.price_mode("TSM"), ("bfq", "westock_raw"))
        self.assertEqual(self.mod.price_mode("ASML"), ("bfq", "westock_raw"))

    # T3: 除息日 — 前复权 K 线给出真收益(100.5), 不是原始价的假跌(99.0)
    def test_t3_exdiv_day_qfq_gives_true_return(self):
        rows, err, _ = run_build_stubbed(
            self, self.mod, [("2026-11-24", 10.00), ("2026-11-25", 10.05)],
            self.mod.SRC_QFQ)
        self.assertIsNone(err)
        self.assertEqual(len(rows), 1)
        self.assertAlmostEqual(rows[0]["close"], 100.5, places=6)
        self.assertEqual(rows[0]["source"], "westock_qfq")
        rows_raw, err_raw, _ = run_build_stubbed(
            self, self.mod, [("2026-11-24", 100.00), ("2026-11-25", 99.00)],
            self.mod.SRC_RAW)
        self.assertIsNone(err_raw)
        self.assertAlmostEqual(rows_raw[0]["close"], 99.0, places=6)
        self.assertEqual(rows_raw[0]["source"], "westock_raw")

    # T4: 拆股日 — 前复权 +0.5% 正常产出; 原始价 -90% 仍走拆股护栏(SPLIT_SUSPECT)
    def test_t4_split_day_raw_rejected_qfq_fine(self):
        rows, err, _ = run_build_stubbed(
            self, self.mod, [("2026-11-24", 20.00), ("2026-11-25", 20.10)],
            self.mod.SRC_QFQ)
        self.assertIsNone(err)
        self.assertAlmostEqual(rows[0]["close"], 100.5, places=6)
        rows2, err2, _ = run_build_stubbed(
            self, self.mod, [("2026-11-24", 20.00), ("2026-11-25", 2.00)],
            self.mod.SRC_RAW, cboe_map={}, gf_in_map=False)
        self.assertIsNone(rows2)
        self.assertIn("SPLIT_SUSPECT:", err2)


class X007ConfirmSymbolTest(unittest.TestCase):
    """T5-T9: confirm_symbol 的一致/订正/跳过/拒改分支(gf 直接注入, 零查询)。"""

    def setUp(self):
        self.mod = load_westock()

    def _confirm(self, rows, gf):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            out = self.mod.confirm_symbol(SYM, rows, gf=gf)
        return out, buf.getvalue()

    # T5: gfclaw 收益与行内收益差 0.5bp(< 2bp 容差) → 不动
    def test_t5_within_tolerance_returns_none(self):
        rows = mk_rows("westock_qfq", (101.0, 101.5))
        gf = gf_ret_df(["20261120", "20261121", "20261122"], [0.0, 0.01005, 0.005])
        fixed, out = self._confirm(rows, gf)
        self.assertIsNone(fixed)
        self.assertNotIn("[confirm-fix]", out)
        self.assertEqual(rows[1]["source"], "westock_qfq")
        self.assertAlmostEqual(rows[1]["close"], 101.0)
        self.assertAlmostEqual(rows[2]["close"], 101.5)

    # T6: d1 假跌 -3% vs gfclaw +0.5% → 订正 d1、重链 d2、OHLC 同因子缩放
    def test_t6_correction_rechains_tail(self):
        rows = mk_rows("westock_raw", (97.0, 97.97))
        gf = gf_ret_df(["20261120", "20261121", "20261122"], [0.0, 0.005, 0.01])
        fixed, out = self._confirm(rows, gf)
        self.assertIsNotNone(fixed)
        self.assertEqual(len(fixed), 2)
        self.assertEqual([r["trade_date"] for r in fixed], ["20261121", "20261122"])
        d1, d2 = fixed
        self.assertAlmostEqual(d1["close"], 100.5, places=6)     # 锚100 × 1.005
        self.assertEqual(d1["source"], "gfclaw_confirmed")
        self.assertAlmostEqual(d2["close"], 100.5 * 1.01, places=6)  # 按原收益重链
        self.assertEqual(d2["source"], "gfclaw_confirmed")           # d2 与 gfclaw 一致 → 过渡棒标签摘掉
        self.assertAlmostEqual(d1["open"], 99.0 * (100.5 / 97.0), places=6)
        self.assertAlmostEqual(d1["high"], 101.0 * (100.5 / 97.0), places=6)
        self.assertAlmostEqual(d1["low"], 98.0 * (100.5 / 97.0), places=6)
        self.assertAlmostEqual(d2["open"], 96.03 * (100.5 * 1.01 / 97.97), places=6)
        self.assertIn("[confirm-fix] NVDA 20261121 原收益 -3.0000% → gfclaw +0.5000%", out)
        self.assertNotIn("[confirm-refuse]", out)
        self.assertAlmostEqual(rows[0]["close"], 100.0)          # 锚行不动
        self.assertEqual(rows[0]["source"], "gfclaw_return_chained")

    # T7: gfclaw 缺 d1 前一行(锚)那个日期 → 整段跳过
    def test_t7_gfclaw_hole_skips(self):
        rows = mk_rows("westock_raw", (97.0, 97.97))
        gf = gf_ret_df(["20261119", "20261121", "20261122"], [0.0, 0.005, 0.01])
        fixed, out = self._confirm(rows, gf)
        self.assertIsNone(fixed)
        self.assertIn("[confirm-skip]", out)
        self.assertEqual(rows[1]["source"], "westock_raw")       # 未被改
        self.assertAlmostEqual(rows[1]["close"], 97.0)

    # T8: gfclaw 只到锚日、d1 还没落地(每天都是这个正常滞后) → 不动, 也不出声
    def test_t8_gfclaw_not_landed_returns_none(self):
        rows = mk_rows("westock_raw", (97.0, 97.97))
        gf = gf_ret_df(["20261120"], [0.0])
        fixed, out = self._confirm(rows, gf)
        self.assertIsNone(fixed)
        self.assertEqual(out, "")
        self.assertEqual(rows[1]["source"], "westock_raw")
        self.assertAlmostEqual(rows[1]["close"], 97.0)

    # T5b: 过渡棒与 gfclaw 一致 → 数值不动, 只把 westock_raw 改成 gfclaw_confirmed
    def test_t5b_verified_raw_relabelled(self):
        rows = mk_rows("westock_raw", (101.0, 101.5))
        gf = gf_ret_df(["20261120", "20261121", "20261122"], [0.0, 0.01005, 0.005])
        fixed, out = self._confirm(rows, gf)
        self.assertEqual([r["trade_date"] for r in fixed], ["20261121", "20261122"])
        self.assertTrue(all(r["source"] == "gfclaw_confirmed" for r in fixed))
        self.assertAlmostEqual(fixed[0]["close"], 101.0)
        self.assertAlmostEqual(fixed[1]["close"], 101.5)
        self.assertEqual(out, "")

    # T9b: 前面一根要订正、最后一根 gfclaw 还没落地 → 只订前面的, 不出 skip
    def test_t9b_fix_prefix_while_tail_not_landed(self):
        rows = mk_rows("westock_raw", (97.0, 97.97))
        gf = gf_ret_df(["20261120", "20261121"], [0.0, 0.005])
        fixed, out = self._confirm(rows, gf)
        self.assertEqual([r["trade_date"] for r in fixed], ["20261121", "20261122"])
        self.assertIn("[confirm-fix] NVDA 20261121", out)
        self.assertNotIn("[confirm-skip]", out)
        self.assertAlmostEqual(fixed[0]["close"], 100.5)
        self.assertAlmostEqual(fixed[1]["close"], 100.5 * 1.01)      # d2 按原收益重链, 仍是过渡棒
        self.assertEqual(fixed[1]["source"], "westock_raw")

    # T16: 过渡棒后面隔着 gfclaw_fallback 行(备选链补的) → 穿过去照样复核到它, 链上后面的行跟着重链
    def test_t16_pass_over_fallback_rows(self):
        rows = mk_rows("westock_raw", (97.0, 97.97))              # 锚 11-20; 过渡棒 11-21、11-22
        for d, c in (("20261123", 98.9397), ("20261124", 99.929097)):   # 备选链补的两根, 各 +1%
            rows.append({"ts_code": SYM, "trade_date": d, "open": c * 0.99, "high": c * 1.01,
                         "low": c * 0.98, "close": c, "volume": 1.0, "amount": "", "name": "英伟达",
                         "source": "gfclaw_fallback"})
        gf = gf_ret_df(["20261120", "20261121", "20261122", "20261123", "20261124"],
                       [0.0, 0.005, 0.01, 0.01, 0.01])
        fixed, out = self._confirm(rows, gf)
        # 11-21 假跌订正(+0.5%); 其后 11-22(过渡棒, 证实 → 摘标签) 与两根 fallback 行按原收益重链
        self.assertEqual([r["trade_date"] for r in fixed], ["20261121", "20261122", "20261123", "20261124"])
        self.assertIn("[confirm-fix] NVDA 20261121", out)
        self.assertAlmostEqual(fixed[0]["close"], 100.5)
        self.assertAlmostEqual(fixed[1]["close"], 100.5 * 1.01)
        self.assertAlmostEqual(fixed[2]["close"], 100.5 * 1.01 * (98.9397 / 97.97), places=5)   # 各自原收益, 写出取 6 位
        self.assertAlmostEqual(fixed[3]["close"], fixed[2]["close"] * (99.929097 / 98.9397), places=5)
        self.assertEqual(fixed[1]["source"], "gfclaw_confirmed")
        self.assertEqual([r["source"] for r in fixed[2:]], ["gfclaw_fallback", "gfclaw_fallback"])

    # T9: gfclaw 收益 |r|>25% → 只拒改这一棒(保持原样), 后面的行照常复核
    def test_t9_refuse_over_max_ret(self):
        rows = mk_rows("westock_raw", (97.0, 97.97))
        gf = gf_ret_df(["20261120", "20261121", "20261122"], [0.0, 0.30, 0.01])
        fixed, out = self._confirm(rows, gf)
        self.assertIn("[confirm-refuse] NVDA 20261121", out)
        self.assertNotIn("[confirm-fix]", out)
        self.assertEqual(rows[1]["source"], "westock_raw")          # d1 没动
        self.assertAlmostEqual(rows[1]["close"], 97.0)
        self.assertEqual([r["trade_date"] for r in fixed], ["20261122"])   # d2 被证实 → 只改标签
        self.assertEqual(fixed[0]["source"], "gfclaw_confirmed")
        self.assertAlmostEqual(fixed[0]["close"], 97.97)

    # T17（SZ3-080）: gfclaw 缺中间一天(11-21)、其后有数；跨期累计收益对得上 → 这一段只改标签、数值不动
    def test_t17_gap_mid_span_cumulative_match_relabels(self):
        rows = mk_rows("westock_raw", (101.0, 101.5))              # 锚 11-20; 过渡棒 11-21、11-22
        gf = gf_ret_df(["20261120", "20261122"], [0.0, 0.015])     # 11-21 缺; 11-20→11-22 累计 +1.5%
        fixed, out = self._confirm(rows, gf)
        self.assertEqual([r["trade_date"] for r in fixed], ["20261121", "20261122"])
        self.assertTrue(all(r["source"] == "gfclaw_confirmed" for r in fixed))
        self.assertAlmostEqual(fixed[0]["close"], 101.0)
        self.assertAlmostEqual(fixed[1]["close"], 101.5)
        self.assertIn("[confirm-span] NVDA gfclaw缺 20261121：20261120→20261122 跨 2 根的累计收益对得上"
                      "(库存 +1.5000% vs gfclaw +1.5000%)，这一段算证实", out)
        self.assertNotIn("[confirm-skip]", out)

    # T18: 缺口两边的累计收益对不上（原始价里带着除息或拆股）→ 照旧停、不改
    def test_t18_gap_span_mismatch_skips(self):
        rows = mk_rows("westock_raw", (97.0, 97.97))
        gf = gf_ret_df(["20261120", "20261122"], [0.0, 0.015])
        fixed, out = self._confirm(rows, gf)
        self.assertIsNone(fixed)
        self.assertIn("[confirm-skip] NVDA 20261121 gfclaw缺这一天，20261120→20261122 的累计收益也对不上"
                      "(库存 -2.0300% vs gfclaw +1.5000%)，不改", out)
        self.assertEqual(rows[1]["source"], "westock_raw")

    # T19: 缺口核过之后接着逐日复核后面的棒
    def test_t19_after_gap_daily_checks_continue(self):
        rows = mk_rows("westock_raw", (101.0, 101.5))
        rows.append({"ts_code": SYM, "trade_date": "20261123", "open": 102.0, "high": 103.0, "low": 102.0,
                     "close": 102.515, "volume": 1.0, "amount": "", "name": "英伟达", "source": "westock_raw"})   # +1%
        gf = gf_ret_df(["20261120", "20261122", "20261123"], [0.0, 0.015, 0.01])
        fixed, out = self._confirm(rows, gf)
        self.assertEqual([r["trade_date"] for r in fixed], ["20261121", "20261122", "20261123"])
        self.assertEqual({r["source"] for r in fixed}, {"gfclaw_confirmed"})
        self.assertAlmostEqual(fixed[2]["close"], 102.515)
        self.assertIn("[confirm-span]", out)
        self.assertNotIn("[confirm-skip]", out)

    # T20: 缺口后第一根在 gfclaw 里的前一日不是库存的锚 → 没法核跨期，照旧跳过
    def test_t20_gap_cannot_anchor_skips(self):
        rows = mk_rows("westock_raw", (101.0, 101.5))
        gf = gf_ret_df(["20261119", "20261122"], [0.0, 0.015])      # 锚日 11-20 也缺
        fixed, out = self._confirm(rows, gf)
        self.assertIsNone(fixed)
        self.assertIn("[confirm-skip] NVDA 20261122 gfclaw前一行不接(20261119≠20261120)", out)

    # T21: 跨期收益超过 MAX_RET → 不当成证实
    def test_t21_gap_span_over_max_ret_refuses(self):
        rows = mk_rows("westock_raw", (130.0, 130.0))
        gf = gf_ret_df(["20261120", "20261122"], [0.0, 0.30])
        fixed, out = self._confirm(rows, gf)
        self.assertIsNone(fixed)
        self.assertIn("[confirm-refuse] NVDA 20261122 gfclaw跨期收益 +30.00% 超 MAX_RET(25%)，不改", out)


class X007GfclawReturnsShapeTest(unittest.TestCase):
    """T15: gfclaw_returns 的真实查询路径(只把 gfclaw_store.query 换成桩)。
    2026-11-26 沙盘演练抓到的 bug: 原实现把首行丢掉, 复核端拿不到锚日那一行,
    30 只全部「前一行不接」——桩测试没覆盖到, 真数据才暴露。"""

    def test_t15_query_start_and_rows(self):
        import fmdata.gfclaw_store as gfs
        mod = load_westock()
        seen = {}

        def fake_query(table, **kw):
            seen.update(table=table, **kw)
            days = ["2026-11-11", "2026-11-17", "2026-11-18", "2026-11-19"]
            px = [10.0, 11.0, 11.0, 12.1]
            rr = [1.0, 2.0, 2.0, 1.0]   # 11-17 除权: day_last 减半、restated_ratio 翻倍; 11-19 比例复原
            return {"data": [{"mark_day": d, "day_last_px": p, "restated_ratio": r}
                             for d, p, r in zip(days, px, rr)]}

        with mock.patch.object(gfs, "query", fake_query):
            gf = mod.gfclaw_returns("NVDA", "20261117")
        self.assertEqual(seen["table"], "eq_us_quote_daily")
        self.assertEqual(seen["start"], "2026-11-05")            # 锚日往前 12 天
        from fetch_us_equity_kline_fallback import GF_MAP
        self.assertEqual(seen["ticker_id"], GF_MAP["NVDA"])
        self.assertEqual(list(gf["ymd"]), ["20261111", "20261117", "20261118", "20261119"])   # 锚日在列
        self.assertTrue(pd.isna(gf["ret"].iloc[0]))
        self.assertAlmostEqual(gf["ret"].iloc[1], 1.2)           # 11/10 × 2/1 − 1
        self.assertAlmostEqual(gf["ret"].iloc[2], 0.0)
        self.assertAlmostEqual(gf["ret"].iloc[3], 12.1 / 11 / 2 - 1)


class X007RewriteRowsTest(unittest.TestCase):
    """T12: rewrite_rows 文本级原子改写 — 未涉及行逐字节保留(\n 与 \r\n 混排)、
    被替换行保留原行尾、无 .x007.tmp 残留、miss 打点且不写盘。"""

    HEAD = "ts_code,trade_date,open,high,low,close,volume,amount,name,source\n"

    def setUp(self):
        self.base = Path(tempfile.mkdtemp(prefix="fuek-x007-rw-"))
        self.addCleanup(lambda: shutil.rmtree(self.base, ignore_errors=True))
        self._saved = {k: os.environ.get(k) for k in ("FUEK_OUT", "FUEK_LOCK")}
        self.addCleanup(self._restore_env)
        self.lines = [
            self.HEAD,
            "AAPL,20261121,99.0,101.0,98.0,100.0,1000.0,12345.0,苹果,westock_qfq\r\n",
            "MSFT,20261121,50.0,51.0,49.0,50.5,2000.0,23456.0,微软,westock_raw\n",
            'TSLA,20261121,200.0,205.0,199.0,202.0,3000.0,34567.0,"特斯拉,Inc.",'
            'gfclaw_return_chained\r\n',
            "NVDA,20261121,170.0,172.0,169.0,171.0,4000.0,45678.0,英伟达,westock\n",
            "AAPL,20261122,100.0,102.0,99.5,101.0,1100.0,13000.0,苹果,westock_qfq\r\n",
            "TSM,20261122,48.0,49.0,47.0,48.5,5000.0,56789.0,台积电,westock_raw\n",
        ]
        self.original = "".join(self.lines).encode("utf-8")
        self.out = self.base / "kline.csv"
        self.out.write_bytes(self.original)
        os.environ["FUEK_OUT"] = str(self.out)
        os.environ["FUEK_LOCK"] = str(self.base / "kline.lock")
        self.mod = load_westock()

    def _restore_env(self):
        for k, v in self._saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

    def _new_row(self, ts, d, close):
        return {"ts_code": ts, "trade_date": d, "open": 1.5, "high": 2.5, "low": 0.5,
                "close": close, "volume": 7.0, "amount": 9.0, "name": "订正名",
                "source": "gfclaw_confirmed"}

    def test_t12_atomic_rewrite_preserves_bytes(self):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            n = self.mod.rewrite_rows({
                ("AAPL", "20261121"): self._new_row("AAPL", "20261121", 111.0),
                ("NVDA", "20261121"): self._new_row("NVDA", "20261121", 222.0),
            })
        self.assertEqual(n, 2)
        after = self.out.read_bytes()
        # 未涉及的行(含表头)逐字节原样保留(含各自的行尾字节)
        alines = after.decode("utf-8").splitlines(keepends=True)
        self.assertEqual(len(alines), len(self.lines))
        for idx in (0, 2, 3, 5, 6):
            self.assertEqual(alines[idx], self.lines[idx])
        # 被替换行: 数值已换、行尾种类未变(AAPL 原为 \r\n, NVDA 原为 \n)
        self.assertTrue(alines[1].endswith("\r\n"))
        r1 = next(csv.reader([alines[1].rstrip("\r\n")]))
        self.assertEqual(r1[0], "AAPL")
        self.assertEqual(float(r1[5]), 111.0)
        self.assertEqual(r1[8], "订正名")
        self.assertEqual(r1[9], "gfclaw_confirmed")
        self.assertTrue(alines[4].endswith("\n"))
        self.assertFalse(alines[4].endswith("\r\n"))
        r2 = next(csv.reader([alines[4].rstrip("\r\n")]))
        self.assertEqual(float(r2[5]), 222.0)
        # 无 .x007.tmp 残留; 文件末尾字节没变(最后一行 TSM 未动)
        self.assertEqual(list(self.base.glob("*.x007.tmp")), [])
        self.assertTrue(after.endswith(self.lines[-1].encode("utf-8")))

    def test_t12b_missing_key_no_write(self):
        before = self.out.read_bytes()
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            n = self.mod.rewrite_rows({("ZZZZ", "19990101"): self._new_row("ZZZZ", "19990101", 1.0)})
        self.assertEqual(n, 0)
        self.assertEqual(self.out.read_bytes(), before)
        self.assertIn("[rewrite-miss] ZZZZ 19990101", buf.getvalue())
        self.assertEqual(list(self.base.glob("*.x007.tmp")), [])


class X007ConfirmE2ETest(unittest.TestCase):
    """T10/T11/T13/T14: 复核段挂到 main() 的端到端。FUEK_OUT/FUEK_LOCK 指临时
    目录, westock_kline / gfclaw_returns 全内存桩, 零网络、零生产文件。"""

    HEAD = "ts_code,trade_date,open,high,low,close,volume,amount,name,source\n"

    def setUp(self):
        self.base = Path(tempfile.mkdtemp(prefix="fuek-x007-e2e-"))
        self.addCleanup(lambda: shutil.rmtree(self.base, ignore_errors=True))
        self._saved = {k: os.environ.get(k) for k in ("FUEK_OUT", "FUEK_LOCK", "TRADING_CALENDAR_CSV")}
        self.addCleanup(self._restore_env)
        # 旧用例按「日历不可用 → 原逻辑」写: 指到不存在的路径
        os.environ["TRADING_CALENDAR_CSV"] = str(self.base / "no-such-calendar.csv")

    def _restore_env(self):
        for k, v in self._saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

    def _load(self, csv_text):
        out = self.base / "kline.csv"
        out.write_bytes(csv_text.encode("utf-8"))
        os.environ["FUEK_OUT"] = str(out)
        os.environ["FUEK_LOCK"] = str(self.base / "kline.lock")
        mod = load_westock()
        mod._CBOE_CACHE = {}
        mod.SLEEP_BETWEEN = 0
        return mod, out

    def _seed_csv(self):
        """AAPL/TSM 各两天: 锚行(历史标签) + 20261124 westock 系行。"""
        def line(ts, d, close, name, source):
            return (f"{ts},{d},{close * 0.99:.4f},{close * 1.01:.4f},{close * 0.98:.4f},"
                    f"{close:.4f},1000.0,12345.0,{name},{source}\n")
        return (self.HEAD
                + line("AAPL", "20261123", 100.0, "苹果", "em_kline_hfq_rebased")
                + line("AAPL", "20261124", 101.0, "苹果", "westock_qfq")
                + line("TSM", "20261123", 50.0, "台积电", "gfclaw_return_chained")
                + line("TSM", "20261124", 50.5, "台积电", "westock_raw"))

    def _stub_westock(self, mod, bars_by_sym):
        def fake_kline(code, count=120, fq="qfq"):
            self.assertTrue(code.startswith("us"))
            return bars(bars_by_sym[code[2:]])
        mod.westock_kline = fake_kline

    def _stub_gf(self, mod, gf_by_sym):
        calls = []

        def fake_returns(sym, start_ymd):
            calls.append((sym, start_ymd))
            v = gf_by_sym[sym]
            if isinstance(v, Exception):
                raise v
            return v

        mod.gfclaw_returns = fake_returns
        return calls

    def _run_main(self, mod, argv):
        old = sys.argv
        sys.argv = argv
        buf = io.StringIO()
        try:
            with contextlib.redirect_stdout(buf):
                mod.main()
        finally:
            sys.argv = old
        return buf.getvalue()

    def _read_rows(self, out):
        with open(out, newline="", encoding="utf-8") as f:
            return list(csv.DictReader(f))

    # T10: SPY 在 GF_CONFIRM_SKIP → main 不触 gfclaw; 旧 source=westock 可复核
    def test_t10_etf_skipped_no_gfclaw_call(self):
        seed = (self.HEAD
                + 'SPY,20261123,490.0,500.0,485.0,495.0,1000.0,1.0,标普,em_kline_hfq_rebased\n'
                + 'SPY,20261124,495.0,505.0,490.0,500.0,1000.0,1.0,标普,westock\n')
        mod, out = self._load(seed)
        self._stub_westock(mod, {"SPY": [("2026-11-24", 500.0)]})
        calls = self._stub_gf(mod, {"SPY": AssertionError("ETF 不应触发 gfclaw 复核")})
        out_text = self._run_main(mod, ["x", "--symbols", "SPY", "--dry-run"])
        self.assertEqual(calls, [])
        self.assertNotIn("[confirm-error]", out_text)
        self.assertIn("[latest] SPY", out_text)
        self.assertIn("westock", mod.CONFIRM_SOURCES)   # 旧 source=westock 行在复核名单里

    # T11: gfclaw_returns 抛异常 → [confirm-error], 不算失败标的, 续接照常
    def test_t11_gfclaw_error_not_fail_symbol(self):
        mod, out = self._load(self._seed_csv())
        self._stub_westock(mod, {"AAPL": [("2026-11-24", 100.0), ("2026-11-25", 100.8)],
                                 "TSM": [("2026-11-24", 50.0), ("2026-11-25", 48.5)]})
        self._stub_gf(mod, {"AAPL": RuntimeError("gfclaw查询炸了"),
                            "TSM": gf_ret_df(["20261123", "20261124"], [0.0, 0.01])})
        out_text = self._run_main(mod, ["x", "--symbols", "AAPL,TSM"])
        self.assertIn("[confirm-error] AAPL RuntimeError", out_text)
        self.assertNotIn("FAILED_SYMBOLS", out_text)
        self.assertIn("[ok:1棒] AAPL", out_text)         # 续接照常
        rows = self._read_rows(out)
        new = [r for r in rows if r["ts_code"] == "AAPL" and r["trade_date"] == "20261125"]
        self.assertEqual(len(new), 1)
        self.assertEqual(new[0]["source"], "westock_qfq")

    # T11b: 改写盘失败 → [confirm-error], 不算失败标的, 续接照常
    def test_t11b_rewrite_failure_not_fail_symbol(self):
        mod, out = self._load(self._seed_csv())
        self._stub_westock(mod, {"AAPL": [("2026-11-24", 100.0), ("2026-11-25", 100.8)],
                                 "TSM": [("2026-11-24", 50.0), ("2026-11-25", 48.5)]})
        self._stub_gf(mod, {"AAPL": RuntimeError("gfclaw查询炸了"),
                            "TSM": gf_ret_df(["20261123", "20261124"], [0.0, 0.01])})

        def boom(_repl):
            raise OSError("disk full")
        mod.rewrite_rows = boom
        out_text = self._run_main(mod, ["x", "--symbols", "AAPL,TSM"])
        self.assertIn("[confirm-error] AAPL RuntimeError", out_text)
        self.assertIn("[confirm-error] TSM 改写失败 OSError", out_text)
        self.assertIn("[confirm] 复核 2 只: 订正 0 行, 异常 2 只", out_text)
        self.assertNotIn("FAILED_SYMBOLS", out_text)
        self.assertIn("[ok:1棒] AAPL", out_text)

    # T13: --dry-run 端到端 — 有订正 + 有新棒, 文件字节不变, 打 [confirm-fix] 与 [dry-run]
    def test_t13_dry_run_no_write(self):
        seed = self._seed_csv()
        mod, out = self._load(seed)
        self._stub_westock(mod, {"AAPL": [("2026-11-24", 100.0), ("2026-11-25", 100.8)],
                                 "TSM": [("2026-11-24", 50.0), ("2026-11-25", 48.5)]})
        # AAPL 20261124 行内收益 +1% vs gfclaw +0.5% → 需订正; TSM 一致
        self._stub_gf(mod, {"AAPL": gf_ret_df(["20261123", "20261124", "20261125"],
                                              [0.0, 0.005, 0.008]),
                            "TSM": gf_ret_df(["20261123", "20261124", "20261125"],
                                             [0.0, 0.01, 0.005])})
        out_text = self._run_main(mod, ["x", "--symbols", "AAPL,TSM", "--dry-run"])
        self.assertEqual(out.read_bytes(), seed.encode("utf-8"))   # 字节不变
        self.assertIn("[confirm-fix] AAPL 20261124", out_text)
        self.assertIn("[confirm] 复核 2 只: 订正 2 行, 异常 0 只", out_text)   # AAPL 订正 1 + TSM 摘过渡棒标签 1
        self.assertIn("[dry-run]", out_text)
        self.assertIn("[ok:1棒] AAPL", out_text)                   # 新棒场景确实跑了
        rows = self._read_rows(out)
        a = [r for r in rows if r["trade_date"] == "20261124" and r["ts_code"] == "AAPL"][0]
        self.assertEqual(float(a["close"]), 101.0)                 # 未被改写

    # T14: 非 dry-run 两遍 + 幂等第三遍
    def test_t14_two_runs_then_idempotent(self):
        seed = self._seed_csv()
        mod, out = self._load(seed)
        self._stub_westock(mod, {"AAPL": [("2026-11-24", 100.0), ("2026-11-25", 100.8)],
                                 "TSM": [("2026-11-24", 50.0), ("2026-11-25", 48.5)]})
        gf_calls = self._stub_gf(mod, {"AAPL": gf_ret_df(["20261123", "20261124", "20261125"],
                                                         [0.0, 0.01, 0.008]),
                                       "TSM": gf_ret_df(["20261123", "20261124", "20261125"],
                                                        [0.0, 0.01, 0.005])})
        # 第一遍: 无可订正(存量尾棒与 gfclaw 一致), 续接写回两根新棒
        out1 = self._run_main(mod, ["x", "--symbols", "AAPL,TSM"])
        self.assertNotIn("[confirm-fix]", out1)
        self.assertIn("[done]", out1)
        self.assertIn(("AAPL", "20261123"), gf_calls)     # 复核查询以锚日起算(往前多取在 gfclaw_returns 里)
        self.assertIn(("TSM", "20261123"), gf_calls)
        rows1 = {(r["ts_code"], r["trade_date"]): r for r in self._read_rows(out)}
        self.assertAlmostEqual(float(rows1[("AAPL", "20261125")]["close"]), 101.808, places=6)
        self.assertEqual(rows1[("AAPL", "20261125")]["source"], "westock_qfq")
        self.assertAlmostEqual(float(rows1[("TSM", "20261125")]["close"]), 48.985, places=6)
        self.assertEqual(rows1[("TSM", "20261125")]["source"], "westock_raw")
        after1 = out.read_bytes()
        # 第二遍: 复核段把第一遍新写的 TSM 过渡棒(-3% 假跌)订正成 gfclaw +0.5%
        out2 = self._run_main(mod, ["x", "--symbols", "AAPL,TSM"])
        self.assertIn("[confirm-fix] TSM 20261125", out2)
        self.assertIn("[confirm-done] TSM 订正 1 行", out2)
        rows2 = {(r["ts_code"], r["trade_date"]): r for r in self._read_rows(out)}
        tsm = rows2[("TSM", "20261125")]
        self.assertEqual(tsm["source"], "gfclaw_confirmed")
        self.assertAlmostEqual(float(tsm["close"]), 50.7525, places=6)   # 50.5 × 1.005
        aapl = rows2[("AAPL", "20261125")]
        self.assertEqual(aapl["source"], "westock_qfq")
        self.assertAlmostEqual(float(aapl["close"]), 101.808, places=6)
        after2 = out.read_bytes()
        # 第三遍: TSM 尾行已不可复核标签、AAPL 仍一致 → 字节不再变化(幂等)
        self._run_main(mod, ["x", "--symbols", "AAPL,TSM"])
        self.assertEqual(out.read_bytes(), after2)


# =====================================================================
# 交易日历跳过 (2026-11-27): 库存已到最近一个已收盘的美股交易日 → 不调上游
# =====================================================================

def _write_cal_csv(path, us_days, early=()):
    lines = ["market,date,early_close", "A_SHARE,2026-11-25,0", "HK,2026-11-25,0"]
    lines += [f"US,{d},{1 if d in early else 0}" for d in us_days]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


class WestockCalendarSkipTest(unittest.TestCase):
    """日历跳过端到端 (自包含; 不继承 X007ConfirmE2ETest 以免把它的用例再跑一遍)。"""

    HEAD = "ts_code,trade_date,open,high,low,close,volume,amount,name,source\n"

    def setUp(self):
        self.base = Path(tempfile.mkdtemp(prefix="fuek-cal-skip-"))
        self.addCleanup(lambda: shutil.rmtree(self.base, ignore_errors=True))
        self._saved = {k: os.environ.get(k) for k in ("FUEK_OUT", "FUEK_LOCK", "TRADING_CALENDAR_CSV")}
        self.addCleanup(self._restore_env)
        os.environ["TRADING_CALENDAR_CSV"] = str(self.base / "no-such-calendar.csv")

    def _restore_env(self):
        for k, v in self._saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

    def _line(self, ts, d, close, name, source):
        return (f"{ts},{d},{close * 0.99:.4f},{close * 1.01:.4f},{close * 0.98:.4f},"
                f"{close:.4f},1000.0,12345.0,{name},{source}\n")

    def _seed(self, rows_text):
        out = self.base / "kline.csv"
        out.write_bytes((self.HEAD + rows_text).encode("utf-8"))
        os.environ["FUEK_OUT"] = str(out)
        os.environ["FUEK_LOCK"] = str(self.base / "kline.lock")
        return out

    def _load(self):
        mod = load_westock()
        mod._CBOE_CACHE = {}
        mod.SLEEP_BETWEEN = 0
        return mod

    def _stub_westock(self, mod, bars_by_sym):
        calls = []

        def fake_kline(code, count=120, fq="qfq"):
            calls.append(code)
            self.assertTrue(code.startswith("us"))
            v = bars_by_sym[code[2:]]
            if isinstance(v, Exception):
                raise v
            return bars(v)

        mod.westock_kline = fake_kline
        return calls

    def _stub_gf(self, mod, gf_by_sym):
        calls = []

        def fake_returns(sym, start_ymd):
            calls.append((sym, start_ymd))
            v = gf_by_sym[sym]
            if isinstance(v, Exception):
                raise v
            return v

        mod.gfclaw_returns = fake_returns
        return calls

    def _run_main(self, mod, argv):
        old = sys.argv
        sys.argv = argv
        buf = io.StringIO()
        try:
            with contextlib.redirect_stdout(buf):
                mod.main()
        finally:
            sys.argv = old
        return buf.getvalue()

    def _read_rows(self, out):
        with open(out, newline="", encoding="utf-8") as f:
            return list(csv.DictReader(f))

    # C1: 库存已到最近交易日 → 不调上游、不计失败、文件字节不变、不 sleep
    def test_c1_inventory_at_session_skips_upstream(self):
        seed = (self._line("AAPL", "20261124", 100.0, "苹果", "em_kline_hfq_rebased")
                + self._line("AAPL", "20261125", 101.0, "苹果", "westock_qfq"))
        out = self._seed(seed)
        mod = self._load()
        self._stub_gf(mod, {"AAPL": gf_ret_df(["20261124", "20261125"], [0.0, 0.01])})
        calls = self._stub_westock(mod, {"AAPL": AssertionError("不应调上游")})
        mod.calendar_expected_us_trade_date = lambda *a, **k: "20261125"
        with mock.patch.object(mod.time, "sleep") as msleep:
            out_text = self._run_main(mod, ["x", "--symbols", "AAPL"])
        self.assertEqual(msleep.call_count, 0)
        self.assertEqual(calls, [])
        self.assertIn("[calendar] AAPL 已到最近一个已收盘的美股交易日(20261125)，不调上游", out_text)
        self.assertNotIn("FAILED_SYMBOLS", out_text)
        self.assertEqual(out.read_bytes(), (self.HEAD + seed).encode("utf-8"))

    # C2: 库存落后 → 桩被调用, 补到 20261125
    def test_c2_inventory_behind_fetches(self):
        seed = (self._line("AAPL", "20261123", 100.0, "苹果", "em_kline_hfq_rebased")
                + self._line("AAPL", "20261124", 101.0, "苹果", "westock_qfq"))
        out = self._seed(seed)
        mod = self._load()
        self._stub_gf(mod, {"AAPL": gf_ret_df(["20261123", "20261124"], [0.0, 0.01])})
        calls = self._stub_westock(mod, {"AAPL": [("2026-11-24", 100.0), ("2026-11-25", 100.8)]})
        mod.calendar_expected_us_trade_date = lambda *a, **k: "20261125"
        out_text = self._run_main(mod, ["x", "--symbols", "AAPL"])
        self.assertEqual(calls, ["usAAPL"])
        self.assertIn("[ok:1棒] AAPL", out_text)
        rows = {(r["ts_code"], r["trade_date"]): r for r in self._read_rows(out)}
        self.assertIn(("AAPL", "20261125"), rows)

    # C3: 日历不可用 → 与改前相同, 走 [latest]
    def test_c3_calendar_unavailable_keeps_old_path(self):
        seed = self._line("AAPL", "20261125", 101.0, "苹果", "westock_qfq")
        self._seed(seed)
        mod = self._load()
        self._stub_gf(mod, {"AAPL": gf_ret_df([], [])})
        calls = self._stub_westock(mod, {"AAPL": [("2026-11-25", 101.0)]})
        mod.calendar_expected_us_trade_date = lambda *a, **k: None
        out_text = self._run_main(mod, ["x", "--symbols", "AAPL"])
        self.assertEqual(calls, ["usAAPL"])
        self.assertIn("[latest] AAPL 已最新(20261125)", out_text)

    # C4: 库存没有这只 → 走原路径 [fail] EM 库存无此标的 + FAILED_SYMBOLS
    def test_c4_symbol_not_in_inventory_fails_as_before(self):
        self._seed(self._line("AAPL", "20261125", 101.0, "苹果", "westock_qfq"))
        mod = self._load()
        self._stub_gf(mod, {"NVDA": gf_ret_df([], [])})
        calls = self._stub_westock(mod, {"NVDA": [("2026-11-25", 100.0)]})
        mod.calendar_expected_us_trade_date = lambda *a, **k: "20261125"
        old = sys.argv
        sys.argv = ["x", "--symbols", "NVDA"]
        buf = io.StringIO()
        try:
            with contextlib.redirect_stdout(buf):
                mod.main()   # FAILED_SYMBOLS → sys.exit(2)
        except SystemExit:
            pass
        finally:
            sys.argv = old
        out_text = buf.getvalue()
        self.assertEqual(calls, ["usNVDA"])
        self.assertIn("[fail] NVDA: EM 库存无此标的", out_text)
        self.assertIn("FAILED_SYMBOLS: NVDA", out_text)

    # C5: 两只一跳一抓 → AAPL 打 [calendar], TSM 的 westock 桩被调用一次
    def test_c5_mixed_skip_and_fetch(self):
        seed = (self._line("AAPL", "20261124", 100.0, "苹果", "em_kline_hfq_rebased")
                + self._line("AAPL", "20261125", 101.0, "苹果", "westock_qfq")
                + self._line("TSM", "20261123", 50.0, "台积电", "gfclaw_return_chained")
                + self._line("TSM", "20261124", 50.5, "台积电", "gfclaw_return_chained"))
        self._seed(seed)
        mod = self._load()
        self._stub_gf(mod, {"AAPL": gf_ret_df(["20261124", "20261125"], [0.0, 0.01]),
                            "TSM": gf_ret_df([], [])})
        calls = self._stub_westock(mod, {"AAPL": AssertionError("不应调上游"),
                                         "TSM": [("2026-11-24", 48.0), ("2026-11-25", 48.5)]})
        mod.calendar_expected_us_trade_date = lambda *a, **k: "20261125"
        out_text = self._run_main(mod, ["x", "--symbols", "AAPL,TSM"])
        self.assertIn("[calendar] AAPL 已到最近一个已收盘的美股交易日(20261125)，不调上游", out_text)
        self.assertEqual(calls, ["usTSM"])

    # C6: 助手本身 — 日历可用 → 最近已收盘交易日; 不可用 → None
    def test_c6_helper_expected_session(self):
        mod = self._load()
        _write_cal_csv(self.base / "cal.csv",
                       ["2026-11-23", "2026-11-24", "2026-11-25", "2026-11-27"],
                       early=("2026-11-27",))
        os.environ["TRADING_CALENDAR_CSV"] = str(self.base / "cal.csv")
        now = datetime(2026, 11, 26, 22, 7, tzinfo=timezone.utc)   # 11-26 感恩节休市
        self.assertEqual(mod.calendar_expected_us_trade_date(now), "20261125")
        os.environ["TRADING_CALENDAR_CSV"] = str(self.base / "no-such-calendar.csv")
        self.assertIsNone(mod.calendar_expected_us_trade_date(now))

    # C7: 日历模块缺失 → trade_calendar 为 None, 助手返回 None
    def test_c7_missing_calendar_module(self):
        with mock.patch.dict(sys.modules, {"trade_calendar": None}):
            mod = load_westock()
        self.assertIsNone(mod.trade_calendar)
        self.assertIsNone(mod.calendar_expected_us_trade_date())

