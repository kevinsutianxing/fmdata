"""两个 Cboe 取数脚本必须对齐 (2026-12-08, 用户「把程序都对齐好…别这个改了那个不改」)。

以前日线脚本有的规矩 IV 曲面脚本没有 (限流退避、拖慢时限、按交易日历过滤、相邻请求的间隔), 靠人记不住,
漏过两回。现在两边共用 cboe_fetch.py; 这里钉住「两边用的是同一份、关键数字一样、同一天两边算得一样」。
哪天有人把其中一个改得和另一个不一样, 这份测试先红。

全离线: 不发请求。只调纯函数, 两个脚本的 STORE 一加载完就换成临时目录 (不写生产 store)。
"""
import csv
import datetime as dt
import importlib.util
import os
import sys
import tempfile
from pathlib import Path

import pytest

UTC = dt.timezone.utc
_SANDBOXES = []   # 临时目录留到进程退出时自动删（第一版用了 mkdtemp 不回收，每跑一遍在 /tmp 留两个目录）


def _load(name: str, env: str):
    script = Path(os.environ.get(env) or f"/data/fmdata/store/scripts/{name}.py")
    spec = importlib.util.spec_from_file_location(name, script)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)  # 顶层只有常量与函数定义, __main__ 保护, 无副作用
    box = tempfile.TemporaryDirectory(prefix=f"{name}-aligned-test-")
    _SANDBOXES.append(box)
    module.STORE = Path(box.name)
    return module


hist = _load("fetch_cboe_historical", "CBOE_HIST_SCRIPT")
iv = _load("fetch_cboe_iv_surface", "CBOE_IV_SCRIPT")
cf = sys.modules["cboe_fetch"]


@pytest.fixture(autouse=True)
def _calendar_off_by_default(tmp_path, monkeypatch):
    monkeypatch.setenv("TRADING_CALENDAR_CSV", str(tmp_path / "no-such-calendar.csv"))


def _use_calendar(tmp_path, monkeypatch, us_days):
    lines = ["market,date,early_close", "A_SHARE,2026-12-04,0", "HK,2026-12-04,0"]
    lines += [f"US,{d},0" for d in us_days]
    cal = tmp_path / "cal.csv"
    cal.write_text("\n".join(lines) + "\n", encoding="utf-8")
    monkeypatch.setenv("TRADING_CALENDAR_CSV", str(cal))


def test_both_scripts_use_the_same_shared_layer():
    assert hist.cf is iv.cf is cf


def test_pacing_and_retry_budget_are_identical():
    assert hist.MIN_SPACING_S == iv.MIN_SPACING_S == cf.MIN_SPACING_S
    assert hist.RETRY_BUDGET_S == iv.RETRY_BUDGET_S == cf.RETRY_BUDGET_S
    assert hist.pause_left is iv.pause_left is cf.pause_left


def test_a_weekend_is_dated_the_same_way_by_both(tmp_path, monkeypatch):
    # 2026-12-05 / 12-06 是周六、周日。周末的日期两边都归到上一个交易日周五：共用那一层说了算
    _use_calendar(tmp_path, monkeypatch, ["2026-12-04", "2026-12-07"])
    assert cf.trading_day_on_or_before("2026-12-05") == "2026-12-04"
    assert cf.trading_day_on_or_before("2026-12-06") == "2026-12-04"
    assert cf.off_trading_day("2026-12-05") and cf.off_trading_day("2026-12-06")
    # IV 曲面：Cboe 周日重新生成的文件（时间戳落在周日）记到周五名下，不再有「周日那一期」
    assert iv.us_trade_date("2026-12-06 22:00:00") == "20261204"
    assert iv.us_trade_date("2026-12-07 01:04:00") == "20261204"      # UTC 周一凌晨 → 自然日规则是周日 → 周五
    # 日线：上游文件里带的那根周日的行不进表
    payload = {"timestamp": "x", "data": [{"date": "2026-12-04", "close": "1"},
                                          {"date": "2026-12-06", "close": "1"},
                                          {"date": "2026-12-07", "close": "1"}]}
    assert [r["date"] for r in hist.parse_rows(payload, "_SPX", "x")] == ["2026-12-04", "2026-12-07"]


def test_both_drop_rows_dated_on_a_sunday(tmp_path, monkeypatch):
    _use_calendar(tmp_path, monkeypatch, ["2026-12-04", "2026-12-07"])

    daily = tmp_path / "daily.csv"
    hist.upsert_cumulative([
        {"symbol": "_SPX", "date": "2026-12-04", "open": 1, "high": 1, "low": 1, "close": 1, "volume": 1, "fetched_at": "x"},
        {"symbol": "_SPX", "date": "2026-12-06", "open": 1, "high": 1, "low": 1, "close": 1, "volume": 0, "fetched_at": "x"},
    ], daily)
    with open(daily, newline="", encoding="utf-8") as fh:
        assert [r["date"] for r in csv.DictReader(fh)] == ["2026-12-04"]

    surface = tmp_path / "iv.csv"
    iv.append_cumulative([
        {k: "" for k in iv.FIELDS} | {"snapshot_date": "20261204", "ticker": "SPY", "tenor_bucket": "30",
                                      "option_type": "C", "delta_target": "0.25", "iv_mean": "0.3"},
        {k: "" for k in iv.FIELDS} | {"snapshot_date": "20261206", "ticker": "SPY", "tenor_bucket": "30",
                                      "option_type": "C", "delta_target": "0.25", "iv_mean": "0.3"},
    ], surface)
    with open(surface, newline="", encoding="utf-8") as fh:
        assert [r["snapshot_date"] for r in csv.DictReader(fh)] == ["20261204"]


def test_the_shared_layer_never_drops_what_the_calendar_cannot_judge(tmp_path, monkeypatch):
    # 日历不可用：哪一天都不丢
    assert cf.off_trading_day("2026-12-06") is False
    assert cf.off_trading_day("2026-12-10") is False
    # 日历可用但那一天在它的范围之外 (日历只列了 12-04、12-07 两天，1999 年的不在里面)：也不丢
    _use_calendar(tmp_path, monkeypatch, ["2026-12-04", "2026-12-07"])
    assert cf.off_trading_day("1999-12-31") is False
    assert cf.off_trading_day("2026-12-04") is False
    assert cf.off_trading_day("2026-12-06") is True
