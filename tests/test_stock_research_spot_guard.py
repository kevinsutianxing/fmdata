"""fmdata.stock_research 的量价节：spot_latest 只在快照是今天（北京时间）抓的时候出。2026-11-28 加的护栏。

全部用假的读数函数，不读盘。"""
import importlib.util
import os
import sys
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import pandas as pd
import pytest

_PATH = os.environ.get("SR_MODULE")  # 自测时可以指向一份打了补丁的副本
if _PATH:
    spec = importlib.util.spec_from_file_location("fmdata.stock_research", _PATH)
    sr = importlib.util.module_from_spec(spec)
    sys.modules["fmdata.stock_research"] = sr
    spec.loader.exec_module(sr)
else:
    sr = importlib.import_module("fmdata.stock_research")

CN = ZoneInfo("Asia/Shanghai")
TODAY = datetime.now(CN).strftime("%Y-%m-%d")


def test_captured_today():
    assert sr._captured_today(TODAY + " 10:06:00") is True
    assert sr._captured_today(TODAY) is True
    yesterday = (datetime.now(CN) - timedelta(days=1)).strftime("%Y-%m-%d")
    assert sr._captured_today(yesterday + " 15:01:00") is False
    assert sr._captured_today("2026-06-13 15:15:11") is False
    for junk in (None, "", 12345, "not a date"):
        assert sr._captured_today(junk) is False


@pytest.mark.parametrize("stamp, shown", [(TODAY + " 10:06:00", True), (TODAY + " 15:01:03", True),
                                          ("2026-06-13 15:15:11", False), (None, False)])
def test_price_volume_shows_spot_latest_only_when_captured_today(monkeypatch, stamp, shown):
    px = pd.DataFrame({"ts_code": ["600000.SH"] * 3, "trade_date": ["20261125", "20261126", "20261127"], "open": [1.0] * 3,
                       "high": [1.1] * 3, "low": [0.9] * 3, "close": [1.05] * 3, "pct_chg": [0.5] * 3, "vol": [100] * 3,
                       "amount": [1000] * 3})
    spot = pd.DataFrame({"ts_code": ["600000.SH"], "close": [10.55], "pct_chg": [-1.59], "amount": [844.0], "capture_ts": [stamp]})

    def fake_read(name, usecols=None):
        if name == "spot_snapshot":
            cols = [c for c in usecols if c in spot.columns]
            return spot[cols]
        return pd.DataFrame({"ts_code": ["600000.SH"], "trade_date": ["20261127"], "macd": [0.1]})

    monkeypatch.setattr(sr, "_scan_big", lambda *a, **k: px)
    monkeypatch.setattr(sr, "_read_small", fake_read)
    history = sr._sec_price_volume("600000.SH", "600000", "20261127")
    assert "spot_latest" not in history["price"]
    out = sr._sec_price_volume("600000.SH", "600000", TODAY)
    assert out["status"] == "ok" and out["price"]["latest"]["close"] == 1.05
    assert ("spot_latest" in out["price"]) is shown
    if shown:
        assert out["price"]["spot_latest"] == {"close": 10.55, "pct_chg": -1.59, "capture_ts": stamp[:19]}


def test_price_volume_without_any_snapshot(monkeypatch):
    px = pd.DataFrame({"ts_code": ["600000.SH"], "trade_date": ["20261127"], "open": [1.0], "high": [1.1], "low": [0.9],
                       "close": [1.05], "pct_chg": [0.5], "vol": [100], "amount": [1000]})
    monkeypatch.setattr(sr, "_scan_big", lambda *a, **k: px)
    monkeypatch.setattr(sr, "_read_small", lambda name, usecols=None: pd.DataFrame())
    out = sr._sec_price_volume("600000.SH", "600000", "20261127")
    assert out["status"] == "ok" and "spot_latest" not in out["price"]
