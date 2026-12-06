"""fmdata.stock_research 的业绩节和事件节：退役的数据集不再读、不再出对应的块。

业绩预告（performance_forecast）2026-11-28 上午退役；半年报追踪（semiannual_tracker）和半年报投资决策
（semiannual_investment）同日晚退役（用户定半年报日报线不要了）。

全部用假的读数函数，不读盘。"""
import importlib
import importlib.util
import os
import sys

import pandas as pd

_PATH = os.environ.get("SR_MODULE")  # 自测时可以指向一份改过的副本
if _PATH:
    _spec = importlib.util.spec_from_file_location("fmdata.stock_research", _PATH)
    sr = importlib.util.module_from_spec(_spec)
    sys.modules["fmdata.stock_research"] = sr
    _spec.loader.exec_module(sr)
else:
    sr = importlib.import_module("fmdata.stock_research")


def test_earnings_section_no_longer_touches_the_retired_forecast(monkeypatch):
    reads = []
    monkeypatch.setattr(sr, "_read_small", lambda name, usecols=None: reads.append(name) or pd.DataFrame())
    monkeypatch.setattr(sr, "_scan_big", lambda *a, **k: pd.DataFrame())
    out = sr._sec_earnings("600000.SH", "600000", "20261127")
    assert out["status"] == "ok"
    assert "performance_forecast" not in reads and "performance_forecast" not in out["source_datasets"]
    assert "业绩预告" not in out and "已退役" in out["note"]
    assert "semiannual_tracker" not in reads and "半年报追踪" not in out
    assert set(out["source_datasets"]) == {"performance_express", "income_full"}
    assert set(out) >= {"业绩快报", "正式财报", "近四季业绩报表"}  # 其余三块照旧


def test_events_section_no_longer_touches_the_retired_semiannual_line(monkeypatch):
    reads = []
    monkeypatch.setattr(sr, "_read_small", lambda name, usecols=None: reads.append(name) or pd.DataFrame())
    out = sr._sec_events("600000.SH", "600000", "20261127")
    assert out["status"] == "ok"
    assert "semiannual_investment" not in reads and "semiannual_investment" not in out["source_datasets"]
    assert "净利润断层评分" not in out
    assert set(out["source_datasets"]) == {"restricted_release", "repurchase"}
    assert set(out) >= {"限售解禁", "回购", "股权质押"}  # 其余三块照旧
