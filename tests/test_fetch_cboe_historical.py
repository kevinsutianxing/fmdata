"""fetch_cboe_historical 日历跳过逻辑离线单元测试 (2026-11-27)。

覆盖: main() 日历闸门 (全部默认标的到最近已收盘交易日 → 跳过不调上游;
落后/表不存在/日历不可用/点名标的 → 照抓)、latest_date_by_symbol、
calendar_expected_us_trade_date 助手 (含日历不可用回退)。
全离线: fetch_history 一律打桩, 不发网络请求, STORE/SUMMARY_PATH 全指临时目录。
"""
import csv
import datetime as dt
import importlib.util
import os
from pathlib import Path

import pytest

SCRIPT = Path(os.environ.get("CBOE_HIST_SCRIPT") or "/data/fmdata/store/scripts/fetch_cboe_historical.py")

_spec = importlib.util.spec_from_file_location("fetch_cboe_historical", SCRIPT)
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)  # 顶层只有常量与函数定义, __main__ 保护, 无副作用


@pytest.fixture(autouse=True)
def _calendar_off_by_default(tmp_path, monkeypatch):
    """默认把日历指到不存在的路径 (退回原逻辑)；用到日历的用例自己再改。"""
    monkeypatch.setenv("TRADING_CALENDAR_CSV", str(tmp_path / "no-such-calendar.csv"))
    monkeypatch.setattr(mod, "_CAL_NOTICE_PRINTED", False)


def _write_calendar(path: Path, us_days, early=()) -> None:
    lines = ["market,date,early_close", "A_SHARE,2026-11-25,0", "HK,2026-11-25,0"]
    lines += [f"US,{d},{1 if d in early else 0}" for d in us_days]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def _write_summary(path: Path, dates_by_symbol: dict) -> None:
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(mod.FIELDS)
        for sym, d in dates_by_symbol.items():
            w.writerow([sym, d, 1, 1, 1, 1, 1000, "2026-11-25T22:00:00Z"])


def _full_summary(path: Path, date="2026-11-25") -> None:
    _write_summary(path, {t: date for t in mod.DEFAULT_TICKERS})


def _setup_main(monkeypatch, tmp_path, cal_value, refuse="runtime"):
    """main() 闸门公共布置: STORE/SUMMARY_PATH/助手/sleep/FMDATA_PARAMS + 记录调用的桩。"""
    monkeypatch.setattr(mod, "STORE", tmp_path)
    monkeypatch.setattr(mod, "calendar_expected_us_trade_date",
                        (lambda *a, **k: cal_value) if cal_value else (lambda *a, **k: None))
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)
    monkeypatch.delenv("FMDATA_PARAMS", raising=False)
    calls = []

    def stub_fetch_history(ticker, timeout=60, retries=2):
        calls.append(ticker)
        if refuse == "assert":
            raise AssertionError("不应调上游")
        raise RuntimeError("stub")

    monkeypatch.setattr(mod, "fetch_history", stub_fetch_history)
    return calls


# ---------- main() 日历闸门 ----------

def test_main_skips_when_all_defaults_at_latest(tmp_path, monkeypatch, capsys):
    summary = tmp_path / "summary.csv"
    _full_summary(summary)
    monkeypatch.setattr(mod, "SUMMARY_PATH", summary)
    calls = _setup_main(monkeypatch, tmp_path, "2026-11-25", refuse="assert")
    rc = mod.main()
    assert rc == 0
    assert calls == []
    out = capsys.readouterr().out
    assert "[calendar]" in out
    assert "42/42" in out


def test_main_fetches_when_one_symbol_behind(tmp_path, monkeypatch, capsys):
    summary = tmp_path / "summary.csv"
    _full_summary(summary)
    _write_summary(summary, dict({t: "2026-11-25" for t in mod.DEFAULT_TICKERS}, AAPL="2026-11-24"))
    monkeypatch.setattr(mod, "SUMMARY_PATH", summary)
    calls = _setup_main(monkeypatch, tmp_path, "2026-11-25")
    rc = mod.main()
    assert calls
    assert rc == 1


def test_main_fetches_when_summary_missing(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(mod, "SUMMARY_PATH", tmp_path / "no-such-summary.csv")
    calls = _setup_main(monkeypatch, tmp_path, "2026-11-25")
    rc = mod.main()
    assert calls
    assert rc == 1


def test_main_fetches_when_calendar_unavailable(tmp_path, monkeypatch, capsys):
    # 助手返回 None → 行为与改前相同 (表齐全也照抓)
    summary = tmp_path / "summary.csv"
    _full_summary(summary)
    monkeypatch.setattr(mod, "SUMMARY_PATH", summary)
    calls = _setup_main(monkeypatch, tmp_path, None)
    rc = mod.main()
    assert calls
    assert rc == 1


def test_main_fetches_when_named_tickers_given(tmp_path, monkeypatch, capsys):
    # 点名标的 = 调用方明确要数据, 闸门不生效
    summary = tmp_path / "summary.csv"
    _full_summary(summary)
    monkeypatch.setattr(mod, "SUMMARY_PATH", summary)
    calls = _setup_main(monkeypatch, tmp_path, "2026-11-25")
    monkeypatch.setenv("FMDATA_PARAMS", '{"tickers": ["AAPL"]}')
    rc = mod.main()
    assert calls
    assert rc == 1


# ---------- latest_date_by_symbol ----------

def test_latest_date_by_symbol_max_per_symbol(tmp_path):
    p = tmp_path / "summary.csv"
    _write_summary(p, {"AAPL": "2026-11-24"})
    with open(p, "a", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["AAPL", "2026-11-25", 1, 1, 1, 1, 1000, "ts"])
        w.writerow(["MSFT", "2026-11-25", 1, 1, 1, 1, 1000, "ts"])
    assert mod.latest_date_by_symbol(p) == {"AAPL": "2026-11-25", "MSFT": "2026-11-25"}


def test_latest_date_by_symbol_missing_file(tmp_path):
    assert mod.latest_date_by_symbol(tmp_path / "no-such.csv") == {}


# ---------- calendar_expected_us_trade_date 助手 ----------

def test_helper_returns_last_closed_session(tmp_path, monkeypatch):
    cal = tmp_path / "cal.csv"
    _write_calendar(cal, ["2026-11-23", "2026-11-24", "2026-11-25", "2026-11-27"],
                    early=("2026-11-27",))
    monkeypatch.setenv("TRADING_CALENDAR_CSV", str(cal))
    now = dt.datetime(2026, 11, 26, 22, 7, tzinfo=dt.timezone.utc)  # 11-26 感恩节休市
    assert mod.calendar_expected_us_trade_date(now) == "2026-11-25"


def test_helper_unavailable_returns_none(tmp_path, monkeypatch):
    # autouse fixture 已把日历指到不存在路径
    now = dt.datetime(2026, 11, 26, 22, 7, tzinfo=dt.timezone.utc)
    assert mod.calendar_expected_us_trade_date(now) is None


def test_partial_failure_returns_error_but_keeps_successes(tmp_path, monkeypatch):
    monkeypatch.setenv('FMDATA_PARAMS', '{"tickers": ["AAPL", "MSFT"]}')
    monkeypatch.setattr(mod, 'STORE', tmp_path)
    monkeypatch.setattr(mod, 'SUMMARY_PATH', tmp_path / 'summary.csv')
    monkeypatch.setattr(mod.time, 'sleep', lambda _: None)
    monkeypatch.setattr(mod, 'fetch_history', lambda ticker: {'ticker': ticker})
    monkeypatch.setattr(mod, 'parse_rows', lambda payload, ticker, ts: [] if ticker == 'MSFT' else [{'date': '2026-11-27'}])
    saved = []
    monkeypatch.setattr(mod, 'upsert_cumulative', lambda rows, path: saved.extend(rows))
    assert mod.main() == 1
    assert len(saved) == 1
