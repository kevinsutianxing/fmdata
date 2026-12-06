"""fetch_cboe_iv_surface 防缺陷逻辑离线单元测试 (sz3027, 2026-11-26)。

覆盖: stale 判定 (新/旧时戳)、日档防冲 (现有行更多不覆盖 / 更少或相等覆盖)、
raw 防冲 (已存在不覆盖 / 不存在才写)、运行头一行。
全离线: 不触 fetch_chain / main, 不发网络请求, 不写生产数据目录。
2026-11-27 增: 交易日历跳过 — expected 归属日优先取日历 (含提前收盘/naive/不可用
回退), main() 闸门按「当日日汇总 ⊇ 上一交易日」跳过休市日与重复运行, 不调上游。
"""
import csv
import datetime as dt
import gzip
import importlib.util
import json
import os
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

SCRIPT = Path(os.environ.get("CBOE_IV_SCRIPT") or "/data/fmdata/store/scripts/fetch_cboe_iv_surface.py")

_spec = importlib.util.spec_from_file_location("fetch_cboe_iv_surface", SCRIPT)
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)  # 顶层只有常量与函数定义, __main__ 保护, 无副作用


@pytest.fixture(autouse=True)
def _calendar_off_by_default(tmp_path, monkeypatch):
    """旧用例的断言是按自然日规则写的：默认把日历指到不存在的路径。
    用到日历的用例自己再改 TRADING_CALENDAR_CSV。"""
    monkeypatch.setenv("TRADING_CALENDAR_CSV", str(tmp_path / "no-such-calendar.csv"))
    monkeypatch.setattr(mod, "_CAL_NOTICE_PRINTED", False)


def _row(**kw):
    base = {k: "" for k in mod.FIELDS}
    base.update({
        "snapshot_date": "20261123", "ticker": "TEST", "tenor_bucket": "30",
        "option_type": "C", "delta_target": "0.25", "iv_mean": "0.3",
    })
    base.update(kw)
    return base


def _write_day_csv(path: Path, nrows: int) -> None:
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=mod.FIELDS)
        w.writeheader()
        for i in range(nrows):
            w.writerow(_row(ticker=f"T{i}"))


# ---------- A. stale 判定 ----------

def test_expected_us_trade_date_afternoon_utc_is_same_day():
    # UTC 14:00 (≥12 点) → 归当日
    now = dt.datetime(2026, 11, 26, 14, 0, 0, tzinfo=dt.timezone.utc)
    assert mod.expected_us_trade_date(now) == "20261126"


def test_expected_us_trade_date_morning_utc_is_prev_day():
    # UTC 01:30 (<12 点) → 归前一交易日
    now = dt.datetime(2026, 11, 26, 1, 30, 0, tzinfo=dt.timezone.utc)
    assert mod.expected_us_trade_date(now) == "20261125"


def test_stale_fresh_timestamp_not_flagged(capsys):
    # 新时戳: 归属日 == expected → 非 stale
    assert mod.check_stale("AMAT", "2026-11-26T22:00:00", "20261126", "20261126") is False
    assert "[stale]" not in capsys.readouterr().out


def test_stale_frozen_payload_flagged(capsys):
    # 旧时戳: payload 冻结在 11-23, expected 11-26 → stale, 打印提示行
    assert mod.check_stale("AMAT", "2026-11-23T22:09:00", "20261123", "20261126") is True
    out = capsys.readouterr().out
    assert "[stale] AMAT" in out
    assert "observed_at=2026-11-23T22:09:00" in out
    assert "20261123" in out and "20261126" in out


# ---------- A. 运行头 ----------

def test_run_header_single_line(capsys):
    run_start, expected = mod.print_run_header()
    out = capsys.readouterr().out.strip()
    assert out.startswith("=== run_start=")
    assert out.endswith(" ===")
    assert f"expected_us_trade_date={expected}" in out
    # run_start 为 UTC ISO 形态, 且与 expected 同源 (us_trade_date 能解析)
    assert "T" in run_start
    assert mod.us_trade_date(run_start) == expected
    assert out.count("\n") == 0


# ---------- B. 日档防冲 ----------

def test_day_summary_keep_when_existing_more(tmp_path, capsys):
    out = tmp_path / "summary_20261123.csv"
    _write_day_csv(out, 5)
    mod.write_day_summary([_row()], out)  # 本次 1 行 < 现有 5 行 → 不覆盖
    assert "[keep]" in capsys.readouterr().out
    assert mod.existing_day_rows(out) == 5  # 原内容未被冲


def test_day_summary_overwrite_when_fewer(tmp_path, capsys):
    out = tmp_path / "summary_20261124.csv"
    _write_day_csv(out, 2)
    new_rows = [_row(ticker="A"), _row(ticker="B"), _row(ticker="C")]
    mod.write_day_summary(new_rows, out)  # 本次 3 行 > 现有 2 行 → 覆盖
    assert "[keep]" not in capsys.readouterr().out
    assert mod.existing_day_rows(out) == 3


def test_day_summary_overwrite_when_equal(tmp_path, capsys):
    out = tmp_path / "summary_20261125.csv"
    _write_day_csv(out, 1)
    mod.write_day_summary([_row(ticker="X")], out)  # 相等 → 覆盖
    assert "[keep]" not in capsys.readouterr().out
    assert mod.existing_day_rows(out) == 1


def test_day_summary_writes_new_file(tmp_path):
    out = tmp_path / "summary_20261126.csv"
    assert mod.existing_day_rows(out) == 0  # 文件不存在算 0
    mod.write_day_summary([_row(), _row(ticker="Y")], out)
    assert mod.existing_day_rows(out) == 2


# ---------- C. raw 防冲 ----------

def test_raw_keep_when_exists(tmp_path, capsys):
    p = tmp_path / "AMAT_20261123.json.gz"
    with gzip.open(p, "wt", encoding="utf-8") as fh:
        json.dump({"old": "original"}, fh)
    assert mod.write_raw_if_absent({"new": "frozen"}, p) is False
    assert "[keep-raw] AMAT_20261123.json.gz" in capsys.readouterr().out
    with gzip.open(p, "rt", encoding="utf-8") as fh:  # 原正本未被冲
        assert json.load(fh) == {"old": "original"}


def test_raw_write_when_absent(tmp_path, capsys):
    p = tmp_path / "ASML_20261125.json.gz"
    assert mod.write_raw_if_absent({"data": 1}, p) is True
    assert "[keep-raw]" not in capsys.readouterr().out
    with gzip.open(p, "rt", encoding="utf-8") as fh:
        assert json.load(fh) == {"data": 1}


# ---------- D. 交易日历 (2026-11-27) ----------

def _write_calendar(path: Path, us_days, early=()) -> None:
    lines = ["market,date,early_close", "A_SHARE,2026-11-25,0", "HK,2026-11-25,0"]
    lines += [f"US,{d},{1 if d in early else 0}" for d in us_days]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def _ny(y, m, d, hh, mm, ss=0):
    return dt.datetime(y, m, d, hh, mm, ss, tzinfo=ZoneInfo("America/New_York"))


def _use_calendar(monkeypatch, tmp_path, us_days, early=()) -> None:
    cal = tmp_path / "cal.csv"
    _write_calendar(cal, us_days, early)
    monkeypatch.setenv("TRADING_CALENDAR_CSV", str(cal))


THANKSGIVING_CAL = (["2026-11-20", "2026-11-23", "2026-11-24", "2026-11-25", "2026-11-27"],
                    ("2026-11-27",))


def test_cal_expected_thanksgiving_evening(tmp_path, monkeypatch):
    # 感恩节 (11-26) 休市, 周五 06:07 CST 那班 = 周四 17:07 纽约 → 最近已收盘交易日是 11-25
    _use_calendar(monkeypatch, tmp_path, *THANKSGIVING_CAL)
    assert mod.calendar_expected_us_trade_date(_ny(2026, 11, 26, 17, 7)) == "20261125"


def test_cal_expected_regular_day_after_close(tmp_path, monkeypatch):
    _use_calendar(monkeypatch, tmp_path, *THANKSGIVING_CAL)
    assert mod.calendar_expected_us_trade_date(_ny(2026, 11, 25, 17, 7)) == "20261125"


def test_cal_expected_early_close_day_after_close(tmp_path, monkeypatch):
    # 提前收盘日 13:00 收盘, 14:00 已收盘 → 当天
    _use_calendar(monkeypatch, tmp_path, *THANKSGIVING_CAL)
    assert mod.calendar_expected_us_trade_date(_ny(2026, 11, 27, 14, 0)) == "20261127"


def test_cal_expected_early_close_day_before_close(tmp_path, monkeypatch):
    # 提前收盘日 12:59 还没收 → 上一交易日
    _use_calendar(monkeypatch, tmp_path, *THANKSGIVING_CAL)
    assert mod.calendar_expected_us_trade_date(_ny(2026, 11, 27, 12, 59)) == "20261125"


def test_cal_expected_exact_close_counts_as_closed(tmp_path, monkeypatch):
    _use_calendar(monkeypatch, tmp_path, *THANKSGIVING_CAL)
    assert mod.calendar_expected_us_trade_date(_ny(2026, 11, 25, 16, 0, 0)) == "20261125"


def test_cal_expected_one_second_before_close_not_closed(tmp_path, monkeypatch):
    _use_calendar(monkeypatch, tmp_path, *THANKSGIVING_CAL)
    assert mod.calendar_expected_us_trade_date(_ny(2026, 11, 25, 15, 59, 59)) == "20261124"


def test_cal_expected_tuesday_after_monday_holiday(tmp_path, monkeypatch):
    # 劳动节 2026-09-07 (周一) 休市; 日历只含 09-04、09-08。
    # 周二 06:07 CST 那班 = 纽约周一 (劳动节) 17:07 → 最近已收盘交易日是周五 09-04
    _use_calendar(monkeypatch, tmp_path, ["2026-09-04", "2026-09-08"])
    assert mod.calendar_expected_us_trade_date(_ny(2026, 9, 7, 17, 7)) == "20260904"


def test_cal_expected_naive_now_treated_as_utc(tmp_path, monkeypatch):
    # naive 2026-11-26 14:00 = 周四 09:00 纽约 → 最近已收盘交易日 11-25
    _use_calendar(monkeypatch, tmp_path, *THANKSGIVING_CAL)
    assert mod.calendar_expected_us_trade_date(dt.datetime(2026, 11, 26, 14, 0)) == "20261125"


def test_cal_expected_unavailable_falls_back_to_old_rule(tmp_path, monkeypatch):
    # autouse fixture 已把日历指到不存在路径 → 旧自然日规则: UTC 14:00 归当日
    assert mod.expected_us_trade_date(dt.datetime(2026, 11, 26, 14, 0, tzinfo=dt.timezone.utc)) == "20261126"


def test_cal_unavailable_notice_once_on_stderr(tmp_path, monkeypatch, capsys):
    now = dt.datetime(2026, 11, 26, 14, 0, tzinfo=dt.timezone.utc)
    assert mod.calendar_expected_us_trade_date(now) is None
    assert mod.calendar_expected_us_trade_date(now) is None
    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err.count("[calendar] 交易日历不可用，按原逻辑执行") == 1


# ---------- E. main() 日历闸门 ----------

def _write_ticker_day_csv(path: Path, tickers) -> None:
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=mod.FIELDS)
        w.writeheader()
        for t in tickers:
            w.writerow(_row(ticker=t))


def _gate_setup(monkeypatch, tmp_path, cal_value, refuse="runtime"):
    """main() 闸门公共布置: STORE/助手/sleep/FMDATA_PARAMS + 会记录调用的 fetch_chain 桩。
    refuse="assert" → 桩直接 AssertionError("不应调上游"); refuse="runtime" → RuntimeError("stub")
    (脚本把每只记成失败, 最后返回 1)。"""
    monkeypatch.setattr(mod, "STORE", tmp_path)
    monkeypatch.setattr(mod, "calendar_expected_us_trade_date",
                        (lambda *a, **k: cal_value) if cal_value else (lambda *a, **k: None))
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)
    monkeypatch.delenv("FMDATA_PARAMS", raising=False)
    calls = []

    def stub_fetch_chain(ticker, timeout=60, retries=2):
        calls.append(ticker)
        if refuse == "assert":
            raise AssertionError("不应调上游")
        raise RuntimeError("stub")

    monkeypatch.setattr(mod, "fetch_chain", stub_fetch_chain)
    return calls


def test_gate_skips_when_today_covers_prev(tmp_path, monkeypatch, capsys):
    _use_calendar(monkeypatch, tmp_path, ["2026-11-24", "2026-11-25"])  # prev_trading_day 需要
    _write_ticker_day_csv(tmp_path / "summary_20261125.csv", [f"T{i}" for i in range(20)])
    _write_ticker_day_csv(tmp_path / "summary_20261124.csv", [f"T{i}" for i in range(20)])
    calls = _gate_setup(monkeypatch, tmp_path, "20261125", refuse="assert")
    rc = mod.main()
    assert rc == 0
    assert calls == []
    out = capsys.readouterr().out
    assert "[calendar]" in out
    assert "20 只，不少于上一交易日的 20 只" in out


def test_gate_fetches_when_today_missing_one(tmp_path, monkeypatch, capsys):
    _use_calendar(monkeypatch, tmp_path, ["2026-11-24", "2026-11-25"])
    _write_ticker_day_csv(tmp_path / "summary_20261124.csv", [f"T{i}" for i in range(20)])
    _write_ticker_day_csv(tmp_path / "summary_20261125.csv", [f"T{i}" for i in range(19)])  # 缺 T19
    calls = _gate_setup(monkeypatch, tmp_path, "20261125")
    rc = mod.main()
    assert calls
    assert rc == 1


def test_gate_fetches_when_today_file_missing(tmp_path, monkeypatch, capsys):
    _use_calendar(monkeypatch, tmp_path, ["2026-11-24", "2026-11-25"])
    _write_ticker_day_csv(tmp_path / "summary_20261124.csv", [f"T{i}" for i in range(20)])
    calls = _gate_setup(monkeypatch, tmp_path, "20261125")
    rc = mod.main()
    assert calls
    assert rc == 1


def test_gate_fetches_when_calendar_unavailable(tmp_path, monkeypatch, capsys):
    # 助手返回 None → 行为与改前相同 (日档齐全也照抓)
    _write_ticker_day_csv(tmp_path / "summary_20261125.csv", [f"T{i}" for i in range(20)])
    _write_ticker_day_csv(tmp_path / "summary_20261124.csv", [f"T{i}" for i in range(20)])
    calls = _gate_setup(monkeypatch, tmp_path, None)
    rc = mod.main()
    assert calls
    assert rc == 1


def test_gate_fetches_when_day_files_empty(tmp_path, monkeypatch, capsys):
    # 当天/上一交易日都是空文件 (0 只) → covered 为空不跳
    _use_calendar(monkeypatch, tmp_path, ["2026-11-24", "2026-11-25"])
    _write_ticker_day_csv(tmp_path / "summary_20261125.csv", [])
    _write_ticker_day_csv(tmp_path / "summary_20261124.csv", [])
    calls = _gate_setup(monkeypatch, tmp_path, "20261125")
    rc = mod.main()
    assert calls
    assert rc == 1


def test_gate_fetches_when_named_tickers_given(tmp_path, monkeypatch, capsys):
    # 点名标的 = 调用方明确要数据, 闸门不生效 (哪怕当日日档齐全)
    _use_calendar(monkeypatch, tmp_path, ["2026-11-24", "2026-11-25"])
    _write_ticker_day_csv(tmp_path / "summary_20261125.csv", [f"T{i}" for i in range(20)])
    _write_ticker_day_csv(tmp_path / "summary_20261124.csv", [f"T{i}" for i in range(20)])
    calls = _gate_setup(monkeypatch, tmp_path, "20261125")
    monkeypatch.setenv("FMDATA_PARAMS", '{"tickers": ["T1"]}')
    rc = mod.main()
    assert calls == ["T1"]
    assert rc == 1
    assert "[calendar]" not in capsys.readouterr().out
