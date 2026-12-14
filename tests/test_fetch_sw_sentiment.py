#!/usr/bin/env python3
"""fetch_sw_sentiment 离线单测：全部使用 tmp_path + fake client 桩，绝不触网、绝不写生产目录。

隔离要点:
  - run() 始终传入 cli=fake / out_dir=tmp_path / now_cst 固定时刻 / expected_latest 固定值
    （避免 import trade_calendar 与 fmdata.recipe_fetcher）。
  - rebuild_catalog 维持默认 False（绝无 subprocess）。
  - sleep_sec=0.0。
"""
from __future__ import annotations

import datetime as dt
import json
import os
import re
import sys
from pathlib import Path

import pandas as pd
import pytest

SCRIPTS_DIR = Path(__file__).resolve().parents[1] / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import fetch_sw_sentiment as sen  # noqa: E402

MS_TABLE = "CN_ASHARE_SENTIMENT/MARKET_SENTIMENT"
TD_TABLE = "CN_ASHARE_SENTIMENT/SENTIMENT_TIMING_DAILY"
TW_TABLE = "CN_ASHARE_SENTIMENT/SENTIMENT_TIMING_WEEKLY"
MS_STEM = "sw_market_sentiment"


class FakeSentClient:
    """factorlib_query_factor 桩：记录每次调用并按表名返回固定行集（与分块无关，靠去重合并）。"""

    def __init__(self, rows_by_table: dict[str, list[dict]] | None = None, empty: bool = False):
        self.calls: list[dict] = []
        self.rows_by_table = rows_by_table or {}
        self.empty = empty

    def call(self, tool: str, args: dict, timeout: int = 30) -> dict:
        assert tool == "factorlib_query_factor"
        self.calls.append({
            "name": args.get("name"),
            "start": args.get("start"),
            "end": args.get("end"),
        })
        if self.empty:
            return {"data": []}
        return {"data": [dict(r) for r in self.rows_by_table.get(args.get("name"), [])]}


def default_rows_by_table() -> dict[str, list[dict]]:
    return {
        MS_TABLE: [{"TRADE_DATE": "20261211", "CODE": "ALLA", "SENTIMENT": 0.5}],
        TD_TABLE: [
            {"TRADE_DATE": "20261211", "CODE": "000852.SH", "SIGNAL": 1.0, "SCORE": 2.5},
            {"TRADE_DATE": "20261211", "CODE": "881001.WI", "SIGNAL": 0.5, "SCORE": 1.25},
        ],
        TW_TABLE: [
            {"TRADE_DATE": "20261211", "CODE": "000852.SH", "SIGNAL": 3.0, "SCORE": 4.5},
            {"TRADE_DATE": "20261211", "CODE": "881001.WI", "SIGNAL": 1.5, "SCORE": 2.25},
        ],
    }


def calls_for(fake: FakeSentClient, name: str) -> list[dict]:
    return [c for c in fake.calls if c["name"] == name]


def seed_market_sentiment(out_dir: Path, dates: list[str], values: list[float]) -> Path:
    """用被测模块自己的原子写函数预置本地 parquet（与生产格式一致）。"""
    df = pd.DataFrame({
        "trade_date": dates,
        "code": ["ALLA"] * len(dates),
        "SENTIMENT": values,
    })
    return sen.write_table_atomic(out_dir, MS_STEM, df)["csv_file"]


def test_year_chunks_splits_multi_year_range():
    assert sen.year_chunks("20180104", "20200315") == [
        ("20180104", "20181231"),
        ("20190101", "20191231"),
        ("20200101", "20200315"),
    ]
    assert sen.year_chunks("20261201", "20261211") == [("20261201", "20261211")]
    assert sen.year_chunks("20261211", "20260101") == []


def test_run_full_fetches_by_year_and_writes_csv_parquet_manifest(tmp_path):
    out_dir = tmp_path / "out"
    fake = FakeSentClient(rows_by_table=default_rows_by_table())
    rc = sen.run(
        table_key="all",
        out_dir=out_dir,
        full=True,
        sleep_sec=0.0,
        cli=fake,
        now_cst=dt.datetime(2026, 12, 14, 19, 15, tzinfo=sen.CST),
        expected_latest="2026-12-11",
    )
    assert rc == 0

    # market_sentiment: 2011..2026 共 16 块，首块/中间块/末块边界正确
    ms_calls = calls_for(fake, MS_TABLE)
    assert len(ms_calls) == 16
    assert (ms_calls[0]["start"], ms_calls[0]["end"]) == ("20110101", "20111231")
    assert ("20190101", "20191231") in [(c["start"], c["end"]) for c in ms_calls]
    assert (ms_calls[-1]["start"], ms_calls[-1]["end"]) == ("20260101", "20261214")

    # timing_daily / timing_weekly: 2018..2026 各 9 块
    for name in (TD_TABLE, TW_TABLE):
        cs = calls_for(fake, name)
        assert len(cs) == 9
        assert (cs[0]["start"], cs[0]["end"]) == ("20180101", "20181231")
        assert (cs[-1]["start"], cs[-1]["end"]) == ("20260101", "20261214")

    # 3 份 CSV + 3 份 Parquet + manifest.json 全部落盘
    stems = ["sw_market_sentiment", "sw_sentiment_timing_daily", "sw_sentiment_timing_weekly"]
    for stem in stems:
        assert (out_dir / f"{stem}.csv").exists()
        assert (out_dir / f"{stem}.parquet").exists()
    man_path = out_dir / "manifest.json"
    assert man_path.exists()
    man = json.loads(man_path.read_text(encoding="utf-8"))
    assert set(man["tables"].keys()) == {"market_sentiment", "timing_daily", "timing_weekly"}
    for key, meta in man["tables"].items():
        assert meta["rows"] >= 1
        assert len(meta["parquet_sha256"]) == 64

    # 列规范：trade_date(YYYY-MM-DD) / code / 原指标列 float64
    ms = pd.read_csv(out_dir / "sw_market_sentiment.csv")
    assert list(ms.columns) == ["trade_date", "code", "SENTIMENT"]
    assert set(ms["code"]) == {"ALLA"}
    assert ms["SENTIMENT"].dtype == "float64"
    assert ms["trade_date"].map(lambda v: bool(re.fullmatch(r"\d{4}-\d{2}-\d{2}", str(v)))).all()
    td = pd.read_csv(out_dir / "sw_sentiment_timing_daily.csv")
    assert list(td.columns) == ["trade_date", "code", "SIGNAL", "SCORE"]
    assert set(td["code"]) == {"000852.SH", "881001.WI"}
    assert td["SIGNAL"].dtype == "float64" and td["SCORE"].dtype == "float64"
    tw = pd.read_csv(out_dir / "sw_sentiment_timing_weekly.csv")
    assert list(tw.columns) == ["trade_date", "code", "SIGNAL", "SCORE"]


def test_run_skips_upstream_when_up_to_date_on_weekday_and_refreshes_mtime(tmp_path):
    out_dir = tmp_path / "out"
    csv_name = seed_market_sentiment(out_dir, ["2026-12-10", "2026-12-11"], [1.0, 2.0])
    csv_path = out_dir / csv_name
    # 把 CSV mtime 拨旧，验证重写保 mtime（治理 Phase 4b 按 mtime 审计）
    old_ts = dt.datetime.now().timestamp() - 3600
    os.utime(csv_path, (old_ts, old_ts))

    fake = FakeSentClient(rows_by_table=default_rows_by_table())
    rc = sen.run(
        table_key="market_sentiment",
        out_dir=out_dir,
        full=False,
        sleep_sec=0.0,
        cli=fake,
        now_cst=dt.datetime(2026, 12, 14, 8, 0, tzinfo=sen.CST),  # 周一
        expected_latest="2026-12-11",
    )
    assert rc == 0
    assert fake.calls == []  # 已到最近已收盘交易日 → 0 次上游调用
    assert csv_path.stat().st_mtime > old_ts  # CSV 被重写、mtime 刷新
    df = pd.read_csv(csv_path)
    assert len(df) == 2
    assert list(df["SENTIMENT"]) == [1.0, 2.0]  # 内容保持不变
    assert (out_dir / "manifest.json").exists()


def test_run_incremental_uses_lookback_and_merges_without_duplicates(tmp_path):
    out_dir = tmp_path / "out"
    seed_market_sentiment(out_dir, ["2026-12-09", "2026-12-10"], [1.0, 2.0])
    fake = FakeSentClient(rows_by_table={
        MS_TABLE: [
            {"TRADE_DATE": "20261210", "CODE": "ALLA", "SENTIMENT": 9.9},  # 重叠日新值
            {"TRADE_DATE": "20261211", "CODE": "ALLA", "SENTIMENT": 3.3},  # 新日
        ],
    })
    rc = sen.run(
        table_key="market_sentiment",
        out_dir=out_dir,
        full=False,
        sleep_sec=0.0,
        cli=fake,
        now_cst=dt.datetime(2026, 12, 15, 8, 0, tzinfo=sen.CST),  # 周二
        expected_latest="2026-12-11",
    )
    assert rc == 0
    # 增量起点 = 2026-12-10 回看 10 个自然日 = 2026-11-30
    assert len(fake.calls) == 1
    assert fake.calls[0]["start"] == "20261130"
    assert fake.calls[0]["end"] == "20261215"

    df = pd.read_csv(out_dir / f"{MS_STEM}.csv")
    assert len(df) == 3  # 12-09 / 12-10 / 12-11，无重复行
    assert not df.duplicated(subset=["trade_date", "code"]).any()
    row_1210 = df.loc[df["trade_date"] == "2026-12-10", "SENTIMENT"].iloc[0]
    assert row_1210 == 9.9  # keep='last'：上游新值覆盖本地旧值
    assert df.loc[df["trade_date"] == "2026-12-11", "SENTIMENT"].iloc[0] == 3.3
    man = json.loads((out_dir / "manifest.json").read_text(encoding="utf-8"))
    assert man["tables"]["market_sentiment"]["rows"] == 3
    assert man["tables"]["market_sentiment"]["end_date"] == "2026-12-11"


def test_run_sunday_triggers_full_refresh(tmp_path):
    out_dir = tmp_path / "out"
    seed_market_sentiment(out_dir, ["2026-12-10", "2026-12-11"], [1.0, 2.0])
    fake = FakeSentClient(rows_by_table=default_rows_by_table())
    rc = sen.run(
        table_key="market_sentiment",
        out_dir=out_dir,
        full=False,  # 非显式 --full，但周日应自动触发全量
        sleep_sec=0.0,
        cli=fake,
        now_cst=dt.datetime(2026, 12, 13, 19, 15, tzinfo=sen.CST),  # 周日
        expected_latest="2026-12-11",
    )
    assert rc == 0
    # 即便本地已到 2026-12-11，周日仍按自然年全量重拉（2011..2026 共 16 块）
    ms_calls = calls_for(fake, MS_TABLE)
    assert len(ms_calls) == 16
    assert (ms_calls[0]["start"], ms_calls[0]["end"]) == ("20110101", "20111231")
    assert (ms_calls[-1]["start"], ms_calls[-1]["end"]) == ("20260101", "20261213")
    df = pd.read_csv(out_dir / f"{MS_STEM}.csv")
    assert df["trade_date"].max() == "2026-12-11"


def test_run_first_fetch_empty_fails_without_writing_corrupt_file(tmp_path):
    out_dir = tmp_path / "out"
    fake = FakeSentClient(empty=True)  # 上游返回空
    rc = sen.run(
        table_key="market_sentiment",
        out_dir=out_dir,
        full=False,
        sleep_sec=0.0,
        cli=fake,
        now_cst=dt.datetime(2026, 12, 14, 8, 0, tzinfo=sen.CST),
        expected_latest="2026-12-11",
    )
    assert rc == 1
    # 本地无文件 + 首拉为空 → 不落任何盘（无 CSV / Parquet / manifest，无残留 tmp 文件）
    if out_dir.exists():
        assert list(out_dir.iterdir()) == []
    assert not (out_dir / f"{MS_STEM}.csv").exists()
    assert not (out_dir / f"{MS_STEM}.parquet").exists()
    assert not (out_dir / "manifest.json").exists()
