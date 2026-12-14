#!/usr/bin/env python3
"""fetch_sw_ml_vit 离线单测：全部使用 tmp_path + fake client 桩，绝不触网、绝不写生产目录。

隔离要点:
  - run() 始终传入 cli=fake / out_dir=tmp_path / universe_path=tmp CSV / trading_days_list 固定列表
    （避免 import trade_calendar 与 fmdata.recipe_fetcher）。
  - rebuild_catalog=False 且 catalog_script 指向 tmp_path 内不存在路径（绝无 subprocess 落生产）。
  - sleep_sec=0.0；触发重试退避的用例 monkeypatch time.sleep。
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import pytest

SCRIPTS_DIR = Path(__file__).resolve().parents[1] / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import fetch_sw_ml_vit as vit  # noqa: E402

CODES = [f"60000{i}.SH" for i in range(6)]
DAYS = [
    "2026-10-09",
    "2026-10-15",
    "2026-10-30",
    "2026-11-13",
    "2026-11-30",
    "2026-12-11",
    "2026-12-15",
]


class FakeVitClient:
    """factorlib_query_factor 桩：按请求的 start 日期返回截面行，可注入异常/重复行。"""

    def __init__(
        self,
        default_value: float | None = 1.0,
        values_by_date: dict[str, dict[str, float]] | None = None,
        only_codes: list[str] | None = None,
        dup_code: str | None = None,
        dup_value: float | None = None,
        raise_exc: bool = False,
    ):
        self.calls: list[dict] = []
        self.default_value = default_value
        self.values_by_date = values_by_date or {}
        self.only_codes = only_codes
        self.dup_code = dup_code
        self.dup_value = dup_value
        self.raise_exc = raise_exc

    def call(self, tool: str, args: dict, timeout: int = 30) -> dict:
        self.calls.append({"tool": tool, "args": dict(args)})
        if self.raise_exc:
            raise TimeoutError("simulated read timeout")
        assert tool == "factorlib_query_factor"
        start = str(args["start"])
        assert args["end"] == start
        codes = [c for c in args["codes"] if self.only_codes is None or c in self.only_codes]
        vals = self.values_by_date.get(start, {})
        rows = []
        for c in codes:
            v = vals.get(c, self.default_value)
            rows.append({"CODE": c, "CN_ASHARE_ML_VIT": v})
        if self.dup_code is not None and self.dup_code in codes:
            rows.append({"CODE": self.dup_code, "CN_ASHARE_ML_VIT": self.dup_value})
        return {"data": rows}


def make_universe(tmp_path: Path) -> Path:
    uni = tmp_path / "sw_universe.csv"
    pd.DataFrame({"ts_code": CODES}).to_csv(uni, index=False)
    return uni


def run_vit(out_dir: Path, universe: Path, cli, asof: dt.date, **kw) -> int:
    return vit.run(
        out_dir=out_dir,
        universe_path=universe,
        start_ym="2026-11",
        min_valid_rows=kw.pop("min_valid_rows", 2),
        sleep_sec=0.0,
        rebuild_catalog=False,
        catalog_script=out_dir / "no_such_catalog.py",
        cli=cli,
        asof=asof,
        trading_days_list=DAYS,
        **kw,
    )


def test_completed_anchors_m15_and_me_boundaries():
    # asof=12-14：12 月 M15 未走完（未过 15 日）、12 月 ME 未结束 → 仅 10/11 月各 2 期
    got = vit.completed_anchors(asof=dt.date(2026, 12, 14), trading_days_list=DAYS)
    assert got == [
        (20261015, 202610, "M15"),
        (20261030, 202610, "ME"),
        (20261113, 202611, "M15"),
        (20261130, 202611, "ME"),
    ]
    # asof=12-16：多出 12 月 M15（<=15 日最后交易日为 12-15），仍无 12 月 ME
    got2 = vit.completed_anchors(asof=dt.date(2026, 12, 16), trading_days_list=DAYS)
    assert (20261215, 202612, "M15") in got2
    assert len(got2) == 5
    assert all(ym != 202612 or pt != "ME" for _, ym, pt in got2)


def test_fetch_anchor_splits_universe_into_two_halves():
    codes10 = [f"60000{i}.SH" for i in range(10)]
    cli = FakeVitClient(default_value=1.0, dup_code=codes10[2], dup_value=42.0)
    df = vit.fetch_anchor_cross_section(cli, 20261030, codes10, sleep_sec=0.0)
    # 对半切两批：5 + 5
    assert len(cli.calls) == 2
    assert cli.calls[0]["args"]["codes"] == codes10[:5]
    assert cli.calls[1]["args"]["codes"] == codes10[5:]
    for c in cli.calls:
        assert c["args"]["name"] == "CN_ASHARE_ML/CN_ASHARE_ML_VIT"
        assert c["args"]["start"] == c["args"]["end"] == "20261030"
    # 重复代码去重（dup 行 keep='last'）后 10 行且按 ts_code 排序
    assert len(df) == 10
    assert list(df["ts_code"]) == sorted(codes10)
    assert df.loc[df["ts_code"] == codes10[2], "value"].iloc[0] == 42.0


def test_call_with_retry_resets_session_and_succeeds():
    class FlakyClient:
        def __init__(self):
            self.calls = 0
            self._session = "sess-token"

        def call(self, tool, args, timeout=30):
            self.calls += 1
            if self.calls <= 2:
                raise TimeoutError("read timeout")
            return {"data": [{"CODE": "000001.SZ", "CN_ASHARE_ML_VIT": 1.0}]}

    cli = FlakyClient()
    result = vit.call_with_retry(
        cli,
        "factorlib_query_factor",
        {"name": vit.SOURCE_TABLE, "start": "20261130", "end": "20261130", "codes": ["000001.SZ"]},
        backoff_base=0.001,
    )
    assert cli.calls == 3
    assert cli._session is None  # 每次异常都重握手
    assert result["data"][0]["CODE"] == "000001.SZ"


def test_run_incremental_freezes_history_and_skips_when_up_to_date(tmp_path):
    out_dir = tmp_path / "out"
    universe = make_universe(tmp_path)

    # 第 1 轮：asof=12-14 → 2026-11 有 M15(11-13) + ME(11-30) 共 2 期
    fake1 = FakeVitClient(default_value=1.5)
    rc1 = run_vit(out_dir, universe, fake1, dt.date(2026, 12, 14))
    assert rc1 == 0
    pq_path = out_dir / "CN_ASHARE_ML_VIT.parquet"
    assert pq_path.exists()

    import pyarrow as pa

    schema = pq.read_schema(str(pq_path))
    assert schema.names == ["trade_date", "ym", "period_type", "ts_code", "value"]
    assert schema.field("trade_date").type == pa.int32()
    assert schema.field("ym").type == pa.int32()
    assert schema.field("period_type").type == pa.string()
    assert schema.field("ts_code").type == pa.string()
    assert schema.field("value").type == pa.float64()

    df1 = pd.read_parquet(pq_path)
    assert len(df1) == 12  # 2 期 × 6 只
    assert set(df1["period_type"]) == {"M15", "ME"}

    cov = pd.read_csv(out_dir / "coverage.csv")
    assert len(cov) == 2
    assert set(zip(cov["trade_date"], cov["period_type"])) == {(20261113, "M15"), (20261130, "ME")}

    man = __import__("json").loads((out_dir / "manifest.json").read_text(encoding="utf-8"))
    assert man["periods_me"] == 1
    assert man["periods_m15"] == 1
    assert man["periods_total"] == 2
    assert man["total_rows"] == 12
    assert len(man["parquet_sha256"]) == 64
    assert man["window"]["start_trade_date"] == 20261113
    assert man["window"]["end_trade_date"] == 20261130
    sha1 = man["parquet_sha256"]

    # 第 2 轮：同 asof 再跑 → ALREADY_UP_TO_DATE，0 次上游调用
    fake2 = FakeVitClient(default_value=7.77)  # 若被误拉，值会变成 7.77
    rc2 = run_vit(out_dir, universe, fake2, dt.date(2026, 12, 14))
    assert rc2 == 0
    assert fake2.calls == []
    assert hashlib.sha256(pq_path.read_bytes()).hexdigest() == sha1

    # 第 3 轮：asof 推进到 12-16 → 只补 (20261215, M15)，历史冻结不被改写
    fake3 = FakeVitClient(
        default_value=7.77,
        values_by_date={"20261215": {c: 100.0 + i for i, c in enumerate(CODES)}},
    )
    rc3 = run_vit(out_dir, universe, fake3, dt.date(2026, 12, 16))
    assert rc3 == 0
    assert fake3.calls, "第 3 轮应调用上游"
    assert all(c["args"]["start"] == "20261215" for c in fake3.calls)

    df3 = pd.read_parquet(pq_path)
    assert len(df3) == 18
    old = df3[df3["ym"] == 202611].sort_values(["trade_date", "ts_code"]).reset_index(drop=True)
    snap = df1.sort_values(["trade_date", "ts_code"]).reset_index(drop=True)
    pd.testing.assert_frame_equal(old, snap)  # 冻结语义：旧期逐格不变
    new = df3[df3["ym"] == 202612]
    assert set(new["period_type"]) == {"M15"}
    assert (new["trade_date"] == 20261215).all()
    for i, c in enumerate(CODES):
        assert new.loc[new["ts_code"] == c, "value"].iloc[0] == 100.0 + i

    man3 = __import__("json").loads((out_dir / "manifest.json").read_text(encoding="utf-8"))
    assert man3["periods_total"] == 3
    assert man3["periods_m15"] == 2
    assert man3["periods_me"] == 1
    assert man3["window"]["end_trade_date"] == 20261215


def test_run_wait_guard_skips_incomplete_anchor(tmp_path, monkeypatch):
    monkeypatch.setattr(vit.time, "sleep", lambda *_: None)
    out_dir = tmp_path / "out"
    universe = make_universe(tmp_path)
    # 两批各有 1 行返回（半批护栏不触发），合计非空 2 < min_valid_rows=3 → WAIT，不落盘
    cli = FakeVitClient(default_value=1.0, only_codes=[CODES[0], CODES[3]])
    rc = run_vit(out_dir, universe, cli, dt.date(2026, 12, 14), min_valid_rows=3)
    assert rc == 0  # WAIT 不是失败
    assert not (out_dir / "CN_ASHARE_ML_VIT.parquet").exists()
    assert not (out_dir / "coverage.csv").exists()
    assert not (out_dir / "manifest.json").exists()


def test_run_error_does_not_corrupt_existing_parquet(tmp_path, monkeypatch):
    monkeypatch.setattr(vit.time, "sleep", lambda *_: None)
    out_dir = tmp_path / "out"
    universe = make_universe(tmp_path)

    # 第 1 轮：asof=11-20 → 只有 2026-11 M15(11-13) 1 期落盘
    fake1 = FakeVitClient(default_value=2.0)
    rc1 = run_vit(out_dir, universe, fake1, dt.date(2026, 11, 20))
    assert rc1 == 0
    pq_path = out_dir / "CN_ASHARE_ML_VIT.parquet"
    assert pq_path.exists()
    sha_before = hashlib.sha256(pq_path.read_bytes()).hexdigest()
    size_before = pq_path.stat().st_size

    # 第 2 轮：asof=12-14 → 新增 11-30(ME) 锚点，但上游全程抛异常
    cli_fail = FakeVitClient(raise_exc=True)
    rc2 = run_vit(out_dir, universe, cli_fail, dt.date(2026, 12, 14))
    assert rc2 == 1
    assert cli_fail.calls, "失败用例应发生过上游调用"
    # 既有 parquet 字节数与 sha256 均未损坏
    assert hashlib.sha256(pq_path.read_bytes()).hexdigest() == sha_before
    assert pq_path.stat().st_size == size_before
    df = pd.read_parquet(pq_path)
    assert len(df) == 6
    cov = pd.read_csv(out_dir / "coverage.csv")
    assert len(cov) == 1


class FakeHalfBatchClient:
    """半批静默空返回桩（HTTP 200 + data=[] 不抛异常，20220729 真实根因形态）。

    按「批首代码」识别批：命中 empty_first_codes 的批，前 empty_times 次调用返回 []。
    """

    def __init__(
        self,
        empty_first_codes: set[str],
        empty_times: int = 10**9,
        default_value: float | None = 1.0,
    ):
        self.calls: list[dict] = []
        self._session: str | None = "sess-token"
        self.empty_first_codes = empty_first_codes
        self.empty_times = empty_times
        self.default_value = default_value
        self._per_batch_calls: dict[str, int] = {}

    def call(self, tool: str, args: dict, timeout: int = 30) -> dict:
        self.calls.append({"tool": tool, "args": dict(args)})
        first = args["codes"][0]
        n = self._per_batch_calls.get(first, 0) + 1
        self._per_batch_calls[first] = n
        if first in self.empty_first_codes and n <= self.empty_times:
            return {"data": []}
        rows = [{"CODE": c, "CN_ASHARE_ML_VIT": self.default_value} for c in args["codes"]]
        return {"data": rows}


def test_fetch_anchor_retries_silent_empty_half_batch_and_recovers():
    codes10 = [f"60000{i}.SH" for i in range(10)]
    half = (len(codes10) + 1) // 2
    assert codes10[5] == codes10[half]  # 第二批首代码
    # 第二批第 1 次静默返回 []，重握手重试第 2 次返回完整数据
    cli = FakeHalfBatchClient(empty_first_codes={codes10[5]}, empty_times=1, default_value=1.0)
    df = vit.fetch_anchor_cross_section(cli, 20261030, codes10, sleep_sec=0.0)
    # 最终拿到完整两批数据：10 行、按 ts_code 排序
    assert len(df) == 10
    assert list(df["ts_code"]) == sorted(codes10)
    assert df["value"].notna().all()
    # 第二批被调了 2 次（首次空 → 重试成功），且发生过重握手
    batch2_calls = [c for c in cli.calls if c["args"]["codes"][0] == codes10[5]]
    assert len(batch2_calls) == 2
    assert batch2_calls[0]["args"]["codes"] == codes10[5:]
    assert cli._session is None
    # 共 3 次调用：第一批 1 次 + 第二批 2 次
    assert len(cli.calls) == 3


def test_fetch_anchor_raises_on_persistent_empty_half_batch(tmp_path, monkeypatch):
    monkeypatch.setattr(vit.time, "sleep", lambda *_: None)
    out_dir = tmp_path / "out"
    universe = make_universe(tmp_path)
    # CODES 6 只对半切 3+3；第二批（首代码 CODES[3]）持续静默返回 []
    cli = FakeHalfBatchClient(empty_first_codes={CODES[3]}, empty_times=10**9, default_value=2.0)
    with pytest.raises(RuntimeError, match="半批静默返回空"):
        vit.fetch_anchor_cross_section(cli, 20261130, CODES, sleep_sec=0.0)
    # 第一批 1 次 + 第二批 2 次（重试后仍空）
    assert len(cli.calls) == 3
    # run() 收敛为失败退出码 1，且不落盘半残数据
    rc = run_vit(out_dir, universe, cli, dt.date(2026, 12, 14))
    assert rc == 1
    assert not (out_dir / "CN_ASHARE_ML_VIT.parquet").exists()
    assert not (out_dir / "coverage.csv").exists()
    assert not (out_dir / "manifest.json").exists()


# ── 2026-12-14 Batch 1 加固新增 ──────────────────────────────────────────

def _seed_period(out_dir: Path, codes: list, td: int, ym: int, pt: str) -> None:
    """用生产写盘函数预置一期截面（parquet + coverage + manifest）。"""
    df = pd.DataFrame({
        "trade_date": np.full(len(codes), td, dtype="int32"),
        "ym": np.full(len(codes), ym, dtype="int32"),
        "period_type": pt,
        "ts_code": codes,
        "value": 1.0,
    })
    vit.write_artifacts_atomic(out_dir, df)


def test_run_relative_row_guard_waits_when_below_85pct(tmp_path, monkeypatch, capsys):
    """相对行数护栏:上一期 >= 2000 行时,新期行数 < 上一期 85% 判为半发布 → [WAIT] 不写入。"""
    monkeypatch.setattr(vit.time, "sleep", lambda *_: None)
    out_dir = tmp_path / "out"
    codes2400 = [f"6{i:05d}.SH" for i in range(2400)]
    uni = tmp_path / "sw_universe.csv"
    pd.DataFrame({"ts_code": codes2400}).to_csv(uni, index=False)
    _seed_period(out_dir, codes2400, 20261113, 202611, "M15")   # 最近一期 2400 行
    pq_path = out_dir / "CN_ASHARE_ML_VIT.parquet"
    sha_before = hashlib.sha256(pq_path.read_bytes()).hexdigest()

    # 上游半发布形态:只回 2000 行(2000 >= min_valid_rows=2,但 < 2400*85%=2040) → WAIT
    fake = FakeVitClient(default_value=1.0, only_codes=codes2400[:2000])
    rc = run_vit(out_dir, uni, fake, dt.date(2026, 12, 14))
    assert rc == 0                                              # WAIT 不算失败
    assert hashlib.sha256(pq_path.read_bytes()).hexdigest() == sha_before
    man = json.loads((out_dir / "manifest.json").read_text(encoding="utf-8"))
    assert man["periods_total"] == 1                            # 没写成新期
    out_text = capsys.readouterr().out
    assert "[WAIT]" in out_text and "85%" in out_text

    # 对照:下一班上游回全量 2400 行则正常写入
    fake2 = FakeVitClient(default_value=1.0)
    rc2 = run_vit(out_dir, uni, fake2, dt.date(2026, 12, 14))
    assert rc2 == 0
    df = pd.read_parquet(pq_path)
    assert len(df) == 4800
    assert int((df["trade_date"] == 20261130).sum()) == 2400


def test_fetch_anchor_dirty_values_become_nan_without_crashing():
    """单条记录 value=None / "" / "bad" 不崩整期,按 NaN 处理,其余行不受影响。"""
    cli = FakeVitClient(
        default_value=1.0,
        values_by_date={"20261130": {CODES[0]: "", CODES[1]: "bad", CODES[3]: None}},
    )
    df = vit.fetch_anchor_cross_section(cli, 20261130, CODES, sleep_sec=0.0)
    assert len(df) == 6                       # 行数不少
    assert int(df["value"].isna().sum()) == 3
    for i in (0, 1, 3):
        assert bool(df.loc[df["ts_code"] == CODES[i], "value"].isna().iloc[0])
    assert df.loc[df["ts_code"] == CODES[2], "value"].iloc[0] == 1.0
    assert df.loc[df["ts_code"] == CODES[5], "value"].iloc[0] == 1.0


def test_run_full_with_failed_anchor_does_not_overwrite_existing_parquet(tmp_path, monkeypatch, capsys):
    """--full 有失败锚点时 fail-closed:拒绝用部分结果覆盖已有生产 parquet。"""
    monkeypatch.setattr(vit.time, "sleep", lambda *_: None)
    out_dir = tmp_path / "out"
    universe = make_universe(tmp_path)
    fake1 = FakeVitClient(default_value=2.0)
    assert run_vit(out_dir, universe, fake1, dt.date(2026, 11, 20)) == 0   # 先落 1 期
    pq_path = out_dir / "CN_ASHARE_ML_VIT.parquet"
    sha_before = hashlib.sha256(pq_path.read_bytes()).hexdigest()

    class PartialFailClient(FakeVitClient):
        def call(self, tool, args, timeout=30):
            if str(args.get("start")) == "20261130":
                raise TimeoutError("simulated failure on second anchor")
            return super().call(tool, args, timeout)

    cli = PartialFailClient(default_value=3.0)
    rc = run_vit(out_dir, universe, cli, dt.date(2026, 12, 14), full=True)
    assert rc == 1
    assert hashlib.sha256(pq_path.read_bytes()).hexdigest() == sha_before  # 一字未动
    df = pd.read_parquet(pq_path)
    assert len(df) == 6                        # 还是原来那 1 期,没被部分结果覆盖
    assert "拒绝覆盖已有生产文件" in capsys.readouterr().out
