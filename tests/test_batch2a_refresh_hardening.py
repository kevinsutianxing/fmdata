#!/usr/bin/env python3
"""Batch 2A 加固离线单元测试（2026-12-14）。

全部用 tmp_path + 假对象：绝不碰 /data/fmdata、生产 store，绝不连外网，绝不读 .env / 密钥。
被测模块 import 期会用 sys.modules 桩替掉 fmdata / trade_calendar / tushare / dotenv /
sw_ind_tables / factor_refresh_common；桩 STORE_DIR 指向 pytest 会话级临时目录（绝不指向生产 store）。

跑法: python3 -m pytest <本文件路径> -v
兼容两种布局（自动识别，不写死绝对路径）：
  暂存区  <root>/work/tests/          → scripts= work/scripts, store_scripts= work/store_scripts, gate= work/ws_scripts/
  生产    /home/ubuntu/fmdata/tests/  → scripts= fmdata/scripts, store_scripts= fmdata/store/scripts, gate= ~/claude-workspace/scripts/
"""
import ast
import fcntl
import importlib.util
import json
import os
import subprocess
import sys
import time
import types
from datetime import datetime
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

# ── 路径解析（不写死绝对路径）────────────────────────────────────────
_HERE = Path(__file__).resolve()
BASE = _HERE.parents[1]                       # 暂存= work/；生产= /home/ubuntu/fmdata/
SCRIPTS = BASE / "scripts"
if (BASE / "store_scripts").is_dir():
    STORE_SCRIPTS = BASE / "store_scripts"    # 暂存布局 work/{scripts,store_scripts,ws_scripts}
else:
    STORE_SCRIPTS = BASE / "store" / "scripts"  # 生产布局 fmdata/{scripts,store/scripts}
if (BASE / "ws_scripts").is_dir():
    GATE = BASE / "ws_scripts" / "sw_v2_monthly_gate.sh"
else:
    GATE = Path.home() / "claude-workspace" / "scripts" / "sw_v2_monthly_gate.sh"
REFRESH_SH = SCRIPTS / "sw_v2_monthly_refresh.sh"

_STUBS = {}   # 仅存最近一次的桩引用（调试用），不参与去重
_CATALOG_CALLS = []


def _stub(name, **attrs):
    """造桩模块（不写 sys.modules——注册一律由调用方经 mp.setitem 记账, 收尾才能干净恢复）。"""
    m = types.ModuleType(name)
    for k, v in attrs.items():
        setattr(m, k, v)
    return m


def _install_stubs(mp, fake_store):
    """全部 sys.modules 注入走 mp.setitem（记录原值/原缺席），fixture 收尾 mp.undo() 恢复——零残留。"""
    fm = _stub("fmdata")
    fm.__path__ = []  # 标记成包
    mp.setitem(sys.modules, "fmdata", fm)
    cfg = _stub("fmdata.config", STORE_DIR=fake_store)
    mp.setitem(sys.modules, "fmdata.config", cfg)
    rf = _stub("fmdata.recipe_fetcher", _SwMcpClient=object, SW_MCP_URL="http://stub.invalid", SW_MCP_CODE="stub")
    mp.setitem(sys.modules, "fmdata.recipe_fetcher", rf)
    tc = _stub(
        "trade_calendar",
        # 生产契约: last_trading_day 返回 ISO 'YYYY-MM-DD'; to_yyyymmdd 把 ISO/date 转成 'YYYYMMDD'
        last_trading_day=lambda mkt, d: str(d),
        to_yyyymmdd=lambda d: d.strftime("%Y%m%d") if hasattr(d, "strftime") else str(d).replace("-", ""),
        trading_days=lambda *a, **k: (_ for _ in ()).throw(RuntimeError("stub: monkeypatch per-test")),
    )
    mp.setitem(sys.modules, "trade_calendar", tc)
    sit = _stub("sw_ind_tables", pull_table=lambda *a, **k: None, OUTDIR=fake_store)
    mp.setitem(sys.modules, "sw_ind_tables", sit)
    dv = _stub("dotenv", load_dotenv=lambda *a, **k: True)  # 🔴 绝不真读生产 .env
    mp.setitem(sys.modules, "dotenv", dv)
    tsmod = _stub("tushare", pro_api=lambda tok: (_ for _ in ()).throw(RuntimeError("stub: monkeypatch per-test")))
    mp.setitem(sys.modules, "tushare", tsmod)
    frc = _stub("factor_refresh_common", rebuild_catalog=lambda: _CATALOG_CALLS.append(1))
    mp.setitem(sys.modules, "factor_refresh_common", frc)


def _load(mp, name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    mp.setitem(sys.modules, name, mod)   # 经 monkeypatch 注册, 收尾恢复(原缺席则移除)
    spec.loader.exec_module(mod)
    return mod


# module 作用域：本文件最后一个测试跑完立即 undo——sys.modules 桩与被测模块注册全部恢复，
# 同进程后续其他测试文件（如 test_sw_new_factors_integration.py）拿到的仍是真实的模块。
@pytest.fixture(scope="module")
def mods(tmp_path_factory):
    # 桩 STORE_DIR：临时目录，模块 import 期只做 Path 拼接、从不真正读写生产 store
    fake_store = tmp_path_factory.mktemp("fake-store")
    mp = pytest.MonkeyPatch()
    _install_stubs(mp, fake_store)
    out = {"sw_pull_common": _load(mp, "sw_pull_common", SCRIPTS / "sw_pull_common.py")}
    for name in ["sw_raw_monthend_pull", "sw_chip_full", "sw_neutral_pull",
                 "refresh_midmonth_factors", "monthly_returns_extend",
                 "materialize_v7_pit_factors", "cons7_monthly_refresh",
                 "sw_indrot_monthly_catchup", "ts202_materialize_free"]:
        out[name] = _load(mp, name, SCRIPTS / f"{name}.py")
    out["refresh_index_weight_full"] = _load(mp, "refresh_index_weight_full", STORE_SCRIPTS / "refresh_index_weight_full.py")
    yield out
    mp.undo()   # sys.modules 零残留污染


@pytest.fixture(autouse=True)
def _fast_and_quiet(monkeypatch):
    """全量免 sleep（退避/限速路径也要快）；每条测试前清掉 catalog 重建计数。"""
    monkeypatch.setattr(time, "sleep", lambda *_a, **_k: None)
    _CATALOG_CALLS.clear()
    yield


def _no_tmp_residue(dir_path):
    return sorted(p.name for p in Path(dir_path).iterdir() if ".tmp." in p.name)


# ════════════════════ 1. sw_pull_common.sync_sw_universe ════════════════════

def test_sync_sw_universe_union_keeps_delisted_atomic(mods, tmp_path):
    uni = tmp_path / "sw_universe.csv"
    pd.DataFrame({"ts_code": ["000001.SZ", "600000.SH", "900001.SH"],
                  "status": ["D", "L", "D"]}).to_csv(uni, index=False)
    sl = tmp_path / "stock_list.csv"
    pd.DataFrame({"ts_code": ["000001.SZ", "301999.SZ", "688999.SH"]}).to_csv(sl, index=False)

    out = mods["sw_pull_common"].sync_sw_universe(uni, sl)
    assert out == sorted(["000001.SZ", "600000.SH", "900001.SH", "301999.SZ", "688999.SH"])
    df = pd.read_csv(uni, dtype=str)
    assert set(df.ts_code) == set(out)                    # 新 IPO 并集追加
    assert df.loc[df.ts_code == "301999.SZ", "status"].iloc[0] == "L"
    assert df.loc[df.ts_code == "900001.SH", "status"].iloc[0] == "D"   # 退市旧股 100% 保留
    assert _no_tmp_residue(tmp_path) == []                # 原子写无 tmp 残留

    mtime = uni.stat().st_mtime_ns
    out2 = mods["sw_pull_common"].sync_sw_universe(uni, sl)
    assert out2 == out
    assert uni.stat().st_mtime_ns == mtime                # 无新增 → 不碰文件（mtime 不变）


def test_sync_sw_universe_missing_stocklist_fallback(mods, tmp_path):
    uni = tmp_path / "sw_universe.csv"
    pd.DataFrame({"ts_code": ["000001.SZ", "600000.SH"]}).to_csv(uni, index=False)
    out = mods["sw_pull_common"].sync_sw_universe(uni, tmp_path / "nope.csv")
    assert out == ["000001.SZ", "600000.SH"]
    assert _no_tmp_residue(tmp_path) == []


# ════════════════════ 2. sw_pull_common.fetch_batches_fail_closed ════════════════════

def test_fetch_batches_fail_closed(mods, monkeypatch):
    ff = mods["sw_pull_common"].fetch_batches_fail_closed

    # (a) 正常两批合并
    r = ff(lambda b: [{"c": x} for x in b], [[1, 2], [3, 4]])
    assert [x["c"] for x in r] == [1, 2, 3, 4]

    # (b) 两批全空（服务端该日尚未发布）→ 直接返回 []；只调 len(batches) 次、不调 reset_fn（零多余重试）
    st = {"calls": 0, "resets": 0}

    def all_empty(b):
        st["calls"] += 1
        return []

    r = ff(all_empty, [["a"], ["b"]], reset_fn=lambda: st.__setitem__("resets", st["resets"] + 1),
           sleep_sec=0.001)
    assert r == []
    assert st["calls"] == 2 and st["resets"] == 0

    # (c) half2 首次空返回（half1 有数）→ reset + 只对空批重拉一次成功
    state = {"h1_calls": 0, "h2": 0, "resets": 0}

    def fn(b):
        if b == ["a"]:
            state["h1_calls"] += 1
            return [{"c": x} for x in b]
        state["h2"] += 1
        return [] if state["h2"] == 1 else [{"c": x} for x in b]

    r = ff(fn, [["a"], ["b"]], reset_fn=lambda: state.__setitem__("resets", state["resets"] + 1),
           sleep_sec=0.001)
    assert [x["c"] for x in r] == ["a", "b"]
    assert state["h2"] == 2 and state["resets"] == 1
    assert state["h1_calls"] == 1                     # 非空批不重拉（省流量）

    # (d) half2 重试仍空且 half1 有数 → fail-closed 返回 None
    r = ff(lambda b: ([{"c": 1}] if b == ["a"] else []), [["a"], ["b"]], sleep_sec=0.001)
    assert r is None

    # (e) 任一批 None → 立即 None（后面的批不再跑）
    st2 = {"calls": 0}

    def none_first(b):
        st2["calls"] += 1
        return None

    assert ff(none_first, [["a"], ["b"]]) is None
    assert st2["calls"] == 1

    # (f) retries=0 且半批空 → 不重试, 直接 None
    assert ff(lambda b: ([{"c": 1}] if b == ["a"] else []), [["a"], ["b"]], retries=0) is None


# ════════════════════ 3. sw_pull_common.prune_old_backups ════════════════════

def test_prune_old_backups_keeps_latest_3(mods, tmp_path):
    base = tmp_path / "data.csv"
    base.write_text("x")
    for i, name in enumerate(["data.csv.bak.20260101", "data.csv.bak.20260201", "data.csv.bak.20260301",
                              "data.csv.bak.20260401", "data.csv.bak.20260501"]):
        p = tmp_path / name
        p.write_text(name)
        os.utime(p, (1_700_000_000 + i * 1000, 1_700_000_000 + i * 1000))
    removed = mods["sw_pull_common"].prune_old_backups(base, keep=3)
    assert sorted(p.name for p in tmp_path.glob("data.csv.bak.*")) == [
        "data.csv.bak.20260301", "data.csv.bak.20260401", "data.csv.bak.20260501"]
    assert sorted(p.name for p in removed) == ["data.csv.bak.20260101", "data.csv.bak.20260201"]


# ════════════════════ 4. sw_chip_full: 已有月集合直接跳过 ════════════════════

class _FakeCli:
    """假 MCP 客户端：默认记调用数；stub 出的 _SwMcpClient 会被 monkeypatch 成它。"""
    calls = 0
    _session = "s"

    def __init__(self, *a, **k):
        pass

    def call(self, method, payload, timeout):
        type(self).calls += 1
        codes = payload.get("codes", [])
        if any(str(c).startswith("EMPTY") for c in codes):
            return {"data": []}
        return {"data": [{"CODE": c} for c in codes]}


def _chip_setup(monkeypatch, tmp_path, mods_obj, months=("2026-10",)):
    sc = mods_obj["sw_chip_full"]
    out = tmp_path / "sw_chip_monthend_v2.csv"
    rows = []
    for m in months:
        last = pd.Period(m, freq="M").end_time.date()
        rows.append({"date": str(last), "ts_code": "000001.SZ", "CN_ASHARE_CHIP__A": 1.0})
        rows.append({"date": str(last), "ts_code": "600000.SH", "CN_ASHARE_CHIP__A": 2.0})
    pd.DataFrame(rows).to_csv(out, index=False)
    # UNI 放在 tmp_path/factors/ 下：按新逻辑推导的 stock_list=tmp_path/reference/stock_list.csv
    # 不存在 → sync_sw_universe 静默回退只读 UNI——测试外的生产 stock_list 永远不会被读
    uni = tmp_path / "factors" / "sw_universe.csv"
    uni.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame({"ts_code": ["000001.SZ", "600000.SH"]}).to_csv(uni, index=False)
    _FakeCli.calls = 0
    monkeypatch.setattr(sc, "_SwMcpClient", _FakeCli)
    monkeypatch.setattr(sc, "OUT", out)
    monkeypatch.setattr(sc, "UNI", uni)
    return sc, out


def test_sw_chip_full_skips_have_months_with_zero_calls(mods, monkeypatch, tmp_path):
    sc, out = _chip_setup(monkeypatch, tmp_path, mods, months=("2026-10",))
    monkeypatch.setenv("SW_CHIP_START", "2026-10")
    monkeypatch.setenv("SW_CHIP_END", "2026-10")
    assert sc.main() == 0
    assert _FakeCli.calls == 0                       # 已有月 → 0 次 MCP 调用（不再重拉全史）
    assert len(pd.read_csv(out)) == 2                # consolidate 后数据仍在
    assert _no_tmp_residue(tmp_path) == []           # 原子写无 tmp 残留


def test_sw_chip_stock_list_derived_from_uni_not_hardcoded(mods, monkeypatch, tmp_path, capsys):
    """stock_list 按 UNI 相对推导：推导位置上存在的 stock_list 会被并集追加；
    生产 STOCK_LIST 不再有模块级硬编码——UNI 指到 tmp 时绝不会串入生产 5,583 只股。"""
    sc, out = _chip_setup(monkeypatch, tmp_path, mods, months=("2026-10",))
    ref = tmp_path / "reference" / "stock_list.csv"   # 恰好是 UNI.parents[1]/reference/ 推导位置
    ref.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame({"ts_code": ["301999.SZ"]}).to_csv(ref, index=False)
    monkeypatch.setenv("SW_CHIP_START", "2026-10")
    monkeypatch.setenv("SW_CHIP_END", "2026-10")
    assert sc.main() == 0
    assert "universe=3" in capsys.readouterr().out    # 2 只假股 + 1 只新 IPO
    assert _FakeCli.calls == 0
    uni_codes = set(pd.read_csv(tmp_path / "factors" / "sw_universe.csv", dtype=str)["ts_code"])
    assert uni_codes == {"000001.SZ", "600000.SH", "301999.SZ"}
    # 模块级不再有指向生产目录的 STOCK_LIST 常量
    assert not hasattr(sc, "STOCK_LIST")


def test_sw_chip_full_attempts_missing_month(mods, monkeypatch, tmp_path):
    sc, out = _chip_setup(monkeypatch, tmp_path, mods, months=("2026-10",))

    class EmptyCli(_FakeCli):
        def call(self, method, payload, timeout):
            type(self).calls += 1
            return {"data": []}                      # 上游还没出这个月

    monkeypatch.setattr(sc, "_SwMcpClient", EmptyCli)
    EmptyCli.calls = 0
    monkeypatch.setenv("SW_CHIP_START", "2026-11")
    monkeypatch.setenv("SW_CHIP_END", "2026-11")
    assert sc.main() == 0
    assert EmptyCli.calls == 2                       # 未发布日: 两半批各 1 次, 全空零多余重试
    assert len(pd.read_csv(out)) == 2                # 上游全空 → 不写入


# ════════════════════ 5. sw_neutral_pull ════════════════════

def test_sw_neutral_pull_month_half_empty_returns_none(mods, monkeypatch):
    snp = mods["sw_neutral_pull"]

    class HalfEmptyCli:
        _session = "s"

        def __init__(self, *a, **k):
            pass

        def call(self, method, payload, timeout):
            codes = payload["codes"]
            if "EMPTY" in codes:
                return {"data": []}
            return {"data": [{"TRADE_DATE": "20261231", "CODE": c, "Value_Neutral": 1.0} for c in codes]}

    recs, missing = snp.pull_month(HalfEmptyCli(), "2026-12-31", ["000001.SZ", "EMPTY"], strict=True)
    assert recs is None
    assert missing == ["CN_ASHARE_STYLE/Value_Neutral"]   # half2 静默空返回 → 整月 [WAIT]


def test_sw_neutral_pull_main_logs_new_rows_and_rebuilds_catalog(mods, monkeypatch, tmp_path, capsys):
    snp = mods["sw_neutral_pull"]
    cols = snp.COLS
    out = tmp_path / "sw_neutral_monthend.csv"           # 即被测的「正本」（OUT 被指到这里）
    old = pd.DataFrame([dict(date="2026-11-30", ts_code=c, **{k: 1.0 for k in cols})
                        for c in ("000001.SZ", "600000.SH")])
    old.to_csv(out, index=False)
    uni = tmp_path / "factors" / "sw_universe.csv"   # 推导出的 stock_list 不存在 → 静默只读 UNI（隔离）
    uni.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame({"ts_code": ["000001.SZ", "600000.SH"]}).to_csv(uni, index=False)
    conv = tmp_path / "fake_convert.py"
    conv.write_text("import sys\nfrom pathlib import Path\n"
                    "Path(__file__).with_name('convert_called.txt').write_text(' '.join(sys.argv[1:]))\n")

    class FullCli:
        _session = "s"

        def __init__(self, *a, **k):
            pass

        def call(self, method, payload, timeout):
            return {"data": [{"TRADE_DATE": "20261231", "CODE": c, "Value_Neutral": 1.0}
                             for c in payload["codes"]]}

    monkeypatch.setattr(snp, "_SwMcpClient", FullCli)
    monkeypatch.setattr(snp, "OUT", out)
    monkeypatch.setattr(snp, "UNI", uni)
    monkeypatch.setattr(snp, "CONVERT", conv)
    monkeypatch.setattr(sys, "argv", ["sw_neutral_pull.py", "--asof", "2026-12-31"])

    assert snp.main() == 0
    captured = capsys.readouterr().out
    assert "+2 行" in captured                           # 打印本月新增 2 行
    assert "+4 行" not in captured                       # 不再打 concat 后的历史总行数
    df = pd.read_csv(out)
    assert len(df) == 4 and sorted(df.date.unique()) == ["2026-11-30", "2026-12-31"]
    assert _no_tmp_residue(tmp_path) == []               # 原子写无 tmp 残留
    assert (tmp_path / "convert_called.txt").read_text() == "sw_neutral_monthend"
    assert len(_CATALOG_CALLS) == 1                      # 转 parquet 成功 → 重建 factor catalog


# ════════════════════ 6. refresh_midmonth_factors ════════════════════

def test_sw_fetch_chunked_fail_closed(mods):
    rmf = mods["refresh_midmonth_factors"]
    cli = _FakeCli()
    codes = [f"C{i:03d}" for i in range(10)] + ["EMPTY1"]   # EMPTY1 落在第二个 chunk
    assert rmf.sw_fetch_chunked(cli, "T", "20261113", codes, chunk_size=8) is None
    ok = [f"C{i:03d}" for i in range(10)]
    r = rmf.sw_fetch_chunked(cli, "T", "20261113", ok, chunk_size=4)
    assert len(r) == 10


def test_refresh_sw_raw_missing_one_table_skips(mods, monkeypatch, tmp_path):
    rmf = mods["refresh_midmonth_factors"]
    monkeypatch.setattr(rmf, "MID_ROOT", tmp_path)
    monkeypatch.setattr(rmf, "GF_ROOT", tmp_path / "gf")
    monkeypatch.setattr(rmf, "csi1800_codes_for_dates", lambda tds, fallback=None: ["000001.SZ", "600000.SH"])
    bad = "CN_ASHARE_STYLE/CN_ASHARE_STYLE_VALUE"

    def fake_chunked(cli, table, d, codes, chunk_size=1200):
        return None if table == bad else [{"CODE": c} for c in codes]

    monkeypatch.setattr(rmf, "sw_fetch_chunked", fake_chunked)
    monkeypatch.setattr(rmf, "_SwMcpClient", _FakeCli)
    rmf.refresh_sw_raw([("2026-11", "20261113")])
    assert not (tmp_path / "sw_raw_midmonth_v2.parquet").exists()   # 缺 1 张表 → 整期不写


def test_refresh_sw_raw_all_tables_writes_atomically(mods, monkeypatch, tmp_path):
    rmf = mods["refresh_midmonth_factors"]
    monkeypatch.setattr(rmf, "MID_ROOT", tmp_path)
    monkeypatch.setattr(rmf, "GF_ROOT", tmp_path / "gf")
    monkeypatch.setattr(rmf, "csi1800_codes_for_dates", lambda tds, fallback=None: ["000001.SZ", "600000.SH"])
    monkeypatch.setattr(rmf, "sw_fetch_chunked", lambda cli, t, d, c, chunk_size=1200: [{"CODE": x} for x in c])
    monkeypatch.setattr(rmf, "_SwMcpClient", _FakeCli)
    rmf.refresh_sw_raw([("2026-11", "20261113")])
    p = tmp_path / "sw_raw_midmonth_v2.parquet"
    assert p.exists()
    df = pd.read_parquet(p)
    assert len(df) == 2 and df["date"].iloc[0] == "2026-11-13"
    assert _no_tmp_residue(tmp_path) == []


# ════════════════════ 7. monthly_returns_extend ════════════════════

def test_monthly_returns_union_and_parquet(mods, monkeypatch, tmp_path, capsys):
    mre = mods["monthly_returns_extend"]
    ym = "202612"
    prev_codes = ["000001.SZ"] + [f"{600001 + i}.SH" for i in range(39)]   # 上月 40 只
    ipo = "000998.SZ"                                                      # 当月新上市
    cur_codes = prev_codes + [ipo]

    # 上月 CSV（40 行）
    csv_path = tmp_path / "monthly_returns.csv"
    pd.DataFrame({"ym": "2026-11", "ts_code": prev_codes, "pct_chg": 0.0,
                  "trade_date": "20261130"}).to_csv(csv_path, index=False)

    # 当月日矩阵链：4 个交易日 × 41 只，close=pre_close=10.0、pct_chg=0（链式收益恒 0, 三股对账必过）
    mdir = tmp_path / "matrix"
    mdir.mkdir()
    days = ["20261201", "20261202", "20261203", "20261204"]
    for day in days:
        pd.DataFrame({"ts_code": cur_codes, "trade_date": day, "close": 10.0,
                      "pre_close": 10.0, "pct_chg": 0.0}).to_csv(mdir / f"daily_matrix.csv.bak.{day}", index=False)
    pd.DataFrame({"ts_code": prev_codes, "trade_date": "20261130", "close": 10.0,
                  "pre_close": 10.0, "pct_chg": 0.0}).to_csv(mdir / "daily_matrix.csv.bak.20261130", index=False)

    # 5 份旧备份 → 轮换后应只留最近 3 份（+ 本班新备份）
    for i in range(5):
        bak = tmp_path / f"monthly_returns.csv.bak.2026{i + 1:02d}"
        bak.write_text("old")
        os.utime(bak, (1_700_000_000 + i * 1000, 1_700_000_000 + i * 1000))

    TC = sys.modules["trade_calendar"]
    monkeypatch.setattr(TC, "trading_days", lambda mkt, s, e: ["2026-12-01", "2026-12-02", "2026-12-03", "2026-12-04"])
    monkeypatch.setattr(mre, "CSV", str(csv_path))
    monkeypatch.setattr(mre, "MATRIX_DIR", str(mdir))
    monkeypatch.setattr(mre, "RECON_CODES", ["000001.SZ"])
    monkeypatch.setattr(sys, "argv", ["monthly_returns_extend.py", ym])

    mre.main()
    captured = capsys.readouterr().out
    assert "新增IPO/矩阵新代码 1 只" in captured
    df = pd.read_csv(csv_path, dtype={"ts_code": str, "ym": str, "trade_date": str})
    assert len(df) == 40 + 41
    assert "000998.SZ" in set(df[df.ym == "2026-12"].ts_code)        # 新 IPO 入池（只增不删）
    assert set(df[df.ym == "2026-11"].ts_code) == set(prev_codes)    # 旧股全保留
    pq_path = csv_path.with_name("monthly_returns.parquet")
    pdf = pd.read_parquet(pq_path)                                    # parquet 同步可读
    assert len(pdf) == len(df)
    assert pd.api.types.is_integer_dtype(pdf["trade_date"])           # 与现网 schema 一致: trade_date=int64
    assert pq.read_schema(pq_path).field("trade_date").type == pa.int64()
    assert set(pdf["trade_date"].unique()) == {20261130, 202612}      # 整数日期, 非字符串
    a = df.sort_values(["ym", "ts_code"]).pct_chg.astype(float).round(10).tolist()
    b = pdf.sort_values(["ym", "ts_code"]).pct_chg.astype(float).round(10).tolist()
    assert a == b                                                     # CSV 与 parquet 内容一致（无脱节窗）
    baks = sorted(p.name for p in tmp_path.glob("monthly_returns.csv.bak.*"))
    assert len(baks) == 3                                             # 5 旧 + 1 新 → 轮换留 3
    assert "monthly_returns.csv.bak.202612" in baks
    assert _no_tmp_residue(tmp_path) == []


# ════════════════════ 8. materialize_v7_pit_factors ════════════════════

def test_read_gfclaw_range_corrupt_parquet_raises(mods, monkeypatch, tmp_path):
    mat = mods["materialize_v7_pit_factors"]
    monkeypatch.setattr(mat, "GF_ROOT", tmp_path)
    bad = tmp_path / "corp_dividend_event" / "period=2026-01" / "part-0000.parquet"
    bad.parent.mkdir(parents=True)
    bad.write_bytes(b"definitely not a parquet file")
    with pytest.raises(RuntimeError, match="gfclaw 分区损坏不可读"):
        mat.read_gfclaw_range("corp_dividend_event", ["ticker_id", "dps"], "2026-01", "2026-01")
    # 完好分区照常可读（窗口不与其重叠）
    good = tmp_path / "corp_dividend_event" / "period=2026-02" / "part-0000.parquet"
    good.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({"ticker_id": ["000001.SZ"], "dps": [0.5]}), good)
    df = mat.read_gfclaw_range("corp_dividend_event", ["ticker_id", "dps"], "2026-02", "2026-02")
    assert len(df) == 1


def test_scan_me_calendar_guard_stops_premature_freeze(mods, monkeypatch, tmp_path):
    """eq_quote_daily 停在 20261230 而日历月末是 20261231 → 绝不把 20261230 判成已完成 ME。"""
    mat = mods["materialize_v7_pit_factors"]
    TC = sys.modules["trade_calendar"]
    monkeypatch.setattr(TC, "trading_days",
                        lambda mkt, s, e: ["2026-12-01", "2026-12-15", "2026-12-30", "2026-12-31"])
    monkeypatch.setattr(mat, "GF_ROOT", tmp_path)
    part = tmp_path / "eq_quote_daily" / "period=2026-12" / "part-0000.parquet"
    part.parent.mkdir(parents=True)
    pq.write_table(pa.table({"mark_day": pd.to_datetime(["2026-12-01", "2026-12-15", "2026-12-30"])}), part)

    real_dt = datetime

    class FakeDT(datetime):
        @classmethod
        def now(cls, tz=None):
            return real_dt(2027, 1, 5, 10, 0, tzinfo=tz)   # CST 已滚进次月 → 旧逻辑必判 ME 完成

    monkeypatch.setattr(mat, "datetime", FakeDT)
    completed, mids = mat.scan_completed_biweekly_dates(None, "2021-01")
    assert [x for x in completed if x["period_type"] == "ME"] == []   # 不冻结 20261230 为 ME
    m15 = [x for x in completed if x["period_type"] == "M15"]
    assert [x["td"] for x in m15] == ["20261215"]                     # M15 与日历一致 → 照常完成
    assert mids == {"2026-12": "20261215"}


def test_calendar_anchors_unavailable_falls_back(mods, monkeypatch):
    mat = mods["materialize_v7_pit_factors"]
    TC = sys.modules["trade_calendar"]

    def boom(*a, **k):
        raise RuntimeError("calendar unavailable")

    monkeypatch.setattr(TC, "trading_days", boom)
    assert mat.calendar_anchors_for_month("2026-12") == (None, None)   # 日历不可用 → 无缝回退


def test_resolve_start_ym_full_default_2018(mods):
    mat = mods["materialize_v7_pit_factors"]
    assert mat.resolve_start_ym(None, True) == "2018-01"     # --full 未显式给起点 → 2018-01（不再误删 2018-2020）
    assert mat.resolve_start_ym(None, False) == "2021-01"    # 增量默认保持向后兼容
    assert mat.resolve_start_ym("2019-06", True) == "2019-06"


# ════════════════════ 9. cons7_monthly_refresh ════════════════════

def test_cons7_idempotence_not_noop_when_spine_missing(mods):
    cons7 = mods["cons7_monthly_refresh"]
    cons = pd.DataFrame({"ym": ["202610"] * 3 + ["202611"] * 1800,
                         "ts_code": [f"c{i}" for i in range(1803)]})
    spine_ok = pd.DataFrame({"ym": ["202611"] * 1800, "ts_code": [f"s{i}" for i in range(1800)]})
    spine_missing = pd.DataFrame({"ym": ["202610"] * 1800, "ts_code": [f"s{i}" for i in range(1800)]})
    spine_thin = pd.DataFrame({"ym": ["202611"] * 100, "ts_code": [f"s{i}" for i in range(100)]})
    assert cons7.idempotence_status("202611", cons, spine_ok) == "noop"
    assert cons7.idempotence_status("202611", cons, spine_missing) == "repair"   # 不再静默 NO-OP
    assert cons7.idempotence_status("202611", cons, spine_thin) == "repair"      # 脊柱不足 1800 也算遗留
    assert cons7.idempotence_status("202612", cons, spine_ok) == "fresh"
    # cons 有当月但行数 <1800（写盘中断写了一半）→ die 非零退出
    cons_short = cons[cons.ym == "202611"].iloc[:1799]
    with pytest.raises(SystemExit):
        cons7.idempotence_status("202611", cons_short, spine_ok)


def test_cons7_atomic_writes_and_calendar_guard(mods, monkeypatch, tmp_path):
    cons7 = mods["cons7_monthly_refresh"]
    df = pd.DataFrame({"ym": ["202611"], "ts_code": ["c1"], "eps_fg_1y": [0.1]})
    p = tmp_path / "cons7_monthly.parquet"
    cons7.atomic_write_parquet(df, p)
    assert p.exists() and len(pd.read_parquet(p)) == 1
    cov = tmp_path / "cons7_monthly_coverage.csv"
    cons7.atomic_write_csv(df, cov)
    assert cov.exists()
    assert _no_tmp_residue(tmp_path) == []                # 原子写无 .tmp 残留

    TC = sys.modules["trade_calendar"]
    monkeypatch.setattr(TC, "trading_days", lambda mkt, s, e: ["2026-11-28"])
    assert cons7.calendar_month_end_trading_day("202611") == "20261128"

    def boom(*a, **k):
        raise RuntimeError("calendar unavailable")

    monkeypatch.setattr(TC, "trading_days", boom)
    assert cons7.calendar_month_end_trading_day("202611") is None    # 日历读不到 → 回退不误杀


def test_cons7_atomic_write_parquet_helper(mods, tmp_path):
    # sw_indrot_monthly_catchup 用同一形态的 helper（模块内自备）
    ind = mods["sw_indrot_monthly_catchup"]
    df = pd.DataFrame({"ym": ["202611"], "ts_code": ["c1"], "IND_ROT": [0.5]})
    p = tmp_path / "sw_ind_rot.parquet"
    ind.atomic_write_parquet(df, p)
    assert p.exists() and len(pd.read_parquet(p)) == 1
    assert _no_tmp_residue(tmp_path) == []


# ════════════════════ 10. refresh_index_weight_full ════════════════════

def test_refresh_index_weight_fetch_end_truncated_to_month_end(mods, monkeypatch, tmp_path):
    fiw = mods["refresh_index_weight_full"]
    assert fiw.compute_fetch_end("202611", "20261214") == "20261130"
    assert fiw.compute_fetch_end("202611", "20261115") == "20261115"

    path = tmp_path / "index_weight_000300_full.csv"
    pd.DataFrame({"index_code": ["000300.SH"] * 300,
                  "con_code": [f"c{i:03d}" for i in range(300)],
                  "trade_date": ["20261030"] * 300,
                  "weight": [1.0] * 300}).to_csv(path, index=False)
    captured = {}

    def fake_fetch_window(pro, idx, start, end):
        captured["win"] = (start, end)
        return [pd.DataFrame({"index_code": [idx] * 300,
                              "con_code": [f"d{i:03d}" for i in range(300)],
                              "trade_date": ["20261128"] * 300,
                              "weight": [2.0] * 300})]

    monkeypatch.setattr(fiw, "fetch_window", fake_fetch_window)
    msg = fiw.refresh_index(str(path), object(), "000300.SH", 300, "202611", "20261214")
    assert captured["win"] == ("20261031", "20261130")   # 结束日截断在目标月末, 不拉次月早发权重
    assert msg and "止于 20261128" in msg
    assert _no_tmp_residue(tmp_path) == []


# ════════════════════ 11. ts202_materialize_free ════════════════════

def test_ts202_flush_atomic_and_manifest_n_factors(mods, monkeypatch, tmp_path):
    t2 = mods["ts202_materialize_free"]
    root = tmp_path / "ts202_parquet"
    man_path = tmp_path / "manifest.json"
    monkeypatch.setattr(t2, "PARQUET_ROOT", str(root))
    monkeypatch.setattr(t2, "MANIFEST", str(man_path))
    t2._flush([pd.DataFrame({"factor_name": ["fa"], "trade_date": ["20261130"],
                             "ts_code": ["000001.SZ"], "factor_value": [0.1]})])
    t2._flush([pd.DataFrame({"factor_name": ["fb"], "trade_date": ["20261130"],
                             "ts_code": ["000001.SZ"], "factor_value": [0.2]})])
    man = json.loads(man_path.read_text())
    assert man["n_factors"] == len(man["factors"]) == 2
    assert (root / "fa" / "base.parquet").exists() and (root / "fb" / "base.parquet").exists()
    assert [p.name for p in root.rglob("*") if ".tmp." in p.name] == []   # 原子写无 tmp 残留


def _ts202_fake_pro(monkeypatch, t2, factor_value, month_ends=("20261130",)):
    stub_ts = sys.modules["tushare"]

    class FakePro:
        def trade_cal(self, **k):
            return pd.DataFrame({"cal_date": list(month_ends)})

        def factor_value(self, **k):
            return factor_value(**k)

    monkeypatch.setattr(stub_ts, "pro_api", lambda token: FakePro())
    monkeypatch.setattr(t2, "factor_list", lambda: ["fa", "fb"])
    monkeypatch.setattr(t2, "done_keys", lambda: set())
    monkeypatch.setattr(t2, "MONTH_ENDS", list(month_ends))
    monkeypatch.setenv("TUSHARE_TOKEN", "stub-token")

    real_dt = datetime

    class FakeDT(datetime):
        @classmethod
        def now(cls, tz=None):
            return real_dt(2026, 12, 5, 10, 0, tzinfo=tz)  # 夹具仅提供到 11 月末的交易日历

    monkeypatch.setattr(t2, "datetime", FakeDT)


def test_ts202_exit_nonzero_when_all_api_errors(mods, monkeypatch):
    t2 = mods["ts202_materialize_free"]

    def always_fail(**k):
        raise ValueError("上游 500: 服务器开小差了")

    _ts202_fake_pro(monkeypatch, t2, always_fail)
    with pytest.raises(SystemExit) as ei:
        t2.main()
    assert ei.value.code == 1          # 待拉 >0 且 0 写入且全报错 → 不再静默 exit 0


def test_ts202_written_triggers_catalog_rebuild(mods, monkeypatch, tmp_path):
    t2 = mods["ts202_materialize_free"]
    root = tmp_path / "ts202_parquet"
    man_path = tmp_path / "manifest.json"
    builder = tmp_path / "fake_build_catalog.py"
    builder.write_text("from pathlib import Path\n"
                       "Path(__file__).with_name('catalog_built.txt').write_text('ok')\n")
    monkeypatch.setattr(t2, "PARQUET_ROOT", str(root))
    monkeypatch.setattr(t2, "MANIFEST", str(man_path))
    monkeypatch.setattr(t2, "CATALOG_BUILDER", str(builder))

    def ok(**k):
        return pd.DataFrame({"ts_code": ["000001.SZ"], "factor_value": [0.25]})

    _ts202_fake_pro(monkeypatch, t2, ok, month_ends=("20261130",))
    monkeypatch.setattr(t2, "factor_list", lambda: ["fa"])   # 只拉 1 因子 × 1 月
    t2.main()
    assert (root / "fa" / "base.parquet").exists()
    assert json.loads(man_path.read_text())["n_factors"] == 1
    assert (tmp_path / "catalog_built.txt").exists()         # 写入 >0 → 重建 factor catalog
    assert [p.name for p in root.rglob("*") if ".tmp." in p.name] == []


# ════════════════════ 12. build_factor_catalog（子进程隔离跑） ════════════════════

def _catalog_fixture(store: Path):
    (store / "factors").mkdir(parents=True, exist_ok=True)
    csi = store / "csi1800_data"
    csi.mkdir(parents=True, exist_ok=True)
    pd.DataFrame({"date": ["2018-01-31", "2018-02-28"], "ts_code": ["000001.SZ"] * 2,
                  "估值": [1.0, 2.0]}).to_csv(store / "factors/sw_factor_value.csv", index=False)
    pq.write_table(pa.table({"date": ["2018-01-31", "2018-02-28"], "ts_code": ["000001.SZ", "000001.SZ"],
                             "CN_ASHARE_CHIP__A": [1.0, 2.0]}),
                   store / "factors/sw_chip_monthend_v2.parquet")
    pq.write_table(pa.table({"date": ["2018-01-31", "2018-02-28", "2018-03-29", "2018-04-27"],
                             "ts_code": ["000001.SZ"] * 4,
                             "EP": [1.0, 1.0, 1.0, 1.0],
                             "GBM量价": [0.1, None, 0.2, None]}),   # GBM 非空月 = 2
                   store / "factors/sw_raw_monthend_v2.parquet")
    pd.DataFrame({"factor_name": ["alpha1", "alpha2", "alpha3"],
                  "factor_type": ["Alpha101", "Quality", "Risk"],
                  "factor_desc": ["d1", "d2", "d3"]}).to_csv(store / "ts_factor_list_paid_20261105.csv", index=False)
    pq.write_table(pa.table({"ym": ["201801", "201812"], "ts_code": ["c1", "c1"], "eps_fg_1y": [0.1, 0.2]}),
                   csi / "cons7_monthly_201801_202612.parquet")          # 文件名≠写死的 202610 → glob 必须生效
    pq.write_table(pa.table({"ym": ["201801", "201812"], "ts_code": ["c1", "c1"], "IND_ROT": [0.1, 0.2]}),
                   csi / "sw2_indrot_stock_201801_202612.parquet")
    pq.write_table(pa.table({"ym": ["201801", "201802"], "ts_code": ["c1", "c1"]}),
                   store / "factors/sw_ind_rot_monthend_v2.parquet")     # 行业级 2 月
    cjpy = csi / "cjpy70"
    cjpy.mkdir(parents=True, exist_ok=True)
    (cjpy / "manifest.json").write_text(json.dumps({
        "window": {"ym_start": "201801", "ym_end": "202611"},
        "factors": [{"factor": "cj1", "formula": "x", "dtype": "float", "months_done": 2}],
        "server_broken": [], "excluded_factors": {}}), encoding="utf-8")
    pd.DataFrame({"factor": ["cj1"], "202611": [0.9]}).to_csv(cjpy / "coverage.csv", index=False)
    pv7 = store / "factors/pit_v7"
    pv7.mkdir(parents=True, exist_ok=True)
    (pv7 / "manifest.json").write_text(json.dumps({
        "factors": [{"factor": "shareholder_yield_gov", "cn_name": "股东回报治理复合", "gate": "V7_ADOPTED",
                     "materialized_start": "20190115", "materialized_end": "20261231",
                     "dates_done": 10, "me_months": 5, "m15_months": 5, "rows": 100}]}), encoding="utf-8")


def test_build_factor_catalog_blocking_lock_pid_and_dynamic_numbers(tmp_path):
    store = tmp_path / "store"
    _catalog_fixture(store)
    lock = tmp_path / "catalog.lock"
    env = dict(os.environ)
    env["FMDATA_STORE_DIR"] = str(store)
    env["FMDATA_CATALOG_LOCK"] = str(lock)
    cmd = [sys.executable, str(STORE_SCRIPTS / "build_factor_catalog.py")]

    # 阻塞独占锁：父进程先持锁 ~0.25s 后释放，子进程排队等待 → 正常完成返回 0 并产出最新目录
    # （不再是「抢不到就 skip 退 0」——那会让刚写完新因子的班次漏更新目录）
    fh = open(lock, "w")
    out = err = ""
    try:
        fcntl.flock(fh, fcntl.LOCK_EX)
        child = subprocess.Popen(cmd, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        time.sleep(0.25)
        assert child.poll() is None          # 持锁期间子进程不退出（排队等锁, 不 skip）
        fcntl.flock(fh, fcntl.LOCK_UN)
        out, err = child.communicate(timeout=300)
    finally:
        try:
            fcntl.flock(fh, fcntl.LOCK_UN)
        except OSError:
            pass
        fh.close()
    assert child.returncode == 0, (out, err)
    assert "skip" not in (out + err)         # 阻塞锁没有 skip 路径
    assert not os.path.exists(store / "factors" / "factor_catalog.csv.tmp")   # 旧式 tmp 已废
    assert _no_tmp_residue(store / "factors") == []

    cat = pd.read_csv(store / "factors" / "factor_catalog.csv")
    ts_rows = cat[cat.factor_id.str.startswith("ts.")]
    assert len(ts_rows) == 3
    assert ts_rows.pit_status.str.contains("3因子").all()          # 动态计数（不再写死 272因子）
    assert ts_rows.pit_status.str.contains("06:10").all()          # cron 时间 06:10（不再写死 06:11）
    assert not ts_rows.pit_status.str.contains("272因子").any()
    assert not ts_rows.pit_status.str.contains("06:11").any()

    gbm = cat[cat.factor_id == "sw2.GBM量价"].iloc[0]
    assert "(2月)" in gbm.description and "(94月)" not in gbm.description   # ML 月数动态

    indrot = cat[cat.factor_id == "sw2.IND_ROT"].iloc[0]
    assert "2月" in indrot.description and "118月" not in indrot.description  # 行业级月数动态

    cons_row = cat[cat.factor_id == "cons.eps_fg_1y"].iloc[0]
    assert "2018-12" in cons_row.pit_status                        # glob cons7_monthly_*.parquet 生效
    assert (cat.query_method.str.contains("sw2_indrot_stock_201801_202612.parquet")).sum() == 4

    pit = cat[cat.factor_id == "pit.shareholder_yield_gov"].iloc[0]
    assert "2019-01..2026-12" in pit.universe                      # pit_v7 窗口动态生成
    assert "2018-01..2026-11" not in pit.universe


# ════════════════════ 13. sw_v2 两个 shell 脚本 ════════════════════

def test_sw_v2_shell_scripts_static():
    refresh = REFRESH_SH.read_text()
    gate = GATE.read_text()
    for f in (REFRESH_SH, GATE):
        r = subprocess.run(["bash", "-n", str(f)], capture_output=True, text=True, timeout=60)
        assert r.returncode == 0, r.stderr
    assert "convert_monthly_to_parquet.py sw_raw_monthend_v2 sw_chip_monthend_v2" in refresh
    assert "convert_monthly_to_parquet.py sw_neutral" not in refresh   # 不再碰 sw_neutral（08:07 竞态）
    assert refresh.count("【需处理】") >= 3                            # 每条 ALERT 正文都带标记
    assert "build_factor_catalog.py" in refresh and "catalog rebuild warn" in refresh
    assert "exit $?" in gate                                           # gate 透传 wrap 退出码


def test_sw_v2_gate_propagates_wrap_exit_code(tmp_path):
    gate = str(GATE)
    probe = tmp_path / "probe.py"
    probe.write_text("import sys; sys.exit(0)\n")
    env = dict(os.environ)
    env["SW_V2_GATE_FORCE"] = "1"          # 演练口：跳过第①步（factor_pending 只在装了 workspace 的机器可用）
    env["SW_V2_GATE_PROBE"] = str(probe)

    wrap7 = tmp_path / "wrap7.sh"
    wrap7.write_text("#!/bin/bash\nexit 7\n")
    env["SW_V2_GATE_WRAP"] = str(wrap7)
    r = subprocess.run(["bash", gate], env=env, capture_output=True, text=True, timeout=120)
    assert r.returncode == 7               # 刷新失败 → gate 原样透传 7

    wrap0 = tmp_path / "wrap0.sh"
    wrap0.write_text("#!/bin/bash\nexit 0\n")
    env["SW_V2_GATE_WRAP"] = str(wrap0)
    r0 = subprocess.run(["bash", gate], env=env, capture_output=True, text=True, timeout=120)
    assert r0.returncode == 0


# ════════════════════ 补充：全文件可解析 + 关键修复行钉子 ════════════════════

_BATCH2A_PY = {
    SCRIPTS: ["sw_pull_common.py", "sw_raw_monthend_pull.py", "sw_chip_full.py", "sw_neutral_pull.py",
              "refresh_midmonth_factors.py", "monthly_returns_extend.py", "materialize_v7_pit_factors.py",
              "cons7_monthly_refresh.py", "sw_indrot_monthly_catchup.py", "ts202_materialize_free.py"],
    STORE_SCRIPTS: ["build_factor_catalog.py", "refresh_index_weight_full.py"],
}


def test_all_staged_python_files_parse():
    # 只显式检查本批 12 个文件——不 glob 整个目录（生产 store/scripts 里有与本批无关的
    # 历史遗留坏语法文件 fetch_hs300_weights.py, 扫进去会误报）
    files = [d / f for d, names in _BATCH2A_PY.items() for f in names]
    assert len(files) == 12
    for f in files:
        assert f.exists(), f"缺文件: {f}"
        ast.parse(f.read_text(encoding="utf-8"), filename=str(f))


def test_static_pins_for_hardened_lines():
    srp = (SCRIPTS / "sw_raw_monthend_pull.py").read_text(encoding="utf-8")
    assert "if not_ready:" in srp                       # 不再要求 and cal_day is not None
    assert "not_ready and cal_day" not in srp
    assert "fetch_batches_fail_closed" in srp
    assert 'sync_sw_universe(UNI, UNI.parents[1] / "reference/stock_list.csv")' in srp
    assert "STOCK_LIST = STORE_DIR" not in srp          # 无模块级生产路径硬编码（测试隔离）

    sc = (SCRIPTS / "sw_chip_full.py").read_text(encoding="utf-8")
    assert "have_months" in sc and "str(m) in have_months" in sc
    assert "os.replace(tmp, OUT)" in sc
    assert 'UNI.parents[1] / "reference/stock_list.csv"' in sc
    assert "STOCK_LIST = STORE_DIR" not in sc           # 无模块级生产路径硬编码

    snp = (SCRIPTS / "sw_neutral_pull.py").read_text(encoding="utf-8")
    assert "new_rows = len(new_df)" in snp and "+{new_rows} 行" in snp
    assert 'UNI.parents[1] / "reference/stock_list.csv"' in snp
    assert "STOCK_LIST = STORE_DIR" not in snp          # 无模块级生产路径硬编码

    rmf = (SCRIPTS / "refresh_midmonth_factors.py").read_text(encoding="utf-8")
    assert "ok_tables < len(SW_TABLES) or not cells" in rmf   # 不再允许缺 2 张表落盘

    mat = (SCRIPTS / "materialize_v7_pit_factors.py").read_text(encoding="utf-8")
    assert "gfclaw 分区损坏不可读" in mat

    cons = (SCRIPTS / "cons7_monthly_refresh.py").read_text(encoding="utf-8")
    assert "idempotence_status" in cons and "calendar_month_end_trading_day" in cons

    mre = (SCRIPTS / "monthly_returns_extend.py").read_text(encoding="utf-8")
    assert '.parquet"' in mre and "prune_old_backups" in mre and "os.replace(tmp_pq, pq_path)" in mre

    t2 = (SCRIPTS / "ts202_materialize_free.py").read_text(encoding="utf-8")
    assert "n_factors" in t2 and "sys.exit(1)" in t2

    fiw = (STORE_SCRIPTS / "refresh_index_weight_full.py").read_text(encoding="utf-8")
    assert "compute_fetch_end" in fiw and ".tmp.{os.getpid()}" in fiw

    cat = (STORE_SCRIPTS / "build_factor_catalog.py").read_text(encoding="utf-8")
    assert "FMDATA_CATALOG_LOCK" in cat and "cons7_monthly_*.parquet" in cat
    assert "sw2_indrot_stock_*.parquet" in cat and ".tmp.{os.getpid()}" in cat
    assert "fcntl.flock(_lock_fh, fcntl.LOCK_EX)" in cat and "LOCK_NB" not in cat   # 阻塞独占锁,不再 skip

    mre = (SCRIPTS / "monthly_returns_extend.py").read_text(encoding="utf-8")
    assert 'pd.to_numeric(merged["trade_date"], errors="raise").astype("int64")' in mre   # parquet schema=int64

    spc = (SCRIPTS / "sw_pull_common.py").read_text(encoding="utf-8")
    assert "只对空批逐个重拉 1 次" in spc            # 全空零多余重试, 仅半批异常才重拉空批
