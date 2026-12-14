#!/usr/bin/env python3
"""Batch 1 (2026-12-14) 落地验收：配方 YAML / refresh_consensus 可导入与 --only-consensus /
build_consensus_factors 财年与快照口径 / RCE 年份、并发与原子写。

隔离要点：全部离线。akshare 与 fmdata.recipe_fetcher 用 sys.modules 桩替换，
绝不触网、绝不读写任何生产路径；build() 用 tmp_path + daily_matrix_df 注入。
"""
from __future__ import annotations

import importlib.util
import inspect
import json
import os
import socket
import sys
import types
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import yaml

WORK = Path(__file__).resolve().parents[1]
RECIPES = (WORK / "store" / "recipes") if (WORK / "store" / "recipes").is_dir() else (WORK / "recipes")
RC_SCRIPT = (WORK / "store" / "scripts" / "refresh_consensus.py") if (WORK / "store" / "scripts" / "refresh_consensus.py").is_file() else (WORK / "store_scripts" / "refresh_consensus.py")
BCF_SCRIPT = (WORK / "store" / "scripts" / "build_consensus_factors.py") if (WORK / "store" / "scripts" / "build_consensus_factors.py").is_file() else (WORK / "store_scripts" / "build_consensus_factors.py")
RCE_SCRIPT = (WORK / "rce" / "02_build_factors.py") if (WORK / "rce" / "02_build_factors.py").is_file() else (Path.home() / "claude-workspace/strategies/rce_replication/02_build_factors.py")


def _load_module(path: Path, name: str):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


# ── 1. 配方 YAML ─────────────────────────────────────────────────────────

def test_recipe_yaml_all_parse_and_analyst_consensus_is_agent():
    for name in (
        "sw_market_sentiment.yaml",
        "sw_sentiment_timing_daily.yaml",
        "sw_sentiment_timing_weekly.yaml",
        "analyst_consensus.yaml",
    ):
        data = yaml.safe_load((RECIPES / name).read_text(encoding="utf-8"))
        assert isinstance(data, dict), name
        assert data.get("name"), name

    ac = yaml.safe_load((RECIPES / "analyst_consensus.yaml").read_text(encoding="utf-8"))
    assert ac["source"] == "agent"
    assert ac["fetch"]["func"] == "agent"
    assert "--only-consensus" in ac["fetch"]["command"]
    assert "refresh_consensus.py" in ac["fetch"]["command"]
    assert int(ac["fetch"]["timeout"]) == 180
    for key in ("name", "category", "description", "file", "display_name", "update_freq"):
        assert key in ac, key
    assert ac["name"] == "analyst_consensus"
    assert ac["category"] == "fundamentals"
    assert ac["update_freq"] == "weekly"


# ── 2. refresh_consensus.py ──────────────────────────────────────────────

def test_refresh_consensus_importable_without_network_or_side_effects(monkeypatch):
    def _blocked(*a, **k):
        raise AssertionError("import refresh_consensus 不允许建立任何网络连接")

    monkeypatch.setattr(socket, "socket", _blocked)
    monkeypatch.setattr(socket, "create_connection", _blocked)
    mod = _load_module(RC_SCRIPT, "refresh_consensus_b1_import")
    assert callable(mod.main)
    assert callable(mod.forecast_years)
    assert callable(mod.map_profit_forecast)
    src = RC_SCRIPT.read_text(encoding="utf-8")
    assert "--only-consensus" in src
    assert 'ZoneInfo("Asia/Shanghai")' in src          # 北京时间口径
    # 纯函数行为与生产口径一致（AST 提取路径之外再直测一次）
    cols = ["代码", "2025预测每股收益", "2026预测每股收益", "2027预测每股收益", "2028预测每股收益"]
    assert mod.forecast_years(cols) == [2025, 2026, 2027, 2028]


def _em_frame(n: int = 2) -> pd.DataFrame:
    data = {
        "代码": ["%06d" % (600000 + i) for i in range(n)],
        "名称": ["股票%d" % i for i in range(n)],
        "研报数": [10, 5][:n],
    }
    for k in ("买入", "增持", "中性", "减持", "卖出"):
        data["机构投资评级(近六个月)-%s" % k] = [1] * n
    for j, y in enumerate((2025, 2026, 2027, 2028)):
        data["%d预测每股收益" % y] = [1.0 + j + i for i in range(n)]
    return pd.DataFrame(data)


def test_refresh_consensus_only_consensus_mode_offline(tmp_path, monkeypatch):
    """--only-consensus：桩掉 akshare / fmdata 后整条链路离线跑通，只写 consensus 两件 + registry 该项。"""
    mod = _load_module(RC_SCRIPT, "refresh_consensus_b1_only")
    fund = tmp_path / "fundamentals"
    snap_dir = tmp_path / "fundamentals" / "consensus_snapshots"
    reg_path = tmp_path / "registry.json"
    reg_path.write_text(
        json.dumps({"datasets": {"analyst_consensus": {"rows": 0, "last_updated": ""}}}),
        encoding="utf-8",
    )
    monkeypatch.setattr(mod, "STORE", tmp_path)
    monkeypatch.setattr(mod, "SNAP_DIR", snap_dir)
    monkeypatch.setattr(mod, "REG_PATH", reg_path)

    em = _em_frame()
    ak_stub = types.ModuleType("akshare")
    ak_stub.stock_profit_forecast_em = lambda symbol="": em.copy()
    proxy_calls: list = []
    rf_stub = types.ModuleType("fmdata.recipe_fetcher")
    rf_stub._get_qg_proxy = lambda: "http://127.0.0.1:9"
    rf_stub._set_requests_proxy = lambda url: proxy_calls.append(url)
    fm_stub = types.ModuleType("fmdata")
    monkeypatch.setitem(sys.modules, "akshare", ak_stub)
    monkeypatch.setitem(sys.modules, "fmdata", fm_stub)
    monkeypatch.setitem(sys.modules, "fmdata.recipe_fetcher", rf_stub)

    assert mod.main(["--only-consensus"]) == 0

    out = pd.read_csv(fund / "analyst_consensus.csv")
    assert len(out) == 2
    assert list(out.columns)[0] == "SECUCODE"
    assert set(out["YEAR_MARK1"]) == {"A"} and set(out["YEAR_MARK2"]) == {"E"}  # 北京时间今年=2026
    snaps = sorted(p.name for p in snap_dir.glob("snapshot_*.csv"))
    assert len(snaps) == 1 and snaps[0].startswith("snapshot_2")
    reg = json.loads(reg_path.read_text(encoding="utf-8"))
    assert reg["datasets"]["analyst_consensus"]["rows"] == 2
    assert reg["datasets"]["analyst_consensus"]["last_updated"]  # 非空日期(北京时间)
    assert not (fund / "consensus_detail.csv").exists()  # 跳过耗时的 THS 段
    assert not (fund / "consensus_proxy.csv").exists()
    assert proxy_calls == ["http://127.0.0.1:9"]                 # 走了代理出口,没裸连
    assert list(fund.rglob("*tmp*")) == []                       # 原子写无残留
    assert list(tmp_path.rglob("*tmp*")) == []


# ── 3. build_consensus_factors.py ────────────────────────────────────────

def _consensus_frame() -> pd.DataFrame:
    return pd.DataFrame({
        "SECUCODE": ["000001.SZ", "000002.SZ"],
        "RATING_ORG_NUM": [10, 5],
        "RATING_BUY_NUM": [7, 2],
        "YEAR1": [2025, 2025], "YEAR_MARK1": ["A", "A"],
        "YEAR2": [2026, 2026], "YEAR_MARK2": ["E", "E"],
        "YEAR3": [2027, 2027], "YEAR_MARK3": ["E", "E"],
        "YEAR4": [2028, 2028], "YEAR_MARK4": ["E", "E"],
        "EPS1": [1.0, 0.5], "EPS2": [2.0, 1.0], "EPS3": [2.6, 1.5], "EPS4": [3.0, 2.0],
    })


def test_select_fy_eps_picks_first_e_year_and_falls_back():
    mod = _load_module(BCF_SCRIPT, "build_consensus_factors_b1_sel")
    fy = mod.select_fy_eps(_consensus_frame())
    # 首个 E 年=2026: fy1=EPS2, fy2=EPS3, fy3=EPS4
    assert fy.loc[0, "fy1"] == 2.0 and fy.loc[0, "fy2"] == 2.6 and fy.loc[0, "fy3"] == 3.0
    # 无 YEAR_MARK 列 → 回退 EPS1/EPS2/EPS3
    legacy = pd.DataFrame({"EPS1": [1.0], "EPS2": [2.0], "EPS3": [3.0]})
    fy2 = mod.select_fy_eps(legacy)
    assert fy2.loc[0, "fy1"] == 1.0 and fy2.loc[0, "fy2"] == 2.0 and fy2.loc[0, "fy3"] == 3.0
    # 全 A(无 E) → NaN
    all_a = _consensus_frame()
    for k in range(1, 5):
        all_a[f"YEAR_MARK{k}"] = "A"
    fy3 = mod.select_fy_eps(all_a)
    assert fy3["fy1"].isna().all() and fy3["fy2"].isna().all() and fy3["fy3"].isna().all()


def test_build_consensus_factors_first_e_year_snapshot_rev_atomic(tmp_path):
    mod = _load_module(BCF_SCRIPT, "build_consensus_factors_b1_build")
    fund = tmp_path / "fundamentals"
    snap_dir = fund / "consensus_snapshots"
    snap_dir.mkdir(parents=True)

    cur = _consensus_frame()
    cur.to_csv(fund / "analyst_consensus.csv", index=False)

    # 三份周快照: 90 天前(eps_rev_3m 的 prev_3m)、21 天前(rating_rev_1m)、最新
    prev90 = cur.copy()
    prev90["EPS2"] = [2.5, np.nan]           # 同财年 2026E 的 90 天前值;000002 缺 → NaN 丢弃
    prev90.to_csv(snap_dir / "snapshot_20260914.csv", index=False)
    prev21 = cur.copy()
    prev21["RATING_BUY_NUM"] = [6, 3]
    prev21.to_csv(snap_dir / "snapshot_20261122.csv", index=False)
    latest = cur.copy()
    latest["RATING_BUY_NUM"] = [8, 1]
    latest.to_csv(snap_dir / "snapshot_20261213.csv", index=False)

    # 旧 panel 停在 2026-05(若被误用,eps_rev_3m 的 trade_date 会是 20260531、值卡死)
    stale_panel = pd.DataFrame({
        "ts_code": ["000001.SZ", "000002.SZ", "000001.SZ", "000002.SZ"],
        "ym": ["2026-02", "2026-02", "2026-05", "2026-05"],
        "consensus_fy1": [9.9, 9.9, 9.9, 9.9],
    })
    stale_panel.to_csv(fund / "consensus_panel.csv", index=False)

    dm = pd.DataFrame({
        "ts_code": ["000001.SZ", "000002.SZ", "999999.SZ"],
        "close": [20.0, 5.0, 100.0],
    })

    out = mod.build(fund_dir=fund, daily_matrix_df=dm, out_csv=fund / "consensus_factors.csv")
    assert isinstance(out, pd.DataFrame) and len(out) > 0

    f = out.pivot_table(index="ts_code", columns="factor_name", values="factor_value", aggfunc="last")
    # eps_fg_1y 按首个 E 年(2026E→2027E): 2.6/2-1=0.3;旧口径 EPS2/EPS1-1 会是 1.6
    assert f.loc["000001.SZ", "eps_fg_1y"] == pytest.approx(0.3)
    assert f.loc["000002.SZ", "eps_fg_1y"] == pytest.approx(0.5)
    # eps_fg_cagr2 = (fy3/fy1)**0.5 - 1
    assert f.loc["000001.SZ", "eps_fg_cagr2"] == pytest.approx((3.0 / 2.0) ** 0.5 - 1)
    # pe_fwd_1y = close / fy1(2026E);999999 无 EPS → 不出现
    assert f.loc["000001.SZ", "pe_fwd_1y"] == pytest.approx(20.0 / 2.0)
    assert f.loc["000002.SZ", "pe_fwd_1y"] == pytest.approx(5.0 / 1.0)
    assert "999999.SZ" not in f.index
    # rating 两件仍来自 analyst_consensus.csv 快照
    assert f.loc["000001.SZ", "rating_buy_ratio"] == pytest.approx(0.7)
    assert f.loc["000002.SZ", "rating_buy_ratio"] == pytest.approx(0.4)
    assert f.loc["000001.SZ", "rating_cover"] == pytest.approx(np.log1p(10.0))

    # eps_rev_3m 按同年快照计算而非卡在旧 panel:trade_date=最新快照日 20261213,值 2.0/2.5-1
    rev = out[out["factor_name"] == "eps_rev_3m"]
    assert set(rev["trade_date"].unique()) == {20261213}
    assert rev.loc[rev["ts_code"] == "000001.SZ", "factor_value"].iloc[0] == pytest.approx(2.0 / 2.5 - 1)
    assert "000002.SZ" not in set(rev["ts_code"])          # prev 缺失 → NaN 丢弃
    # rating_rev_1m = 最新 vs 21 天前: (8/10-6/10, 1/5-3/5)
    rrev = out[out["factor_name"] == "rating_rev_1m"]
    assert set(rrev["trade_date"].unique()) == {20261213}
    assert rrev.loc[rrev["ts_code"] == "000001.SZ", "factor_value"].iloc[0] == pytest.approx(0.2)
    assert rrev.loc[rrev["ts_code"] == "000002.SZ", "factor_value"].iloc[0] == pytest.approx(-0.4)

    # 原子输出无 .tmp 残留
    assert list(fund.rglob("*tmp*")) == []
    assert (fund / "consensus_factors.csv").exists()


# ── 4. RCE 02_build_factors.py ──────────────────────────────────────────

def test_rce_years_extend_beyond_2026_and_fullq_covers():
    mod = _load_module(RCE_SCRIPT, "rce_02_build_factors_b1")
    assert 2027 in mod.YRS                       # 不再写死 2014..2026
    assert mod.FULLQ[-1] >= "2027-12-31"
    assert ("2028-03-31" in mod.FULLQ) or (max(mod.YRS) >= 2027)


def test_rce_n_jobs_defaults_to_two(monkeypatch):
    mod = _load_module(RCE_SCRIPT, "rce_02_build_factors_b1_jobs")
    src = inspect.getsource(mod)
    assert 'os.environ.get("RCE_N_JOBS", "2")' in src
    assert "Parallel(n_jobs=8" not in src
    assert "os.replace(tmp, path)" in src        # to_parquet 原子写
    monkeypatch.delenv("RCE_N_JOBS", raising=False)
    assert max(1, int(os.environ.get("RCE_N_JOBS", "2"))) == 2
    monkeypatch.setenv("RCE_N_JOBS", "5")
    assert max(1, int(os.environ.get("RCE_N_JOBS", "2"))) == 5


def test_rce_atomic_parquet_helper(tmp_path, monkeypatch):
    mod = _load_module(RCE_SCRIPT, "rce_02_build_factors_b1_atomic")
    df = pd.DataFrame({"a": [1, 2], "b": ["x", "y"]})
    target = tmp_path / "x.parquet"
    mod._atomic_to_parquet(df, str(target))
    assert pd.read_parquet(target)["a"].tolist() == [1, 2]
    assert list(tmp_path.glob("*tmp*")) == []

    def _boom(self, path, **k):
        raise RuntimeError("write failed")

    monkeypatch.setattr(pd.DataFrame, "to_parquet", _boom)
    with pytest.raises(RuntimeError):
        mod._atomic_to_parquet(df, str(tmp_path / "y.parquet"))
    assert not (tmp_path / "y.parquet").exists()          # 失败不在目标位置留半成品
    assert list(tmp_path.glob("*tmp*")) == []             # tmp 已清或未落
