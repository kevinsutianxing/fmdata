"""Offline regression tests for HK43 Antigravity revision (e697c20).

Covers:
1. PIT index membership: latest complete cross-section <= as_of, unknown when missing,
   removed constituents never return stale weight, contiguous tenure for ``since``.
2. Historical identity: stock_basic_all + list_date/delist_date gates, keeps delisted
   stocks that were listed at as_of, blocks pre-IPO/post-delist (300750 on 20161231
   never marked new stock), no today's name/industry/concepts without as_of evidence,
   namechange effective intervals.
3. Compound 5/20/250d returns; insufficient history or NaN returns None (no pseudo-values).
4. Per-group financial cutoff/lag (Q1 indicators not masked fresh by Q3 statements),
   current consensus static EPS & stale trajectory explicitly flagged, historical PIT preserved.
5. Lifecycle/health/catalog/fetch consistency: external sources not healthy merely for
   existing, citic_ai_* external, moomoo/soochow guarded against accidental refresh,
   on-demand /fetch capability preserved for allowlisted external recipes.
"""
from __future__ import annotations

import os
import time
from datetime import date
from pathlib import Path

import pandas as pd
import pytest
import yaml

from fmdata import config, lifecycle, recipe_fetcher as rf, registry, stock_research as sr

REPO_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def isolated(tmp_path, monkeypatch):
    for mod in (config, registry, rf):
        monkeypatch.setattr(mod, "STORE_DIR", tmp_path)
    monkeypatch.setattr(registry, "REGISTRY_FILE", tmp_path / "registry.json")
    monkeypatch.setattr(registry, "RECIPES_DIR", tmp_path)
    return tmp_path


# ── 1. Index membership PIT & contiguous tenure ────────────────────────


def test_index_membership_full_cross_section_000009_20261130(monkeypatch):
    # 000009.SZ was in CSI300 in 20160630, removed before 20261130.
    hs300 = pd.DataFrame({
        "con_code": ["000009.SZ", "600519.SH", "600519.SH", "000001.SZ"],
        "trade_date": [20160630, 20160630, 20261130, 20261130],
        "weight": [0.18, 4.5, 5.2, 1.1],
    })
    # 000009.SZ was in CSI500 in 2018-2019, removed in 2020, re-added 20240630..20261130.
    zz500 = pd.DataFrame({
        "con_code": [
            "000009.SZ", "000002.SZ",
            "000009.SZ", "000002.SZ",
            "000002.SZ", "000063.SZ",
            "000009.SZ", "000002.SZ",
            "000009.SZ", "000002.SZ",
        ],
        "trade_date": [
            20180630, 20180630,
            20190630, 20190630,
            20200630, 20200630,
            20240630, 20240630,
            20261130, 20261130,
        ],
        "weight": [0.30, 0.50, 0.31, 0.49, 0.52, 0.48, 0.38, 0.45, 0.42, 0.44],
    })
    # CSI1000 only has a future cross-section (> 20261130) -> unknown at 20261130.
    zz1000 = pd.DataFrame({
        "con_code": ["000009.SZ", "300001.SZ"],
        "trade_date": [20261231, 20261231],
        "weight": [0.25, 0.20],
    })

    def full_size(frame, size):
        padding = [
            {"con_code": f"{700000+i}.SH", "trade_date": day,
             "weight": (100 - group.weight.sum()) / (size - len(group))}
            for day, group in frame.groupby("trade_date")
            for i in range(size - len(group))
        ]
        return pd.concat([frame, pd.DataFrame(padding)], ignore_index=True)

    hs300 = full_size(hs300, 300)
    zz500 = full_size(zz500, 500)
    tables = {
        "index_weight_000300_full": hs300,
        "index_weight_000905_full": zz500,
        "index_weight_000852_full": zz1000,
    }
    monkeypatch.setattr(sr, "_read_small", lambda name, usecols=None: tables.get(name, pd.DataFrame()))

    res = sr._sec_index_membership("000009.SZ", "000009", "20261130")
    assert res["status"] == "ok"

    assert res["沪深300"]["member"] is False
    assert "weight" not in res["沪深300"]
    assert "since" not in res["沪深300"]
    assert res["沪深300"]["cross_section_date"] == "20261130"

    assert res["中证500"]["member"] is True
    assert res["中证500"]["since"] == "20240630"  # contiguous tenure, not 20180630
    assert res["中证500"]["latest"] == "20261130"
    assert res["中证500"]["weight"] == pytest.approx(0.42)

    assert res["中证1000"]["member"] is None
    assert res["中证1000"]["status"] == "unknown"


def test_index_membership_skips_incomplete_cross_section(monkeypatch):
    # Full cross-section on 20261031 has 300 constituents (without 000009.SZ);
    # corrupt partial snapshot on 20261115 has 299 rows including a stray row (000009.SZ).
    rows = [{"con_code": f"600{i:03d}.SH", "trade_date": 20261031, "weight": 100/300} for i in range(300)]
    rows.extend(dict(row, trade_date=20261115) for row in rows[:298])
    rows.append({"con_code": "000009.SZ", "trade_date": 20261115, "weight": 0.99})
    df = pd.DataFrame(rows)

    monkeypatch.setattr(
        sr,
        "_read_small",
        lambda name, usecols=None: df if name == "index_weight_000300_full" else pd.DataFrame(),
    )
    res = sr._sec_index_membership("000009.SZ", "000009", "20261130")
    assert res["沪深300"]["member"] is False
    assert res["沪深300"]["cross_section_date"] == "20261031"
    assert "weight" not in res["沪深300"]
    assert res["中证500"]["member"] is None
    assert res["中证500"]["status"] == "unknown"


# ── 2. Historical identity & listing/delisting guards ──────────────────


def test_historical_identity_blocks_unlisted_300750_on_20161231(monkeypatch):
    basic_all = pd.DataFrame({
        "ts_code": ["300750.SZ"],
        "symbol": ["300750"],
        "name": ["宁德时代"],
        "industry": ["电池"],
        "list_status": ["L"],
        "list_date": [20180611],
        "delist_date": [None],
    })
    monkeypatch.setattr(
        sr,
        "_read_small",
        lambda name, usecols=None: basic_all if name in ("stock_basic_all", "stock_list") else pd.DataFrame(),
    )

    rep = sr.build_stock_report("300750", sections=["identity"], as_of="20161231")
    assert rep["status"] == "not_listed"
    assert rep["is_new_stock"] is False
    assert rep["name"] is None
    assert rep["list_date"] == "20180611"
    assert "identity" not in rep

    sec = sr._sec_identity("300750.SZ", "300750", "20161231")
    assert sec["status"] == "not_listed"
    assert sec["is_new_stock"] is False

    # Newly listed within 365d -> is_new_stock is True
    rep_new = sr.build_stock_report("300750", sections=["identity"], as_of="20180701")
    assert "status" not in rep_new
    assert rep_new["is_new_stock"] is True
    assert rep_new["identity"]["profile"]["days_since_listing"] == 20


def test_historical_identity_keeps_delisted_when_active_and_blocks_after_delist(monkeypatch):
    basic_all = pd.DataFrame({
        "ts_code": ["000003.SZ"],
        "symbol": ["000003"],
        "name": ["PT金田A"],
        "industry": ["综合"],
        "list_status": ["D"],
        "list_date": [19910703],
        "delist_date": [20020614],
    })
    namechange = pd.DataFrame({
        "ts_code": ["000003.SZ", "000003.SZ"],
        "name": ["深金田A", "PT金田A"],
        "start_date": [19910703, 20000501],
        "end_date": [20000430, 20020613],
    })
    tables = {
        "stock_basic_all": basic_all,
        "stock_list": pd.DataFrame(),  # Delisted stock absent from stock_list (list_status=L)
        "namechange": namechange,
    }
    monkeypatch.setattr(sr, "_read_small", lambda name, usecols=None: tables.get(name, pd.DataFrame()))

    # Listed on 2000-01-10 -> preserved, uses effective name "深金田A", does not leak future delisting
    rep_2000 = sr.build_stock_report("000003.SZ", sections=["identity"], as_of="20000110")
    assert "status" not in rep_2000
    assert rep_2000["name"] == "深金田A"
    assert rep_2000["is_new_stock"] is False
    prof = rep_2000["identity"]["profile"]
    assert prof["name"] == "深金田A"
    assert prof["delist_date"] is None
    assert prof["list_status"] == "L"
    assert len(prof["name_history"]) == 1
    assert prof["name_history"][0]["end_date"] is None  # future 20000430 masked

    # Listed on 2001-06-01 -> renamed to "PT金田A"
    rep_2001 = sr.build_stock_report("000003.SZ", sections=["identity"], as_of="20010601")
    assert rep_2001["name"] == "PT金田A"

    # Delisted on and after 2002-06-14 -> intercepted
    for d in ("20020614", "20200101"):
        rep_del = sr.build_stock_report("000003.SZ", sections=["identity"], as_of=d)
        assert rep_del["status"] == "delisted"
        assert rep_del["is_new_stock"] is False
        assert rep_del["delist_date"] == "20020614"


def test_historical_identity_no_today_name_industry_concepts_without_evidence(monkeypatch):
    basic_all = pd.DataFrame({
        "ts_code": ["600519.SH"],
        "symbol": ["600519"],
        "name": ["今日名称"],
        "industry": ["今日静态行业"],
        "list_status": ["L"],
        "list_date": [20010827],
        "delist_date": [None],
    })
    # Expired namechange record (ended 20101231) does NOT cover 20150601
    namechange = pd.DataFrame({
        "ts_code": ["600519.SH"],
        "name": ["过期旧名"],
        "start_date": [20010827],
        "end_date": [20101231],
    })
    tech = pd.DataFrame({
        "ts_code": ["600519.SH"],
        "concepts": ["今日AI概念"],
        "main_business": ["今日主营"],
        "sw_category": ["今日申万"],
        "is_csi800": [True],
    })
    tables = {
        "stock_basic_all": basic_all,
        "stock_list": basic_all,
        "namechange": namechange,
        "tech_indicators": tech,
        "sw_industry_pts": pd.DataFrame(),
    }
    monkeypatch.setattr(sr, "_read_small", lambda name, usecols=None: tables.get(name, pd.DataFrame()))

    rep = sr.build_stock_report("600519.SH", sections=["identity"], as_of="20150601")
    assert rep["name"] is None
    prof = rep["identity"]["profile"]
    assert prof["name"] is None
    assert prof["industry"] is None
    assert "concepts" not in prof
    assert "main_business" not in prof
    assert "sw_category" not in prof
    assert "is_csi800" not in prof

    # Once PIT sw_industry_pts covers 20150601, industry is populated from PIT mapping
    tables["sw_industry_pts"] = pd.DataFrame({
        "stock_code": ["600519"],
        "in_date": [20140101],
        "out_date": [None],
        "l1_code": ["801120.SI"],
        "l1_name": ["食品饮料"],
    })
    sec2 = sr._sec_identity("600519.SH", "600519", "20150601")
    assert sec2["profile"]["industry"] == "食品饮料"
    assert sec2["profile"]["industry_source"] == "sw_industry_pts"


# ── 3. Compound returns & no pseudo-values ─────────────────────────────


def test_price_volume_compound_returns_and_missing_guards(monkeypatch):
    # 250 trading days: latest 5 days alternate +10%/-10%/+10%/-10%/+10%
    # Simple sum = +10.0%, exact compound = (1.1*0.9*1.1*0.9*1.1 - 1)*100 = +7.81%
    dates = pd.bdate_range("2025-11-01", periods=250).strftime("%Y%m%d").tolist()
    pcts = [0.1] * 230 + [0.0] * 15 + [10.0, -10.0, 10.0, -10.0, 10.0]
    px = pd.DataFrame({
        "ts_code": ["000001.SZ"] * 250,
        "trade_date": dates,
        "open": [10.0] * 250,
        "high": [11.0] * 250,
        "low": [9.0] * 250,
        "close": [10.5] * 250,
        "pct_chg": pcts,
        "vol": [1000.0] * 250,
        "amount": [10000.0] * 250,
    })
    monkeypatch.setattr(sr, "_scan_big", lambda *a, **k: px)
    monkeypatch.setattr(sr, "_read_small", lambda *a, **k: pd.DataFrame())

    out = sr._sec_price_volume("000001.SZ", "000001", dates[-1])
    expected_5d = round(((1.1 * 0.9 * 1.1 * 0.9 * 1.1) - 1.0) * 100.0, 2)
    expected_250d = round(((1.001 ** 230) * (1.1 * 0.9 * 1.1 * 0.9 * 1.1) - 1.0) * 100.0, 2)
    assert out["price"]["ret_5d"] == expected_5d == 7.81
    assert out["price"]["ret_20d"] == expected_5d
    assert out["price"]["ret_250d"] == expected_250d

    # Insufficient history (4 days) -> all None, never pseudo-values
    short_px = px.tail(4).copy()
    monkeypatch.setattr(sr, "_scan_big", lambda *a, **k: short_px)
    short_out = sr._sec_price_volume("000001.SZ", "000001", dates[-1])
    assert short_out["price"]["ret_5d"] is None
    assert short_out["price"]["ret_20d"] is None
    assert short_out["price"]["ret_250d"] is None

    # 25 days with NaN inside the 20d window (day 10 from end) -> ret_5d valid, ret_20d & ret_250d None
    nan_px = px.tail(25).copy().reset_index(drop=True)
    nan_px.loc[15, "pct_chg"] = float("nan")
    monkeypatch.setattr(sr, "_scan_big", lambda *a, **k: nan_px)
    nan_out = sr._sec_price_volume("000001.SZ", "000001", dates[-1])
    assert nan_out["price"]["ret_5d"] == expected_5d
    assert nan_out["price"]["ret_20d"] is None
    assert nan_out["price"]["ret_250d"] is None


# ── 4. Financials per-group freshness & current consensus staleness ────


def test_financials_per_group_freshness_q1_indicators_not_masked_by_q3(monkeypatch):
    inc = pd.DataFrame({
        "ts_code": ["600519.SH"],
        "end_date": [20260930],
        "ann_date": [20261030],
        "total_revenue": [1200.0], "revenue": [1200.0],
        "operate_profit": [800.0], "n_income": [600.0], "n_income_attr_p": [590.0],
    })
    fina = pd.DataFrame({
        "ts_code": ["600519.SH"],
        "end_date": [20260331],
        "ann_date": [20260428],
        "roe": [8.5], "roe_yoy": [1.0], "eps": [18.0], "dt_eps": [18.0],
        "bps": [180.0], "or_yoy": [12.0], "dt_netprofit_yoy": [11.0], "basic_eps_yoy": [11.0],
    })
    ext = pd.DataFrame({
        "ts_code": ["600519.SH"],
        "end_date": [20260331],
        "ann_date": [20260428],
        "gross_margin": [91.0], "netprofit_margin": [50.0], "q_roe": [8.5],
        "ocf_yoy": [5.0], "op_yoy": [10.0], "assets_turn": [0.2],
    })

    def fake_scan(name, *a, **k):
        if name == "income":
            return inc
        if name == "fina_indicator_combined":
            return fina
        return pd.DataFrame()

    monkeypatch.setattr(sr, "_scan_big", fake_scan)
    monkeypatch.setattr(sr, "_read_small", lambda name, usecols=None: ext if name == "stock_fina_extended" else pd.DataFrame())

    # Gap from 20260428 to 20261110 is 196d (<200d), yet Q1 indicators lag Q3 statements by 2 quarters!
    fin = sr._sec_financials("600519.SH", "600519", "2026-11-10")
    gf = fin["group_freshness"]
    assert gf["利润表"]["data_cutoff"] == "20261030"
    assert gf["利润表"]["latest_end_date"] == "20260930"
    assert gf["利润表"]["stale"] is False

    assert gf["财务指标"]["data_cutoff"] == "20260428"
    assert gf["财务指标"]["latest_end_date"] == "20260331"
    assert gf["财务指标"]["lag_days"] == 196
    assert gf["财务指标"]["stale"] is True

    assert gf["盈利质量扩展"]["data_cutoff"] == "20260428"
    assert gf["盈利质量扩展"]["stale"] is True

    assert fin["stale"] is True
    assert "财务指标" in fin["stale_groups"]
    assert "盈利质量扩展" in fin["stale_groups"]
    assert fin["data_cutoff"] == "20260428"
    assert fin["latest_data_cutoff"] == "20261030"


def test_consensus_current_flags_static_eps_and_old_trajectory_and_keeps_historical_pit(monkeypatch):
    today_iso = date.today().isoformat()
    ac = pd.DataFrame({"SECURITY_CODE": ["600519"], "UPDATE_DATE": [today_iso], "RATING": ["买入"]})
    ef = pd.DataFrame({"代码": ["600519"], "2025预测每股收益": [70.0]})
    cd = pd.DataFrame({"SECURITY_CODE": ["600519"], "REPORT_DATE": [today_iso], "EPS": [71.0]})
    ch = pd.DataFrame({
        "ts_code": ["600519.SH", "600519.SH"],
        "quarter": ["2024Q4", "2025Q2"],
        "eps_mean": [68.47, 72.10],
        "eps_std": [1.0, 1.2],
        "eps_count": [20, 25],
        "np_mean": [850.0, 900.0],
        "report_date": ["2023-05-31", "2025-05-31"],
    })
    small_map = {"analyst_consensus": ac, "analyst_eps_forecast": ef, "consensus_detail": cd}
    monkeypatch.setattr(sr, "_read_small", lambda name, usecols=None: small_map.get(name, pd.DataFrame()))
    monkeypatch.setattr(sr, "_scan_big", lambda name, *a, **k: ch if name == "consensus_history" else pd.DataFrame())

    # Simulate a missing GF feed. Expired data must not be exposed as current estimates.
    from fmdata import consensus
    monkeypatch.setattr(consensus, "load", lambda *args: [])
    cur = sr._sec_consensus("600519.SH", "600519", today_iso)
    assert cur["group_freshness"]["EPS预测"]["stale"] is True
    assert cur["EPS预测"] == [] and "analyst_eps_forecast" in cur["excluded_datasets"]
    assert cur["EPS预期修正轨迹"]["stale"] is True
    assert cur["EPS预期修正轨迹"]["eps_mean"] == [] and "consensus_history" in cur["excluded_datasets"]
    assert cur["stale"] is True
    assert "EPS预测" in cur["stale_groups"]
    assert "EPS预期修正轨迹" in cur["stale_groups"]

    # Historical as_of: snapshot tables remain blocked and future consensus_history rows excluded
    hist = sr._sec_consensus("600519.SH", "600519", "2024-01-05")
    assert hist["机构评级"]["status"] == "unavailable_for_historical_as_of"
    assert hist["EPS预测"]["status"] == "unavailable_for_historical_as_of"
    assert hist["一致预期明细"]["status"] == "unavailable_for_historical_as_of"
    assert hist["annual"] == [] and hist["EPS预期修正轨迹"]["eps_mean"] == []


# ── 5. Lifecycle, health, catalog, and fetch consistency ───────────────


def test_citic_ai_recipes_are_external_not_frozen():
    for name in ("citic_ai_bonds", "citic_ai_credit", "citic_ai_series_long", "citic_ai_series_meta"):
        recipe = yaml.safe_load((REPO_ROOT / "store" / "recipes" / f"{name}.yaml").read_text(encoding="utf-8"))
        lc = lifecycle.resolve_lifecycle(name, None, recipe)
        assert lc["lifecycle"] == "external", f"{name} should be external, got {lc}"
        ok, _, code = lifecycle.can_fetch_on_demand(name, recipe)
        assert ok is False and code == 409
        assert lifecycle.should_auto_fetch(name, recipe) is False


def test_health_data_external_not_healthy_merely_for_existing(client, isolated):
    today_iso = date.today().isoformat()
    old_epoch = time.time() - 45 * 86400

    # 1) External without update_freq & old mtime (45d > 30d default) -> MUST be stale
    p_citic_old = isolated / "citic_ai_bonds.csv"
    p_citic_old.write_text("issuer,ytd\nMSFT,1.2\n", encoding="utf-8")
    os.utime(p_citic_old, (old_epoch, old_epoch))
    (isolated / "citic_ai_bonds.yaml").write_text(
        "name: citic_ai_bonds\nsource: static\nfile: citic_ai_bonds.csv\nlifecycle: external\n",
        encoding="utf-8",
    )
    registry.register_dataset("citic_ai_bonds", {"file": "citic_ai_bonds.csv", "rows": 1})

    # 2) External with fresh mtime today, BUT stale content date (2025-10-01) -> MUST be stale
    (isolated / "moomoo_iv_history.csv").write_text("date,iv\n2025-10-01,22.5\n", encoding="utf-8")
    (isolated / "moomoo_iv_history.yaml").write_text(
        "name: moomoo_iv_history\nsource: agent\nfile: moomoo_iv_history.csv\n"
        "update_freq: daily\nlifecycle: external\nmanual_only: hk43 cron\n",
        encoding="utf-8",
    )
    registry.register_dataset("moomoo_iv_history", {"file": "moomoo_iv_history.csv", "rows": 1})

    # 3) External with missing CSV -> MUST appear in file_missing
    (isolated / "soochow_daily_review.yaml").write_text(
        "name: soochow_daily_review\nsource: soochow_mcp\nfile: soochow_daily_review.csv\n"
        "update_freq: daily\nlifecycle: external\n",
        encoding="utf-8",
    )

    # 4) External with header-only empty CSV -> MUST appear in empty_datasets
    (isolated / "soochow_etf_flow.csv").write_text("data_date,flow\n", encoding="utf-8")
    (isolated / "soochow_etf_flow.yaml").write_text(
        "name: soochow_etf_flow\nsource: soochow_mcp\nfile: soochow_etf_flow.csv\n"
        "update_freq: daily\nlifecycle: external\n",
        encoding="utf-8",
    )
    registry.register_dataset("soochow_etf_flow", {"file": "soochow_etf_flow.csv", "rows": 0})

    # 5) External with fresh mtime AND fresh data date today -> healthy
    (isolated / "citic_ai_series_long.csv").write_text(f"key,date,value\ngpu,{today_iso},2.1\n", encoding="utf-8")
    (isolated / "citic_ai_series_long.yaml").write_text(
        "name: citic_ai_series_long\nsource: static\nfile: citic_ai_series_long.csv\nlifecycle: external\n",
        encoding="utf-8",
    )
    registry.register_dataset("citic_ai_series_long", {"file": "citic_ai_series_long.csv", "rows": 1})

    health = client.get("/health/data").json()
    stale_by_name = {d["name"]: d for d in health["stale_datasets"]}
    missing_names = {d["name"] for d in health["file_missing"]}
    empty_names = {d["name"] for d in health["empty_datasets"]}

    assert "citic_ai_bonds" in stale_by_name and "file_mtime_stale" in stale_by_name["citic_ai_bonds"]["reason"]
    assert "moomoo_iv_history" in stale_by_name and "data_date_stale" in stale_by_name["moomoo_iv_history"]["reason"]
    assert "soochow_daily_review" in missing_names
    assert "soochow_etf_flow" in empty_names
    assert "citic_ai_series_long" not in stale_by_name
    assert "citic_ai_series_long" not in missing_names
    assert "citic_ai_series_long" not in empty_names


def test_moomoo_soochow_guarded_and_on_demand_preserved_and_catalog_consistent(
    client, admin_headers, isolated, monkeypatch,
):
    (isolated / "moomoo_iv_history.yaml").write_text(
        "name: moomoo_iv_history\nsource: agent\nfile: moomoo_iv_history.csv\n"
        "update_freq: daily\nlifecycle: external\nmanual_only: produced on HK43 OpenD\n",
        encoding="utf-8",
    )
    (isolated / "soochow_daily_review.yaml").write_text(
        "name: soochow_daily_review\nsource: soochow_mcp\nfile: soochow_daily_review.csv\n"
        "update_freq: daily\nlifecycle: external\n",
        encoding="utf-8",
    )
    (isolated / "citic_ai_bonds.yaml").write_text(
        "name: citic_ai_bonds\nsource: static\nfile: citic_ai_bonds.csv\nlifecycle: external\n",
        encoding="utf-8",
    )
    (isolated / "macro_exports.yaml").write_text(
        "name: macro_exports\nsource: akshare\nfile: macro_exports.csv\n"
        "lifecycle: deprecated\nreplaced_by: macro_trade_customs\n",
        encoding="utf-8",
    )
    (isolated / "cboe_historical.yaml").write_text(
        "name: cboe_historical\nsource: agent\nfile: cboe_historical.csv\n"
        "update_freq: daily\nfetch:\n  func: agent\n  command: python3 /tmp/fake_cboe.py\n",
        encoding="utf-8",
    )
    (isolated / "daily_active.yaml").write_text(
        "name: daily_active\nsource: tushare\nfile: daily_active.csv\n"
        "update_freq: daily\nfetch:\n  func: daily\n",
        encoding="utf-8",
    )

    # Blocked from accidental /fetch
    assert client.post("/fetch/moomoo_iv_history", headers=admin_headers).status_code == 409
    assert client.post("/fetch/soochow_daily_review").status_code == 409
    assert client.post("/fetch/citic_ai_bonds").status_code == 409
    assert client.post("/fetch/macro_exports").status_code == 410

    # On-demand capability preserved for allowlisted external cron recipe (cboe_historical)
    invoked = {}

    def fake_agent(self, name, recipe, fetch_cfg):
        invoked["name"] = name
        invoked["params"] = getattr(self, "params_override", None)
        (isolated / "cboe_historical.csv").write_text("symbol,date,close\nAAPL,2026-12-15,200\n", encoding="utf-8")
        return {"status": "ok", "rows": 1, "file": str(isolated / "cboe_historical.csv")}

    monkeypatch.setattr(rf.RecipeFetcher, "_fetch_agent", fake_agent)
    resp = client.post("/fetch/cboe_historical", json={"params": {"tickers": ["AAPL"]}}, headers=admin_headers)
    assert resp.status_code == 200
    assert invoked == {"name": "cboe_historical", "params": {"tickers": ["AAPL"]}}

    # fetch_stale must skip moomoo, soochow, citic_ai, cboe_historical, deprecated; only fetch daily_active
    old = "2000-01-01"
    for nm in ("moomoo_iv_history", "soochow_daily_review", "citic_ai_bonds", "macro_exports", "cboe_historical", "daily_active"):
        rec_obj = registry.load_recipe(nm)
        registry.register_dataset(nm, {
            "file": rec_obj["file"],
            "update_freq": rec_obj.get("update_freq", ""),
            "last_updated": old,
            "recipe": rec_obj,
        })
    stale_calls = []
    monkeypatch.setattr(rf, "fetch_dataset", lambda name, **k: stale_calls.append(name) or {"status": "ok"})
    rf.fetch_stale(max_age_hours=1)
    assert stale_calls == ["daily_active"]

    # Catalog, search, and /recipes are consistent with lifecycle & fetchability
    cat = client.get("/catalog").json()["datasets"]
    recs = client.get("/recipes").json()
    for nm, exp_lc, exp_fetchable in (
        ("moomoo_iv_history", "external", False),
        ("soochow_daily_review", "external", False),
        ("citic_ai_bonds", "external", False),
        ("cboe_historical", "external", True),
        ("macro_exports", "deprecated", False),
        ("daily_active", "active", True),
    ):
        assert cat[nm]["lifecycle"] == exp_lc
        assert cat[nm]["fetchable"] is exp_fetchable
        assert recs[nm]["lifecycle"] == exp_lc
        assert recs[nm]["fetchable"] is exp_fetchable
    assert cat["soochow_daily_review"]["fetch_method"] == "external sync"
    assert cat["moomoo_iv_history"]["fetch_method"] == "external sync"
    assert cat["citic_ai_bonds"]["fetch_method"] == "external sync"
    assert "on-demand" in cat["cboe_historical"]["fetch_method"]
