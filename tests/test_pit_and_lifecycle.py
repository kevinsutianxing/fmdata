"""Contract tests for P0 PIT guards, staleness reporting, and P1 5-tier lifecycle."""
import pandas as pd
import pytest

from fmdata import config, lifecycle, recipe_fetcher as rf, registry, stock_research as sr


@pytest.fixture
def isolated(tmp_path, monkeypatch):
    for mod in (config, registry, rf):
        monkeypatch.setattr(mod, "STORE_DIR", tmp_path)
    monkeypatch.setattr(registry, "REGISTRY_FILE", tmp_path / "registry.json")
    monkeypatch.setattr(registry, "RECIPES_DIR", tmp_path)
    return tmp_path


def test_consensus_historical_as_of_blocks_snapshots_and_filters_history(monkeypatch):
    snap = pd.DataFrame({"SECURITY_CODE": ["600519"], "代码": ["600519"], "YEAR2": [2026], "EPS2": [66.89]})
    hist = pd.DataFrame({
        "ts_code": ["600519.SH", "600519.SH"],
        "quarter": ["2024Q4", "2024Q4"],
        "eps_mean": [68.47, 68.28],
        "eps_std": [1.0, 1.0],
        "eps_count": [20, 25],
        "np_mean": [850.0, 840.0],
        "report_date": ["2023-05-31", "2025-04-30"],
    })
    monkeypatch.setattr(sr, "_read_small", lambda name, **k: snap)
    monkeypatch.setattr(sr, "_scan_big", lambda name, *a, **k: hist)

    from fmdata import consensus as c
    def fake_load(name, *args):
        if name != c.ROLL:
            return []
        return [dict(sample_day="2024-01-04", benchmark_horizon_day="2022-12-31",
                     rolling_type_tag="FY2",eps_value=eps,source_updated_at=d)
                for d,eps in [("2024-01-04",68.47),("2025-04-30",68.28)]]
    monkeypatch.setattr(c, "load", fake_load)
    out = sr._sec_consensus("600519.SH", "600519", "2024-01-05")
    assert out["机构评级"]["status"] == "unavailable_for_historical_as_of"
    assert out["EPS预测"]["status"] == "unavailable_for_historical_as_of"
    assert out["一致预期明细"]["status"] == "unavailable_for_historical_as_of"
    assert out["annual"][0]["year"] == 2024
    assert out["annual"][0]["eps"]["value"] == 68.47
    assert out["annual"][0]["eps"]["as_of"] == "2024-01-04"
    assert out["excluded_late_or_undated_rows"] == 1
    assert out["annual"][0]["eps"]["comparisons"] == []


def test_financials_and_reports_filter_as_of(monkeypatch):
    inc = pd.DataFrame({
        "ts_code": ["600519.SH", "600519.SH"],
        "end_date": [20230930, 20250930],
        "ann_date": [20231021, 20251030],
        "total_revenue": [100.0, 200.0],
        "revenue": [100.0, 200.0],
        "operate_profit": [50.0, 90.0],
        "n_income": [40.0, 70.0],
        "n_income_attr_p": [39.0, 68.0],
    })
    rep = pd.DataFrame({
        "ts_code": ["600519.SH", "600519.SH"],
        "report_date": ["2023-12-20", "2025-05-01"],
        "report_title": ["past", "future"],
        "report_type": ["点评", "点评"],
        "org_name": ["A", "B"],
        "author_name": ["X", "Y"],
    })
    monkeypatch.setattr(sr, "_scan_big", lambda name, *a, **k: rep if name == "report_rc_full_history" else inc if name == "income" else pd.DataFrame())
    monkeypatch.setattr(sr, "_read_small", lambda name, **k: pd.DataFrame())

    fin = sr._sec_financials("600519.SH", "600519", "2024-01-05")
    assert len(fin["利润表"]) == 1
    assert fin["利润表"][0]["ann_date"] == 20231021
    assert fin["data_cutoff"] == "20231021" and fin["stale"] is False

    rr = sr._sec_research_reports("600519.SH", "600519", "2024-01-05")
    assert rr["coverage"]["last90d"] == 1
    assert [r["report_title"] for r in rr["reports"]] == ["past"]


def test_price_volume_flags_stale_cutoff(monkeypatch):
    px = pd.DataFrame({
        "ts_code": ["600519.SH"],
        "trade_date": [20260821],
        "open": [1291.5], "high": [1291.5], "low": [1272.01], "close": [1272.83],
        "pct_chg": [-1.45], "vol": [33472.0], "amount": [4278311.0],
    })
    monkeypatch.setattr(sr, "_scan_big", lambda *a, **k: px)
    monkeypatch.setattr(sr, "_read_small", lambda *a, **k: pd.DataFrame())
    pv = sr._sec_price_volume("600519.SH", "600519", "2026-12-14")
    assert pv["data_cutoff"] == "20260821"
    assert pv["stale"] is True


def test_lifecycle_resolution_and_health_filtering(client, isolated):
    (isolated / "macro_exports.csv").write_text("日期,今值\n2025-08-07,7.2\n")
    (isolated / "macro_exports.yaml").write_text(
        "name: macro_exports\nsource: akshare\nfile: macro_exports.csv\n"
        "lifecycle: deprecated\nreplaced_by: macro_trade_customs\n"
        "deprecated_reason: 金十源停更\n"
    )
    (isolated / "daily_20260824.csv").write_text("ts_code,close\n000001.SZ,10\n")
    from datetime import date
    (isolated / "moomoo_iv_history.csv").write_text(f"date,iv\n{date.today()},20\n")
    (isolated / "moomoo_iv_history.yaml").write_text(
        "name: moomoo_iv_history\nsource: agent\nfile: moomoo_iv_history.csv\n"
        "update_freq: daily\nlifecycle: external\nmanual_only: hk43 cron\n"
    )
    registry.register_dataset("macro_exports", {"file": "macro_exports.csv", "rows": 1})
    registry.register_dataset("daily_20260824", {"file": "daily_20260824.csv", "rows": 1})
    registry.register_dataset("moomoo_iv_history", {"file": "moomoo_iv_history.csv", "rows": 1})

    resp = client.get("/data/macro_exports").json()
    assert resp["dataset_meta"]["lifecycle"] == "deprecated"
    assert resp["dataset_meta"]["replaced_by"] == "macro_trade_customs"

    health = client.get("/health/data").json()
    assert health["by_lifecycle"]["deprecated"] == 1
    assert health["by_lifecycle"]["archived"] == 1
    assert health["by_lifecycle"]["external"] == 1
    assert health["stale_count"] == 0

    assert lifecycle.resolve_lifecycle("daily_20260824")["lifecycle"] == "archived"
    assert lifecycle.resolve_lifecycle("equity_etf_master")["lifecycle"] == "frozen"
