import pytest
from datetime import date
from fmdata import consensus as c
from fmdata import stock_research as sr

A = date(2026, 12, 21)


def row(t="2026-12-20", eps=67.0, tag="FY1", base="2025-12-31", updated=None):
    return dict(
        sample_day=t,
        source_updated_at=updated or t,
        eps_value=eps,
        benchmark_horizon_day=base,
        rolling_type_tag=tag,
        net_profit_value=80000000000,
    )


def aux():
    return {
        "机构评级": [
            dict(
                YEAR1=2026,
                YEAR_MARK1="A",
                EPS1=300,
                YEAR2=2026,
                YEAR_MARK2="E",
                EPS2=72,
            )
        ],
        "一致预期明细": [{"预测指标": "净利润(元)", "预测2026-平均": "805亿"}],
        "group_freshness": {
            k: dict(data_cutoff="20261220", stale=False)
            for k in ("机构评级", "一致预期明细")
        },
    }


def test_year_roll_and_nulls():
    r = c.annual(
        [
            row(tag="FY2"),
            row(tag="YOY"),
            row(tag="FY0"),
            row(tag="FTTM", eps=9),
            row(tag="FY3", eps=float("nan")),
        ],
        A,
    )
    assert (
        set(r) == {2027, 2028, "FTTM"}
        and r[2028]["eps"] is None
        and r["FTTM"]["eps"] == 9
    )
    assert (
        c.annual(
            [row(t="2026-12-13"), row(updated="2026-12-22"), row(t="2026-12-22")], A
        )
        == {}
    )


def test_selection_and_comparison(monkeypatch):
    monkeypatch.setattr(
        c, "load", lambda name, *args: [row()] if name == c.ROLL else []
    )
    result = c.attach("600519.SH", A, False, aux())
    eps = result["annual"][0]["eps"]
    assert eps["value"] == 67 and eps["comparisons"][0]["value"] == 72
    assert (
        result["annual"][0]["net_profit_cny"]["comparisons"][0]["value"]
        == 80_500_000_000
    )
    assert result["divergence"][0]["metric"] == "eps"
    assert result["EPS预测"][0]["2026预测每股收益"] == 67


def test_outage_and_stale_fallback(monkeypatch):
    def broken(*args):
        raise IOError("offline")

    monkeypatch.setattr(c, "load", broken)
    out = c.attach("600519.SH", A, False, aux())
    assert (
        out["annual"][0]["eps"]["source"] == c.EM
        and out["partial"]
        and c.ROLL in out["source_errors"]
    )
    assert out["annual"][0]["net_profit_cny"]["source"] == c.THS
    a = aux()
    for m in a["group_freshness"].values():
        m.update(data_cutoff="20260525")
    out = c.attach("600519.SH", A, False, a)
    assert out["stale"] and out["annual"] == [] and not out["EPS预测"]


def test_same_horizon(monkeypatch):
    rs = [
        row(),
        row("2026-11-20", 62),
        row("2026-11-20", 98, "FY2"),
        row("2026-09-21", 55, updated="2026-09-23"),
    ]
    monkeypatch.setattr(c, "load", lambda name, *args: rs if name == c.ROLL else [])
    r = c.resolve("600519.SH", A, True, aux())
    assert len(r["revisions"]) == 1 and r["revisions"][0]["change"] == 5
    assert (
        {g["window_days"] for g in r["revision_gaps"]} == {7, 60, 90}
        and r["annual"][0]["eps"]["comparisons"] == []
    )


def test_coverage_and_versions():
    rows = [
        dict(
            sample_day="2026-12-20",
            source_updated_at="2026-12-20",
            horizon_day="2026-12-31",
            forecast_cycle_type=i,
            institution_count=n,
            eps_mean=1,
        )
        for i, n in [(1, 2), (2, 38)]
    ]
    assert [e["coverage"] for e in c.snapshots(rows, A)] == [38, 2]
    r = dict(
        ingest_day="2026-12-10",
        source_updated_at="2026-12-10",
        forecast_day="2026-12-10",
        forecast_record_id="a",
        collected_at="2026-12-10",
        consensus_eligible_flag=1,
        horizon_day="2026-12-31",
        eps_calculated=2,
    )
    assert (
        c.reports([r, dict(r, source_updated_at="2026-12-22", eps_calculated=10)], A)[
            0
        ]["eps_calculated"]
        == 2
    )
    assert not c.reports(
        [r, dict(r, source_updated_at="2026-12-11", consensus_eligible_flag=0)], A
    )


def test_future_rejected():
    assert sr._sec_consensus("600519.SH", "600519", "2099-01-01")["status"] == "error"


def test_frozen_partition(monkeypatch, tmp_path):
    from zoneinfo import ZoneInfo
    from datetime import datetime

    today = datetime.now(ZoneInfo("Asia/Shanghai")).date()
    (tmp_path / c.ROLL).mkdir()
    monkeypatch.setattr(c.gf, "GFCLAW_ROOT", tmp_path)
    assert c.load(c.ROLL, "600519.SH", today, today, True) == []


def test_raw_never_consumes_retired_tables(monkeypatch):
    import pandas as pd

    used = []
    monkeypatch.setattr(c, "load", lambda *args: [])
    monkeypatch.setattr(
        sr, "_read_small", lambda name: used.append(name) or pd.DataFrame()
    )
    out = sr._sec_consensus("600519.SH", "600519", sr._today_shanghai_ymd())
    assert used == [c.EM, c.THS] and out["annual"] == [] and out["status"] == "empty"


@pytest.mark.parametrize("raw", [1, 1.0, "000001", "1.0", "000001.SZ"])
def test_sz_leading_zero_matches_both_csv_feeds(monkeypatch, raw):
    import pandas as pd

    monkeypatch.setattr(c, "load", lambda *args: [])
    today = sr._today_shanghai_ymd()
    year = int(today[:4])

    def source(name):
        values = (
            {"YEAR2": year, "YEAR_MARK2": "E", "EPS2": 2.171}
            if name == c.EM
            else {"预测指标": "净利润(元)", f"预测{year}-平均": "420亿"}
        )
        return pd.DataFrame(
            [
                dict(SECURITY_CODE=code, UPDATE_DATE=today, **values)
                for code in [raw, 10, 1000, "000001.SH"]
            ]
        )

    monkeypatch.setattr(sr, "_read_small", source)
    result = sr._sec_consensus("000001.SZ", "000001", today)
    assert result["annual"][0]["eps"]["value"] == 2.171
    assert result["annual"][0]["net_profit_cny"]["value"] == 42000000000
    assert len(result["机构评级"]) == len(result["一致预期明细"]) == 1
    assert result["机构评级"][0]["SECURITY_CODE"] == "000001"
