from datetime import date

from fmdata import consensus as c
from fmdata.revisions import rolling_changes


def _roll_row(sample_day, tag, eps, np_val, base_period="2025-12-31"):
    return {
        "sample_day": sample_day,
        "rolling_type_tag": tag,
        "benchmark_horizon_day": base_period,
        "source_updated_at": f"{sample_day} 18:00:00",
        "eps_value": eps,
        "net_profit_value": np_val,
        "revenue_value": np_val * 5,
    }


def test_rolling_net_profit_and_share_dilution_flag():
    # Simulate a 2-for-1 stock split between 2026-11-21 and 2026-12-21:
    # Net profit stays flat (100e8 / 120e8), EPS halves!
    rows = [
        _roll_row("2026-11-21", "FY1", 20.0, 100e8),
        _roll_row("2026-11-21", "FY2", 24.0, 120e8),
        _roll_row("2026-11-21", "FTTM", 23.5, 117.5e8),
        _roll_row("2026-12-21", "FY1", 10.0, 100e8),
        _roll_row("2026-12-21", "FY2", 12.0, 120e8),
        _roll_row("2026-12-21", "FTTM", 11.9452, 119.452e8),
    ]
    latest = c.annual(rows, date(2026, 12, 21)).get("FTTM")
    revs = rolling_changes(rows, latest, date(2026, 12, 21))
    r30 = next(x for x in revs if x["window_days"] == 30)
    assert abs(r30["adjusted_pct"] - (-50.0)) < 1e-4
    assert abs(r30["adjusted_net_profit_pct"] - 0.0) < 1e-4
    assert r30["share_dilution_flag"] is True


def test_dispersion_cycle_translation():
    asof = date(2026, 12, 21)
    rows = [
        {
            "sample_day": "2026-12-20",
            "horizon_day": "2026-12-31",
            "source_updated_at": "2026-12-20 18:00:00",
            "forecast_cycle_type": code,
            "institution_count": cnt,
            "eps_institution_count": cnt,
            "eps_mean": 19.4,
            "eps_median": 19.2,
            "eps_min": 18.0,
            "eps_max": 21.0,
            "eps_dispersion": 0.9,
        }
        for code, cnt in [(263001000, 3), (263002000, 29), (263003000, 37), (263004000, 27)]
    ]
    snaps = c.snapshots(rows, asof)
    by_code = {int(s["cycle"]): s for s in snaps}
    assert by_code[263001000]["cycle_code"] == "30d"
    assert by_code[263001000]["cycle_days"] == 30
    assert by_code[263002000]["cycle_label"] == "近90天"
    assert by_code[263003000]["is_primary_cycle"] is True
    assert by_code[263004000]["cycle_code"] == "post_event_180d"
    assert by_code[263004000]["cycle_label"] == "大事后180天"


def test_group_reports_deduplicates_horizons():
    events = [
        {
            "source": c.EVENT,
            "org": "长江证券",
            "analyst": "邬博华",
            "forecast_day": "2026-12-08",
            "horizon_day": f"{yr}-12-31",
            "source_updated_at": "2026-12-09 07:00:17",
            "ingest_day": "2026-12-09",
            "eps_basic": None,
            "eps_calculated": 18.0 + i,
        }
        for i, yr in enumerate((2026, 2027, 2028))
    ]
    grouped = c.group_reports(events)
    assert len(grouped) == 1
    assert set(grouped[0]["forecasts"].keys()) == {"2026", "2027", "2028"}
