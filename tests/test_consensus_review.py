from datetime import date
import pytest
from fmdata.eps_review import exchange_code, listed_eps, review
from fmdata import consensus as c

TODAY = date(2026, 12, 22)


def run(a, b, points, shares=100, when="2026-12-01", extra=()):
    primary = {
        "source": c.ROLL,
        "value": a,
        "as_of": "2026-12-21",
        "comparisons": [{"source": c.EM, "value": b, "as_of": "2026-12-20"}],
    }
    reports = [
        dict(org_id=str(i), profit_wan=x, forecast_day=when, horizon_day="2026-12-31")
        for i, x in enumerate(points)
    ]
    return review(primary, reports + list(extra), 2026, TODAY, shares)


def test_cdr_only_underlying_basis():
    assert listed_eps("689009.SH", 22.2925, 7324.3787) == 2.22925
    assert listed_eps("689009.SH", 2.22925, 73243.879) == 2.22925
    assert listed_eps("689009.SH", None, 7324.3787) is None
    assert listed_eps("688385.SH", 1.5322, 7324.3787) == 1.5322
    assert run(2.22925, 2.29917, [])["status"] == "within_tolerance"


def test_market():
    assert exchange_code("920186.SH") == "920186.BJ"
    assert exchange_code("900901.SH") == "900901.SH"
    assert exchange_code(1) == "000001.SZ"
    with pytest.raises(ValueError):
        exchange_code("unknown")


def test_opposite_never_select():
    result = run(-0.0144, 0.025, [46100, -56200, 1139], 207574, when="2026-10-30")
    assert result["screening_eps"] is None and result["status"] == "opposite"
    assert result["report_check"]["median"] > 0 > result["report_check"]["mean"]
    assert run(1, -0.1, [100] * 4)["screening_eps"] is None


def test_only_one_supported():
    for a, b, src in [(1.5322, 4.17, c.ROLL), (4.17, 1.5322, c.EM)]:
        res = run(a, b, [123500, 124326, 130800], 82371.925)
        assert res["screening_eps"] == 1.5322 and res["supported_source"] == src
        assert not res["same_snapshot_date"]
    assert run(1, 1.06, [103] * 4)["screening_eps"] is None


def test_no_false_support():
    assert run(0, 2, [200] * 3)["screening_eps"] is None
    assert run(1, 2, [100] * 3, shares=None)["screening_eps"] is None
    assert run(1, 2, [100] * 3, when="2026-08-24")["screening_eps"] is None
    assert run(1, 2, [100] * 2)["screening_eps"] is None
    assert run(1, 2, [100] * 3 + [-1, 201])["screening_eps"] is None


def test_group_by_org_and_horizon():
    extra = [
        dict(
            org_id="0",
            profit_wan=200,
            forecast_day="2026-11-30",
            horizon_day="2026-12-31",
        ),
        dict(
            org_id="1",
            profit_wan=200,
            forecast_day="2026-12-01",
            horizon_day="2026-12-31",
        ),
        dict(
            org_id="2",
            profit_wan=200,
            forecast_day="2026-12-04",
            horizon_day="2027-12-31",
        ),
    ]
    z = run(1, 2, [100] * 3, extra=extra)
    assert z["report_check"]["n"] == 2 and z["report_check"]["mean"] == 1
    assert z["screening_eps"] is None


def test_rc_veto():
    from fmdata.eps_review import confirm

    for ref in (None, {"n": 2, "median": 1}, {"n": 3, "median": 1.06}):
        z = confirm(run(1, 2, [100] * 3), ref)
        assert z["screening_eps"] is None and z["status"] == "divergent"
    assert confirm(run(1, 2, [100] * 3), {"n": 3, "median": 1.02})["screening_eps"] == 1
    assert (
        confirm(run(1, -1, [100] * 3), {"n": 5, "median": 1})["screening_eps"] is None
    )


def test_rc_calendar_and_duplicate():
    import pandas as pd
    from scripts.build_consensus_reference import aggregate

    f = pd.DataFrame(
        [
            ["A", "2026Q4", "a", 20260626, 10],
            ["A", "2026Q4", "a", 20261220, 14],
            ["A", "2026Q4", "b", 20261221, 99],
            ["A", "2026Q4", "b", 20261221, 100],
            ["A", "2026Q4", "c", 20261223, 10],
        ],
        columns=["ts_code", "quarter", "org_name", "report_date", "np"],
    )
    assert aggregate(f, TODAY) == {"A:2026": [1, 14]}
