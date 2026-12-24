from datetime import date

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from fastapi.testclient import TestClient

from fmdata import (
    actuals,
    consensus_query as q,
    gfclaw_store as g,
    stock_research as sr,
)
from fmdata.research_server import app
from scripts import consensus_patrol as patrol

api = TestClient(app)


@pytest.mark.parametrize(
    "text",
    [
        "宁德时代2025年报实际EPS",
        "宁德时代Q3实际EPS",
        "宁德时代扣非EPS",
        "宁德时代基本每股收益",
        "宁德时代未来一年股价",
        "宁德时代已披露EPS",
        "宁德时代2025年EPS",
        "宁德时代2026年业绩预告与EPS预测",
        "宁德时代TTM EPS",
    ],
)
def test_wrong_intent_rejected(text):
    assert api.get("/ask", params={"q": text}).status_code == 422


@pytest.mark.parametrize(
    "url",
    [
        "/research/stock/300750?mode=pit",
        "/research/stock/300750?sections=financials&mode=pit",
        "/research/stock/300750?sections=consensus&mod=pit",
        "/research/stock/300750?sections=unknown",
        "/research/consensus/300750?mode=pit&mode=research",
        "/research/actuals/300750?mode=pit",
        "/research/actuals/300750?fields=eps",
        "/research/actuals/300750?period=2025-12-28",
        "/gfclaw/query?table=test&mode=pit",
    ],
)
def test_cannot_ignore_guards(url):
    assert api.get(url).status_code == 422


def test_stock_mode_propagation(monkeypatch):
    monkeypatch.setattr(q, "master", lambda: {"300750": {"300750.SZ"}})
    monkeypatch.setattr(
        sr, "_lookup_stock_master", lambda *_: ({"ts_code": "300750.SZ"}, None)
    )
    monkeypatch.setattr(sr, "_resolve_name_as_of", lambda *_a, **_k: ("x", [], None))
    monkeypatch.setattr(
        q, "lookup", lambda codes, as_of, mode, full: [dict(mode=mode, as_of=as_of)]
    )
    for mode in ("pit", "research", "screening"):
        kw = dict(mode=mode, as_of="2025-12-22", sections="consensus")
        d = api.get("/research/stock/300750", params=kw).json()
        assert d["consensus"] == dict(mode=mode, as_of=kw["as_of"])


@pytest.mark.parametrize(
    "mode,state,expected",
    [
        ("screening", "opposite", None),
        ("research", "divergent", None),
        ("screening", "supported", 2),
        ("pit", "single", None),
    ],
)
def test_decision(mode, state, expected):
    src = dict(
        source="a",
        as_of="2026-12-21",
        value=1,
        comparisons=[dict(source="b", as_of="2026-12-20", value=2)],
    )
    review = dict(
        status=state,
        screening_eps=2 if state == "supported" else None,
        supported_source="b",
    )
    row = dict(year=2027, eps=src, eps_review=review)
    data = dict(
        annual=[row],
        status="ok",
        units={"eps": "CNY/share", "revenue_cny": "CNY", "net_profit_cny": "CNY"},
    )
    q.apply_policy(data, mode)
    decision = row["recommended"]["eps"]
    assert decision["value"] == expected
    if state == "supported":
        assert decision["source"] == "b" and row["eps"]["value"] == 2
    if state == "opposite":
        assert row["eps"] is None and data["review_required"]
    assert not data["usable_for_backtest"]


def test_reconciliation():
    d = dict(end_date="20250930", ann_date="20251020", ts_code="300750.SZ")
    main = pd.DataFrame([dict(d, basic_eps=None, n_income_attr_p=100)])
    ind = pd.DataFrame([dict(d, eps=1.2)])
    alt = pd.DataFrame([dict(d, 归母净利润_元=130)])
    out, details = actuals.reconcile_income(main, ind, alt)
    assert out.basic_eps.iloc[0] == 1.2 and details["20250930.basic_eps"]["filled"]
    assert details["20250930.n_income_attr_p"]["conflict"]
    for k, v in (
        ("ts_code", "600519.SH"),
        ("ann_date", "20251021"),
        ("end_date", "20250929"),
    ):
        assert not actuals.reconcile_income(main, ind.assign(**{k: v}), pd.DataFrame())[
            1
        ]


def test_actuals_never_substitute_latest(monkeypatch):
    monkeypatch.setattr(q, "master", lambda: {"300750": {"300750.SZ"}})
    monkeypatch.setattr(
        sr, "_lookup_stock_master", lambda *_: ({"ts_code": "300750.SZ"}, None)
    )
    monkeypatch.setattr(
        sr,
        "_sec_financials",
        lambda *_a, **_kw: {
            "利润表": [
                dict(
                    end_date="20250930",
                    ann_date="20251020",
                    basic_eps=1,
                    n_income_attr_p=20,
                )
            ],
            "field_decisions": {"20250930.n_income_attr_p": {"conflict": True}},
            "group_freshness": {
                "利润表": {"source": "gfclaw:fdm_income_core", "rows": 1}
            },
        },
    )
    assert actuals.query("300750", "basic_eps", "2025-06-30")["status"] == "unavailable"
    v = actuals.query("300750", "basic_eps,n_income_attr_p", "2025-09-30")
    assert v["metrics"]["basic_eps"]["recommended_value"] == 1
    assert v["metrics"]["n_income_attr_p"]["recommended_value"] is None


def test_frozen_and_projection(tmp_path, monkeypatch):
    monkeypatch.setattr(g, "GFCLAW_ROOT", tmp_path)
    t = tmp_path / "dummy"
    for d in ("snapshot", "period=undated", "period=2024-02", "period=2024-03"):
        (t / d).mkdir(parents=True)
        pq.write_table(
            pa.table(
                {
                    "mark_day": ["2024-02-29"] if d.endswith("02") else ["2024-03-01"],
                    **{f"x{i}": [i] for i in range(50)},
                }
            ),
            t / d / "x.parquet",
        )
    raw = g.query("dummy", start="2024-02", end="2024-02", frozen_only=True)
    assert raw["rows"] == 1 and not raw["rows_truncated"]
    assert raw["columns_truncated"] and raw["truncated"] and len(raw["columns"]) == 40
    assert set(raw["excluded_partitions"]) == {"snapshot", "undated"}
    exact = g.query(
        "dummy", columns=["x49"], start="2024-02", end="2024-02", frozen_only=True
    )
    assert exact["data"][0]["x49"] == 49 and not exact["truncated"]
    for limit in (0, -1, g.MAX_ROWS + 1):
        with pytest.raises(ValueError):
            g.query("dummy", limit=limit)


def test_forward(monkeypatch):
    def cross(groups, day, year):
        return dict(
            year=year,
            gf_coverage=2000,
            em_date=str(day),
            ambiguous=0,
            overlap=1800,
            opposite=11 if year == 2027 else 0,
            rate=0.16,
        ), set()

    monkeypatch.setattr(patrol, "cross_source", cross)
    day = date(2026, 12, 22)
    stats = dict(day=str(day), coverage=2000, reference=2000, checked=2000)
    issues = {}
    patrol.forward_checks({}, day, stats, [], issues)
    assert set(issues) == {"2027.sign"}
    assert sorted(stats["forward"]) == ["2027", "2028"]
