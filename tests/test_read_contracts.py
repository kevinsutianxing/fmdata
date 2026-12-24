from datetime import date
import pandas as pd
import pytest
from fastapi import HTTPException

from fmdata import server, fetcher, market_contracts as mc
from fmdata.factor_checks import catalog_check
from scripts.spot_policy import retain, financial_keys, key_delta


def test_ak_units_and_adjust(monkeypatch, client):
    def read(self, name, **kw):
        assert name == "stock_zh_a_hist_tx" and kw["adjust"] == ""
        assert kw["symbol"] == "sz300750"
        return pd.DataFrame(
            [
                dict(
                    date=date(2026, 6, i),
                    volume=300,
                    amount=2000,
                    open=6,
                    high=8,
                    low=5,
                    close=7,
                )
                for i in (1, 2)
            ]
        )

    monkeypatch.setattr(fetcher.AkshareFetcher, "_call", read)
    response = client.get("/market/stock-daily?code=300750&source=akshare&order=desc")
    assert response.status_code == 200
    x = response.json()
    assert x["adjust"] == "none" and x["date_range"] == ["20260602", "20260601"]
    assert x["data"][0]["vol"] == 3 and x["data"][0]["amount"] == 2


@pytest.mark.parametrize(
    "bad",
    [
        "source=x",
        "adjust=qfq",
        "adjusted=1",
        "source=tushare&source=akshare",
        "order=no",
        "start_date=20260230",
        "start_date=20260301&end_date=20260201",
    ],
)
def test_bad_arguments_rejected(client, bad):
    assert client.get("/market/stock-daily?code=300750&" + bad).status_code == 422


def test_provider_error_is_sanitized(client, monkeypatch):
    def fail(*a, **kw):
        raise RuntimeError("sensitive")

    monkeypatch.setattr(fetcher.AkshareFetcher, "_call", fail)
    reply = client.get("/market/stock-daily?code=300750&source=akshare")
    assert reply.status_code == 502 and "sensitive" not in reply.text


def test_index_latest_complete_or_fail():
    def rows(d):
        return [
            dict(con_code=f"{i:06}.SZ", trade_date=d, weight=100 / 300)
            for i in range(300)
        ]

    frame = pd.DataFrame(rows("20260630") + rows("20110131"))
    assert mc.index_snapshot(frame, "000300", None)[1]["trade_date"] == "20260630"
    assert mc.index_snapshot(frame, "000300", "20250101")[1]["trade_date"] == "20110131"
    with pytest.raises(HTTPException) as err:
        mc.index_snapshot(frame.iloc[1:], "000300", None)
    assert err.value.status_code == 503
    frame.loc[1, "con_code"] = frame.loc[0, "con_code"]
    with pytest.raises(HTTPException):
        mc.index_snapshot(frame, "000300", None)


@pytest.mark.parametrize(
    "text,endpoint,params",
    [
        ("沪深300最新权重", "/market/index-weights", {"index": "000300"}),
        ("中证1000成分股", "/market/index-weights", {"index": "000852"}),
        (
            "宁德时代2026年半年报营业收入",
            "/research/actuals/{code}",
            {"fields": "revenue", "period": "20260630"},
        ),
        ("营业总收入", "/research/actuals/{code}", {"fields": "total_revenue"}),
        ("宁德时代滚动一致预期", "/ask", {"q": "宁德时代滚动一致预期"}),
        ("收盘价", "/market/stock-daily", {"adjust": "none"}),
        ("10年期美债收益率", "/data/us_10y_treasury", {}),
    ],
)
def test_search(text, endpoint, params, monkeypatch):
    monkeypatch.setattr(server, "_discovery", lambda: ({}, {}))
    best = server.search_datasets(text)["results"][0]
    assert best["endpoint"] == endpoint
    assert all(best["params"][k] == v for k, v in params.items())


def test_baseline_and_equal_size_replacement():
    old = {
        "fin_periods": {"20260630": 1},
        "fin_keys": {"20260630": ["920001"]},
        "rows": {"fin": 1},
    }
    keys = financial_keys([dict(REPORTDATE="20260630", SECURITY_CODE="920002")])
    assert key_delta(old["fin_keys"], keys) == old["fin_keys"]
    candidate = {"rows": {}, "latest": {}, "fin_keys": keys}
    assert retain(old, candidate, {"fin"}, "fin", "risk")["fin_keys"] == old["fin_keys"]
    with pytest.raises(ValueError):
        financial_keys([dict(REPORTDATE="20260630", SECURITY_CODE="920001")] * 2)


def test_factor_kinds(tmp_path):
    p = tmp_path / "c.csv"
    p.write_text(
        "factor_id,source,format,frequency\ncjpy.x,cjpy,query,server\nhtsc.y,htsc,snapshot,daily\n"
    )
    (tmp_path / "x.csv").write_text("trade_date,MARKET_SENTIMENT__A\n20260401,0\n")
    d = catalog_check(
        p,
        ["cjpy.x", "htsc.y", "sw2.MARKET_SENTIMENT__A"],
        {"sw_market_sentiment": {"file": "x.csv"}},
        tmp_path,
    )
    assert d["counts"] == {"timeseries": 1, "on_demand": 1, "snapshot_absent": 1}


def test_recheck_is_not_a_pass_on_na_or_new_error(tmp_path, capsys):
    from types import SimpleNamespace as NS
    from datetime import datetime, timezone
    import json
    from scripts.spot_policy import run

    state = tmp_path / "state.json"
    state.write_text(json.dumps(dict(rows={"x": 10}, latest={"x": {"A": "20261222"}})))

    def item(name, status):
        return NS(name=name, status=status, detail="sample")

    results = iter([[item("a", "FAIL")], [item("a", "NA"), item("b", "FAIL")]])
    c = NS(
        STATE=state,
        CST=timezone.utc,
        ORDER=["x"],
        FIN="fin",
        FRS="risk",
        expected_sessions=lambda now: {},
        reset_cache=lambda: None,
        first_check=lambda *args: next(results),
        refetch=lambda *_: None,
        bump_streak=lambda *args: {},
        build_state=lambda *args: dict(rows={"x": 9}, latest={}),
        save_state=lambda new: state.write_text(json.dumps(new)),
    )
    assert run(c, datetime(2026, 12, 24, tzinfo=timezone.utc)) == 1
    assert "已恢复，共" not in capsys.readouterr().out
    assert json.loads(state.read_text())["rows"]["x"] == 10


def test_guarded_links_exact_file_only(tmp_path, monkeypatch):
    store = tmp_path / "store"
    store.mkdir()
    path = tmp_path / "external.csv"
    path.write_text("value\n1\n")
    link = store / "candidate.csv"
    link.symlink_to(path)
    monkeypatch.setattr(server, "_PRODUCTION_STORE_REAL", str(store))
    monkeypatch.setattr(
        server, "_EXTERNAL_SYMLINKS", {"demo": {"file": link.name, "real": str(path)}}
    )
    assert server._resolve_data_path("demo", {"file": link.name}, store) == link
    assert server._resolve_data_path("wrong", {"file": link.name}, store) is None
    assert server._resolve_data_path("demo", {"file": "other.csv"}, store) is None


@pytest.mark.parametrize("order", ["asc", "desc"])
@pytest.mark.parametrize("days", [1, 200, 999, None])
def test_stock_daily_recent_bars(client, monkeypatch, order, days):
    dates = pd.bdate_range("2025-01-01", periods=210).strftime("%Y%m%d").tolist()
    bars = [dict(ts_code="300750.SZ", trade_date=d, open=1, high=2, low=1,
                 close=2, pre_close=1, vol=i+0.25, amount=100+i)
            for i, d in enumerate(dates)]
    monkeypatch.setattr(fetcher.TushareFetcher, "_call",
                        lambda *a, **kw: pd.DataFrame(bars[::-1]))
    params = dict(code="300750", order=order, start_date=dates[2], end_date=dates[-3])
    if days is not None:
        params["days"] = days
    response = client.get("/market/stock-daily", params=params)
    assert response.status_code == 200
    data = response.json()
    expected = bars[2:-2][-(days or len(bars)):]
    if order == "desc":
        expected.reverse()
    assert data["data"] == expected
    assert data["rows"] == len(expected)
    assert data["date_range"] == [expected[0]["trade_date"], expected[-1]["trade_date"]]
    assert data["units"]["vol"] == "lot_100"


@pytest.mark.parametrize("bad", ["days=0", "days=-1", "days=1.5", "days=x",
                                "days=", "days=2&days=3", "dayz=2"])
def test_bad_daily_window(client, bad):
    assert client.get("/market/stock-daily?code=300750&" + bad).status_code == 422
