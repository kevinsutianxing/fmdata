"""Nasdaq 期权链替代源的离线单元测试 (SZ3-081, 2026-12-03)。

覆盖: 平价远期、反解 IV、链 → 同形 payload、行的 source / iv_type 跟着链走、
Cboe 停更时 main() 换用替代源 (替代源失败就留 Cboe 的)。全离线: _nasdaq_get 换成桩, 不发网络。
"""
import csv
import datetime as dt
import gzip
import importlib.util
import json
import os
from pathlib import Path

import pytest

SCRIPT = Path(os.environ.get("CBOE_IV_SCRIPT") or "/data/fmdata/store/scripts/fetch_cboe_iv_surface.py")

_spec = importlib.util.spec_from_file_location("fetch_cboe_iv_surface_fallback", SCRIPT)
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)  # 顶层只有常量与函数定义, __main__ 保护, 无副作用


@pytest.fixture(autouse=True)
def _quiet(tmp_path, monkeypatch):
    monkeypatch.setenv("TRADING_CALENDAR_CSV", str(tmp_path / "no-such-calendar.csv"))
    monkeypatch.setattr(mod, "_CAL_NOTICE_PRINTED", False)
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)


def _expiry_rows(label, forward, vol, years, strikes):
    """按 Black-76 造一个到期日的行情: 每档两边都报价 (中间价 ±0.02, 买价最低 0.01)。"""
    rows = [{"expirygroup": label}]
    for k in strikes:
        c = mod._black76("C", forward, k, years, vol)
        p = mod._black76("P", forward, k, years, vol)
        rows.append({"expirygroup": "", "strike": f"{k:.2f}",
                     "c_Bid": f"{max(c - 0.02, 0.01):.2f}", "c_Ask": f"{max(c + 0.02, 0.02):.2f}",
                     "p_Bid": f"{max(p - 0.02, 0.01):.2f}", "p_Ask": f"{max(p + 0.02, 0.02):.2f}",
                     "c_Openinterest": "10", "c_Volume": "3", "p_Openinterest": "20", "p_Volume": "4"})
    return rows


CHAIN = (_expiry_rows("December 4, 2026", 101.5, 0.6, 2 / 365, range(80, 125, 5))
         + _expiry_rows("December 18, 2026", 101.5, 0.5, 16 / 365, range(80, 125, 5)))


def _stub_nasdaq(monkeypatch, rows=None, primary=None):
    seen = []

    def fake_get(url, params, timeout=40, retries=2):
        seen.append((url.rsplit("/", 1)[-1], params))
        if url.endswith("/info"):
            return {"primaryData": primary or {"lastSalePrice": "$101.50", "lastTradeTimestamp": "Dec 2, 2026"}}
        return {"lastTrade": "LAST TRADE: $101.5 (AS OF DEC 2, 2026)", "table": {"rows": CHAIN if rows is None else rows}}

    monkeypatch.setattr(mod, "_nasdaq_get", fake_get)
    return seen


# ---------- A. 反解 IV / 平价远期 ----------

@pytest.mark.parametrize("vol", [0.2, 0.55, 1.5])
def test_implied_vol_recovers_the_vol_that_priced_it(vol):
    for cp, k in (("C", 105.0), ("P", 97.5)):
        price = mod._black76(cp, 101.5, k, 0.3, vol)
        assert abs(mod._implied_vol(cp, price, 101.5, k, 0.3) - vol) < 1e-3


def test_implied_vol_barely_above_intrinsic_gives_a_tiny_vol():
    assert mod._implied_vol("C", 1.5, 101.5, 100.0, 0.1) is None        # 内在价值 1.5
    assert mod._implied_vol("C", None, 101.5, 100.0, 0.1) is None
    assert mod._implied_vol("C", 1.5 * 1.001, 101.5, 100.0, 0.1) < 0.05     # 只比内在价值高一点 → 很低的波动率


def test_parity_forward_recovers_a_known_forward():
    rows = _expiry_rows("December 4, 2026", 101.5, 0.6, 2 / 365, range(80, 125, 5))
    strikes = {mod._num(r["strike"]): {"C": (mod._num(r["c_Bid"]), mod._num(r["c_Ask"])),
                                       "P": (mod._num(r["p_Bid"]), mod._num(r["p_Ask"]))} for r in rows[1:]}
    assert abs(mod._parity_forward(strikes) - 101.5) < 1e-6


def test_parity_forward_needs_two_quotes_with_bids():
    def sides(c_bid="1.00", c_ask="1.10", p_bid="1.00", p_ask="1.10"):
        return {"C": (mod._num(c_bid), mod._num(c_ask)), "P": (mod._num(p_bid), mod._num(p_ask))}
    assert mod._parity_forward({100.0: sides()}) is None
    assert mod._parity_forward({100.0: sides(), 105.0: sides(c_bid="0.00")}) is None
    # 差值不变号 (两边报价乱) → 取差值绝对值最小的那档
    odd = {90.0: sides(c_bid="9.00", c_ask="9.10", p_bid="1.00", p_ask="1.10"),
           95.0: sides(c_bid="4.00", c_ask="4.10", p_bid="1.00", p_ask="1.10")}
    assert mod._parity_forward(odd) == 95.0


# ---------- B. 链 → 同形 payload ----------

def test_chain_payload_has_the_cboe_shape_and_origin(monkeypatch):
    seen = _stub_nasdaq(monkeypatch)
    payload = mod.nasdaq_chain("TEST")
    assert payload["_origin"] == {"source": "nasdaq_option_chain", "iv_type": "nasdaq_mid_iv_bandmean",
                                  "session_date": "20261202"}
    assert payload["data"]["close"] == 101.5 and payload["data"]["iv30"] is None
    assert [s[0] for s in seen] == ["info", "option-chain"]
    assert seen[0][1] == {"assetclass": "stocks"}
    assert seen[1][1]["assetclass"] == "stocks" and seen[1][1]["fromdate"] == "2026-12-02"
    assert seen[1][1]["todate"] == (dt.date(2026, 12, 2) + dt.timedelta(days=400)).isoformat()
    assert dt.datetime.strptime(payload["timestamp"], "%Y-%m-%d %H:%M:%S") > dt.datetime(2026, 12, 2)
    opts = payload["data"]["options"]
    assert len(opts) == 2 * 9 * 2                  # 2 个到期日 × 9 档行权价 × 认购认沽
    assert {mod.parse_option_symbol(o["option"]) for o in opts[:18]} >= {
        ("TEST  ", dt.date(2026, 12, 4), "C", 80.0), ("TEST  ", dt.date(2026, 12, 4), "P", 120.0)}


def test_chain_uses_the_otm_side_iv_for_both_sides(monkeypatch):
    _stub_nasdaq(monkeypatch)
    opts = {(o["option"][-15:-9], o["option"][-9], int(o["option"][-8:]) / 1000): o
            for o in mod.nasdaq_chain("TEST")["data"]["options"]}
    near = {k: o for k, o in opts.items() if k[0] == "261204"}      # 真实波动率 0.6, 2 天; 远期 101.5
    assert abs(near[("261204", "P", 95.0)]["iv"] - 0.6) < 2e-3       # 虚值认沽: 自己算的
    assert near[("261204", "C", 95.0)]["iv"] == near[("261204", "P", 95.0)]["iv"]   # 实值认购: 沿用
    assert abs(near[("261204", "C", 105.0)]["iv"] - 0.6) < 2e-3      # 虚值认购
    assert near[("261204", "P", 105.0)]["iv"] == near[("261204", "C", 105.0)]["iv"]
    for (_e, cp, _k), o in near.items():
        assert (0 < o["delta"] < 1) if cp == "C" else (-1 < o["delta"] < 0)
    assert near[("261204", "C", 80.0)]["delta"] > near[("261204", "C", 120.0)]["delta"]
    assert abs(near[("261204", "C", 95.0)]["delta"] - near[("261204", "P", 95.0)]["delta"] - 1.0) < 1e-4   # 平价
    assert (near[("261204", "C", 80.0)]["open_interest"], near[("261204", "C", 80.0)]["volume"]) == (10, 3)
    assert (near[("261204", "P", 80.0)]["open_interest"], near[("261204", "P", 80.0)]["volume"]) == (20, 4)


def test_chain_skips_strikes_whose_otm_side_has_no_bid(monkeypatch):
    dead = _expiry_rows("December 4, 2026", 101.5, 0.6, 2 / 365, range(80, 125, 5))
    dead.append({"expirygroup": "", "strike": "200.00", "c_Bid": "0.00", "c_Ask": "0.03",
                 "p_Bid": "98.50", "p_Ask": "98.70"})              # 虚值那一边 (认购) 没有买价
    _stub_nasdaq(monkeypatch, rows=dead)
    opts = mod.nasdaq_chain("TEST")["data"]["options"]
    assert {int(o["option"][-8:]) for o in opts} == {k * 1000 for k in range(80, 125, 5)}


def test_etfs_use_their_own_asset_class(monkeypatch):
    seen = _stub_nasdaq(monkeypatch)
    mod.nasdaq_chain("XLK")
    mod.nasdaq_chain("TEST")
    assert [s[1]["assetclass"] for s in seen] == ["etf", "etf", "stocks", "stocks"]


def test_underlying_without_a_price_fails(monkeypatch):
    _stub_nasdaq(monkeypatch, primary={"lastSalePrice": "N/A", "lastTradeTimestamp": "Dec 2, 2026"})
    with pytest.raises(RuntimeError, match="没有最新价"):
        mod.nasdaq_chain("TEST")


def test_chain_with_nothing_usable_fails(monkeypatch):
    _stub_nasdaq(monkeypatch, rows=[{"expirygroup": "December 4, 2026"},
                                    {"expirygroup": "", "strike": "100.00", "c_Bid": "--", "c_Ask": "--",
                                     "p_Bid": "--", "p_Ask": "--"}])
    with pytest.raises(RuntimeError, match="算不出任何合约"):
        mod.nasdaq_chain("TEST")


def test_get_treats_null_data_as_failure(monkeypatch):
    class Resp:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def read(self):
            return b'{"data": null, "status": {"rCode": 400}}'

    monkeypatch.setattr(mod.urllib.request, "urlopen", lambda req, timeout=40: Resp())
    with pytest.raises(RuntimeError, match="data 为空"):
        mod._nasdaq_get(mod.NASDAQ_INFO_URL.format("AAA"), {"assetclass": "stocks"})


# ---------- C. 行的 source / iv_type 跟着链走 ----------

def test_aggregate_labels_follow_the_chain(monkeypatch):
    _stub_nasdaq(monkeypatch)
    payload = mod.nasdaq_chain("TEST")
    rows = mod.aggregate(payload, "TEST", payload["timestamp"], "20261202")
    assert rows and {r["source"] for r in rows} == {"nasdaq_option_chain"}
    assert {r["iv_type"] for r in rows} <= {"nasdaq_mid_iv_bandmean", "nasdaq_mid_iv_bandmean_nearest_fallback"}
    cboe = {"timestamp": "2026-12-03 01:05:11", "data": {"close": 101.5, "iv30": 50.0, "options": payload["data"]["options"]}}
    rows = mod.aggregate(cboe, "TEST", cboe["timestamp"], "20261202")
    assert rows and {r["source"] for r in rows} == {"cboe_global_delayed_quotes"}
    assert all(r["iv_type"].startswith("cboe_delayed_iv_bandmean") for r in rows)


# ---------- D. Cboe 停更 → 换替代源 ----------

def _cboe(ts="2026-12-01 01:04:26"):
    return {"timestamp": ts, "data": {"close": 100.0, "iv30": 30.0, "options": [
        {"option": "AAA   261204C00010000", "iv": 0.3, "delta": 0.5, "open_interest": 5, "volume": 1}]}}


def _alt(session="20261202"):
    return {"timestamp": "2026-12-02 22:07:35", "data": {"close": 101.5, "iv30": None, "options": [
        {"option": "AAA   261204P00010500", "iv": 0.4, "delta": -0.4, "open_interest": 7, "volume": 2}]},
            "_origin": {"source": mod.NASDAQ_SOURCE, "iv_type": mod.NASDAQ_IV_TYPE, "session_date": session}}


def test_use_fallback_swaps_only_for_the_expected_session(monkeypatch, capsys):
    alt = _alt("20261202")
    monkeypatch.setattr(mod, "nasdaq_chain", lambda t: alt)
    assert mod.use_fallback("AAA", _cboe(), "20261202") is alt
    assert "[fallback] AAA: Cboe 停在 20261130, 改用 Nasdaq 期权链 (20261202)" in capsys.readouterr().out
    for wrong in ("20261130", "20261203"):                    # Nasdaq 也停更 / 已跨到隔夜盘的第二天
        cboe = _cboe()
        monkeypatch.setattr(mod, "nasdaq_chain", lambda t, d=wrong: _alt(d))
        assert mod.use_fallback("AAA", cboe, "20261202") is cboe      # 不换: 留 Cboe 的
        assert f"[fallback] AAA: Nasdaq 归属 {wrong}, 期望 20261202 (Cboe 停在 20261130), 不换" in capsys.readouterr().err


def test_use_fallback_keeps_cboe_when_nasdaq_fails(monkeypatch, capsys):
    def boom(ticker):
        raise RuntimeError("boom")
    monkeypatch.setattr(mod, "nasdaq_chain", boom)
    cboe = _cboe()
    assert mod.use_fallback("AAA", cboe, "20261202") is cboe
    assert "[fallback] AAA: Nasdaq 没取到" in capsys.readouterr().err


def _main_setup(monkeypatch, tmp_path):
    monkeypatch.setattr(mod, "STORE", tmp_path)
    monkeypatch.setattr(mod, "calendar_expected_us_trade_date", lambda *a, **k: "20261202")
    monkeypatch.setenv("FMDATA_PARAMS", '{"tickers": ["AAA"]}')
    monkeypatch.setattr(mod, "fetch_chain", lambda ticker, timeout=60, retries=2: _cboe())


def _cumulative(tmp_path):
    with open(tmp_path / "iv_surface_summary.csv", newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def test_main_writes_nasdaq_rows_when_cboe_is_stale(tmp_path, monkeypatch, capsys):
    _main_setup(monkeypatch, tmp_path)
    monkeypatch.setattr(mod, "nasdaq_chain", lambda t: _alt())
    assert mod.main() == 0
    rows = _cumulative(tmp_path)
    assert rows and {(r["snapshot_date"], r["ticker"], r["source"]) for r in rows} == {
        ("20261202", "AAA", "nasdaq_option_chain")}
    assert all(r["iv_type"].startswith("nasdaq_mid_iv_bandmean") for r in rows)
    raw = tmp_path / "raw" / "AAA_20261202.json.gz"
    with gzip.open(raw, "rt", encoding="utf-8") as fh:
        assert json.load(fh)["_origin"]["session_date"] == "20261202"
    out = capsys.readouterr()
    assert "[fallback] AAA: Cboe 停在 20261130" in out.out
    assert "src=nasdaq_option_chain" in out.out and "fallback=1" in out.out
    assert "[stale]" not in out.out and not (tmp_path / "raw" / "AAA_20261130.json.gz").exists()


def test_main_keeps_cboe_rows_when_nasdaq_fails(tmp_path, monkeypatch, capsys):
    _main_setup(monkeypatch, tmp_path)
    monkeypatch.setattr(mod, "nasdaq_chain", lambda t: (_ for _ in ()).throw(RuntimeError("boom")))
    assert mod.main() == 0
    rows = _cumulative(tmp_path)
    assert rows and {(r["snapshot_date"], r["source"]) for r in rows} == {("20261130", "cboe_global_delayed_quotes")}
    out = capsys.readouterr()
    assert "fallback=0" in out.out and "[stale] AAA" in out.out and "[fallback] AAA: Nasdaq 没取到" in out.err


def test_main_does_not_touch_nasdaq_when_cboe_is_fresh(tmp_path, monkeypatch, capsys):
    _main_setup(monkeypatch, tmp_path)
    monkeypatch.setattr(mod, "fetch_chain", lambda ticker, timeout=60, retries=2: _cboe("2026-12-03 01:05:11"))
    monkeypatch.setattr(mod, "nasdaq_chain", lambda t: (_ for _ in ()).throw(AssertionError("不该去取 Nasdaq")))
    assert mod.main() == 0
    assert {r["snapshot_date"] for r in _cumulative(tmp_path)} == {"20261202"}
    assert "fallback=0" in capsys.readouterr().out
