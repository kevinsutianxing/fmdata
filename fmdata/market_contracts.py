"""Read contracts for single-stock prices and complete index snapshots."""

from datetime import datetime
import math
import re

from fastapi import HTTPException
import pandas as pd

INDEX_SIZES = {"000300": 300, "000905": 500, "000852": 1000}


def day(value):
    if value is None:
        return None
    try:
        if re.fullmatch(r"\d{8}|\d{4}-\d{2}-\d{2}", value):
            return datetime.strptime(value.replace("-", ""), "%Y%m%d").strftime(
                "%Y%m%d"
            )
    except ValueError:
        pass
    raise HTTPException(422, "invalid date")


def symbol(code):
    token = code.strip().upper()
    if not re.fullmatch(r"\d{6}(?:\.(?:SZ|BJ|SH))?", token):
        raise HTTPException(422, "invalid security code")
    six = token[:6]
    if not six.startswith(("0", "3", "4", "6", "8", "92")):
        raise HTTPException(422, "unsupported A-share prefix")
    suffix = (
        "BJ"
        if six.startswith(("4", "8", "92"))
        else "SZ"
        if six.startswith(("0", "3"))
        else "SH"
    )
    canonical = six + "." + suffix
    if "." in token and token != canonical:
        raise HTTPException(422, "exchange mismatch")
    return canonical


def prices(ts, source, adjust, start, end):
    from fmdata.fetcher import AkshareFetcher, TushareFetcher

    start, end = day(start), day(end)
    if start and end and start > end:
        raise HTTPException(422, "start_date exceeds end_date")
    if source not in ("akshare", "tushare") or adjust not in ("none", "qfq", "hfq"):
        raise HTTPException(422, "unsupported source or adjustment")
    if source == "tushare" and adjust != "none":
        raise HTTPException(
            422, "Tushare daily only supports adjust=none. Select akshare for qfq/hfq."
        )
    params = {k: v for k, v in (("start_date", start), ("end_date", end)) if v}
    cache = f"stock_daily:{ts}:{adjust}:{start}:{end}"
    vendor = "tushare.daily"
    try:
        if source == "akshare":
            vendor = "akshare.stock_zh_a_hist_tx"
            df = AkshareFetcher()._call(
                "stock_zh_a_hist_tx",
                cache_key=cache,
                symbol=ts[-2:].lower() + ts[:6],
                adjust="" if adjust == "none" else adjust,
                **params,
            )
        else:
            df = TushareFetcher()._call("daily", cache_key=cache, ts_code=ts, **params)
    except Exception:
        raise HTTPException(502, "daily provider unavailable: " + vendor) from None
    if df is None or df.empty:
        raise HTTPException(404, "no daily bars")
    df = df.copy()
    try:
        if source == "akshare":
            df["trade_date"] = df["date"]
            df["ts_code"] = ts
            df["vol"] = pd.to_numeric(df["volume"]) / 100
            df["amount"] = pd.to_numeric(df["amount"]) / 1000
            df = df.drop(columns=["volume", "date", "turnover"], errors="ignore")
        df["trade_date"] = pd.to_datetime(
            df.trade_date.astype(str).str.replace("-", "", regex=False), format="%Y%m%d"
        ).dt.strftime("%Y%m%d")
        df = df[df.trade_date.between(start or "00000000", end or "99999999")].copy()
        if df.empty:
            raise HTTPException(404, "no daily bars in range")
        if (
            df.trade_date.duplicated().any()
            or df.ts_code.isna().any()
            or not df.ts_code.eq(ts).all()
        ):
            raise ValueError
        for name in ("open", "high", "low", "close", "vol", "amount"):
            df[name] = pd.to_numeric(df[name])
            if not df[name].map(math.isfinite).all():
                raise ValueError
    except (ValueError, TypeError, KeyError, AttributeError):
        raise HTTPException(502, "invalid daily bars: " + vendor) from None
    meta = dict(
        source=source,
        provider=vendor,
        adjust=adjust,
        units=dict(price="CNY", vol="lot_100", amount="CNY_1000"),
    )
    return df, meta


def index_snapshot(frame, index, as_of):
    cutoff = day(as_of) if as_of is not None else datetime.now().strftime("%Y%m%d")
    dates = frame["trade_date"].astype(str).str.replace("-", "", regex=False)
    if (
        dates.isna().any()
        or not dates.str.fullmatch(r"\d{8}").all()
        or pd.to_datetime(dates, format="%Y%m%d", errors="coerce").isna().any()
    ):
        raise HTTPException(503, "invalid snapshot date")
    selected = dates[dates <= cutoff].max()
    if pd.isna(selected):
        raise HTTPException(404, "no snapshot available on or before cutoff")
    result = frame.loc[dates == selected].copy()
    weights = pd.to_numeric(result["weight"], errors="coerce")
    codes = result["con_code"].astype(str)
    if (
        len(result) != INDEX_SIZES[index]
        or codes.duplicated().any()
        or codes.isna().any()
        or not codes.str.fullmatch(r"\d{6}\.(SZ|SH|BJ)").all()
        or codes.str[:6].duplicated().any()
        or weights.isna().any()
        or not weights.between(0, 100).all()
        or abs(weights.sum() - 100) > 1
        or (
            "index_code" in result
            and (
                result.index_code.isna().any()
                or not result.index_code.astype(str).str[:6].eq(index).all()
            )
        )
    ):
        raise HTTPException(503, "incomplete or invalid latest index snapshot")
    return result, dict(
        index=index,
        as_of=cutoff,
        trade_date=selected,
        weight_unit="percent",
        usable_for_backtest=False,
    )


def route(text, results):
    """Recommend bounded calls without changing raw page semantics."""

    def suggest(endpoint, name, params, description, category="market"):
        results.insert(
            0,
            dict(
                name=name,
                score=115,
                category=category,
                endpoint=endpoint,
                fetch_method="GET",
                fetchable=False,
                available=True,
                lifecycle="active",
                kind="computed",
                params=params,
                description=description,
            ),
        )

    from fmdata.pro_futures import MAP, REVERSE
    fut=re.fullmatch(r"(申万)?(.+?)(?:期货主力连续|期货主力|主力连续|期货)(?:最新|今日)?(?:日线|行情|收盘价|结算价)?", text)
    if fut and fut[2].upper() in set(MAP)|set(REVERSE):
        suggest("/market/futures-daily","futures_daily",dict(code=fut[2].upper(),source="sw" if fut[1] else "auto"),
                "主力连续合约，核对 contract、source、latest、stale。")
        return
    if text in ("宏观快照","利率商品快照","商品和利率快照","利率与商品快照"):
        suggest("/market/macro-snapshot","local_macro_snapshot",{},
                "本地计算的隔夜SHIBOR和四个商品主力合约快照，逐行注明来源。")
        return
    from fmdata.index_daily import intent
    params = intent(text)
    if params:
        suggest("/market/index-daily", "index_daily_" + params["index"], params,
                "指数收盘日线，默认最新一条。用 limit、start_date、end_date 指定范围。核对 dataset、source 和 stale。")
        return
    ix = re.fullmatch(
        r"(沪深300|中证500|中证1000)(最新|当前)?(成分股|成份股|成分权重|权重|成分股权重)",
        text,
    )
    if ix:
        code = {"沪深300": "000300", "中证500": "000905", "中证1000": "000852"}[ix[1]]
        suggest(
            "/market/index-weights",
            "index_snapshot_" + code,
            {"index": code},
            "最新整期成分及权重。as_of 可指定截止日，使用返回的 trade_date。历史多期用原始表。",
        )
    elif re.search(
        "股价$|收盘价$|日线$|复权行情$|^前复权$|^后复权$", text
    ) and not re.search(
        "etf|基金|美股|港股|期货|指数|预期|预测|目标价|沪深300|中证|上证|深证", text
    ):
        adjust = "qfq" if "前复权" in text else "hfq" if "后复权" in text else "none"
        params = dict(
            code="{code}",
            source="tushare" if adjust == "none" else "akshare",
            adjust=adjust,
            order="desc",
        )
        suggest(
            "/market/stock-daily",
            "stock_daily",
            params,
            "A股个股日线，填入代码与 start_date、end_date。默认不复权。",
        )
    elif re.fullmatch(r"(?:10年期美债(?:收益率)?|美国10年期国债收益率)", text):
        suggest(
            "/data/us_10y_treasury",
            "us_10y_treasury",
            {},
            "美国10年期国债收益率。按日期筛选。",
            "overseas",
        )
    elif re.fullmatch(r"(?:美元兑人民币汇率|美元兑人民币中间价)", text):
        suggest(
            "/data/macro_usdcny_boc",
            "macro_usdcny_boc",
            {},
            "美元兑人民币，核对数据源报价口径。",
            "macro",
        )
    elif re.search("市盈率$|市净率$|总市值$|流通市值$", text) and not re.search(
        "预测|预期|行业|指数|市场|基金|历史", text
    ):
        suggest(
            "/data/daily_basic",
            "daily_basic",
            {"ts_code": "{code}"},
            "A股最新估值，历史使用 daily_basic_hist。",
        )


def report_params(text, fields):
    params = {"fields": fields}
    period = re.search(
        r"(?<!\d)(20\d{2}|19\d{2})年?(一季报|半年报|中报|三季报|年报|q[1234])", text
    )
    if period:
        suffix = {
            "一季报": "0331",
            "半年报": "0630",
            "中报": "0630",
            "三季报": "0930",
            "年报": "1231",
            "q1": "0331",
            "q2": "0630",
            "q3": "0930",
            "q4": "1231",
        }[period[2]]
        params["period"] = period[1] + suffix
    return params
