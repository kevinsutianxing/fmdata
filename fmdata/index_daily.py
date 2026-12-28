"""Select a single validated series for a bounded, closed-session index query."""
from datetime import datetime
import re
import numpy as np
import pandas as pd
from fastapi import HTTPException

from fmdata.market_contracts import day
from fmdata.sw_budget import CN
from fmdata.sw_delivery import target
from fmdata.pro_indices import CODES as PRO, FILE, jp_last, tokyo
from store.scripts import trade_calendar as cal

CODES = {"000905.SH", "000852.SH", "HSI", "SPX", "IXIC", "N225"}
ALIASES = {"000905":"000905.SH", "中证500":"000905.SH", "000852":"000852.SH",
           "中证1000":"000852.SH", "恒生":"HSI", "恒生指数":"HSI", "恒指":"HSI",
           "标普500":"SPX", "纳斯达克综合":"IXIC", "纳指综合":"IXIC", "日经225":"N225"}
EXTRA = {"000905.SH":"csi500_index_daily", "000852.SH":"csi1000_index_daily",
         "HSI":"index_global_monitor_em"}
EXTRA.update(dict.fromkeys(PRO, FILE))
SW = "sw_index_daily"
OHLC = ["open", "high", "low", "close"]


def intent(text):
    m = re.fullmatch(r"(?:查询|查)?(申万)?(中证500|中证1000|恒生指数|恒指|标普500|纳斯达克综合|纳指综合|日经225|000905\.sh|000852\.sh|hsi|spx|ixic|n225)(?:指数)?(?:最新|今天|今日|历史)?(?:收盘价|收盘|行情|日线|点位|走势|日行情)?", text, re.I)
    if m:
        code = m[2].upper()
        return dict(index=ALIASES.get(code,code), source="sw" if m[1] else "auto")


def series(path, code, start, end, name):
    d = pd.read_csv(path, dtype={"trade_date":str, "ts_code":str})
    d = d.loc[d.ts_code.eq(code)].copy()
    if d.trade_date.isna().any() or not d.trade_date.str.fullmatch(r"[0-9]{8}").all():
        raise ValueError("bad date")
    d = d.loc[d.trade_date.between(start, end)].sort_values("trade_date")
    if d.empty:
        return None
    pd.to_datetime(d.trade_date,format="%Y%m%d",errors="raise")
    if d.trade_date.duplicated().any():
        raise ValueError("duplicate date")
    d[OHLC] = d[OHLC].apply(pd.to_numeric)
    if not np.isfinite(d.close).all() or (d.close <= 0).any():
        raise ValueError("bad close")
    # Base-day rows can lack OHLC. Do not synthesize missing prices.
    for col in OHLC[:-1]:
        d[col] = d[col].where(np.isfinite(d[col]) & (d[col] > 0))
    if name == SW:
        d["source"] = "sw"
    elif name.startswith("csi") or name==FILE:
        d["source"] = "tushare"
    else:
        d["source"] = d["source"].fillna("unknown")
    return d[["ts_code","trade_date",*OHLC,"source"]]


def query(root, index, source="auto", start_date=None, end_date=None, limit=1, now=None):
    token = index.strip().upper()
    code = ALIASES.get(token,token)
    if code not in CODES or source not in {"auto", "sw", SW, EXTRA.get(code)}:
        raise HTTPException(422, "unsupported index or source")
    stamp = now or datetime.now(CN)
    start, finish = day(start_date) or "19000101", day(end_date)
    if finish and finish < start:
        raise HTTPException(422, "reversed date range")
    expected = target(code,stamp)
    # Japan has no local exchange calendar. Include today's bar only after close.
    cutoff = expected or (pd.Timestamp(stamp) - pd.Timedelta(hours=14, minutes=30)).strftime("%Y%m%d")
    end = min(cutoff,finish or cutoff)
    candidates = [SW] + ([EXTRA[code]] if code in EXTRA else [])
    if source != "auto":
        candidates = [SW if source=="sw" else source]
    frames, status = {}, {}
    for name in candidates:
        try:
            data = series(root/"market"/(name+".csv"),code,start,end,name)
            if data is None:
                status[name] = "empty"
            else:
                frames[name] = data
                status[name] = data.trade_date.iloc[-1]
        except (ValueError, KeyError, OSError, AttributeError, TypeError, OverflowError):
            status[name] = "invalid"
    if not frames:
        raise HTTPException(503 if "invalid" in status.values() else 404,
                            dict(reason="no validated observations",candidates=status))
    if len(frames) > 1:
        a,b = frames.values()
        both = a.merge(b,on="trade_date")
        if not both.empty and not np.isclose(both.close_x.tail(10),both.close_y.tail(10),
                                             rtol=1e-4,atol=0.01).all():
            raise HTTPException(409,dict(reason="index close conflict; specify source",candidates=status))
    name = max(frames,key=lambda n:(status[n],len(frames[n].tail(limit)),n!=SW))
    data = frames[name].tail(limit).copy()
    market = {"SPX":"US","IXIC":"US","HSI":"HK"}.get(code,"A_SHARE")
    due = cal.last_trading_day(market,end) if expected else None
    due = due.replace("-","") if due else None
    latest = status[name]
    sessions = cal.trading_days(market,data.trade_date.iloc[0],end) if expected else None
    if code=="N225":
        market="XTKS"
        due=jp_last(end)
        sessions=tokyo(int(end[:4])).sessions_in_range(pd.Timestamp(data.trade_date.iloc[0]),pd.Timestamp(end)).strftime("%Y%m%d")
    low_bad=data.low < 0
    low_bad |= data.low > data[["open","close","high"]].min(axis=1)+.01
    high_bad=data.high < data[["open","close","low"]].max(axis=1)-.01
    data.loc[low_bad,"low"]=float("nan")
    data.loc[high_bad,"high"]=float("nan")
    missing = None if sessions is None else len({d.replace("-","") for d in sessions} - set(data.trade_date))
    meta = dict(index=code,dataset=name,source=data.source.iloc[-1],requested_source=source,
                fallback=source=="auto" and name==SW, primary=EXTRA[code],
                invalid_range_dates=data.loc[low_bad|high_bad,"trade_date"].tolist(), latest=latest,expected=due,
                stale=latest < due if due else None, candidates=status,
                missing_sessions=missing, calendar=market if expected else None,
                truncated=len(frames[name])>limit, order="asc")
    return data, meta
