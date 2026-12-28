"""Separate Pro cache. Never synthesize an SW record from a different provider."""
from datetime import timedelta
from functools import lru_cache
import os
import numpy as np
import pandas as pd
from fmdata.safe_io import locked,save_csv
from fmdata.vendor_usage import count

CODES=("SPX","IXIC","N225")
FILE="ts_index_global_daily"
KEY=["ts_code","trade_date"]
OHLC=["open","high","low","close"]


@lru_cache(maxsize=4)
def tokyo(year):
    import exchange_calendars as xc
    return xc.get_calendar("XTKS",start="2000-01-01",end=f"{year+2}-12-31")


def jp_last(day):
    return tokyo(int(day[:4])).date_to_session(pd.Timestamp(day),direction="previous").strftime("%Y%m%d")


def jp_target(stamp):
    return jp_last((stamp-timedelta(hours=14,minutes=30)).strftime("%Y%m%d"))


def valid(data, *, fresh=False):
    d=data[KEY+OHLC].copy()
    d["trade_date"]=d.trade_date.astype(str)
    d[OHLC]=d[OHLC].apply(pd.to_numeric)
    if (d.empty or d.duplicated(KEY).any() or not d.ts_code.isin(CODES).all()
            or not d.trade_date.str.fullmatch("[0-9]{8}").all()
            or not np.isfinite(d[OHLC]).all().all() or (d[OHLC]<=0).any().any()
            or (fresh and (d.high<d[["low","open","close"]].max(axis=1)-.01).any())
            or (fresh and (d.low>d[["high","open","close"]].min(axis=1)+.01).any())):
        raise ValueError("invalid pro index window")
    pd.to_datetime(d.trade_date,format="%Y%m%d")
    return d


def read(path):
    return valid(pd.read_csv(path,dtype={"trade_date":str}))


def update(root,code,due,provider=None):
    path=root/"market"/(FILE+".csv")
    with locked(path):
        old=read(path)
        before=old[old.ts_code==code].sort_values("trade_date")
        anchor=before.trade_date.max()
        if anchor>=due:
            return False
        start=(pd.Timestamp(anchor)-pd.Timedelta(days=12)).strftime("%Y%m%d")
        if provider is None:
            import tushare as ts
            provider=ts.pro_api(os.environ["TUSHARE_TOKEN"],timeout=15)
        count("ts","index_global")
        fresh=valid(provider.index_global(ts_code=code,start_date=start,end_date=due),fresh=True)
        if (not fresh.ts_code.eq(code).all() or not fresh.trade_date.between(start,due).all()
                or fresh.trade_date.max()!=due or anchor not in set(fresh.trade_date)):
            raise ValueError("unconfirmed index endpoint")
        both=before.merge(fresh,on=KEY)
        if any(not np.isclose(both[k+"_x"],both[k+"_y"],rtol=1e-7,atol=.01).all() for k in OHLC):
            raise ValueError("Pro index overlap revision")
        if code=="N225":
            expected=tokyo(int(due[:4])).sessions_in_range(pd.Timestamp(anchor),pd.Timestamp(due)).strftime("%Y%m%d")
        else:
            from store.scripts import trade_calendar as cal
            expected=[d.replace("-","") for d in cal.trading_days("US",anchor,due)]
        if set(expected)!=set(fresh.loc[fresh.trade_date>=anchor,"trade_date"]):
            raise ValueError("index calendar gap")
        out=pd.concat([old,fresh],ignore_index=True).drop_duplicates(KEY,keep="first").sort_values(KEY)
        save_csv(path,valid(out))
        return True
