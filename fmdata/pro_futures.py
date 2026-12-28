"""Validated continuous futures. Pro and SW archives remain separate."""
import numpy as np
import pandas as pd
from fmdata.vendor_usage import check_days
from fmdata.safe_io import locked,save_csv

MAP={"黄金":"AU.SHF","白银":"AG.SHF","铜":"CU.SHF","铝":"AL.SHF","原油":"SC.INE",
     "螺纹钢":"RB.SHF","铁矿石":"I.DCE","焦煤":"JM.DCE","焦炭":"J.DCE","豆粕":"M.DCE",
     "碳酸锂":"LC.GFE","工业硅":"SI.GFE","T.CFX":"T.CFX","TF.CFX":"TF.CFX",
     "TS.CFX":"TS.CFX","TL0.CFX":"TL0.CFX"}
REVERSE={v:k for k,v in MAP.items()}
KEY=["ts_code","trade_date"]
FIELDS=["open","high","low","close","settle","vol","amount","oi","oi_chg","change","pct_chg"]
FILE="ts_futures_daily.csv"


def normalize(raw,day=None):
    df=raw.loc[raw.ts_code.isin(REVERSE)].copy()
    df["trade_date"]=df.trade_date.astype(str)
    if (df.empty or (day and not df.trade_date.eq(day).all()) or df.duplicated(KEY).any()
            or not df.trade_date.str.fullmatch("[0-9]{8}").all()):
        raise ValueError("invalid futures batch")
    df["ts_code"]=df.ts_code.map(REVERSE)
    df["change"]=pd.to_numeric(df.change1)
    df["pct_chg"]=100*df.change/pd.to_numeric(df.pre_settle)
    df[FIELDS]=df[FIELDS].apply(pd.to_numeric)
    ok=(np.isfinite(df[[k for k in FIELDS if k!="oi_chg"]]).all(axis=1)
        & (df.oi_chg.isna()|np.isfinite(df.oi_chg))
        & df[["vol","amount","oi"]].ge(0).all(axis=1)
        & df[["low","settle","pre_settle"]].astype(float).gt(0).all(axis=1)
        & (df.high>=df[["open","close","low"]].max(axis=1))
        & (df.low<=df[["open","close","high"]].min(axis=1))
        & np.isclose(df.close-df.pre_settle.astype(float),df.change,atol=.0001))
    return df.loc[ok,KEY+FIELDS].sort_values(KEY)


def archive(path):
    d=pd.read_csv(path,dtype={"trade_date":str})
    if (d.duplicated(KEY).any() or not d.ts_code.isin(MAP).all()
            or not d.trade_date.str.fullmatch("[0-9]{8}").all()
            or not np.isfinite(d[["close","settle","oi","vol"]]).all().all()):
        raise ValueError("bad Pro archive")
    return d


def view(root,source="auto"):
    m=root/"market"
    frames=[]
    if source in ("auto","tushare") and (m/FILE).is_file():
        frames.append(archive(m/FILE).assign(source="tushare"))
    if source in ("auto","sw"):
        sw=pd.read_csv(m/"sw_futures_daily.csv",dtype={"trade_date":str})
        if sw.duplicated(KEY).any():
            raise ValueError("SW duplicate")
        frames.append(sw.assign(source="sw"))
    if not frames:
        raise ValueError("no futures data")
    combined=pd.concat(frames,ignore_index=True).drop_duplicates(KEY,keep="first")
    combined["contract"]=combined.ts_code.map(MAP)
    return combined.sort_values(["trade_date","ts_code"])


def update(root,due,provider=None):
    from fmdata.vendor_usage import count
    import os
    path=root/"market"/FILE
    with locked(path):
        current=view(root)
        last=current.groupby("ts_code").trade_date.max().to_dict()
        if set(last)!=set(MAP):
            raise ValueError("futures inventory incomplete")
        if min(last.values())>=due:
            return 0
        dates=check_days(min(last.values()),due)
        if not dates or dates[-1]!=due or len(dates)>7:
            raise ValueError("futures gap requires review")
        if provider is None:
            import tushare as ts
            provider=ts.pro_api(os.environ["TUSHARE_TOKEN"],timeout=20)
        old=archive(path)
        n=0
        for day in dates[1:]:
            need={c for c,t in last.items() if t<day and day not in set(current.loc[current.ts_code==c,"trade_date"])}
            if not need:
                continue
            count("ts","fut_daily")
            new=normalize(provider.fut_daily(trade_date=day),day)
            new=new[new.ts_code.isin(need)]
            if not new.empty:
                old=pd.concat([old,new],ignore_index=True).sort_values(KEY)
                if old.duplicated(KEY).any():
                    raise ValueError("overlapping futures batch")
                save_csv(path,old)
                n+=len(new)
            if set(new.ts_code)!=need:
                break
        return n
