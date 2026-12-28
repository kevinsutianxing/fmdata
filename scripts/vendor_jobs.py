"""Coordinate local calendars, primary quotes and source-labelled derived data."""
from pathlib import Path
import os,sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from fmdata.vendor_usage import count,check_days
import pandas as pd
import numpy as np


def indices(root, now, *, pro=None, fallback=None):
    from fmdata.index_daily import query, CODES
    from fmdata.pro_indices import update, CODES as foreign
    from fmdata.sw_delivery import target
    need=set()
    errors=set()
    added=[]
    for code in sorted(CODES):
        due=target(code,now)
        if code in foreign:
            try:
                # The other primary may already have delivered a verified close.
                _,observed=query(root,code,now=now)
                if observed["latest"]==due:
                    continue
            except Exception as exc:
                if getattr(exc,"status_code",None)==409:
                    errors.add(code)
                    continue
            try:
                if update(root,code,due,pro):
                    added.append(code)
            except Exception as exc:
                errors.add(code)
        try:
            _,m=query(root,code,now=now)
            if m['latest']<due:
                need.add(code)
        except Exception as exc:
            if getattr(exc,'status_code',None)==409:
                errors.add(code)
            else:
                need.add(code)
    if need:
        if fallback is None:
            from fmdata.recipe_fetcher import _SwMcpClient,SW_MCP_URL,SW_MCP_CODE
            from fmdata.sw_delivery import refresh
            from fmdata.registry import load_recipe, update_dataset_stats
            y=load_recipe("sw_index_daily")
            r=refresh(_SwMcpClient(SW_MCP_URL,SW_MCP_CODE),y,root/y["file"],now=now,only=need)
            if r["added"]:
                update_dataset_stats("sw_index_daily",rows=r["rows"])
        else:
            fallback(need)
    late=[]
    for code in sorted(CODES):
        try:
            _,m=query(root,code,now=now)
            if m["stale"] is not False:
                late.append(code+" "+m["latest"]+"→"+str(m["expected"]))
        except Exception:
            late.append(code+" 校验异常")
    line=f"指数已核验 {len(CODES)-len(late)}/{len(CODES)}，Pro 新增 {len(added)}，申万补取 {len(need)}"
    if errors:
        line+="，主源异常 "+",".join(sorted(errors))
    if late:
        line+="，未齐 "+"、".join(late)
    return line,bool(late)


def macro(root,stamp):
    """Recreate a separate, traceable snapshot after the futures close."""
    from fmdata.safe_io import locked, save_csv
    from fmdata.sw_delivery import target
    path=root/"data/sw/local_macro_snapshot.csv"
    due=target("000905.SH",stamp)
    from fmdata.pro_futures import view
    f=view(root)
    sh=pd.read_csv(root/"macro/shibor_on_hist.csv",dtype={"date":str}).rename(columns={"date":"trade_date","on":"close"})
    rows=[]
    for key,name in [("shibor","SHIBOR 隔夜"),("AU.SHF","黄金"),("SC.INE","原油"),("RB.SHF","螺纹钢"),("CU.SHF","铜")]:
        rate=key=="shibor"
        data=sh if rate else f[f.ts_code==name]
        a=data[data.trade_date<=due].sort_values("trade_date").tail(61)
        v=a.close.astype(float).to_numpy()
        if len(v)<61 or a.trade_date.iloc[-1]!=due or a.trade_date.duplicated().any() or not np.isfinite(v).all() or (not rate and (v<=0).any()):
            raise ValueError("incomplete local history")
        required=check_days(a.trade_date.iloc[0],due)
        if not required or (set(required)-set(a.trade_date)) or (not rate and list(a.trade_date)!=required):
            raise ValueError("local window gap")
        day=pd.Timestamp(due).date().isoformat()
        row=dict(data_date=day,series=key,name=name if rate else key,latest_date=day,latest=v[-1],
                 unit="%" if rate else "price",source="shibor_on_hist" if rate else "+".join(sorted(set(a.source))),
                 fetched_at=stamp.isoformat())
        for n in (5,20,60):
            row[f"chg_{n}d_bp" if rate else f"chg_{n}d"]=(v[-1]-v[-n-1])*100 if rate else v[-1]/v[-n-1]-1
        rows.append(row)
    path.parent.mkdir(parents=True,exist_ok=True)
    with locked(path):
        new=pd.DataFrame(rows)
        if path.exists():
            old=pd.read_csv(path)
            present=old.loc[old.data_date==day]
            if len(present)==5 and set(present.series)==set(new.series):
                return 0
            if len(present):
                raise ValueError("partial macro snapshot")
            new=pd.concat([old,new],ignore_index=True)
        save_csv(path,new)
    return 5

def futures(root,now,pro=None,fallback=None):
    from fmdata.sw_delivery import target,refresh
    from fmdata.pro_futures import update,view,MAP
    from fmdata.registry import load_recipe,update_dataset_stats
    due=target("000905.SH",now)
    try:
        n=update(root,due,pro)
    except Exception:
        n=0
    def missing():
        data=view(root)
        last=data.groupby("ts_code").trade_date.max().to_dict()
        return {code for code in MAP if last.get(code,"")!=due}
    need=missing()
    if need:
        if fallback is None:
            from fmdata.recipe_fetcher import _SwMcpClient,SW_MCP_URL,SW_MCP_CODE
            y=load_recipe("sw_futures_daily")
            r=refresh(_SwMcpClient(SW_MCP_URL,SW_MCP_CODE),y,root/y["file"],now=now,only=need)
            if r["added"]:
                update_dataset_stats("sw_futures_daily",rows=r["rows"])
        else:
            fallback(need)
    left=missing()
    line=f"期货截至 {due} 已齐 {len(MAP)-len(left)}/{len(MAP)}，Pro 新增 {n}，申万补取 {len(need)}"
    if left:
        line+="，未齐 "+",".join(sorted(left))
    return line,bool(left)
