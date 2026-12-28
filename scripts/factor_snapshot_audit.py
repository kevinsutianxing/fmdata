"""Read-only checks. Only the aggregate drift state is updated."""
import os,sys,json,contextlib,io,datetime,runpy
from pathlib import Path
from zoneinfo import ZoneInfo
import pandas as pd
import numpy as np
import pyarrow.parquet as pq
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from fmdata.factor_snapshot import ts_snapshot,calendar_days
from materialize_v7_pit_factors import cross_section_universe,load_pit_universes

class SnapshotError(RuntimeError):pass

def require(ok,label):
    if not ok: raise SnapshotError(label)

def check_files(root):
    names=set((root.parent/'ts_factor_names_all.txt').read_text().splitlines())
    require(len(names)>=459,"TS inventory shrank")
    for sub in ['ts202_parquet','midmonth/ts202_midmonth_parquet']:
        folder=root/sub
        manifest=json.loads((folder/'manifest.json').read_text())['factors']
        require(set(manifest)==names,"TS manifest")
        for n in sorted(names):
            files={p.name for p in (folder/n).glob('*.parquet')}
            require(files and files==set(manifest[n]['files']),"TS file list")
            if "midmonth" in sub:
                import pyarrow.compute as pc
                dates=set()
                for f in files:
                    dates.update(pc.unique(pq.read_table(folder/n/f,columns=["trade_date"],use_threads=False)["trade_date"]).to_pylist())
                if n==sorted(names)[0]: expected=dates
                require(len(dates)>=108 and dates==expected,"TS M15 anchor gap")
    check_mid(root)
    for label in ['pit_v7','pit_v8']:
        path=root/label;man=json.loads((path/'manifest.json').read_text())
        cov=pd.read_csv(path/'coverage.csv')
        require(not cov.duplicated(['factor','trade_date']).any(),"duplicate coverage")
        if label=='pit_v7':
            require(bool(man.get("release")),"lost release")
        for t in sorted(cov.trade_date.unique())[-2:]:
            with contextlib.redirect_stdout(io.StringIO()):
                codes,sm,_,lg=load_pit_universes([str(t)])
            ok=set(codes[str(t)])
            require(len(sm[str(t)])==300 and len(lg[str(t)])==1800,"CSI universe")
            for ent in man['factors']:
                f=ent['factor']
                z=pd.read_parquet(path/(f+'.parquet'),filters=[('trade_date','=',int(t))])
                c=cov[(cov.factor==f)&(cov.trade_date==t)]
                require(len(c)==1 and len(z)==int(c.n_universe.iloc[0]) and z.value.notna().sum()==int(c.n_valid.iloc[0]),"coverage")
                require(len(z)>3000 and z.ts_code.is_unique and set(z.ts_code)<=ok and not np.isinf(z.value).any(),"invalid PIT cross section")
    sl=pd.read_csv(root.parent/'reference/stock_list.csv',dtype=str).set_index('ts_code').list_date
    for stem in ['sw_raw_monthend_v2','sw_neutral_monthend','sw_chip_monthend_v2']:
        sub=pd.read_parquet(root/(stem+'.parquet'),columns=['date','ts_code'])
        sub.date=sub.date.astype(str).str.replace('-','',regex=False).str[:6]
        for ym in sorted(sub.date.unique())[-3:]:
            td=max(calendar_days(root,ym))
            rows=sub[sub.date==ym]
            missing=set(sl[sl<=td].index)-set(rows.ts_code)
            require(rows.ts_code.is_unique,"duplicate SW snapshot")
            if stem.startswith('sw_chip'):
                if missing:print("SW chip",ym,"unavailable",len(missing))
                if ym in ("202609","202610","202611") and missing:
                    rec=json.loads((root/"midmonth"/"chip_review.json").read_text())
                    require(len(missing)<=rec["month_end_counts"][ym] and datetime.date.today().isoformat()<rec["review_due"],"month-end chip review due")
                require(all(sl[c]>=(pd.Timestamp(td)-pd.Timedelta(days=125)).strftime("%Y%m%d") for c in missing),"mature chip gap")
            else:require(not missing,"SW listed names missing")
    return sorted(names)

def check_mid(root):
    from materialize_v7_pit_factors import GF_ROOT
    e=pd.read_parquet(GF_ROOT/"idx_member_event/snapshot/part-current.parquet",
        columns=["ticker_id","bench_id","active_from","active_to"])
    e=e[e.bench_id.isin(["000300.SH","000905.SH","000852.SH"])].copy()
    e["start"]=pd.to_datetime(e.active_from).dt.strftime("%Y%m%d")
    e["end"]=pd.to_datetime(e.active_to).dt.strftime("%Y%m%d").fillna("99999999")
    for stem in ["raw","chip"]:
        df=pd.read_parquet(root/"midmonth"/("sw_"+stem+"_midmonth_v2.parquet"),columns=["date","ts_code"])
        require(not df.duplicated(["date","ts_code"]).any(),"SW mid duplicates")
        for date,sub in df.groupby("date"):
            td=str(date).replace("-","")
            act=e[(e.start<=td)&(e.end>=td)]
            missing=set(act.ticker_id)-set(sub.ts_code)
            require(act.ticker_id.nunique()==1800,"invalid historical members")
            if missing:
                import hashlib
                record=json.loads((root/"midmonth"/"chip_review.json").read_text())
                require(stem=="chip" and record["exceptions"].get(td)==hashlib.sha256(",".join(sorted(missing)).encode()).hexdigest(),"new missing SW members")
                if datetime.date.today().isoformat()>=record["review_due"]:
                    raise SnapshotError("historical SW chip review due")
                print("SW chip",td,"under review",len(missing))


def cross_check(root):
    import tempfile
    from fmdata.factor_store import FactorStore
    fs=FactorStore(root=str(root))
    query=runpy.run_path(str(ROOT/"store/scripts/factor_query.py"))["run_query"]
    def latest(name):
        return str(pd.read_csv(root/name/"coverage.csv").trade_date.max())
    m=latest("pit_v8")
    mid=str(pd.read_csv(root/"midmonth/midmonth_dates.csv").trade_date.max())
    with tempfile.TemporaryDirectory() as d:
        for fid,td in [("ts.MACD",mid),("sw2.BP",m[:6]),("cons.rating_rev_1m",m[:6]),
                       ("pit.shareholder_yield_gov",latest("pit_v7")),("pit_v8.daily_seq_1800_reserve",m)]:
            with contextlib.redirect_stdout(io.StringIO()),contextlib.redirect_stderr(io.StringIO()):
                try:
                    query(fid,td,store_dir=root.parent,out_csv=Path(d)/"result.csv",lock_path=Path(d)/"lock")
                except SystemExit as e:
                    raise SnapshotError("query failed "+fid) from e
            x=pd.read_csv(Path(d)/"result.csv",float_precision="round_trip").set_index("ts_code").factor_value.sort_index()
            y=fs.cross_section_any(fid,td).set_index("ts_code").value.sort_index()
            require(x.index.equals(y.index) and np.allclose(x,y,equal_nan=True,rtol=1e-10,atol=1e-12),"SDK/API mismatch "+fid)


def compare(x,y):
    common=x.index.intersection(y.index)
    a=x.loc[common];b=y.loc[common]
    rank=(a.rank(pct=True)-b.rank(pct=True)).abs()
    return dict(rank_jumps=int((rank>.10).sum()),local=len(x),remote=len(y),missing=len(x.index.difference(y.index)),
                added=len(y.index.difference(x.index)),overlap=len(common),
                changed=int((~np.isclose(a,b,rtol=1e-6,atol=1e-8)).sum()),flips=int(((a*b)<0).sum()))

def monitor(root,state,names):
    import tushare as ts
    env=runpy.run_path(str(ROOT/'scripts/watch_upstream_factor_catalogs.py'))['load_env']()
    pro=ts.pro_api(env['TUSHARE_TOKEN'],timeout=12)
    prev=json.loads(state.read_text()) if state.exists() else {}
    today=datetime.datetime.now(ZoneInfo("Asia/Shanghai")).date()
    m=json.loads((root/'ts202_parquet/manifest.json').read_text())['factors']
    d=str(m['MACD']['max_date'])
    probe=names[today.toordinal()%len(names)]
    new={};issues=[]
    for name,td in dict.fromkeys([(n,t) for n in ['MACD','ar_ap_to_revenue'] for t in [d,'20261030']]+[(probe,d)]):
        key=name+'@'+td
        try:
            x=ts_snapshot(root,name,td).set_index('ts_code').factor_value.dropna()
            with contextlib.redirect_stdout(io.StringIO()),contextlib.redirect_stderr(io.StringIO()):
                from fmdata.vendor_usage import count
                count("ts","factor_value_review")
                raw=pro.factor_value(factor_name=name,trade_date=td)
            require(len(raw)>0 and raw.ts_code.is_unique and raw.trade_date.astype(str).eq(td).all() and raw.factor_name.eq(name).all(),"bad live observation")
            y=pd.to_numeric(raw.set_index('ts_code').factor_value,errors="raise").dropna()
            require(np.isfinite(y).all() and len(y)>0,"nonfinite live")
            z=compare(x,y)
        except Exception:
            issues.append(key+" 上游采样失败，本地冻结值未改")
            continue
        old=prev.get(key,{})
        new[key]=z
        severity=lambda a: a.get("missing",0)+a.get("added",0)+a.get("flips",0)+a.get("rank_jumps",0)
        if (not old and (severity(z)>len(x)*.01 or z["changed"]>len(x)*.1)) or (old and
                (severity(z)>severity(old)+max(3,len(x)*.005) or z["changed"]>old["changed"]+len(x)*.05)):
            issues.append(f"{key} 上游修订，冻结{len(x)}，实时{len(y)}，缺{z['missing']}，变号{z['flips']}，排名变动超10个百分点{z['rank_jumps']}，不覆盖历史")
        if old and severity(old) and not severity(z):print(key,"已恢复")
    if new:
        state.parent.mkdir(exist_ok=True,parents=True)
        tmp=state.with_suffix('.tmp.'+str(os.getpid()))
        tmp.write_text(json.dumps(dict(list({**prev,**new}.items())[-800:]),sort_keys=False))
        tmp.replace(state)
    if issues:
        print("【需处理】"+"；".join(issues))
        return 1
    print("Factor snapshots OK",len(names),"live samples",len(new))
    return 0

if __name__=="__main__":
    try:
        root=ROOT/'store/factors'
        names=check_files(root)
        cross_check(root)
        sys.exit(monitor(root,Path.home()/'.local/state/fmguard/factor-revisions.json',names))
    except Exception as exc:
        print("【需处理】因子库快照核查异常",str(exc) if isinstance(exc,SnapshotError) else type(exc).__name__, "line",exc.__traceback__.tb_lineno)
        sys.exit(1)
