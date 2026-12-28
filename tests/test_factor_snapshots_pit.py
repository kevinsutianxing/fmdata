"""Regression tests for factor versions, dates and universes."""
import os
import json
from pathlib import Path
import runpy
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def lib(tmp_path):
    from fmdata.factor_store import FactorStore
    q = runpy.run_path(str(ROOT/"store/scripts/factor_query.py"))
    f = tmp_path/"factors"
    def put(name, entries):
        dest = f/name
        dest.parent.mkdir(exist_ok=True, parents=True)
        pd.DataFrame(entries).to_parquet(dest,index=False)
    for k,td,value in [("ts202_parquet",20261030,2),("midmonth/ts202_midmonth_parquet",20261015,1)]:
        put(k+"/MACD/base.parquet", [dict(ts_code="A",trade_date=td,factor_value=value)])
    put("midmonth/sw_raw_midmonth_v2.parquet",[dict(ts_code="A",date="2026-10-15",BP=3.)])
    put("sw_raw_monthend_v2.parquet",[dict(ts_code="A",date="2026-10-31",BP=4.)])
    put("../csi1800_data/cjpy70/PETTM.parquet",[dict(ym="202610",ts_code="A",value=5.)])
    (tmp_path/"market").mkdir()
    (tmp_path/"market/a_trade_calendar.csv").write_text("cal_date,is_open\n20261015,1\n20261030,1\n20261031,0\n")
    def call(fid,td):
        return q["run_query"](fid,td,store_dir=tmp_path,out_csv=tmp_path/"q.csv",lock_path=tmp_path/"q.lock")
    return FactorStore(root=str(f)),call


@pytest.mark.parametrize("fid,td,expected",[
    ("ts.MACD","202610",2), ("ts.MACD","2026-10-M15",1), ("ts.MACD","20261015",1),
    ("ts.MACD","20261030",2), ("ts.MACD","20261031",2), ("sw2.BP","20261030",4),
    ("sw2.BP","2026-10-M15",3), ("sw2.BP","20261015",3), ("cjpy.PETTM","202610",5)])
def test_same_snapshot(lib,fid,td,expected):
    fs,q=lib
    x=fs.cross_section_any(fid,td)
    y=q(fid,td)
    assert x.value.tolist()==y.factor_value.tolist()==[expected]
    assert x.ts_code.tolist()==y.ts_code.tolist()


@pytest.mark.parametrize("fid,td",[
    ("sw.BP","202610"), ("ts.MACD","20261012"), ("sw2.BP","20261012"),
    ("cjpy.PETTM","20261012"), ("cjpy_live.PETTM","20991231"),
    ("ts_live.MACD","20991231"), ("ts.MACD","2026-09-M15")])
def test_no_silent_fallback(lib,fid,td):
    fs,q=lib
    with pytest.raises(SystemExit):
        q(fid,td)
    if "_live." not in fid:
        with pytest.raises((ValueError,KeyError)):
            fs.cross_section_any(fid,td)


def test_anchor_cutoff(tmp_path,monkeypatch):
    v=runpy.run_path(str(ROOT/"scripts/materialize_v7_pit_factors.py"))
    p=tmp_path/"eq_quote_daily/period=2026-11/part-1.parquet"
    p.parent.mkdir(parents=True)
    pd.DataFrame(dict(mark_day=pd.to_datetime(["2026-11-13","2026-11-16"]),ticker_id=["A","B"])).to_parquet(p)
    fun=v["cross_section_universe"]
    monkeypatch.setitem(fun.__globals__,"GF_ROOT",tmp_path)
    assert fun("20261113")==["A"]
    assert fun("20261130")==["A","B"]



def test_missing_month_in_calendar_rejected(monkeypatch):
    import ast
    from datetime import datetime
    tree = ast.parse((ROOT/"scripts/ts202_materialize_free.py").read_text())
    f=next(n for n in tree.body if getattr(n,"name",None)=="resolve_month_ends")
    ns=dict(datetime=datetime,MONTH_ENDS=["20261030"],pd=pd)
    exec(compile(ast.Module(body=[f],type_ignores=[]),"<calendar>","exec"),ns)
    class Provider:
        def trade_cal(self,**kwargs):
            return pd.DataFrame({"cal_date":["20261130"]})
    with pytest.raises(RuntimeError,match="incomplete month"):
        ns["resolve_month_ends"](Provider(),"20270105")


def test_returns_and_aliases(lib):
    fs,_=lib
    pd.DataFrame(dict(ts_code=["A"],ym=["2026-10"],trade_date=["20261030"],pct_chg=[0.5])).to_csv(
        Path(fs.root)/"monthly_returns.csv",index=False)
    assert fs.returns("2026-10").iloc[0]==.5
    fs._catalog_cache=pd.DataFrame([dict(factor_id="sw2.CN_ASHARE_ML_VIT")])
    with pytest.raises(KeyError):
        fs.meta("sw.VIT量价")


@pytest.mark.parametrize("src",["rce","rce_asof","pit_v8"])
def test_refuse_delayed(lib,src):
    fs,_=lib
    with pytest.raises(PermissionError):
        fs.cross_section_any(src+".x","202610",allow_nonpit=False)


def test_cons_preserves_missing_and_precision(tmp_path):
    q=runpy.run_path(str(ROOT/"store/scripts/factor_query.py"))
    folder=tmp_path/"csi1800_data"
    folder.mkdir()
    vals=pd.Series([1.123456789,None],dtype="float32")
    pd.DataFrame(dict(ym=["202610"]*2,ts_code=["A","B"],rev=vals)).to_parquet(folder/"cons7_monthly_test.parquet")
    q["run_query"]("cons.rev","202610",store_dir=tmp_path,out_csv=tmp_path/"out.csv",lock_path=tmp_path/"lock")
    df=pd.read_csv(tmp_path/"out.csv",float_precision="round_trip")
    assert len(df)==2 and df.factor_value.isna().sum()==1 and df.factor_value.iloc[0]==float(vals.iloc[0])


def test_custom_consensus_does_not_read_live(tmp_path):
    from fmdata.factor_store import FactorStore
    fs=FactorStore(root=str(tmp_path/"factors"))
    with pytest.raises(FileNotFoundError):
        fs.cross_section_any("cons.rating_rev_1m","202610")


def test_forecast_year_rollover():
    import ast
    import numpy as np
    tree=ast.parse((ROOT/"scripts/cons7_monthly_refresh.py").read_text())
    methods=[f for f in tree.body if getattr(f,"name",None) in ("forecast_years","revision_same_year")]
    env=dict(np=np,pd=pd)
    exec(compile(ast.Module(body=methods,type_ignores=[]),"<revision>","exec"),env)
    def snap(y,v):
        row={"SECUCODE":"A"}
        for i in range(1,5):
            row.update({f"YEAR{i}":y+i,f"EPS{i}":v*i,f"YEAR_MARK{i}":"E"})
        return pd.DataFrame([row])
    rev=env["revision_same_year"]
    assert rev(snap(2026,2),snap(2025,1))[0].iloc[0]==0
    assert rev(snap(2031,2),snap(2025,1))[0].isna().all()
