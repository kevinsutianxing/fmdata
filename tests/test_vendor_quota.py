import datetime as dt
from pathlib import Path
from types import SimpleNamespace
import pytest
import pandas as pd
from scripts import cjpy_backfill_all_a as cj, htsc_delivery as h, fetch_htsc_mcp as ht
from scripts import fetch_sw_sentiment as sent
from fmdata import pro_indices as pi
from fmdata.vendor_usage import count, LimitReached, CN


@pytest.fixture(autouse=True)
def ledger(tmp_path,monkeypatch):
    monkeypatch.setattr(cj, "cjpy", SimpleNamespace(get_factor_data=None))
    monkeypatch.setenv("FMDATA_USAGE_DB",str(tmp_path/"usage.db"))


@pytest.mark.parametrize("err",["HTTP 429","Session access count limit","timeout","connection lost","HTTP 503","HTTP 403","无权限","gateway"])
def test_no_batch_explosion(err,monkeypatch):
    calls=[]
    def fail(**kw):
        calls.append(1)
        raise RuntimeError(err)
    monkeypatch.setattr(cj.cjpy,"get_factor_data",fail)
    with pytest.raises(RuntimeError):
        cj.fetch_resilient(["A","B","C","D"],"20261130",["PETTM"])
    assert len(calls)==1


def test_cj_resume_exact_batch(tmp_path,monkeypatch):
    calls=[]
    monkeypatch.setattr(cj,"CKPT_DIR",tmp_path)
    def get(code,date,factors):
        calls.append(date)
        return pd.DataFrame({"代码":code,"PETTM":[1.0]*len(code)})
    monkeypatch.setattr(cj.cjpy,"get_factor_data",get)
    for td in ["20261130","20261130","20261030"]:
        assert len(cj.batch(["000001.SZ","000002.SZ"],td,["PETTM"]))==2
    assert calls==["20261130","20261030"]
    with pytest.raises(ValueError):
        cj.batch(["000001.SZ"],"20261130",["PETTM","other"])


def test_counter():
    count("sw","x")
    count("sw","x",limited=True)
    with pytest.raises(LimitReached):
        count("sw","x")
    count("sw","y")


def test_hua_incremental_no_repeat(tmp_path,monkeypatch):
    monkeypatch.setattr(ht,"STORE",tmp_path)
    name="htsc_market_emotion"
    monkeypatch.setattr(h,"SOURCES",{name:"emotion"})
    path=tmp_path/(name+".csv")
    path.write_text("date,value,unit\n2026-12-21,1,%\n")
    calls=[]
    def call(tool,args):
        calls.append(tool)
        return "| 2026-12-21 | 99 |\n| 2026-12-22 | 6 |"
    api=SimpleNamespace(call=call)
    assert h.daily(ht,api,dt.date(2026,12,29))==0
    assert calls==["get_market_emotion"]
    assert pd.read_csv(path).value.tolist()==[1,6]
    assert h.daily(ht,api,dt.date(2026,12,30))==0
    assert len(calls)==2


def test_only_missing_day(tmp_path):
    file=tmp_path/"sw_market_sentiment.parquet"
    pd.DataFrame(dict(code=['ALLA','ALLA'],trade_date=['2026-12-09','2026-12-11'],n=[1,2])).to_parquet(file)
    calls=[]
    def call(tool,args,timeout):
        calls.append((args["start"],args["end"]))
        return {"data":[dict(CODE='ALLA',TRADE_DATE='20261210',n=3)]}
    assert sent.run(table_key="market_sentiment",out_dir=tmp_path,cli=SimpleNamespace(call=call),
        now_cst=dt.datetime(2026,12,13,20,30,tzinfo=CN),expected_latest="2026-12-11")==0
    assert calls==[("20261210","20261210")]
    assert pd.read_parquet(file).n.tolist()==[1,3,2]


def test_primary_updates_once(tmp_path):
    m=tmp_path/"market"
    m.mkdir()
    def bar(day,price=100):
        return dict(trade_date=day,ts_code="SPX",open=price,high=price,low=price,close=price)
    path=m/(pi.FILE+'.csv')
    pd.DataFrame([bar("20261223")]).to_csv(path,index=False)
    calls=[]
    def fetch(**kw):
        calls.append(1)
        return pd.DataFrame([bar("20261223"),bar("20261224")])
    api=SimpleNamespace(index_global=fetch)
    assert pi.update(tmp_path,"SPX","20261224",api)
    assert not pi.update(tmp_path,"SPX","20261224",api)
    assert len(calls)==1
    before=path.read_bytes()
    api.index_global=lambda **kw:pd.DataFrame([bar("20261224",200),bar("20261228")])
    with pytest.raises(ValueError):
        pi.update(tmp_path,"SPX","20261228",api)
    assert path.read_bytes()==before


def test_futures_single_daily_batch(tmp_path):
    from fmdata.pro_futures import MAP, FILE, normalize, update, view
    def batch(day):
        return pd.DataFrame([dict(ts_code=c,trade_date=day,open=10,high=12,low=9,close=11,
            settle=10,vol=999,amount=888,oi=2,oi_chg=1,pre_settle=10,change1=1)
            for c in MAP.values()])
    m=tmp_path/'market'
    m.mkdir()
    old=normalize(batch("20261225"))
    for name in [FILE,"sw_futures_daily.csv"]:
        old.to_csv(m/name,index=False)
    calls=[]
    def pro(**kw):
        calls.append(kw)
        return batch(kw["trade_date"])
    api=SimpleNamespace(fut_daily=pro)
    assert update(tmp_path,"20261228",api)==16
    assert update(tmp_path,"20261228",api)==0
    assert calls==[dict(trade_date="20261228")]
    assert len(view(tmp_path,'sw'))==16
    assert len(view(tmp_path))==32
    assert set(view(tmp_path).pct_chg)=={10.0}
    assert MAP['TL0.CFX']=='TL0.CFX'


def test_partial_futures_fall_back_only_failed(tmp_path):
    from fmdata.pro_futures import MAP, FILE, normalize
    from scripts.vendor_jobs import futures
    m=tmp_path/'market'
    m.mkdir()
    raw=pd.DataFrame([dict(ts_code=c,trade_date='20261225',open=10,high=12,low=9,close=11,
            settle=10,vol=999,amount=888,oi=2,oi_chg=1,pre_settle=10,change1=1)
            for c in MAP.values()])
    for name in [FILE,"sw_futures_daily.csv"]:
        normalize(raw).to_csv(m/name,index=False)
    raw.trade_date='20261228'
    raw.loc[raw.ts_code=="AU.SHF","high"]=1
    need=set()
    _,bad=futures(tmp_path,dt.datetime(2026,12,28,20,tzinfo=CN),
                  SimpleNamespace(fut_daily=lambda **kw:raw),need.update)
    assert bad and need=={'黄金'}


def test_serialization_noise_is_not_a_revision():
    x=pd.DataFrame({"a":[0.31,0.4,None,1e-17,None]})
    y=pd.DataFrame({"a":[0.31+9e-16,0.4001,0.0,-1e-17,None]})
    assert sent.revised_rows(x,y).tolist()==[False,True,True,True,False]


def test_pro_bootstrap_skips_existing_files(tmp_path):
    from scripts.bootstrap_pro_markets import bootstrap, fut, idx

    market = tmp_path / "market"
    market.mkdir()
    paths = [market / (idx.FILE + ".csv"), market / fut.FILE]
    for path in paths:
        path.write_bytes(b"unchanged")
    bootstrap(tmp_path, None, dt.datetime.now(CN))
    assert all(path.read_bytes() == b"unchanged" for path in paths)


def test_bootstrap_rejects_conflicts_and_short_overlap():
    from scripts.bootstrap_pro_markets import verify

    days = pd.bdate_range("2020-01-02", periods=201).strftime("%Y%m%d")
    sample = pd.DataFrame(dict(ts_code="A", trade_date=days, close=10.0))
    args = ("A", days[0], days[-1], ["close"])
    verify(sample, sample, *args)
    for ref in (sample.iloc[:199], sample.assign(close=11.0), pd.concat([sample, sample])):
        with pytest.raises(ValueError):
            verify(sample, ref, *args)
