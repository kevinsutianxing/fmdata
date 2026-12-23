import pandas as pd
import pytest
from fmdata import live_metadata as live, lpr
from fmdata.freshness import policy

def test_metadata(tmp_path,monkeypatch):
    path = tmp_path/'data.csv'
    path.write_text('name,value\n"a\nb",1\n')
    row = dict(rows=0, exists=False)
    live.observe(row,path)
    assert row['rows']==1 and row['exists']
    path.write_text('name,value\na,1\nb,2\n')
    monkeypatch.setattr(live,"INLINE_BYTES",1)
    live.observe(row,path)
    assert row['rows'] is None and row['rows_status']=='pending'
    live.observe(row,path,full=True)
    assert row['rows']==2
    live.observe(row,None)
    assert not row['exists'] and row['rows']==0

def test_lpr():
    a=pd.DataFrame({'date':[20240101,20240201,20240301],'1y':[2]*3,'5y':[3]*3})
    b=pd.DataFrame([['2024-0%d-01'%i,2,3] for i in range(1,5)],columns=lpr.COLUMNS)
    new=lpr.extend(b.iloc[:-1],b)
    out=lpr.combine(a,new)
    assert out.date.max()==20240401 and len(a)==3 and len(out)==4
    assert out.attrs['provenance']['supplemented_dates']==['20240401']
    b.iloc[0,1]=8
    with pytest.raises(ValueError):lpr.combine(a,b)
    with pytest.raises(ValueError):lpr.extend(new,b.iloc[:-1])

def test_dates():
    assert policy("performance_express","daily")[0]=='event'
    assert policy("macro_fai","daily")[0]=='monthly'
    assert policy("fmp_us_statements","weekly")[1]=='filing_date'
    assert policy("crude_oil_wti","daily")[0]=='daily'


def test_bad_rows(tmp_path):
    from scripts.verified_health import verify
    p=tmp_path/'data.csv'
    p.write_text('ts_code,x\nA,1\nA,inf\n')
    assert verify(p,('ts_code',),('x',))[0]=={'duplicate':1,'infinite':1}
    assert verify(p,('ts_code',),('y',))[0]=={'missing_column':1}


def test_live_metadata_for_archived_ticker(tmp_path,monkeypatch):
    from fmdata.server import _live_path
    f=tmp_path/'fundamentals/stock_fina'
    f.mkdir(parents=True)
    old=f/'fina_20240930.csv'
    old.write_text("code\nA\n")
    assert _live_path('stock_fina',{},tmp_path)==old
    (f/'fina_20241231.csv').symlink_to('/etc/hosts')
    assert _live_path('stock_fina',{},tmp_path) is None


def test_qdii_uses_observation_date(tmp_path):
    from scripts.verified_health import KEYS,verify
    p=tmp_path/'fund.csv'
    p.write_text('data_date,基金代码\n2025-12-12,999999.OF\n2025-12-13,000001.OF\n')
    assert verify(p,KEYS['soochow_qdii_status'],())==({},'2025-12-13')


def test_real_observation_date(tmp_path):
    p=tmp_path/'events.csv'
    p.write_text('period_end,filing_date,period\n2024-01-31,2024-02-20,Q1\n2024-03-31,2024-04-25,Q2\n')
    ds={}
    live.observe(ds,p,name='fmp_us_statements')
    assert ds['observation_range']==['2024-02-20','2024-04-25']


def test_no_duplicate_alarms(tmp_path,monkeypatch):
    from scripts import verified_health as v
    from types import SimpleNamespace
    calls=[]
    monkeypatch.setattr(v,'STATE',tmp_path)
    monkeypatch.setattr(v.subprocess,'run',lambda cmd,**kw:calls.append(cmd) or SimpleNamespace(returncode=0))
    for when in (101,111,120):
        v.publish(dict(at=when,issues={'duplicate':1} if when < 120 else {}))
    assert len(calls)==2 and calls[0][-1]=='warning' and calls[1][-1]=='info'
