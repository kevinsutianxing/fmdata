from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path

import pandas as pd
import pytest
from fastapi import HTTPException
from fmdata import sw_budget as budget, sw_delivery as sw, index_daily as ix
from fmdata.recipe_fetcher import _SwMcpClient
from scripts.sw_mkt_refresh import report, next_run

now = datetime(2026,12,28,21,45,tzinfo=budget.CN)
tool = "get_index_daily"


def test_reservations(tmp_path):
    path=tmp_path/"ledger"
    with pytest.raises(budget.SWLimit):
        budget.account(tool,True,path=path,now=now.replace(hour=4))
    def spend(_):
        try:
            budget.account(tool,True,path=path,now=now)
            return True
        except budget.SWLimit:
            return False
    with ThreadPoolExecutor(8) as ex:
        assert sum(ex.map(spend,range(25)))==20
    for i in range(80):
        budget.account(tool,path=path,now=now)
    with pytest.raises(budget.SWLimit,match="local_limit"):
        budget.account(tool,path=path,now=now)
    budget.account(tool,path=path,now=now+timedelta(days=1))
    assert json.loads(path.read_text())["used"]==1


def test_history_reserve(tmp_path):
    path=tmp_path/"ledger"
    for _ in range(56):
        budget.account(tool,path=path,now=now)
    with pytest.raises(budget.SWLimit,match="history_reserved"):
        budget.account(tool,True,path=path,now=now)
    budget.account(tool,path=path,now=now)


def test_live_transport_block(tmp_path,monkeypatch):
    import fmdata.config as config
    monkeypatch.setattr(config,'FMDATA_DIR',tmp_path)
    cli=_SwMcpClient("unused","unused")
    cli._session="mock"
    calls=[]
    def fake(*args):
        calls.append(1)
        return {"result":{"content":[{"type":"text","text":'{"error":"访问频率超限(100次/天)"}'}]}}
    monkeypatch.setattr(cli,'_post',fake)
    for _ in range(2):
        with pytest.raises(budget.SWLimit,match="daily_quota"):
            cli.call(tool,{})
    assert len(calls)==1


def bar(code,day,value=10):
    return dict(ts_code=code,trade_date=day,open=value,high=value,low=value,close=value)


@pytest.mark.parametrize('mode', ['quota','conflict','missing','wrong_code','dup','transient'])
def test_isolated_publish(tmp_path,mode):
    path=tmp_path/'idx.csv'
    codes=['000905.SH','000852.SH','HSI']
    old=[bar(c,'20261224') for c in codes]
    pd.DataFrame(old).to_csv(path,index=False)
    recipe=dict(name='sw_index_daily',fetch=dict(func='index_daily',params=dict(
        indices=[dict(ts_code=c,start='20261224') for c in codes])))
    calls=[]
    class Fake:
        def call(self,name,args,t):
            c=args['ts_code']
            calls.append(c)
            data=[bar(c,'20261224'),bar(c,'20261228')]
            if c==codes[1]:
                if mode=='quota': return {'error':'超过访问频率限制(100次/天)'}
                if mode=='conflict': data[0]['close']=99
                if mode=='missing': data=data[1:]
                if mode=='wrong_code': data[0]['ts_code']='N225'
                if mode=='dup': data.append(data[0])
                if mode=='transient': raise TimeoutError()
            return dict(data=data)
    result=sw.refresh(Fake(),recipe,path,now=now)
    assert result['status']=='error' and result['latest'][codes[0]]=='20261228'
    assert result['latest'][codes[1]]=='20261224'
    assert len(sw.read(path)) == (4 if mode=='quota' else 5)
    assert len(calls)==(2 if mode=='quota' else 3)
    assert '中证1000' in report('sw_index_daily',result)
    if mode=='quota':
        assert "100次/天" in report('sw_index_daily',result)
        assert result["http_status"]==429
    assert next_run(now)=='12-29 07:37'


def test_index_query(tmp_path):
    m=tmp_path/'market'
    m.mkdir()
    swpath=m/'sw_index_daily.csv'
    other=m/'index_global_monitor_em.csv'
    pd.DataFrame([bar("HSI","20261224")]).to_csv(swpath,index=False)
    df=pd.DataFrame([bar('HSI','20261224'),bar('HSI','20261228'),bar('HSI','20261229')])
    df["source"]="westock_kline"
    df.to_csv(other,index=False)
    def get(**kw):
        return ix.query(tmp_path,'HSI',now=now,**kw)[1]
    assert get()['source']=='westock_kline' and get()['latest']=='20261228'
    assert get(source='sw')['stale'] and get(source='sw')['latest']=='20261224'
    assert get(end_date='20261224')['dataset']=='index_global_monitor_em'
    assert get(source='sw',end_date='20261224')['dataset']==ix.SW
    assert ix.query(tmp_path,'HSI',now=now.replace(hour=9))[1]['latest']=='20261224'
    df.loc[0,'close']=12
    df.to_csv(other,index=False)
    with pytest.raises(HTTPException) as err:
        get()
    assert err.value.status_code==409
    pd.concat([df,df]).to_csv(other,index=False)
    assert get()['stale'] and get()['candidates']['index_global_monitor_em']=='invalid'
    with pytest.raises(HTTPException):
        get(source='csi500_index_daily')
    with pytest.raises(HTTPException):
        get(start_date='20261229',end_date='20261225')


def test_routing():
    assert ix.intent('中证500最新收盘价')==dict(index='000905.SH',source='auto')
    assert ix.intent('申万恒生指数日线')==dict(index='HSI',source='sw')
    assert not ix.intent('中证500成分股')
    assert not ix.intent('纳斯达克100指数')


def test_cron_only_current_run(tmp_path):
    import os, subprocess
    shell=Path(__file__).resolve().parents[1]/"scripts"/"sw_mkt_cron.sh"
    local=tmp_path/"wrapper.sh"
    local.write_bytes(shell.read_bytes())
    mock=tmp_path/".openclaw/scripts/send_feishu_alert.sh"
    mock.parent.mkdir(parents=True)
    mock.write_text('#!/bin/sh\necho "$1 $2" > "$HOME/out"\n')
    mock.chmod(0o700)
    env=dict(os.environ,HOME=str(tmp_path))
    def run(line,rc):
        (tmp_path/'sw_mkt_refresh.py').write_text(f"print({line!r})\nraise SystemExit({rc})\n")
        return subprocess.run(["/bin/sh",local],env=env,capture_output=True).returncode
    assert run('2026-12-09 07:37:01 OK both',0)==0
    assert not (tmp_path/'out').exists()
    assert run('2026-12-28 19:39:06 指数日限额',1)==1
    out=(tmp_path/'out').read_text()
    assert '指数日限额' in out and '12-09' not in out and '月度' not in out
    assert run("mock unexpected failure",2)==2
    assert "mock" not in (tmp_path/'out').read_text()
