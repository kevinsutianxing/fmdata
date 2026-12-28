import pandas as pd
import pytest
from fmdata import sw_delivery as sw


def bars(code="A", dates=("20261224","20261225")):
    return pd.DataFrame({"ts_code":code,"trade_date":list(dates),"close":1.0})


@pytest.mark.parametrize("kind", ["lost","changed","dup","badclose","foreign"])
def test_sw_preserve(kind):
    a=bars()
    if kind=="lost":
        with pytest.raises(ValueError):
            sw.merge(a,a,{"A","B"})
        return
    z=a.copy()
    if kind=="changed": z["close"]=1.2
    if kind=="dup": z=pd.concat([a,a])
    if kind=="badclose": z["close"]=float("nan")
    if kind=="foreign": z["ts_code"]="Z"
    with pytest.raises(ValueError):
        sw.merge(a,z,{"A"})


def test_sw_resume(tmp_path,monkeypatch):
    path=tmp_path/"test.csv"
    bars().to_csv(path,index=False)
    y=dict(name="sw_index_daily",fetch=dict(func="index_daily",params=dict(indices=[dict(ts_code="A",start="20260601")])))
    class Client:
        def call(self,*args):
            return {"data":bars(dates=pd.date_range("20260601","20261224",freq="B").strftime("%Y%m%d")).to_dict("records")}
    assert sw.resume(Client(),y,path,1)==0
    assert sw.resume(None,y,path,1)==0
    assert sw.read(path).trade_date.max()=="20261225"


def test_sw_quota():
    class Client:
        def call(self,*args): return {"error":"quota"}
    with pytest.raises(RuntimeError):
        sw.request(Client(),{"fetch":{"func":"index_daily"}},"A","20260101","20260131")
