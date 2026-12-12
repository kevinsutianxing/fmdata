import pandas as pd
import pytest
from fmdata import stock_research as sr
from store.scripts.fetch_sw_industry_pts import normalize


def sample():
    tree = pd.DataFrame({"index_code":list(range(31)), "industry_name":["x"]*31})
    data = pd.DataFrame({"ts_code":["000009.SZ"]*2, "in_date":["20120101","20130101"],
        "out_date":["20121231",None],"l1_name":["x"]*2,"l1_code":[1,2],
        "l2_name":["a","b"],"l2_code":["a","b"],"l3_code":["c","d"],
        "l3_name":["c","d"],"is_new":["N","Y"]})
    return data, tree


def test_history(monkeypatch):
    data, tree = sample()
    out = normalize(data, tree)
    assert len(out) == 2 and out.iloc[0].out_date == "20130101"
    out["stock_code"] = 9
    monkeypatch.setattr(sr, "_read_small",lambda name:out)
    lookup = lambda date:sr._industry_of("000009.SZ","000009",date)
    assert lookup("2011-01-01") is None
    assert lookup("2012-12-31")["l1_code"] == 1
    assert lookup("20130101")["l1_code"] == 2
    data.loc[0,"out_date"] = "20130101"
    assert normalize(data,tree).iloc[0].out_date == "20130101"
    data.loc[0,"out_date"] = "20130102"
    with pytest.raises(ValueError):
        normalize(data,tree)


def test_no_future_or_ambiguous_mapping(monkeypatch):
    out = normalize(*sample())
    out.loc[0,"out_date"] = "20120104"
    monkeypatch.setattr(sr, "_read_small",lambda name:out)
    assert sr._industry_of("000009.SZ","000009","20120601") is None
    out.loc[0,"out_date"] = "20130102"
    assert sr._industry_of("000009.SZ","000009","20130101") is None


def test_empty_tree_rejected():
    data, tree = sample()
    with pytest.raises(ValueError):
        normalize(data,tree.iloc[:-1])


def test_gap_only_and_no_ambiguous_gf():
    from store.scripts.fetch_sw_industry_pts import supplement
    raw, tree = sample()
    primary = normalize(raw,tree)
    primary.loc[0,"out_date"] = "20120701"
    life = pd.DataFrame([["000009.SZ","000009","20120201",None]],
        columns=["ts_code","stock_code","list_date","delist_date"])
    gf = pd.DataFrame([["000009.SZ","2012-01-01","2013-01-30","x","a","c"]],
        columns=["ticker_id","active_from","active_to","sector_l1_label","sector_l2_label","sector_l3_label"])
    out = supplement(primary,life,raw,gf)
    assert list(zip(out.in_date,out.out_date)) == [("20120701","20130101")]
    other = gf.assign(sector_l2_label="b",sector_l3_label="d")
    assert supplement(primary,life,raw,pd.concat([gf,other])).empty


def test_rot_no_future_or_static_fill(tmp_path,monkeypatch):
    from scripts import sw_indrot_monthly_catchup as rot
    path = tmp_path/"events.csv"
    normalize(*sample()).to_csv(path,index=False)
    monkeypatch.setattr(rot,"PTS_CSV",path)
    r = rot.assign_l1("201201",["000009.SZ","000001.SZ"],{"201201":"20120131"},None)
    assert r.g_l1.iloc[0]=="1" and pd.isna(r.g_l1.iloc[1])
