"""SZ3-004 离线测试：深市 ETF PCF 换深交所官方清单文件后的解析、补洞与休市闸门。

不联网、不调真实上游、不碰生产数据：http_get 换成进程内桩（FakeHttp），C_CSV / STREAK_FILE
指到 tmp_path，日历换成小日历，主流程测试用「固定时钟」。update_empty_streak 用真的（只改
STREAK_FILE 指向），断言计数就看那个文件的内容。真实样例只用裁剪件（见 fixtures）。
"""
import importlib.util
import json
import os
import re
import sys
import tempfile
import time
import urllib.parse
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]   # 生产布局 = /data/fmdata；隔离副本布局同形
sys.path.insert(0, "/home/ubuntu/fmdata/store/scripts")
import trade_calendar  # noqa: E402

CST = timezone(timedelta(hours=8))
NS = "http://ts.szse.cn/Fund"
FIXTURE = ROOT / "tests" / "fixtures" / "pcf_szse_sample_trimmed.xml"

# 小日历：11-24(二)～11-27(五)、11-30(一) 开市；11-28(六)、11-29(日) 休市
SMALL_CAL = """market,date,early_close
A_SHARE,2026-11-24,0
A_SHARE,2026-11-25,0
A_SHARE,2026-11-26,0
A_SHARE,2026-11-27,0
A_SHARE,2026-11-30,0
HK,2026-11-27,0
US,2026-11-27,0
"""

# 生产文件：测试绝不许改到（autouse fixture 每条测试前后比对）
PROD_GUARD_PATHS = [
    Path.home() / "fmdata" / "logs" / ".pcf_sz_empty_streak",            # 生产计数文件
    Path("/home/ubuntu/fmdata/store/reference/etf_pcf_components.csv"),  # 生产产出表
]


@pytest.fixture(autouse=True)
def _prod_pcf_files_untouched(monkeypatch):
    """每条测试前后比对生产计数文件与生产产出表的内容，变了就报错。"""
    monkeypatch.setattr(time, "sleep", lambda s: None)
    before = {p: (p.read_bytes() if p.exists() else None) for p in PROD_GUARD_PATHS}
    yield
    for p, old in before.items():
        now = p.read_bytes() if p.exists() else None
        assert now == old, f"测试改到了生产文件 {p}"
    os.environ.pop("TRADING_CALENDAR_CSV", None)
    trade_calendar.reload()


def load(name, rel):
    """按文件路径导入脚本（各测试要全新模块对象时都能用）。"""
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def set_calendar(monkeypatch, text):
    """换小日历：写临时文件 → 改环境变量 → 重载模块缓存。text=None 表示日历文件不存在。"""
    if text is None:
        monkeypatch.setenv("TRADING_CALENDAR_CSV", "/nonexistent/trading_calendar.csv")
    else:
        p = Path(tempfile.mkdtemp()) / "trading_calendar_small.csv"
        p.write_text(text, encoding="utf-8")
        monkeypatch.setenv("TRADING_CALENDAR_CSV", str(p))
    trade_calendar.reload()


def freeze(monkeypatch, mod, when):
    """把脚本模块里的 datetime 换成 now 固定的子类（when 带时区）。"""
    class Frozen(datetime):
        @classmethod
        def now(cls, tz=None):
            return when.astimezone(tz) if tz is not None else when.replace(tzinfo=None)
    monkeypatch.setattr(mod, "datetime", Frozen)


# ---------------------------------------------------------------------------
# 桩与造数
# ---------------------------------------------------------------------------

# 3 只成分股（其中一只有折价）。样例值自编，不是真实持仓。
COMPS3 = [("000001", "示例银行", "100.00", "1", "0.10000", None),
          ("000002", "示例地产", "200.00", "2", "0.20000", "0.05000"),
          ("300001", "示例科技", "300.00", "0", "0.30000", None)]


def make_xml(code, date, comps):
    """造一份带命名空间的 PCF XML。comps: (代码, 名称, 数量, 替代标志, 溢价, 折价或None)。
    date=None 表示不给 TradingDay（测缺失分支）。"""
    parts = ["<?xml version=\"1.0\" encoding=\"utf-8\"?>",
             f"<PCFFile xmlns=\"{NS}\">",
             f"<SecurityID>{code}</SecurityID>",
             "<Symbol>示例基金</Symbol>"]
    if date is not None:
        parts.append(f"<TradingDay>{date}</TradingDay>")
    parts += ["<PreTradingDay>20261126</PreTradingDay>",
              f"<RecordNum>{len(comps)}</RecordNum>",
              "<NAV>1.0000</NAV>",
              "<Components>"]
    for cid, name, qty, flag, prem, disc in comps:
        seg = ["<Component>",
               f"<UnderlyingSecurityID>{cid}</UnderlyingSecurityID>",
               f"<UnderlyingSymbol>{name}</UnderlyingSymbol>",
               f"<ComponentShare>{qty}</ComponentShare>",
               f"<SubstituteFlag>{flag}</SubstituteFlag>"]
        if prem is not None:
            seg.append(f"<PremiumRatio>{prem}</PremiumRatio>")
        if disc is not None:
            seg.append(f"<DiscountRatio>{disc}</DiscountRatio>")
        seg += ["<CreationCashSubstitute>0.00</CreationCashSubstitute>",
                "<RedemptionCashSubstitute>0.00</RedemptionCashSubstitute>",
                "</Component>"]
        parts += seg
    parts += ["</Components>", "</PCFFile>"]
    return "\n".join(parts).encode("utf-8")


def index_bytes(code, dates, pagecount):
    """造公告索引接口一页的返回：JSON 数组，metadata.pagecount，data[*].jjdm 含文件名的 HTML 片段。"""
    rows = [{"jjdm": f"<a href='/pcf_view'>pcf_{code}_{d}.xml</a>"} for d in dates]
    return json.dumps([{"metadata": {"pagecount": pagecount}, "data": rows}],
                      ensure_ascii=False).encode("utf-8")


class FakeHttp:
    """http_get 的桩：记下每次的 url；返回什么由 index_pages / pcf_files 配好，没配的返回 None。
    index_pages: {(code, PAGENO): (日期列表, pagecount)}；pcf_files: {(code, 日期): xml bytes}。"""

    def __init__(self, mod, index_pages=None, pcf_files=None):
        self.mod = mod
        self.calls = []   # 按发出顺序记录的原始 url
        self.index_pages = dict(index_pages or {})
        self.pcf_files = dict(pcf_files or {})

    def __call__(self, url, timeout=20, tries=3):
        self.calls.append(url)
        if url.startswith(self.mod.INDEX_URL):
            q = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
            code, pageno = q["txtJCorDH"][0], int(q["PAGENO"][0])
            if (code, pageno) not in self.index_pages:
                return None
            dates, pagecount = self.index_pages[(code, pageno)]
            return index_bytes(code, dates, pagecount)
        if "/ETFDown/pcf_" in url:
            mt = re.search(r"pcf_(\d{6})_(\d{8})\.xml", url)
            if mt is None:
                return None
            return self.pcf_files.get((mt.group(1), mt.group(2)))
        return None

    def index_queries(self):
        """已发出的索引请求的查询串（解析成 dict），按发出顺序。"""
        out = []
        for url in self.calls:
            if url.startswith(self.mod.INDEX_URL):
                out.append({k: v[0] for k, v in
                            urllib.parse.parse_qs(urllib.parse.urlsplit(url).query).items()})
        return out

    def pcf_fetches(self):
        """已发出的清单文件请求的 (代码, 日期)，按发出顺序。"""
        return [re.search(r"pcf_(\d{6})_(\d{8})\.xml", u).groups() for u in self.calls
                if "/ETFDown/pcf_" in u]


def prep(monkeypatch, tmp_path, argv, index_pages=None, pcf_files=None, streak="streak", watchlist=None):
    """载入脚本模块：C_CSV / STREAK_FILE 指到 tmp_path，http_get 换桩，sys.argv 换成 argv。
    watchlist：本条测试用的主动 ETF 白名单；不给 = 空字典（不带参数时走 DEFAULT_WATCH）。"""
    m = load("szse_pcf_official", "store/scripts/fetch_szse_etf_pcf.py")
    fake = FakeHttp(m, index_pages=index_pages, pcf_files=pcf_files)
    monkeypatch.setattr(m, "C_CSV", str(tmp_path / "pcf.csv"))
    monkeypatch.setattr(m, "STREAK_FILE", str(tmp_path / streak))
    monkeypatch.setattr(m, "http_get", fake)
    # 生产白名单已填了 9 只真代码；每条测试显式指定用哪份白名单，免得默认宽基的用例去查主动 ETF
    monkeypatch.setattr(m, "ACTIVE_ETF_WATCHLIST_SZ", dict(watchlist or {}))
    monkeypatch.setattr(sys, "argv", list(argv))
    return m, fake


CSV_HEADER = ("instrument_id,instrument_name,quantity,substitution_flag,creation_premium_rate,"
              "redemption_discount_rate,trade_date,fund_code,active_etf\n")


def write_rows(tmp_path, rows):
    """往测试用的 C_CSV（tmp_path/pcf.csv）预写旧行。rows: (instrument_id, trade_date, fund_code)。"""
    lines = [CSV_HEADER]
    for iid, td, fc in rows:
        lines.append(f"{iid},示例名称,100.00,1,0.10000,,{td},{fc},False\n")
    (tmp_path / "pcf.csv").write_text("".join(lines), encoding="utf-8")


# ---------------------------------------------------------------------------
# P-01 ～ P-03：parse_pcf
# ---------------------------------------------------------------------------

def test_p01_parse_pcf_basic():
    m = load("szse_pcf_official", "store/scripts/fetch_szse_etf_pcf.py")
    td, rows = m.parse_pcf(make_xml("159915", "20261127", COMPS3), "159915")
    assert td == "20261127"
    assert len(rows) == 3
    assert rows[0]["instrument_id"] == "000001"          # 前导零保留
    assert rows[0]["quantity"] == "100.00"               # 数量是文件里的原文本
    assert rows[0]["creation_premium_rate"] == "0.10000"
    assert rows[1]["redemption_discount_rate"] == "0.05000"   # 有折价的那行是原文本
    assert rows[0]["redemption_discount_rate"] is None        # 没有折价的是 None
    assert rows[2]["redemption_discount_rate"] is None
    for r in rows:
        assert list(r.keys()) == m.COLUMNS               # 键顺序同 CSV 列序
        assert r["active_etf"] is False
        assert r["trade_date"] == "20261127"
        assert r["fund_code"] == "159915"


def test_p02_security_id_mismatch():
    m = load("szse_pcf_official", "store/scripts/fetch_szse_etf_pcf.py")
    with pytest.raises(ValueError, match="不符"):
        m.parse_pcf(make_xml("159949", "20261127", COMPS3[:1]), "159915")


def test_p03_missing_trading_day_or_components():
    m = load("szse_pcf_official", "store/scripts/fetch_szse_etf_pcf.py")
    with pytest.raises(ValueError):      # 没有 TradingDay
        m.parse_pcf(make_xml("159915", None, COMPS3[:1]), "159915")
    with pytest.raises(ValueError):      # 没有任何 Component
        m.parse_pcf(make_xml("159915", "20261127", []), "159915")
    with pytest.raises(ValueError):      # 某成分股代码为空
        m.parse_pcf(make_xml("159915", "20261127",
                             [("", "示例缺码", "100.00", "1", "0.10000", None)]), "159915")


# ---------------------------------------------------------------------------
# P-04 ～ P-05：list_pcf_dates（索引翻页）
# ---------------------------------------------------------------------------

def test_p04_index_two_pages(monkeypatch):
    m = load("szse_pcf_official", "store/scripts/fetch_szse_etf_pcf.py")
    fake = FakeHttp(m, index_pages={("159915", 1): (["20261126", "20261127"], 2),
                                    ("159915", 2): (["20261124"], 2)})
    monkeypatch.setattr(m, "http_get", fake)
    freeze(monkeypatch, m, datetime(2026, 11, 27, 9, 5, tzinfo=CST))
    assert m.list_pcf_dates("159915", 45) == ["20261124", "20261126", "20261127"]
    qs = fake.index_queries()
    assert [q["PAGENO"] for q in qs] == ["1", "2"]
    assert all(q["txtJCorDH"] == "159915" for q in qs)
    expect_start = (datetime(2026, 11, 27, tzinfo=CST) - timedelta(days=45)).date().isoformat()
    assert all(q["txtStart"] == expect_start for q in qs)
    assert all(q["txtEnd"] == "2026-11-27" for q in qs)


def test_p05_http_none_returns_empty(monkeypatch):
    m = load("szse_pcf_official", "store/scripts/fetch_szse_etf_pcf.py")
    fake = FakeHttp(m)   # 什么都没配 → http_get 全部返回 None
    monkeypatch.setattr(m, "http_get", fake)
    assert m.list_pcf_dates("159915", 45) == []


# ---------------------------------------------------------------------------
# P-06 ～ P-11：main() 主流程
# ---------------------------------------------------------------------------

def test_p06_backfill_hole(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m, fake = prep(monkeypatch, tmp_path, ["fetch_szse_etf_pcf.py", "159915"],
                   index_pages={("159915", 1): (["20261126", "20261127"], 1)},
                   pcf_files={("159915", "20261127"): make_xml("159915", "20261127", COMPS3)})
    write_rows(tmp_path, [("000001", "20261126", "159915")])
    freeze(monkeypatch, m, datetime(2026, 11, 28, 9, 5, tzinfo=CST))
    m.main()
    out = capsys.readouterr().out
    assert fake.pcf_fetches() == [("159915", "20261127")]   # 只补缺的 20261127
    df = pd.read_csv(tmp_path / "pcf.csv", dtype=str)
    assert set(df[df.fund_code == "159915"].trade_date) == {"20261126", "20261127"}
    assert (tmp_path / "streak").read_text() == "0"
    assert "159915: 20261127 3 components" in out
    assert "saved +3 rows（覆盖 1 个基金日）" in out


def test_p07_all_up_to_date(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m, fake = prep(monkeypatch, tmp_path, ["fetch_szse_etf_pcf.py", "159915"],
                   index_pages={("159915", 1): (["20261126", "20261127"], 1)})
    write_rows(tmp_path, [("000001", "20261126", "159915"), ("000002", "20261127", "159915")])
    before = (tmp_path / "pcf.csv").read_bytes()
    freeze(monkeypatch, m, datetime(2026, 11, 28, 9, 5, tzinfo=CST))
    m.main()
    out = capsys.readouterr().out
    assert fake.pcf_fetches() == []                          # 没有取任何 XML
    assert (tmp_path / "streak").read_text() == "0"
    assert "已是最新（20261127）" in out
    assert "all up to date" in out
    assert (tmp_path / "pcf.csv").read_bytes() == before     # CSV 字节不变


def test_p08_latest_not_today(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    idx = {(c, 1): (["20261126"], 1) for c in ["159915", "159949", "159901"]}
    m, fake = prep(monkeypatch, tmp_path, ["fetch_szse_etf_pcf.py"], index_pages=idx)
    write_rows(tmp_path, [("000001", "20261126", "159915"),
                          ("000001", "20261126", "159949"),
                          ("000001", "20261126", "159901")])
    freeze(monkeypatch, m, datetime(2026, 11, 27, 9, 5, tzinfo=CST))
    m.main()   # 不 SystemExit
    out = capsys.readouterr().out
    assert fake.pcf_fetches() == []                          # 不取 XML
    assert (tmp_path / "streak").read_text() == "1"
    assert "今天（2026-11-27）的还没出" in out


def test_p09_second_empty_triggers_exit(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m, fake = prep(monkeypatch, tmp_path, ["fetch_szse_etf_pcf.py"])   # 索引未配置 → 3 只都空
    (tmp_path / "streak").write_text("1", encoding="utf-8")
    freeze(monkeypatch, m, datetime(2026, 11, 27, 9, 5, tzinfo=CST))
    with pytest.raises(SystemExit) as ei:
        m.main()
    assert ei.value.code == 1
    assert (tmp_path / "streak").read_text() == "2"
    assert "ALERT" in capsys.readouterr().out


def test_p10_refetch_overwrites(monkeypatch, tmp_path):
    set_calendar(monkeypatch, SMALL_CAL)
    m, fake = prep(monkeypatch, tmp_path, ["fetch_szse_etf_pcf.py", "159915", "--refetch"],
                   index_pages={("159915", 1): (["20261127"], 1)},
                   pcf_files={("159915", "20261127"): make_xml("159915", "20261127", COMPS3)})
    write_rows(tmp_path, [("999999", "20261127", "159915"),   # 官方文件里没有的行
                          ("000009", "20261127", "159915"),
                          ("510300", "20261127", "510300")])  # 沪市行不受影响
    freeze(monkeypatch, m, datetime(2026, 11, 28, 9, 5, tzinfo=CST))
    m.main()
    assert fake.pcf_fetches() == [("159915", "20261127")]
    df = pd.read_csv(tmp_path / "pcf.csv", dtype=str)
    z = df[(df.fund_code == "159915") & (df.trade_date == "20261127")]
    assert sorted(z.instrument_id) == ["000001", "000002", "300001"]   # 恰好是新文件的 3 行
    sse = df[df.fund_code == "510300"]
    assert len(sse) == 1 and sse.iloc[0].instrument_id == "510300"
    assert "999999" not in set(df.instrument_id)
    assert len(df) == 4


def test_p11_same_tradingday_dedup(monkeypatch, tmp_path):
    set_calendar(monkeypatch, SMALL_CAL)
    xml = make_xml("159915", "20261127", COMPS3)   # 两个文件名、同一 TradingDay
    m, fake = prep(monkeypatch, tmp_path, ["fetch_szse_etf_pcf.py", "159915"],
                   index_pages={("159915", 1): (["20261126", "20261127"], 1)},
                   pcf_files={("159915", "20261126"): xml, ("159915", "20261127"): xml})
    freeze(monkeypatch, m, datetime(2026, 11, 28, 9, 5, tzinfo=CST))
    m.main()
    df = pd.read_csv(tmp_path / "pcf.csv", dtype=str)
    assert not df.duplicated(subset=["trade_date", "fund_code", "instrument_id"]).any()
    assert len(df) == 3


# ---------------------------------------------------------------------------
# P-12：真实样例裁剪件
# ---------------------------------------------------------------------------

def test_p12_real_sample_trimmed():
    m = load("szse_pcf_official", "store/scripts/fetch_szse_etf_pcf.py")
    raw = FIXTURE.read_bytes()
    root = ET.fromstring(raw)

    def tag(node):
        return node.tag.rsplit("}", 1)[-1]

    def child(node, name):
        return next((c.text for c in node if tag(c) == name), None)

    trading_day = child(root, "TradingDay")
    security_id = child(root, "SecurityID")
    n_comp = sum(1 for n in root.iter() if tag(n) == "Component")
    td, rows = m.parse_pcf(raw, security_id)
    assert td == trading_day
    assert len(rows) == n_comp
    assert all(re.fullmatch(r"\d{6}", r["instrument_id"]) for r in rows)
    assert rows[0]["fund_code"] == security_id


# ---------------------------------------------------------------------------
# P-13 ～ P-14：休市闸门
# ---------------------------------------------------------------------------

def test_p13_calendar_skip_cron_shift(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m, fake = prep(monkeypatch, tmp_path, ["fetch_szse_etf_pcf.py"])
    (tmp_path / "streak").write_text("3", encoding="utf-8")
    freeze(monkeypatch, m, datetime(2026, 11, 28, 9, 5, tzinfo=CST))
    m.main()
    out = capsys.readouterr().out
    assert fake.calls == []                                  # http_get 没被调
    assert (tmp_path / "streak").read_text() == "3"          # 计数文件内容不变
    assert "[calendar]" in out


def test_p14_explicit_code_and_missing_calendar_run_on_saturday(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m, fake = prep(monkeypatch, tmp_path, ["fetch_szse_etf_pcf.py", "159915"])
    freeze(monkeypatch, m, datetime(2026, 11, 28, 9, 5, tzinfo=CST))
    m.main()   # 点名代码：周六照常执行
    assert len(fake.calls) >= 1
    capsys.readouterr()

    set_calendar(monkeypatch, None)
    m2, fake2 = prep(monkeypatch, tmp_path, ["fetch_szse_etf_pcf.py"], streak="streak2")
    freeze(monkeypatch, m2, datetime(2026, 11, 28, 9, 5, tzinfo=CST))
    m2.main()  # 日历文件不存在：周六不带参数也照常执行
    assert len(fake2.calls) >= 1
    capsys.readouterr()


# ---------------------------------------------------------------------------
# P-15 ～ P-18：主动 ETF 白名单与「申赎现金」占位行
# ---------------------------------------------------------------------------

# 首批 9 只深市主动 ETF（2026-11-23 上市）；代码与简称 2026-11-27 按深交所当日清单文件核对
SZSE_ACTIVE = {
    "158900": "均衡主动ETF南方",
    "158901": "价值优选主动ETF富国",
    "158902": "红利智选主动ETF大成",
    "158903": "价值主动ETF鹏华",
    "158905": "红利主动ETF工银",
    "158906": "均衡主动ETF华宝",
    "158907": "鑫汇均衡主动ETF国泰",
    "158908": "均衡量化主动ETF天弘",
    "158909": "均衡优选主动ETF建信",
}
CASH_ROW = ("159900", "申赎现金", "0.00", "2", "0.00000", None)


def test_p15_production_watchlist():
    """生产白名单就是首批 9 只深市主动 ETF，代码都是 15 开头的 6 位，且与宽基替身不重叠。"""
    m = load("szse_pcf_official", "store/scripts/fetch_szse_etf_pcf.py")
    assert m.ACTIVE_ETF_WATCHLIST_SZ == SZSE_ACTIVE
    assert all(re.fullmatch(r"15\d{4}", c) for c in m.ACTIVE_ETF_WATCHLIST_SZ)
    assert not set(m.ACTIVE_ETF_WATCHLIST_SZ) & set(m.DEFAULT_WATCH)


def test_p16_cron_mode_uses_watchlist(monkeypatch, tmp_path, capsys):
    """不带参数 = cron 班次：查的是白名单里的主动 ETF，不查宽基；落表的行 active_etf=True。"""
    set_calendar(monkeypatch, SMALL_CAL)
    watch = {"158900": "示例主动甲", "158901": "示例主动乙"}
    dates = ["20261126", "20261127"]
    idx = {(c, 1): (dates, 1) for c in watch}
    files = {(c, d): make_xml(c, d, COMPS3) for c in watch for d in dates}
    m, fake = prep(monkeypatch, tmp_path, ["fetch_szse_etf_pcf.py"],
                   index_pages=idx, pcf_files=files, watchlist=watch)
    write_rows(tmp_path, [("000001", "20261126", "159915")])     # 宽基旧行：不删、不改
    freeze(monkeypatch, m, datetime(2026, 11, 27, 9, 5, tzinfo=CST))
    m.main()
    out = capsys.readouterr().out
    assert sorted(q["txtJCorDH"] for q in fake.index_queries()) == ["158900", "158901"]
    assert sorted(fake.pcf_fetches()) == sorted(files)
    assert "158900: 20261127 3 components" in out
    assert "saved +12 rows（覆盖 4 个基金日）" in out
    df = pd.read_csv(tmp_path / "pcf.csv", dtype=str)
    assert set(df[df.fund_code.isin(watch)].active_etf) == {"True"}
    assert set(df[df.fund_code == "159915"].active_etf) == {"False"}
    assert (tmp_path / "streak").read_text() == "0"


def test_p17_cash_placeholder_row_skipped():
    """「申赎现金」占位行（代码 159900、数量 0）不是证券：解析时跳过，在文件头尾都一样；只剩占位行算清单缺失。"""
    m = load("szse_pcf_official", "store/scripts/fetch_szse_etf_pcf.py")
    td, rows = m.parse_pcf(make_xml("158900", "20261127", [CASH_ROW] + COMPS3 + [CASH_ROW]), "158900")
    assert td == "20261127"
    assert [r["instrument_id"] for r in rows] == ["000001", "000002", "300001"]
    with pytest.raises(ValueError):
        m.parse_pcf(make_xml("158900", "20261127", [CASH_ROW]), "158900")


def test_p18_empty_watchlist_falls_back_to_default_watch(monkeypatch, tmp_path, capsys):
    """白名单为空时退回宽基替身，落表的行 active_etf=False。"""
    set_calendar(monkeypatch, SMALL_CAL)
    broad = ["159915", "159949", "159901"]
    idx = {(c, 1): (["20261127"], 1) for c in broad}
    files = {(c, "20261127"): make_xml(c, "20261127", COMPS3) for c in broad}
    m, fake = prep(monkeypatch, tmp_path, ["fetch_szse_etf_pcf.py"], index_pages=idx, pcf_files=files)
    freeze(monkeypatch, m, datetime(2026, 11, 27, 9, 5, tzinfo=CST))
    m.main()
    assert sorted(q["txtJCorDH"] for q in fake.index_queries()) == sorted(broad)
    df = pd.read_csv(tmp_path / "pcf.csv", dtype=str)
    assert set(df.fund_code) == set(broad)
    assert set(df.active_etf) == {"False"}
    assert (tmp_path / "streak").read_text() == "0"


def test_p19_latest_listed_but_file_unfetchable(monkeypatch, tmp_path, capsys):
    """索引里有今天的清单、文件却取不到（返回 None）：算没取到当天清单，计数累加，不 SystemExit，不写表。"""
    set_calendar(monkeypatch, SMALL_CAL)
    m, fake = prep(monkeypatch, tmp_path, ["fetch_szse_etf_pcf.py", "159915"],
                   index_pages={("159915", 1): (["20261127"], 1)})   # 索引有，pcf_files 没配 → 文件取回 None
    write_rows(tmp_path, [("000001", "20261126", "159915")])
    before = (tmp_path / "pcf.csv").read_bytes()
    freeze(monkeypatch, m, datetime(2026, 11, 27, 9, 5, tzinfo=CST))
    m.main()
    out = capsys.readouterr().out
    assert fake.pcf_fetches() == [("159915", "20261127")]
    assert "159915: 最新清单 20261127 没取到" in out
    assert (tmp_path / "streak").read_text() == "1"
    assert (tmp_path / "pcf.csv").read_bytes() == before
