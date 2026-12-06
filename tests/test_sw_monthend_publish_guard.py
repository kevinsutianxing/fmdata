"""台账 SZ3-065：申万月末两个拉取脚本，上一个完整月只认统一交易日历的月末交易日，没数整月跳过。
全用假服务端、假日历、临时文件；不联网、不读不写生产的因子文件。
环境变量 SW_SCRIPTS_DIR 指定从哪个目录 import 这两个脚本（缺省生产的 scripts 目录），暂存副本也能测。"""
import os
import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path.home() / "fmdata" / "store" / "scripts"))
import trade_calendar as tcal  # noqa: E402

sys.path.insert(0, os.environ.get("SW_SCRIPTS_DIR", str(Path.home() / "fmdata" / "scripts")))
import sw_chip_full as chip  # noqa: E402
import sw_raw_monthend_pull as raw  # noqa: E402

SIZE = "CN_ASHARE_STYLE/CN_ASHARE_STYLE_SIZE"
CODES = [f"{600000 + i:06d}.SH" for i in range(60)]
PREV = pd.Period.now(freq="M") - 1          # 上一个完整月：脚本只对它设防
PREV_DAY = tcal.to_yyyymmdd(tcal.last_trading_day("A_SHARE", PREV.end_time.date()))     # 真日历的月末交易日
EARLY_DAY = tcal.to_yyyymmdd(tcal.prev_trading_day("A_SHARE", PREV_DAY))                # 它的前一个交易日


class FakeServer:
    """published 里的日子才有数；empty_tables 里的表哪天都没数。"""

    def __init__(self, published, empty_tables=()):
        self.published, self.empty_tables, self.calls = set(published), set(empty_tables), []

    def call(self, tool, args, timeout):
        name, day = args["name"], args["start"]
        self.calls.append((name, day))
        if name in self.empty_tables or day not in self.published:
            return {"data": []}
        short = name.split("/")[-1]
        return {"data": [{"CODE": c, "TRADE_DATE": day, short: 1.5} for c in args["codes"]]}


class FakeCal:
    """假日历：认得的月给月末交易日（'YYYY-MM-DD'），别的月给 None（= 日历读不到）。"""

    def __init__(self, known):
        self.known = known

    def last_trading_day(self, market, on_or_before):
        return self.known.get(on_or_before.strftime("%Y%m%d")[:6])


@pytest.fixture
def shop(tmp_path, monkeypatch):
    uni = tmp_path / "uni.csv"
    pd.DataFrame({"ts_code": CODES}).to_csv(uni, index=False)
    monkeypatch.setattr(raw, "UNI", uni)
    monkeypatch.setattr(chip, "UNI", uni)
    return tmp_path


def use_cal(monkeypatch, cal):
    if cal is not None:
        monkeypatch.setattr(tcal, "last_trading_day", cal.last_trading_day)


def run_raw(shop, monkeypatch, server, months, cal=None):
    out = shop / "raw.csv"
    monkeypatch.setattr(raw, "OUT", out)
    monkeypatch.setattr(raw, "_SwMcpClient", lambda url, code: server)
    monkeypatch.setenv("SW_START", months[0])
    monkeypatch.setenv("SW_END", months[-1])
    use_cal(monkeypatch, cal)
    assert raw.main() == 0
    return out


def run_chip(shop, monkeypatch, server, month=PREV, cal=None):
    out = shop / "chip.csv"
    monkeypatch.setattr(chip, "OUT", out)
    monkeypatch.setattr(chip, "_SwMcpClient", lambda url, code: server)
    monkeypatch.setattr(chip.pd, "period_range", lambda *a, **k: [month])
    use_cal(monkeypatch, cal)
    assert chip.main() == 0
    return out


# ── raw ──────────────────────────────────────────────
def test_raw_prev_month_not_published_writes_nothing_and_never_walks_back(shop, monkeypatch, capsys):
    server = FakeServer([EARLY_DAY])                       # 只有前一个交易日出了数
    out = run_raw(shop, monkeypatch, server, [str(PREV)])
    assert not out.exists()
    assert "服务端还没出,跳过" in capsys.readouterr().out
    assert [d for t, d in server.calls if t == SIZE] == [PREV_DAY]                # 没往前找


def test_raw_prev_month_published_takes_calendar_day(shop, monkeypatch, capsys):
    server = FakeServer([PREV_DAY, EARLY_DAY])
    out = run_raw(shop, monkeypatch, server, [str(PREV)])
    df = pd.read_csv(out, dtype={"ts_code": str})
    assert len(df) == 60 and set(df["date"]) == {str(PREV.end_time.date())}     # 行上的日期还是日历月末
    assert df["SIZE"].eq(1.5).all()
    assert f"(day {PREV_DAY}): +60 行" in capsys.readouterr().out


def test_raw_prev_month_with_one_table_missing_writes_nothing(shop, monkeypatch, capsys):
    server = FakeServer([PREV_DAY], empty_tables=["CN_ASHARE_ML/CN_ASHARE_ML_XGB"])
    out = run_raw(shop, monkeypatch, server, [str(PREV)])
    text = capsys.readouterr().out
    assert not out.exists()
    assert "1/24 张表" in text and "整月先不写" in text


def test_raw_older_month_keeps_walk_back(shop, monkeypatch, capsys):
    server = FakeServer(["20160330"])
    out = run_raw(shop, monkeypatch, server, ["2016-03"])
    df = pd.read_csv(out, dtype={"ts_code": str})
    assert len(df) == 60 and set(df["date"]) == {"2016-03-31"}
    assert "(day 20160330): +60 行" in capsys.readouterr().out


def test_raw_prev_month_without_calendar_falls_back_to_walk_back(shop, monkeypatch, capsys):
    server = FakeServer([EARLY_DAY])
    out = run_raw(shop, monkeypatch, server, [str(PREV)], cal=FakeCal({}))
    assert out.exists() and f"(day {EARLY_DAY}): +60 行" in capsys.readouterr().out


# ── chip ─────────────────────────────────────────────
def test_chip_prev_month_not_published_writes_nothing(shop, monkeypatch, capsys):
    server = FakeServer([EARLY_DAY])
    out = run_chip(shop, monkeypatch, server)
    assert not out.exists()
    assert "没取到数" in capsys.readouterr().out
    assert [d for _, d in server.calls] == [PREV_DAY, PREV_DAY]                    # 两个半区，各问一次月末交易日


def test_chip_prev_month_published_takes_calendar_day(shop, monkeypatch):
    server = FakeServer([PREV_DAY, EARLY_DAY])
    out = run_chip(shop, monkeypatch, server)
    df = pd.read_csv(out, dtype={"ts_code": str})
    iso = f"{PREV_DAY[:4]}-{PREV_DAY[4:6]}-{PREV_DAY[6:]}"
    assert len(df) == 60 and set(df["date"]) == {iso}                             # 筹码的日期就是取数那一天
    assert df["CN_ASHARE_CHIP"].eq(1.5).all()                       # 筹码脚本不改服务端的列名


def test_chip_older_month_keeps_walk_back(shop, monkeypatch):
    server = FakeServer(["20160330"])
    out = run_chip(shop, monkeypatch, server, month=pd.Period("2016-03", freq="M"))
    df = pd.read_csv(out, dtype={"ts_code": str})
    assert len(df) == 60 and set(df["date"]) == {"2016-03-30"}
