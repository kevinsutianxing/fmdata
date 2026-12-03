"""store/scripts/fetch_report_rc_monthly.py（2026-12-03 改按日增量，台账 SZ3-077）的离线测试。

不联网、不碰线上文件：pro 换成按 offset 切页的假对象，文件都是临时目录里的小样本。"""
import csv
import importlib.util
import os
from datetime import datetime, timezone

import pandas as pd
import pytest

SCRIPT = os.environ.get("RC_SCRIPT", "/home/ubuntu/fmdata/store/scripts/fetch_report_rc_monthly.py")
spec = importlib.util.spec_from_file_location("fetch_report_rc_monthly", SCRIPT)
rc = importlib.util.module_from_spec(spec)
spec.loader.exec_module(rc)
if not hasattr(rc, "run"):
    raise SystemExit("拒绝执行：%s 不是按日增量的版本（没有 run），是只取月末的旧脚本。部署前请用 RC_SCRIPT 指向新脚本。"
                     % SCRIPT)

BEFORE, D1, D2 = "20261130", "20261201", "20261202"


def up_row(code, day, quarter, eps="1.0", **kw):
    """上游回包的一行（21 列，没提到的列留空）。样例值都是现编的。"""
    row = {c: "" for c in rc.COLUMNS}
    row.update(ts_code=code, name="样例股", report_date=day, report_title="样例标题", report_type="点评",
               classify="一般报告", org_name="样例券商", author_name="样例研究员", quarter=quarter, eps=eps)
    row.update(kw)
    return row


def file_row(code, day, quarter, eps="1.0", **kw):
    """文件里的一行（22 列）。"""
    r = up_row(code, day, quarter, eps, **kw)
    return [r[c] for c in rc.COLUMNS] + [rc.month_end(day)]


def write_file(path, rows):
    with open(path, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(rc.HEADER)
        w.writerows(rows)


def read_file(path):
    with open(path, encoding="utf-8", newline="") as f:
        rows = list(csv.reader(f))
    assert rows[0] == rc.HEADER
    return rows[1:]


class FakePro:
    """上游假对象：窗口内有的行按 offset 切页（每页 page 行），到头给空表；第 fail_on 次调用抛错。记下每次调用。"""

    def __init__(self, table, page=50, fail_on=None):
        self.table, self.page, self.fail_on, self.calls = table, page, fail_on, []

    def report_rc(self, **kw):
        self.calls.append(kw)
        if self.fail_on and len(self.calls) == self.fail_on:
            raise RuntimeError("upstream down")
        df = pd.DataFrame([r for r in self.table if kw["start_date"] <= r["report_date"] <= kw["end_date"]])
        return df if df.empty else df.iloc[kw.get("offset", 0):kw.get("offset", 0) + self.page]


class FakeCal:
    """假日历：只有 trading 里的日期是交易日。"""

    def __init__(self, trading):
        self.trading = set(trading)

    def available(self):
        return True

    def is_trading_day(self, market, day):
        return day in self.trading


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    monkeypatch.setattr(rc.time, "sleep", lambda s: None)   # 翻页之间不真的等
    monkeypatch.setattr(rc, "trade_calendar", FakeCal((D1, D2)))   # 默认 12-01、12-02 是交易日
    monkeypatch.delenv("TUSHARE_TOKEN", raising=False)


def test_month_end():
    """日历月末作 snapshot_month 标签；跨年和闰年 2 月也对。"""
    assert rc.month_end("20260528") == "20260531"
    assert rc.month_end("20261203") == "20261231"
    assert rc.month_end("20240211") == "20240229"


def test_split_months():
    """窗口按自然月切段、两端都含：跨月的三段，不跨月的一段。"""
    assert rc.split_months("20260528", "20260731") == [
        ("20260528", "20260531"), ("20260601", "20260630"), ("20260701", "20260731")]
    assert rc.split_months(D1, D2) == [(D1, D2)]


def test_default_window():
    """北京时间今天 12-03（UTC 还是 12-02 晚）→ 窗口是到昨天为止的 7 个自然日。"""
    assert rc.default_window(datetime(2026, 12, 2, 16, 30, tzinfo=timezone.utc)) == ("20261126", D2)


def test_fetch_range_pages_until_empty():
    """每页 2 行、共 5 行：翻到空页才停（第 4 次调用）；列序＝HEADER，标签＝日历月末，按日期升序。"""
    table = [up_row("000002.SZ", D2, "2027Q4", "2.0"), up_row("000001.SZ", D1, "2026Q4"),
             up_row("000001.SZ", D1, "2027Q4", "1.5"), up_row("000003.SZ", D2, "2026Q4", "3.0"),
             up_row("000003.SZ", D2, "2027Q4")]
    pro = FakePro(table, page=2)
    out = rc.fetch_range(pro, D1, D2)
    assert list(out.columns) == rc.HEADER
    assert len(out) == 5 and out["report_date"].tolist() == [D1, D1, D2, D2, D2]
    assert set(out["snapshot_month"]) == {"20261231"}
    assert [c["offset"] for c in pro.calls] == [0, 2, 4, 5]
    assert all(c["start_date"] == D1 and c["end_date"] == D2 for c in pro.calls)


def test_fetch_range_empty_window():
    """窗口里上游一行没有：回一张 0 行 22 列的空表，只调一次。"""
    pro = FakePro([])
    out = rc.fetch_range(pro, D1, D2)
    assert out.empty and list(out.columns) == rc.HEADER
    assert len(pro.calls) == 1


def test_fetch_range_missing_column():
    """上游回包少了 ev_ebitda 列：报错，不悄悄补空。"""
    row = up_row("000001.SZ", D1, "2026Q4")
    del row["ev_ebitda"]
    with pytest.raises(RuntimeError, match="缺列"):
        rc.fetch_range(FakePro([row]), D1, D2)


def test_fetch_range_gives_up_when_paging_never_ends(monkeypatch):
    """上游分页坏了一直给满页：翻到 MAX_PAGES 就报错，不死循环。"""
    monkeypatch.setattr(rc, "MAX_PAGES", 2)
    with pytest.raises(RuntimeError, match="翻过 2 页"):
        rc.fetch_range(FakePro([up_row("000001.SZ", D1, str(q)) for q in range(5)], page=2), D1, D2)


def test_scan_old_streams(tmp_path):
    """窗口前的行逐行交给 keep、顺序不变；窗口里的旧行收进内存；报出旧行数和最新日期。"""
    path = tmp_path / "h.csv"
    old = [file_row("000001.SZ", BEFORE, "2026Q4"), file_row("000002.SZ", BEFORE, "2026Q4"),
           file_row("000001.SZ", D1, "2026Q4"), file_row("000003.SZ", D2, "2026Q4")]
    write_file(path, old)
    kept = []
    assert rc.scan_old(path, D1, kept.append) == (4, D2, [old[2], old[3]])
    assert kept == old[:2]


def test_scan_old_rejects_other_header(tmp_path):
    """表头不是这 22 列就不动它。"""
    path = tmp_path / "h.csv"
    path.write_text("a,b\n1,2\n", encoding="utf-8")
    with pytest.raises(RuntimeError, match="表头"):
        rc.scan_old(path, D1, list.append)


def test_run_replaces_window_and_appends(tmp_path, capsys):
    """窗口里的旧行整段换掉（改过的值跟上游走、不重复），窗口前的行原样留着，新日期接在后面。"""
    path = tmp_path / "h.csv"
    keep = file_row("000009.SZ", BEFORE, "2026Q4")
    write_file(path, [keep, file_row("000001.SZ", D1, "2026Q4", eps="0.9"), file_row("000002.SZ", D1, "2026Q4")])
    table = [up_row("000001.SZ", D1, "2026Q4", eps="1.2"), up_row("000002.SZ", D1, "2026Q4"),
             up_row("000003.SZ", D2, "2026Q4"), up_row("000004.SZ", D2, "2026Q4", "2.5"),
             up_row("000004.SZ", D2, "2027Q4")]
    assert rc.run(FakePro(table, page=3), path, D1, D2) == 0
    assert read_file(path) == [keep, file_row("000001.SZ", D1, "2026Q4", "1.2"), file_row("000002.SZ", D1, "2026Q4"),
                               file_row("000003.SZ", D2, "2026Q4"), file_row("000004.SZ", D2, "2026Q4", "2.5"),
                               file_row("000004.SZ", D2, "2027Q4")]
    assert not (tmp_path / "h.csv.tmp").exists()
    assert f"updated: 窗口 {D1}-{D2} 新增/重取 5 行、2 个研报日，文件 6 行，最新 {D2}" in capsys.readouterr().out


def test_run_unchanged(tmp_path, capsys):
    """窗口里的行和上游一字不差：不替换文件（字节、inode 都不变），退出 0。"""
    path = tmp_path / "h.csv"
    write_file(path, [file_row("000001.SZ", D1, "2026Q4"), file_row("000002.SZ", D2, "2026Q4")])
    before, ino = path.read_bytes(), path.stat().st_ino
    pro = FakePro([up_row("000001.SZ", D1, "2026Q4"), up_row("000002.SZ", D2, "2026Q4")])
    assert rc.run(pro, path, D1, D2) == 0
    assert path.read_bytes() == before and path.stat().st_ino == ino
    assert not (tmp_path / "h.csv.tmp").exists()
    assert f"unchanged: 窗口 {D1}-{D2} 与文件一致 rows=2 latest={D2}" in capsys.readouterr().out


def test_run_refuses_when_rows_shrink(tmp_path):
    """某个日期这次取到的比文件里现有的少（疑上游截断）：报错，文件一个字节不动，临时文件删掉。"""
    path = tmp_path / "h.csv"
    write_file(path, [file_row("000001.SZ", D1, "2026Q4", str(i)) for i in range(3)])
    before = path.read_bytes()
    with pytest.raises(RuntimeError, match="比文件里现有的少"):
        rc.run(FakePro([up_row("000001.SZ", D1, "2026Q4", "0"), up_row("000002.SZ", D2, "2026Q4")]), path, D1, D2)
    assert path.read_bytes() == before and not (tmp_path / "h.csv.tmp").exists()


def test_run_fails_when_trading_day_has_no_reports(tmp_path):
    """昨天（12-02）是交易日、上游一行都没有：算失败，不改文件——旧脚本就是这样天天「成功」。"""
    path = tmp_path / "h.csv"
    write_file(path, [file_row("000001.SZ", D1, "2026Q4")])
    before = path.read_bytes()
    with pytest.raises(RuntimeError, match=f"{D2} 是交易日"):
        rc.run(FakePro([up_row("000001.SZ", D1, "2026Q4", "1.1")]), path, D1, D2)
    assert path.read_bytes() == before and not (tmp_path / "h.csv.tmp").exists()


def test_run_passes_when_yesterday_closed(tmp_path, monkeypatch):
    """昨天休市就不查这条，窗口里别的日期照常更新。"""
    monkeypatch.setattr(rc, "trade_calendar", FakeCal((D1,)))
    path = tmp_path / "h.csv"
    write_file(path, [])
    assert rc.run(FakePro([up_row("000001.SZ", D1, "2026Q4")]), path, D1, D2) == 0
    assert read_file(path) == [file_row("000001.SZ", D1, "2026Q4")]


def test_run_crash_keeps_file(tmp_path):
    """翻到第 2 页上游挂了：报错，文件不动，临时文件删掉。"""
    path = tmp_path / "h.csv"
    write_file(path, [file_row("000001.SZ", BEFORE, "2026Q4")])
    before = path.read_bytes()
    with pytest.raises(RuntimeError, match="upstream down"):
        rc.run(FakePro([up_row("000001.SZ", D1, str(q)) for q in range(4)], page=2, fail_on=2), path, D1, D2)
    assert path.read_bytes() == before and not (tmp_path / "h.csv.tmp").exists()


def test_probe(tmp_path, capsys):
    """--probe 只取只数：按段报行数、研报日和每页几行，不读也不写文件。"""
    path = tmp_path / "h.csv"
    pro = FakePro([up_row("000001.SZ", D1, "2026Q4"), up_row("000001.SZ", D2, "2027Q4", "2.0"),
                   up_row("000002.SZ", D2, "2026Q4")], page=2)
    assert rc.probe(pro, D1, D2) == 0
    assert f"probe {D1}-{D2}: rows=3 report_days=2 first={D1} last={D2} pages=[2, 1, 0]" in capsys.readouterr().out
    assert not path.exists()


def test_main_without_token(monkeypatch, capsys):
    """没有 TUSHARE_TOKEN：不打上游，退出 1。"""
    monkeypatch.setattr(rc.ts, "pro_api", lambda token: pytest.fail("不该调上游"))
    assert rc.main(["--from", D1]) == 1
    assert "TUSHARE_TOKEN" in capsys.readouterr().err


def test_main_reports_failure(tmp_path, monkeypatch, capsys):
    """上游挂了：main 退出 1，stderr 一句话说明文件没动，不带堆栈。"""
    monkeypatch.setenv("TUSHARE_TOKEN", "fake-token-for-test")
    monkeypatch.setattr(rc, "OUT", tmp_path / "h.csv")
    write_file(tmp_path / "h.csv", [])
    monkeypatch.setattr(rc.ts, "pro_api", lambda token: FakePro([], fail_on=1))
    assert rc.main(["--from", D1, "--to", D2]) == 1
    assert "report_rc 更新失败，文件没动: upstream down" in capsys.readouterr().err


def test_main_rejects_bad_dates(monkeypatch):
    """日期不写成 YYYYMMDD、或 --from 晚于 --to：argparse 报用法错误退出 2，不打上游。"""
    monkeypatch.setattr(rc.ts, "pro_api", lambda token: pytest.fail("不该调上游"))
    with pytest.raises(SystemExit) as e:
        rc.main(["--from", "2026-13-01"])
    assert e.value.code == 2
    with pytest.raises(SystemExit) as e:
        rc.main(["--from", D2, "--to", D1])
    assert e.value.code == 2
