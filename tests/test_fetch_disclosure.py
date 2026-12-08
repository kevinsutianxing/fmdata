"""fetch_disclosure 按日增量改版离线单元测试（2026-12-08，任务书 brief-4-disclosure）。

覆盖: 两道防写生产 store 闸门、format_items（北京时间 / 前导零 / URL 拼法）、
_fetch_pages 翻页与 100 页上限（CapExceeded）、fetch_day 超 3000 自动分板块、
单板块仍超限向上抛、read_base 识别旧版 90% 重复垃圾表、
main 增量（只拉最近 2 天 + 缺公告的工作日）、只覆盖近 3 天 → 整窗重建、
周日 / --force-full 整窗重建、上游报错旧 CSV 逐字节不动、裁掉超 30 天旧行。

全离线: fetch_day / _make_session / session.post 一律打桩，不发真实 HTTP 请求。

🔴 这个文件碰不到生产数据，靠下面两道闸（样板 test_fetch_cboe_historical.py，SZ3-105）：
  1. 脚本一加载完，autouse fixture 就把它的 OUTPUT_CSV 默认输出换到临时目录——
     后面的用例不管先写什么，写的都是临时目录；
  2. 每个用例期间，往 /data/fmdata/store 下写文件的调用（open / os.open / rename /
     replace）一律报错。
环境变量 DISCLOSURE_SCRIPT 指向被测脚本（默认生产路径）。
"""
import builtins
import datetime as dt
import importlib.util
import io
import math
import os
import tempfile
import time
from pathlib import Path

import pandas as pd
import pytest

SCRIPT = Path(os.environ.get("DISCLOSURE_SCRIPT") or "/data/fmdata/store/scripts/fetch_disclosure.py")
PROD_STORE = "/data/fmdata/store/"          # ~/fmdata 是它的符号链接，路径先 resolve 再比

_spec = importlib.util.spec_from_file_location("fetch_disclosure", SCRIPT)
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)  # 顶层只有常量与函数定义，__main__ 保护，无副作用

_SANDBOX = tempfile.TemporaryDirectory(prefix="fetch_disclosure-test-")
SANDBOX = Path(_SANDBOX.name)


def _in_prod_store(path) -> bool:
    try:
        return os.path.realpath(os.fsdecode(path)).startswith(PROD_STORE)
    except TypeError:                       # 文件描述符之类：不是路径
        return False


@pytest.fixture(autouse=True)
def _sandbox_default_output(monkeypatch):
    """闸 1：从这一行起脚本的默认输出只能落在临时目录；日历也强制退回 weekday<5。"""
    monkeypatch.setattr(mod, "OUTPUT_CSV", SANDBOX / "disclosure_report.csv")
    monkeypatch.setattr(mod, "_TRADE_CAL", None)


@pytest.fixture(autouse=True)
def _no_writes_into_production_store(monkeypatch):
    """闸 2：用例期间往生产 store 里写（含改名 / 覆盖进去）一律报错。"""
    real_open, real_os_open = builtins.open, os.open
    real_rename, real_replace = os.rename, os.replace

    def guarded_open(file, mode="r", *args, **kwargs):
        if any(ch in mode for ch in "wax+") and _in_prod_store(file):
            raise RuntimeError(f"测试里不许写生产 store：{file}")
        return real_open(file, mode, *args, **kwargs)

    def guarded_os_open(path, flags, *args, **kwargs):
        if flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND) and _in_prod_store(path):
            raise RuntimeError(f"测试里不许写生产 store：{path}")
        return real_os_open(path, flags, *args, **kwargs)

    def guarded_rename(src, dst, *args, **kwargs):
        if _in_prod_store(src) or _in_prod_store(dst):
            raise RuntimeError(f"测试里不许改名生产 store 里的文件：{src} → {dst}")
        return real_rename(src, dst, *args, **kwargs)

    def guarded_replace(src, dst, *args, **kwargs):
        if _in_prod_store(src) or _in_prod_store(dst):
            raise RuntimeError(f"测试里不许覆盖生产 store 里的文件：{src} → {dst}")
        return real_replace(src, dst, *args, **kwargs)

    monkeypatch.setattr(builtins, "open", guarded_open)
    monkeypatch.setattr(io, "open", guarded_open)
    monkeypatch.setattr(os, "open", guarded_os_open)
    monkeypatch.setattr(os, "rename", guarded_rename)
    monkeypatch.setattr(os, "replace", guarded_replace)


_sleeps = []


@pytest.fixture(autouse=True)
def _no_sleep(monkeypatch):
    """所有退避 sleep 打桩为记录器，测试零等待。"""
    _sleeps.clear()
    monkeypatch.setattr(mod.time, "sleep", lambda s: _sleeps.append(s))


# ---------- 假巨潮服务 ----------

def _ms(day: str, hm: str = "09:15:00") -> int:
    d = dt.datetime.fromisoformat(f"{day}T{hm}").replace(tzinfo=mod.CN_TZ)
    return int(d.timestamp() * 1000)


def _item(sec="000001", name="平安银行", title="关于某某的公告", ann_id="A-0001",
          org="9900032171", ms=None):
    return {
        "secCode": sec,
        "secName": name,
        "announcementTitle": title,
        "announcementTime": _ms("2026-12-07") if ms is None else ms,
        "announcementId": ann_id,
        "orgId": org,
    }


class FakeResp:
    def __init__(self, body):
        self._body = body
        self.status_code = 200

    def raise_for_status(self):
        pass

    def json(self):
        return self._body


PLATE_SEC = {"szmb": "000001", "szcy": "300001", "shmb": "600001",
             "shkcp": "688001", "bj": "830001"}


class FakeServer:
    """按 (plate, pageNum) 回页。spec: plate -> ("cap", total) 或 (total,)。"""

    def __init__(self, spec):
        self.spec = spec
        self.calls = []                       # (plate, pageNum, seDate)

    def session(self):
        srv = self

        class S:
            def post(self, url, data=None, timeout=None):
                d = dict(data or {})
                srv.calls.append((d.get("plate", ""), int(d.get("pageNum", 0)), d.get("seDate", "")))
                return FakeResp(srv.respond(d))

        return S()

    def respond(self, d):
        plate = d.get("plate", "")
        page = int(d.get("pageNum", 0))
        entry = self.spec[plate]
        if entry[0] == "cap":
            items = [_item(ann_id=f"cap-{plate}-{page}-{i}") for i in range(mod.PAGE_SIZE)]
            return {"announcements": items, "totalAnnouncement": entry[1]}
        total = entry[0]
        pages = math.ceil(total / mod.PAGE_SIZE)
        n = mod.PAGE_SIZE if page < pages else total - mod.PAGE_SIZE * (pages - 1)
        sec = PLATE_SEC.get(plate, "000001")
        items = [_item(sec=sec, ann_id=f"{plate or 'ALL'}-{page}-{i}") for i in range(n)]
        return {"announcements": items, "totalAnnouncement": total}


# ---------- main 测试的公共布置 ----------

NOW_TUE = "2026-12-08T02:00:00+00:00"       # 北京 12-08 10:00，周二


def _write_base(path: Path, days, tag="old"):
    """给 days 里每一天写一行公告（标准 5 列、URL 为真实拼法、标题带 tag 便于区分新旧）。"""
    frames = [
        mod.format_items([_item(ann_id=f"a-{d}", title=f"{tag} {d}", ms=_ms(d))])
        for d in days
    ]
    df = mod._concat_nonempty(frames)
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(path, index=False)


def _stub_fetch(monkeypatch, fail=(), tag="fresh"):
    """fetch_day 打桩：记录被拉的日子，回一行带 tag 的新公告；fail 里的日子抛错。"""
    calls = []

    def stub(session, day):
        calls.append(day)
        if day in fail:
            raise RuntimeError(f"upstream down for {day}")
        return mod.format_items([_item(ann_id=f"a-{day}", title=f"{tag} {day}", ms=_ms(day))])

    monkeypatch.setattr(mod, "_make_session", lambda: object())
    monkeypatch.setattr(mod, "fetch_day", stub)
    return calls


def _read_back(path: Path) -> pd.DataFrame:
    return pd.read_csv(path, dtype={"SECURITY_CODE": str})


# ---------- 两道闸 ----------

def test_guard_no_writes_into_production_store():
    # 闸 1：脚本加载后默认输出已被换到临时目录
    assert not _in_prod_store(mod.OUTPUT_CSV)
    assert not _in_prod_store(str(SANDBOX / "x.csv"))
    # 生产路径两种写法（含符号链接别名）都认得
    assert _in_prod_store("/data/fmdata/store/fundamentals/disclosure_report.csv")
    assert _in_prod_store("/home/ubuntu/fmdata/store/fundamentals/disclosure_report.csv")
    # 闸 2：写 / 追加 / 覆盖进生产 store 一律被拒
    with pytest.raises(RuntimeError, match="不许写生产 store"):
        open("/data/fmdata/store/fundamentals/disclosure_report.csv", "w")
    with pytest.raises(RuntimeError, match="不许写生产 store"):
        open("/home/ubuntu/fmdata/store/fundamentals/disclosure_report.csv", "a")
    with pytest.raises(RuntimeError, match="不许覆盖生产 store 里的文件"):
        os.replace(str(SANDBOX / "from.csv"), "/data/fmdata/store/fundamentals/disclosure_report.csv")
    with pytest.raises(RuntimeError, match="不许改名生产 store 里的文件"):
        os.rename("/data/fmdata/store/fundamentals/disclosure_report.csv", str(SANDBOX / "to.csv"))


# ---------- format_items ----------

def test_format_items_matches_expected_columns_and_cst_time_and_url():
    ms_utc_evening = int(dt.datetime(2026, 12, 9, 20, 0, tzinfo=dt.timezone.utc).timestamp() * 1000)
    items = [
        {"secCode": "000001", "secName": "平安银行", "announcementTitle": "公告一",
         "announcementTime": ms_utc_evening, "announcementId": "AN-1", "orgId": "org-1"},
        {"secCode": "600000", "secName": "浦发银行", "announcementTitle": "公告二",
         "announcementTime": _ms("2026-12-07"), "announcementId": "AN-2", "orgId": "org-2"},
    ]
    df = mod.format_items(items)
    assert list(df.columns) == mod.COLUMNS
    assert df["SECURITY_CODE"].tolist() == ["000001", "600000"]        # 前导零保住（字符串）
    assert df["SECURITY_NAME"].tolist() == ["平安银行", "浦发银行"]
    assert df["ANNOUNCEMENT_DATE"].tolist() == [
        "2026-12-10 04:00:00",        # UTC 晚 8 点 → 北京次日凌晨 4 点
        "2026-12-07 09:15:00",
    ]
    assert df["ANNOUNCEMENT_URL"].tolist() == [
        "http://www.cninfo.com.cn/new/disclosure/detail?stockCode=000001"
        "&announcementId=AN-1&orgId=org-1&announcementTime=2026-12-10 04:00:00",
        "http://www.cninfo.com.cn/new/disclosure/detail?stockCode=600000"
        "&announcementId=AN-2&orgId=org-2&announcementTime=2026-12-07 09:15:00",
    ]
    empty = mod.format_items([])
    assert empty.empty
    assert list(empty.columns) == mod.COLUMNS


# ---------- 翻页与上限 ----------

def test_fetch_day_paginates_without_exceeding_cap():
    day = "2026-12-07"
    srv = FakeServer({"": (75,)})

    def override(d):
        page = int(d["pageNum"])
        ids = [(page - 1) * 30 + i for i in range(30)]
        if page == 3:                     # 最后一页多带一条第 1 页的重复
            ids = [60 + i for i in range(15)] + [0]
        items = [_item(ann_id=f"id-{i}") for i in ids]
        return {"announcements": items, "totalAnnouncement": 75}

    srv.respond = override
    df = mod.fetch_day(srv.session(), day)
    assert srv.calls == [("", 1, f"{day}~{day}"), ("", 2, f"{day}~{day}"), ("", 3, f"{day}~{day}")]
    assert len(df) == 75                  # 76 条里同 URL 重复 1 条被去重
    assert df["ANNOUNCEMENT_URL"].nunique() == 75
    assert df["ANNOUNCEMENT_URL"].str.contains("id-0", regex=False).sum() == 1  # keep last


def test_fetch_day_splits_by_plate_when_over_3000():
    day = "2026-04-30"
    srv = FakeServer({
        "": ("cap", 3500),
        "szmb": (1400,), "szcy": (1200,), "shmb": (700,), "shkcp": (150,), "bj": (50,),
    })
    df = mod.fetch_day(srv.session(), day)
    # 全市场口径只打了第 1 页就识别超限，绝没有翻第 101 页
    assert ("", 1, f"{day}~{day}") in srv.calls
    assert [c for c in srv.calls if c[0] == ""] == [("", 1, f"{day}~{day}")]
    assert max(c[1] for c in srv.calls) <= 100
    assert all(c[2] == f"{day}~{day}" for c in srv.calls)
    assert len(srv.calls) == 1 + 47 + 40 + 24 + 5 + 2    # 各板块页数之和
    assert len(df) == 3500                                # 无漏
    assert df["ANNOUNCEMENT_URL"].nunique() == 3500       # 无重
    counts = {k: int(v) for k, v in df["SECURITY_CODE"].value_counts().items()}
    assert counts == {"000001": 1400, "300001": 1200, "600001": 700, "688001": 150, "830001": 50}


def test_fetch_day_raises_when_single_plate_still_over_3000():
    day = "2026-04-30"
    srv = FakeServer({
        "": ("cap", 3500),
        "szmb": ("cap", 3200),            # 单板块仍超 3000 → 必须向上抛，不静默截断
        "szcy": (1200,), "shmb": (700,), "shkcp": (150,), "bj": (50,),
    })
    with pytest.raises(mod.CapExceeded, match="szmb"):
        mod.fetch_day(srv.session(), day)
    assert [c[0] for c in srv.calls] == ["", "szmb"]      # szmb 抛错后不再往下打
    assert all(c[1] == 1 for c in srv.calls)


# ---------- read_base ----------

def test_read_base_rejects_polluted_duplicate_csv(tmp_path):
    # 老版垃圾表：32,670 行只有 3,000 个唯一 URL → None（自动触发整窗重建）
    uniq = [f"http://static/{i}" for i in range(3000)]
    rows = []
    for i in range(32670):
        rows.append({
            "SECURITY_CODE": "000001",
            "SECURITY_NAME": "平安银行",
            "ANNOUNCEMENT_TITLE": f"公告 {i}",
            "ANNOUNCEMENT_DATE": f"2026-12-{(i % 8) + 1:02d} 09:15:00",
            "ANNOUNCEMENT_URL": uniq[i % 3000],
        })
    p_polluted = tmp_path / "polluted.csv"
    pd.DataFrame(rows, columns=mod.COLUMNS).to_csv(p_polluted, index=False)
    assert mod.read_base(p_polluted, []) is None

    # 对照组：同样行数、全唯一 URL → 正常读回
    p_clean = tmp_path / "clean.csv"
    for r, u in zip(rows, [f"http://ok/{i}" for i in range(len(rows))]):
        r["ANNOUNCEMENT_URL"] = u
    pd.DataFrame(rows, columns=mod.COLUMNS).to_csv(p_clean, index=False)
    base = mod.read_base(p_clean, [])
    assert base is not None and len(base) == 32670
    assert base["SECURITY_CODE"].iloc[0] == "000001"

    # 缺文件 / 空表 / 缺列 / 无效日期清洗后为空 → None
    assert mod.read_base(tmp_path / "no-such.csv", []) is None
    p_empty = tmp_path / "empty.csv"
    pd.DataFrame(columns=mod.COLUMNS).to_csv(p_empty, index=False)
    assert mod.read_base(p_empty, []) is None
    p_missing_col = tmp_path / "missing_col.csv"
    pd.DataFrame(rows[:2]).drop(columns=["ANNOUNCEMENT_URL"]).to_csv(p_missing_col, index=False)
    assert mod.read_base(p_missing_col, []) is None
    p_bad = tmp_path / "bad_dates.csv"
    pd.DataFrame([
        {"SECURITY_CODE": "000001", "SECURITY_NAME": "x", "ANNOUNCEMENT_TITLE": "t",
         "ANNOUNCEMENT_DATE": "not-a-date", "ANNOUNCEMENT_URL": "u1"},
    ], columns=mod.COLUMNS).to_csv(p_bad, index=False)
    assert mod.read_base(p_bad, []) is None
    # 一行好一行坏 → 坏行被过滤，好行留下
    p_mixed = tmp_path / "mixed.csv"
    pd.DataFrame([
        {"SECURITY_CODE": "000001", "SECURITY_NAME": "x", "ANNOUNCEMENT_TITLE": "t",
         "ANNOUNCEMENT_DATE": "2026-12-07 09:15:00", "ANNOUNCEMENT_URL": "u1"},
        {"SECURITY_CODE": "000002", "SECURITY_NAME": "x", "ANNOUNCEMENT_TITLE": "t",
         "ANNOUNCEMENT_DATE": "9999-99-99", "ANNOUNCEMENT_URL": "u2"},
    ], columns=mod.COLUMNS).to_csv(p_mixed, index=False)
    base_mixed = mod.read_base(p_mixed, [])
    assert base_mixed is not None and len(base_mixed) == 1


# ---------- main：增量 / 重建 / 报错 / 裁剪 ----------

def test_main_incremental_fetches_only_tail_2_days_and_missing_workdays(tmp_path, monkeypatch, capsys):
    out = tmp_path / "disclosure_report.csv"
    win = mod.window_days(dt.datetime.fromisoformat(NOW_TUE))
    assert win[-2:] == ["2026-12-07", "2026-12-08"]

    # 场景一：近 30 天表齐全 → 只拉最近 2 个自然日
    _write_base(out, win)
    calls = _stub_fetch(monkeypatch)
    rc = mod.main(["--out", str(out), "--now", NOW_TUE])
    assert rc == 0
    assert calls == ["2026-12-07", "2026-12-08"]
    back = _read_back(out)
    assert len(back) == 30                                        # 每天一行，无重复膨胀
    assert back["ANNOUNCEMENT_DATE"].str[:10].nunique() == 30
    titles = dict(zip(back["ANNOUNCEMENT_DATE"].str[:10], back["ANNOUNCEMENT_TITLE"]))
    assert titles["2026-11-15"] == "old 2026-11-15"               # 旧行原样保留
    assert titles["2026-12-08"] == "fresh 2026-12-08"             # 尾部两天重刷成新行
    assert "fetched_days=2 mode=incremental:tail2+missing0" in capsys.readouterr().out
    assert list(out.parent.glob("*.tmp")) == []                   # 无临时文件残留

    # 场景二：中间缺一个工作日（2026-11-24，周二）→ 一并补拉
    out2 = tmp_path / "gap.csv"
    _write_base(out2, [d for d in win if d != "2026-11-24"])
    calls2 = _stub_fetch(monkeypatch)
    rc2 = mod.main(["--out", str(out2), "--now", NOW_TUE])
    assert rc2 == 0
    assert calls2 == ["2026-11-24", "2026-12-07", "2026-12-08"]
    back2 = _read_back(out2)
    assert back2["ANNOUNCEMENT_DATE"].str[:10].nunique() == 30     # 缺的日子补齐
    assert "fetched_days=3 mode=incremental:tail2+missing1" in capsys.readouterr().out


def test_main_rebuilds_when_base_only_covers_recent_3_days(tmp_path, monkeypatch, capsys):
    out = tmp_path / "short_base.csv"
    win = mod.window_days(dt.datetime.fromisoformat(NOW_TUE))
    _write_base(out, win[-3:])                                    # 只覆盖近 3 天、无重复
    calls = _stub_fetch(monkeypatch)
    rc = mod.main(["--out", str(out), "--now", NOW_TUE])
    assert rc == 0
    assert len(calls) == 30                                       # 整窗 30 天按日重建
    assert calls == win
    back = _read_back(out)
    assert len(back) == 30
    assert (back["ANNOUNCEMENT_TITLE"] == "fresh " + back["ANNOUNCEMENT_DATE"].str[:10]).all()
    assert "old " not in " ".join(back["ANNOUNCEMENT_TITLE"])     # 旧表 3 行没被合并进来
    assert "mode=rebuild:early10_empty" in capsys.readouterr().out


def test_main_sunday_and_force_full_rebuild_30_days(tmp_path, monkeypatch, capsys):
    win_sun = mod.window_days(dt.datetime.fromisoformat("2026-12-06T10:00:00+08:00"))  # 周日
    out = tmp_path / "sunday.csv"
    _write_base(out, win_sun)
    calls = _stub_fetch(monkeypatch)
    assert mod.main(["--out", str(out), "--now", "2026-12-06T10:00:00+08:00"]) == 0
    assert calls == win_sun                                       # 周日整窗 30 天
    assert "fetched_days=30 mode=rebuild:sunday" in capsys.readouterr().out

    win_tue = mod.window_days(dt.datetime.fromisoformat(NOW_TUE))
    out2 = tmp_path / "force_full.csv"
    _write_base(out2, win_tue)                                    # 表齐全也照样整窗重取
    calls2 = _stub_fetch(monkeypatch)
    assert mod.main(["--out", str(out2), "--now", NOW_TUE, "--force-full"]) == 0
    assert calls2 == win_tue
    assert "fetched_days=30 mode=rebuild:force_full" in capsys.readouterr().out


def test_main_upstream_error_leaves_existing_csv_untouched(tmp_path, monkeypatch):
    out = tmp_path / "keepme.csv"
    win = mod.window_days(dt.datetime.fromisoformat(NOW_TUE))
    _write_base(out, win)
    before = out.read_bytes()
    calls = _stub_fetch(monkeypatch, fail=("2026-12-08",))
    with pytest.raises(RuntimeError, match="upstream down"):
        mod.main(["--out", str(out), "--now", NOW_TUE])
    assert calls == ["2026-12-07", "2026-12-08"]                  # 抛错前已拉完 12-07
    assert out.read_bytes() == before                             # 旧 CSV 逐字节不动
    assert list(out.parent.glob("*.tmp")) == []                   # 无 .tmp 残留
    assert list(out.parent.glob(".*.tmp")) == []


def test_main_trims_rows_older_than_30_days(tmp_path, monkeypatch, capsys):
    out = tmp_path / "with_old_rows.csv"
    win = mod.window_days(dt.datetime.fromisoformat(NOW_TUE))
    _write_base(out, win + ["2026-10-01", "2026-10-15"])          # 窗口外还有旧行
    calls = _stub_fetch(monkeypatch)
    assert mod.main(["--out", str(out), "--now", NOW_TUE]) == 0
    assert calls == ["2026-12-07", "2026-12-08"]
    back = _read_back(out)
    days = set(back["ANNOUNCEMENT_DATE"].str[:10])
    assert "2026-10-01" not in days and "2026-10-15" not in days  # 超窗旧行被裁掉
    assert days == set(win)
    assert len(back) == 30


# ---------- 助手函数 ----------

def test_window_days_is_workday_and_write_atomic(tmp_path):
    win = mod.window_days(dt.datetime(2026, 12, 8, 2, 0, tzinfo=dt.timezone.utc))
    assert win == sorted(win) and len(win) == 30
    assert win[0] == "2026-11-09" and win[-1] == "2026-12-08"

    # fixture 强制 _TRADE_CAL=None → 退回 weekday()<5
    assert mod.is_workday("2026-12-07") is True                   # 周一
    assert mod.is_workday("2026-12-06") is False                  # 周日
    assert mod.is_workday("2026-11-28") is False                  # 周六

    # write_atomic：按 URL 去重(keep last) + 日期降序 + 代码升序 + 建目录 + 无 .tmp 残留
    p = tmp_path / "nested" / "disclosure_report.csv"
    df = pd.DataFrame([
        ["000002", "万科A", "t1", "2026-12-07 09:15:00", "u-old"],
        ["000001", "平安银行", "t2", "2026-12-07 10:00:00", "u-2"],
        ["000001", "平安银行", "t3", "2026-12-06 09:15:00", "u-3"],
        ["000001", "平安银行", "t-dup-new", "2026-12-07 09:15:00", "u-old"],  # 重复 URL，应留这条
    ], columns=mod.COLUMNS)
    mod.write_atomic(df, p)
    assert p.exists()
    assert list(p.parent.glob("*.tmp")) == [] and list(p.parent.glob(".*.tmp")) == []
    back = pd.read_csv(p, dtype={"SECURITY_CODE": str})
    assert list(back.columns) == mod.COLUMNS
    assert len(back) == 3
    assert back["ANNOUNCEMENT_URL"].tolist() == ["u-2", "u-old", "u-3"]   # 日期降序
    assert back.loc[back["ANNOUNCEMENT_URL"] == "u-old", "ANNOUNCEMENT_TITLE"].item() == "t-dup-new"
    assert back["SECURITY_CODE"].tolist() == ["000001", "000001", "000001"]


class FlakySession:
    def __init__(self, failures):
        self.failures = failures
        self.calls = 0

    def post(self, url, data=None, timeout=None):
        self.calls += 1
        if self.calls <= self.failures:
            raise RuntimeError("boom")
        return FakeResp({"announcements": [_item(ann_id="x1")], "totalAnnouncement": 1})


def test_query_page_retries_then_raises():
    s = FlakySession(failures=2)
    items, total = mod._query_page(s, "2026-12-07", 1)
    assert total == 1 and items[0]["announcementId"] == "x1"
    assert s.calls == 3 and len(_sleeps) == 2                     # 两次退避都走了桩

    s2 = FlakySession(failures=99)
    with pytest.raises(RuntimeError, match="cninfo query failed"):
        mod._query_page(s2, "2026-12-07", 1)
    assert s2.calls == 3                                          # 重试上限后抛异常
