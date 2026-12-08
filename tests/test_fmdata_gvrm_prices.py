"""fmdata_gvrm_prices 离线单元测试（2026-12-08 改「每班只取第 1 页 + 复权基准核对 + 对不上整段重取 + 周日/--force-full 整取」时立）。

覆盖：collect 的 max_pages=1（只回第 1 页、和多次翻页结果的最近一段逐格相同）、
      load_existing 往返与坏表拒绝（缺文件/空文件/只有表头/缺列/坏数值/短行）、
      merge_existing 的重叠追加（新日子计数、重叠处第 1 页赢）、无重叠 / 复权基准变了
      返 None、重叠处只差 1e-8 仍算对得上、
      main 的增量（20 只各 1 次上游调用、输出 = 旧表 + 新日子、与 --force-full 整取
      逐字节相同、rebased / no_overlap 那只整段重取其余仍 1 页、周日 / --force-full /
      表不可用全部整段、无新数逐字节重写且 mtime 更新、校验失败旧文件逐字节不变且
      无 .tmp 残留、16:15 前不要当天的棒增量与整取两条路都管）、限频重试后成功。
全离线：westock 客户端换成假的（按代码返回预置 nodes、计数调用、可指定第 N 次调用
抛限频错误），dotenv 与 fmdata.recipe_fetcher 用 sys.modules 假模块顶掉——
不发网络请求、不读 .env、不建真客户端。

🔴 两道闸（照 tests/test_compute_tech_signals.py，SZ3-105）：
  1. 脚本一加载完，就把它的 OUTPUT 换成临时目录下的路径；
  2. 每个用例期间，往 /data/fmdata/store 下写文件 / 改名 / 覆盖一律报错
     （~/fmdata 是 /data/fmdata 的符号链接，路径先 realpath 再比）。
"""
import builtins
import csv
import importlib.util
import io
import json
import os
import sys
import tempfile
import time
import types
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

SCRIPT = Path(os.environ.get("GVRM_PRICES_SCRIPT") or "/data/fmdata/scripts/fmdata_gvrm_prices.py")
PROD_STORE = "/data/fmdata/store/"          # ~/fmdata 是它的符号链接，路径先 realpath 再比

_spec = importlib.util.spec_from_file_location("fmdata_gvrm_prices", SCRIPT)
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)  # 顶层只有常量、计数壳与函数定义，__main__ 保护，无副作用

_SANDBOX = tempfile.TemporaryDirectory(prefix="gvrm-prices-test-")
SANDBOX_DIR = Path(_SANDBOX.name)
mod.OUTPUT = SANDBOX_DIR / "gvrm_adjusted_prices.csv"   # 闸 1：从这一行起只能写临时目录


def _in_prod_store(path) -> bool:
    try:
        return os.path.realpath(os.fsdecode(path)).startswith(PROD_STORE)
    except (TypeError, ValueError):                        # 文件描述符之类：不是路径
        return False


@pytest.fixture(autouse=True)
def _no_writes_into_production_store(monkeypatch):
    """闸 2：用例期间往生产 store 里写（含改名进去）一律报错；sleep 换成空操作。"""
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
    monkeypatch.setattr(time, "sleep", lambda *_: None)


# ---------------------------------------------------------------- 假上游与注入

CN = ZoneInfo("Asia/Shanghai")
END = "2026-12-08"                                             # 周二；历史都停在这天
END_OLD = "2025-01-30"                                         # 周四；「旧年代」历史停在这天
TUE_EVENING = datetime(2026, 12, 8, 19, 0, tzinfo=CN)          # 周二盘后：今天的棒算
EVENING = datetime(2026, 12, 8, 17, 0, tzinfo=CN)              # 16:15 之后
MORNING = datetime(2026, 12, 8, 10, 0, tzinfo=CN)              # 16:15 之前
SUNDAY = datetime(2026, 12, 13, 10, 0, tzinfo=CN)              # 周日
OLD_EVENING = datetime(2025, 1, 30, 19, 0, tzinfo=CN)
PAGE = 220                     # 假上游每页只回这么多根（模拟 limit=10000 不被全额满足）
STOCK_CODES = {"sz300750", "sh600519", "sz300059", "sz300308",
               "sz300502", "sh688256", "sh688041", "sz002594"}
NEW_DAYS = ["2026-12-04", "2026-12-07", "2026-12-08"]          # 末尾 3 个交易日


def bdays_back(end_iso, n):
    out, d = [], date.fromisoformat(end_iso)
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d)
        d -= timedelta(days=1)
    return sorted(out)


def make_nodes(days, base=10.0):
    px, nodes = base, []
    for d in days:
        o = round(px, 2)
        c = round(px + 0.1, 2)
        h = round(max(o, c) + 0.2, 2)
        low = round(min(o, c) - 0.2, 2)
        nodes.append({"date": d.isoformat(), "open": o, "high": h, "low": low, "last": c})
        px += 0.05
    return nodes


def default_histories(end=END):
    return {code: make_nodes(bdays_back(end, 320 if code in STOCK_CODES else 260))
            for code in mod.SYMBOLS}


class FakeWestock:
    """按代码返回预置 nodes；计数调用；fail_on=第 N 次（1 起）抛限频错误。"""

    def __init__(self, histories, page_size=PAGE, fail_on=None):
        self.histories = histories
        self.page_size = page_size
        self.fail_on = fail_on
        self.calls = 0

    def call(self, tool, params, timeout=None):
        self.calls += 1
        if self.fail_on is not None and self.calls == self.fail_on:
            raise RuntimeError("westock 限频")
        assert tool == "data_kline"
        history = self.histories[params["code"]]
        end = params.get("end")
        if end:
            end_d = date.fromisoformat(end)
            window = [n for n in history if date.fromisoformat(n["date"]) <= end_d]
        else:
            window = history
        nodes = window[-self.page_size:]
        return [json.dumps({"ok": True, "data": {"nodes": nodes}})]


def run_main(monkeypatch, histories, out, force_full=False, now=None, fail_on=None):
    """把 _WestockMcpClient / dotenv 顶成假的再跑 main，返回计数假客户端。"""
    fake = FakeWestock(histories, fail_on=fail_on)
    fm = types.ModuleType("fmdata")
    rf = types.ModuleType("fmdata.recipe_fetcher")
    rf._WestockMcpClient = lambda: fake
    fm.recipe_fetcher = rf
    dv = types.ModuleType("dotenv")
    dv.load_dotenv = lambda *a, **k: None
    monkeypatch.setitem(sys.modules, "fmdata", fm)
    monkeypatch.setitem(sys.modules, "fmdata.recipe_fetcher", rf)
    monkeypatch.setitem(sys.modules, "dotenv", dv)
    mod.main(force_full=force_full, out=out, now=now)
    return fake


# ---------------------------------------------------------------- CSV 辅助

def read_rows(path):
    with open(path, "r", encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


def _split_csv_lines(text):
    eol = "\r\n" if "\r\n" in text else "\n"
    lines = text.split(eol)
    if lines and lines[-1] == "":
        lines = lines[:-1]
    return eol, lines


def truncate_csv(src, dst, drop_last):
    """整份 CSV 每只标的掐掉最后 drop_last 行，其余逐字节保留。"""
    eol, lines = _split_csv_lines(Path(src).read_text(encoding="utf-8"))
    groups, order = {}, []
    for ln in lines[1:]:
        sym = ln.split(",", 1)[0]
        if sym not in groups:
            groups[sym] = []
            order.append(sym)
        groups[sym].append(ln)
    out = [lines[0]]
    for sym in order:
        rows = groups[sym]
        out.extend(rows[: len(rows) - drop_last])
    Path(dst).write_text(eol.join(out) + eol, encoding="utf-8")


def mutate_close(path, symbol, from_last, factor):
    """把某只标的倒数第 from_last 行的 close 乘 factor（伪造复权基准变化）。"""
    eol, lines = _split_csv_lines(Path(path).read_text(encoding="utf-8"))
    idx = [i for i, ln in enumerate(lines) if ln.split(",", 1)[0] == symbol]
    parts = lines[idx[len(idx) - from_last]].split(",")
    parts[6] = repr(float(parts[6]) * factor)
    lines[idx[len(idx) - from_last]] = ",".join(parts)
    Path(path).write_text(eol.join(lines) + eol, encoding="utf-8")


# ---------------------------------------------------------------- 用例

def test_guard_output_is_sandboxed_and_writes_into_production_are_blocked():
    assert os.path.realpath(mod.OUTPUT).startswith(str(SANDBOX_DIR))
    assert not os.path.realpath(mod.OUTPUT).startswith(PROD_STORE)
    prod = Path("/data/fmdata/store/market/gvrm_adjusted_prices.csv")
    m0 = prod.stat().st_mtime_ns
    sandbox_file = SANDBOX_DIR / "probe_src.csv"
    sandbox_file.write_text("x", encoding="utf-8")             # 写沙箱放行
    with pytest.raises(RuntimeError):
        with open("/data/fmdata/store/market/__guard_probe.csv", "w", encoding="utf-8") as fh:
            fh.write("x")
    with pytest.raises(RuntimeError):
        os.replace(sandbox_file, "/data/fmdata/store/market/__guard_probe.csv")
    assert prod.stat().st_mtime_ns == m0
    assert prod.read_text(encoding="utf-8").startswith("symbol,market,date,open,high,low,close")


def test_collect_max_pages_one_returns_first_page_only():
    h = default_histories()
    fake = FakeWestock(h)
    page1 = mod.collect(fake, "sz300750", today=TUE_EVENING, max_pages=1)
    assert fake.calls == 1
    assert len(page1) == PAGE
    full = mod.collect(FakeWestock(h), "sz300750", today=TUE_EVENING)
    assert len(full) == 320
    for day, vals in page1.items():                            # 最近一段逐格相同
        assert full[day] == vals
    assert min(page1) == sorted(full)[len(full) - PAGE]
    fake_etf = FakeWestock(h)
    page1_etf = mod.collect(fake_etf, "hk00700", today=TUE_EVENING, max_pages=1)
    assert fake_etf.calls == 1 and len(page1_etf) == PAGE


def test_load_existing_roundtrip_and_rejects_bad_files(tmp_path):
    p = tmp_path / "tbl.csv"
    p.write_text(
        "symbol,market,date,open,high,low,close\r\n"
        "00700.HK,HK,2026-12-07,1.5,2.5,1.4,2.4\r\n"
        "300750.SZ,A_SHARE,2026-12-07,10.0,10.5,9.8,10.2\r\n",
        encoding="utf-8")
    got = mod.load_existing(p)
    assert got == {"00700.HK": {"2026-12-07": (1.5, 2.5, 1.4, 2.4)},
                   "300750.SZ": {"2026-12-07": (10.0, 10.5, 9.8, 10.2)}}
    assert all(isinstance(v, float) for row in got.values() for vals in row.values() for v in vals)
    assert mod.load_existing(tmp_path / "missing.csv") is None          # 缺文件
    (tmp_path / "empty.csv").write_text("", encoding="utf-8")
    assert mod.load_existing(tmp_path / "empty.csv") is None            # 空文件
    (tmp_path / "header.csv").write_text(
        "symbol,market,date,open,high,low,close\r\n", encoding="utf-8")
    assert mod.load_existing(tmp_path / "header.csv") is None           # 只有表头（空表）
    (tmp_path / "nocol.csv").write_text(
        "symbol,market,date,open,high,low\r\n00700.HK,HK,2026-12-07,1.5,2.5,1.4\r\n",
        encoding="utf-8")
    assert mod.load_existing(tmp_path / "nocol.csv") is None            # 缺 close 列
    (tmp_path / "badval.csv").write_text(
        "symbol,market,date,open,high,low,close\r\n00700.HK,HK,2026-12-07,abc,2.5,1.4,2.4\r\n",
        encoding="utf-8")
    assert mod.load_existing(tmp_path / "badval.csv") is None           # 解析不出数值
    (tmp_path / "short.csv").write_text(
        "symbol,market,date,open,high,low,close\r\n00700.HK,HK,2026-12-07,1.5,2.5,1.4\r\n",
        encoding="utf-8")
    assert mod.load_existing(tmp_path / "short.csv") is None            # 短行


def test_merge_existing_appends_new_days_when_overlap_matches():
    existing = {f"2026-01-{d:02d}": (1.0, 2.0, 0.9, 1.5) for d in range(1, 11)}
    page1 = {**{f"2026-01-{d:02d}": (1.0, 2.0, 0.9, 1.5) for d in range(6, 11)},
             "2026-01-11": (1.1, 2.1, 1.0, 1.6),
             "2026-01-12": (1.2, 2.2, 1.1, 1.7)}
    merged, status = mod.merge_existing("x", existing, page1)
    assert status == "ok +2 new"
    assert len(merged) == 12
    assert merged["2026-01-11"] == (1.1, 2.1, 1.0, 1.6)        # 新日子进来了
    assert merged["2026-01-05"] == (1.0, 2.0, 0.9, 1.5)        # 旧日子照留
    merged2, status2 = mod.merge_existing("x", existing, dict(existing))
    assert status2 == "ok +0 new" and merged2 == existing


def test_merge_existing_returns_none_on_no_overlap_or_rebase():
    a = {"2026-01-05": (1.0, 2.0, 0.9, 1.5)}
    b = {"2026-02-05": (1.0, 2.0, 0.9, 1.5)}
    assert mod.merge_existing("x", a, b) == (None, "no_overlap")
    assert mod.merge_existing("x", None, a) == (None, "no_overlap")
    assert mod.merge_existing("x", {}, a) == (None, "no_overlap")
    moved = {"2026-01-05": (1.0, 2.0, 0.9, 1.505)}             # 差 0.005，超出容差
    assert mod.merge_existing("x", a, moved) == (None, "rebased")
    tiny = {"2026-01-05": (1.0, 2.0, 0.9, 1.5 + 1e-8)}         # 只差 1e-8：仍算对得上
    merged, status = mod.merge_existing("x", a, tiny)
    assert status == "ok +0 new"
    assert merged["2026-01-05"] == tiny["2026-01-05"]          # 重叠处第 1 页的值赢


def test_main_incremental_calls_upstream_once_per_symbol(tmp_path, monkeypatch, capsys):
    h = default_histories()
    full = tmp_path / "full.csv"
    run_main(monkeypatch, h, full, force_full=True, now=TUE_EVENING)
    capsys.readouterr()
    base = tmp_path / "base.csv"
    truncate_csv(full, base, drop_last=3)
    old_bytes = base.read_bytes()
    old_rows = read_rows(base)
    fake = run_main(monkeypatch, h, base, now=TUE_EVENING)
    assert fake.calls == 20                                    # 20 只 → 20 次调用
    out_text = capsys.readouterr().out
    assert "published rows=" in out_text and "calls=20 how=page1:20 full:0" in out_text
    assert out_text.count(" how=page1\n") == 20 and out_text.count(" how=full\n") == 0
    new_rows = read_rows(base)
    assert len(new_rows) == len(old_rows) + 3 * 20             # 旧表 + 新日子
    by_key = {(r["symbol"], r["date"]): r for r in new_rows}
    for r in old_rows:
        assert by_key[(r["symbol"], r["date"])] == r           # 旧行原样保留
    for code, (market, symbol) in mod.SYMBOLS.items():
        node_by_date = {n["date"]: n for n in h[code]}
        for d in NEW_DAYS:
            r = by_key[(symbol, d)]
            n = node_by_date[d]
            assert (float(r["open"]), float(r["high"]), float(r["low"]), float(r["close"])) == \
                   (n["open"], n["high"], n["low"], n["last"])
    assert base.read_bytes() != old_bytes


def test_main_incremental_output_equals_full_pull_when_upstream_unchanged(tmp_path, monkeypatch):
    h = default_histories()
    full = tmp_path / "full.csv"
    run_main(monkeypatch, h, full, force_full=True, now=TUE_EVENING)
    base = tmp_path / "base.csv"
    truncate_csv(full, base, drop_last=3)                      # 缺最后 3 天的底表
    inc = tmp_path / "inc.csv"
    run_main(monkeypatch, h, inc, now=TUE_EVENING)
    ful = tmp_path / "ful.csv"
    run_main(monkeypatch, h, ful, force_full=True, now=TUE_EVENING)
    assert inc.read_bytes() == ful.read_bytes()                # 逐字节相同


def test_main_repulls_whole_symbol_when_rebased(tmp_path, monkeypatch, capsys):
    h = default_histories()
    full = tmp_path / "full.csv"
    run_main(monkeypatch, h, full, force_full=True, now=TUE_EVENING)
    capsys.readouterr()
    base = tmp_path / "base.csv"
    truncate_csv(full, base, drop_last=3)
    mutate_close(base, "00700.HK", from_last=5, factor=1.01)   # 重叠处一格变了
    fake = run_main(monkeypatch, h, base, now=TUE_EVENING)
    out_text = capsys.readouterr().out
    assert "00700.HK 第 1 页和表里对不上（rebased），整段重取" in out_text
    assert out_text.count(" how=full\n") == 1 and out_text.count(" how=page1\n") == 19
    assert fake.calls == 20 + 3                    # 20 只各 1 页 + 00700 整段重取 3 页
    rows = [r for r in read_rows(base) if r["symbol"] == "00700.HK"]
    assert len(rows) == 260                                    # 该只回到整段历史
    node_by_date = {n["date"]: n for n in h["hk00700"]}
    bad_day = sorted(node_by_date)[-5]
    r = {r["date"]: r for r in rows}[bad_day]                  # 变掉的那格回到上游值
    assert (float(r["open"]), float(r["close"])) == (node_by_date[bad_day]["open"],
                                                     node_by_date[bad_day]["last"])
    others = {r["symbol"] for r in read_rows(base)}            # 其余 19 只仍在
    assert len(others) == 20


def test_main_repulls_when_first_page_has_no_overlap(tmp_path, monkeypatch, capsys):
    h_old = default_histories(end=END_OLD)
    base = tmp_path / "base.csv"
    run_main(monkeypatch, h_old, base, force_full=True, now=OLD_EVENING)
    old_rows = read_rows(base)                                 # 全部停在旧年代
    assert all(r["date"] <= END_OLD for r in old_rows)
    capsys.readouterr()
    h_new = dict(h_old)
    h_new["hk09988"] = make_nodes(bdays_back(END, 260), base=50.0)   # 只这只换成了新年代
    fake = run_main(monkeypatch, h_new, base, now=TUE_EVENING)
    out_text = capsys.readouterr().out
    assert "09988.HK 第 1 页和表里对不上（no_overlap），整段重取" in out_text
    assert out_text.count(" how=full\n") == 1 and out_text.count(" how=page1\n") == 19
    assert fake.calls == 20 + 3                    # 20 只各 1 页 + 09988 整段重取 3 页
    rows = read_rows(base)
    r09988 = [r for r in rows if r["symbol"] == "09988.HK"]
    assert len(r09988) == 260 and any(r["date"] == END for r in r09988)
    assert all(r["date"] > END_OLD for r in r09988)            # 旧年代的日子被整段换掉
    by_key = {(r["symbol"], r["date"]): r for r in rows}
    r_rest = [r for r in old_rows if r["symbol"] != "09988.HK"]
    assert all(by_key[(r["symbol"], r["date"])] == r for r in r_rest)   # 其余 19 只照旧


def test_main_sunday_and_force_full_pull_everything(tmp_path, monkeypatch, capsys):
    h = default_histories()
    base = tmp_path / "base.csv"                               # 一份完好可用的表
    run_main(monkeypatch, h, base, force_full=True, now=TUE_EVENING)
    capsys.readouterr()
    ref = tmp_path / "ref.csv"
    ref_fake = run_main(monkeypatch, h, ref, force_full=True, now=TUE_EVENING)
    ref_calls, ref_bytes = ref_fake.calls, ref.read_bytes()
    capsys.readouterr()

    out_sun = tmp_path / "sun.csv"
    fake = run_main(monkeypatch, h, out_sun, now=SUNDAY)       # 周日：整取
    out_text = capsys.readouterr().out
    assert "周日整取：全部标的整段重取" in out_text
    assert out_text.count(" how=full\n") == 20 and out_text.count(" how=page1\n") == 0
    assert fake.calls == ref_calls and out_sun.read_bytes() == ref_bytes

    out_miss = tmp_path / "missing.csv"                        # 表不可用：整取
    fake = run_main(monkeypatch, h, out_miss, now=TUE_EVENING)
    out_text = capsys.readouterr().out
    assert "现有表不可用" in out_text
    assert out_text.count(" how=full\n") == 20
    assert fake.calls == ref_calls and out_miss.read_bytes() == ref_bytes


def test_main_no_new_data_rewrites_identical_bytes(tmp_path, monkeypatch):
    h = default_histories()
    base = tmp_path / "base.csv"
    run_main(monkeypatch, h, base, force_full=True, now=TUE_EVENING)
    before = base.read_bytes()
    t_old = time.time() - 3600
    os.utime(base, (t_old, t_old))
    fake = run_main(monkeypatch, h, base, now=TUE_EVENING)     # 上游没变：只翻第 1 页
    assert fake.calls == 20
    assert base.read_bytes() == before                         # 内容逐字节不变
    assert base.stat().st_mtime > t_old                        # mtime 更新（重写了文件）


def test_main_validation_error_leaves_file_untouched(tmp_path, monkeypatch, capsys):
    h = default_histories()
    base = tmp_path / "base.csv"
    run_main(monkeypatch, h, base, force_full=True, now=TUE_EVENING)
    before = base.read_bytes()
    capsys.readouterr()
    bad = dict(h["hk00700"][-1])
    bad["high"] = float(bad["open"]) - 1.0                     # 第 1 页里一格 OHLC 不一致
    h_bad = {**h, "hk00700": h["hk00700"][:-1] + [bad]}
    with pytest.raises(ValueError):
        run_main(monkeypatch, h_bad, base, now=TUE_EVENING)
    assert base.read_bytes() == before                         # 旧文件逐字节不变
    assert not list(base.parent.glob(".*.tmp"))                # 无 .tmp 残留


def test_now_before_1615_excludes_todays_bar_in_both_paths(tmp_path, monkeypatch):
    h = default_histories()                                    # 上游带 2026-12-08 当天的棒
    base = tmp_path / "base.csv"
    run_main(monkeypatch, h, base, force_full=True, now=MORNING)   # 底表里没有今天的棒
    assert all(r["date"] != END for r in read_rows(base))
    fake = run_main(monkeypatch, h, base, now=MORNING)         # 增量路径（16:15 前）
    assert fake.calls == 20
    assert all(r["date"] != END for r in read_rows(base))
    out_full = tmp_path / "full_morning.csv"
    run_main(monkeypatch, h, out_full, force_full=True, now=MORNING)   # 整取路径（16:15 前）
    assert all(r["date"] != END for r in read_rows(out_full))
    fake = run_main(monkeypatch, h, base, now=EVENING)         # 16:15 之后：今天的棒进表
    assert fake.calls == 20
    assert any(r["date"] == END for r in read_rows(base))
    out_full2 = tmp_path / "full_evening.csv"
    run_main(monkeypatch, h, out_full2, force_full=True, now=EVENING)
    assert any(r["date"] == END for r in read_rows(out_full2))


def test_rate_limit_error_is_retried_and_succeeds(tmp_path, monkeypatch, capsys):
    h = default_histories()
    base = tmp_path / "base.csv"
    run_main(monkeypatch, h, base, force_full=True, now=TUE_EVENING)
    before = base.read_bytes()
    capsys.readouterr()
    fake = run_main(monkeypatch, h, base, now=TUE_EVENING, fail_on=20)   # 第 20 次调用限频
    assert fake.calls == 21                                    # 重试一次后成功
    assert base.read_bytes() == before
    assert "calls=21 how=page1:20 full:0" in capsys.readouterr().out
