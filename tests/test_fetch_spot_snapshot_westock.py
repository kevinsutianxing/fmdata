"""fetch_spot_snapshot_westock.py：全市场盘中快照（westock data_quote）。2026-11-28 立项。

上游、时钟、发消息全部换成假的，目录全在 tmp_path 里：不联网、不发消息、不碰真的 store。"""
import csv
import importlib.util
import io
import json
import os
import subprocess
import sys
from contextlib import redirect_stdout
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

SCRIPT = Path(os.environ.get("SPOT_SCRIPT", str(Path(__file__).resolve().parents[1] / "store" / "scripts" / "fetch_spot_snapshot_westock.py")))
spec = importlib.util.spec_from_file_location("fetch_spot_snapshot_westock", SCRIPT)
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)

CN = ZoneInfo("Asia/Shanghai")
OLD_COLS = ["ts_code", "name", "close", "pct_chg", "vol", "amount", "capture_ts", "source"]  # 2026-06 旧版的表头
IN = "2026-11-30T10:06:00"     # 周一盘中
SAT = "2026-11-28T10:00:00"    # 周六


def at(iso):
    return datetime.fromisoformat(iso).replace(tzinfo=CN)


class Fake:
    """假的 westock 客户端。记下每次调用带的代码；fail_at = 第几批抛错；drop = 每批丢掉多大比例的代码。"""

    def __init__(self, fail_at=None, drop=0.0):
        self.calls, self.fail_at, self.drop = [], fail_at, drop

    def call(self, tool, arguments=None, timeout=60):
        assert tool == "data_quote" and set(arguments) == {"codes"}
        codes = arguments["codes"].split(",")
        self.calls.append(list(codes))
        if self.fail_at == len(self.calls):
            raise RuntimeError('westock MCP isError: 查询行情异常: Post "http://x/proxy?app=openclaw&token=SECRETSECRET" timeout')
        data = {}
        for i, c in enumerate(codes):
            if i < int(len(codes) * self.drop):
                continue
            data[c] = {"code": c, "name": "名字" + c[-3:], "price": 10.5, "change_percent": 1.23, "volume": 100,
                       "amount": 105000, "time": "2026-11-30 10:05:00"}
        return [json.dumps({"ok": True, "data": data})]


@pytest.fixture
def box(tmp_path, monkeypatch):
    """临时 store（2500 只股票 + 1 行废数据）、临时日志目录、记下告警调用。"""
    store, logs = tmp_path / "store", tmp_path / "logs"
    (store / "reference").mkdir(parents=True)
    codes = ["%06d.SH" % i for i in range(600000, 601000)] + ["%06d.SZ" % i for i in range(1, 1001)] + ["%06d.BJ" % i for i in range(920000, 920500)]
    with open(store / "reference" / "stock_list.csv", "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(["ts_code", "symbol", "name", "market"])
        w.writerows([[c, c[:6], "x" + c[-3:], "m"] for c in codes] + [["bad", "bad", "bad", "m"]])
    sent = []
    monkeypatch.setattr(m, "STORE", store)
    monkeypatch.setattr(m, "LOG_DIR", logs)
    monkeypatch.setattr(m, "OUT", store / "market" / "spot_snapshot.csv")
    monkeypatch.setattr(m, "UNIVERSE", store / "reference" / "stock_list.csv")
    monkeypatch.setattr(m, "STREAK", logs / ".spot_snapshot_fail_streak")
    monkeypatch.setattr(m, "send_alert", lambda title, body: sent.append((title, body)))  # 发消息换成记账
    return sent


def run(**kw):
    out = io.StringIO()
    with redirect_stdout(out):
        rc = m.run(**kw)
    return rc, out.getvalue()


def good_snapshot(box):
    rc, _ = run(now=at(IN), fetch=m.Fetch(Fake()))
    assert rc == 0 and m.OUT.exists()
    return m.OUT.read_bytes()


# ---------- 取数与写盘 ----------

def test_universe_maps_codes_in_order(box):
    pairs = m.universe()
    assert len(pairs) == 2500
    assert [pairs[i] for i in (0, 1000, 2000)] == [("600000.SH", "sh600000"), ("000001.SZ", "sz000001"), ("920000.BJ", "bj920000")]


def test_quotes_are_fetched_in_batches_of_1000(box):
    fake = Fake()
    got = m.Fetch(fake).quotes([wc for _, wc in m.universe()])
    assert [len(c) for c in fake.calls] == [1000, 1000, 500] and len(got) == 2500


def test_any_batch_failure_raises_instead_of_returning_partial(box):
    with pytest.raises(RuntimeError, match="timeout"):
        m.Fetch(Fake(fail_at=2)).quotes([wc for _, wc in m.universe()])


def test_build_rows_keeps_old_fields_and_never_invents_values(box):
    rows = m.build_rows(
        [("600000.SH", "sh600000"), ("000001.SZ", "sz000001"), ("920000.BJ", "bj920000")],
        {"sh600000": {"code": "sh600000", "name": "浦发银行", "price": 10.55, "change_percent": -1.59, "volume": 798730,
                      "amount": 844421832, "time": "2026-11-30 10:05:00"},
         "sz000001": {"code": "sz000001", "name": "平安银行"}, "bj920000": "不是一条记录"})
    assert [r["ts_code"] for r in rows] == ["600000.SH", "000001.SZ"]  # 没取到记录的不留行
    assert rows[0] == {"ts_code": "600000.SH", "name": "浦发银行", "close": 10.55, "pct_chg": -1.59, "vol": 798730,
                       "amount": 844421832, "quote_time": "2026-11-30 10:05:00"}
    assert rows[1]["close"] is None and rows[1]["name"] == "平安银行"  # 缺的字段留空


def test_written_file_is_old_schema_plus_quote_time(box):
    pairs = m.universe()[:3]
    assert m.write(m.build_rows(pairs, {wc: {"code": wc, "price": 1.0} for _, wc in pairs}), at(IN)) == 3
    with open(m.OUT, encoding="utf-8", newline="") as f:
        assert next(csv.reader(f)) == OLD_COLS + ["quote_time"]
    rows = list(csv.DictReader(open(m.OUT, encoding="utf-8")))
    assert [r["ts_code"] for r in rows] == [p[0] for p in pairs]
    assert all(r["capture_ts"] == "2026-11-30 10:06:00" and r["source"] == "westock" and r["quote_time"] == "" for r in rows)
    assert [p.name for p in m.OUT.parent.iterdir()] == [m.OUT.name]  # 临时文件没留下


# ---------- 交易时段 ----------

def test_clock_is_beijing_time_unless_overridden(box, monkeypatch):
    monkeypatch.delenv("SPOT_SNAPSHOT_NOW", raising=False)
    now = m.now_cn()
    assert now.utcoffset().total_seconds() == 8 * 3600 and abs((now - datetime.now(CN)).total_seconds()) < 5
    monkeypatch.setenv("SPOT_SNAPSHOT_NOW", SAT)
    assert m.now_cn() == at(SAT) and m.now_cn().tzinfo is CN


@pytest.mark.parametrize("iso, live", [
    (SAT, False),                      # 周六
    ("2026-11-30T08:00:00", False), ("2026-11-30T09:24:00", False), ("2026-11-30T09:25:00", True),
    ("2026-11-30T12:00:00", True), ("2026-11-30T15:05:00", True), ("2026-11-30T15:06:00", False),
    ("2026-10-01T10:00:00", False),    # 国节休市，按统一交易日历
    ("2026-10-08T10:00:00", True),
])
def test_session_gate(box, iso, live):
    assert m.in_session(at(iso)) is live


def test_session_gate_falls_back_to_weekdays_without_calendar(box, monkeypatch):
    monkeypatch.setattr(m, "calendar_open_day", lambda day: None)
    assert m.in_session(at("2026-10-01T10:00:00")) is True and m.in_session(at(SAT)) is False


def test_outside_session_does_nothing(box):
    fake = Fake()
    rc, out = run(now=at(SAT), fetch=m.Fetch(fake))
    assert rc == 0 and "skip 非交易时段" in out and fake.calls == [] and not m.OUT.exists() and not m.STREAK.exists()


def test_force_captures_outside_session(box):
    fake = Fake()
    rc, out = run(force=True, now=at(SAT), fetch=m.Fetch(fake))
    assert rc == 0 and "OK rows=2500" in out and len(fake.calls) == 3 and m.OUT.exists()
    assert m.STREAK.read_text() == "0"


def test_dry_run_fetches_outside_session_but_writes_nothing(box):
    fake = Fake()
    rc, out = run(dry_run=True, now=at(SAT), fetch=m.Fetch(fake))
    assert rc == 0 and "dry-run 取到 2500 / 2500 只" in out and len(fake.calls) == 3
    assert not m.OUT.exists() and not m.STREAK.exists()


# ---------- 护栏与告警 ----------

def test_short_result_keeps_the_old_snapshot(box):
    before = good_snapshot(box)
    rc, out = run(now=at(IN), fetch=m.Fetch(Fake(drop=0.2)))
    assert rc == 1 and "FAIL" in out and "只取到 2000 / 2500 只" in out
    assert m.OUT.read_bytes() == before and m.STREAK.read_text() == "1" and box == []


def test_batch_failure_keeps_the_old_snapshot_and_redacts_the_error(box):
    before = good_snapshot(box)
    rc, out = run(now=at(IN), fetch=m.Fetch(Fake(fail_at=2)))
    assert rc == 1 and "FAIL" in out and "SECRETSECRET" not in out and "token=***" in out
    assert m.OUT.read_bytes() == before and box == []


def test_alert_once_on_the_third_failure_then_reset_by_success(box):
    for i in range(2):
        assert run(now=at(IN), fetch=m.Fetch(Fake(fail_at=1)))[0] == 1
    assert box == [] and m.STREAK.read_text() == "2"
    assert run(now=at(IN), fetch=m.Fetch(Fake(fail_at=1)))[0] == 1
    assert len(box) == 1 and box[0][0].startswith("fmdata盘中快照:westock 连续 3 次") and box[0][1].startswith("【需处理】")
    assert run(now=at(IN), fetch=m.Fetch(Fake(fail_at=1)))[0] == 1 and len(box) == 1  # 同一段故障里不再发
    assert run(now=at(IN), fetch=m.Fetch(Fake()))[0] == 0 and m.STREAK.read_text() == "0"
    for _ in range(2):
        run(now=at(IN), fetch=m.Fetch(Fake(fail_at=1)))
    assert len(box) == 1
    run(now=at(IN), fetch=m.Fetch(Fake(fail_at=1)))
    assert len(box) == 2  # 清零后重新数到 3 才再发


def test_forced_failure_outside_session_does_not_count(box):
    rc, out = run(force=True, now=at(SAT), fetch=m.Fetch(Fake(fail_at=1)))
    assert rc == 1 and "FAIL" in out and box == [] and not m.STREAK.exists()


def test_no_alert_env_only_counts(box, monkeypatch):
    """SPOT_SNAPSHOT_NO_ALERT=1：数到 3 也不发（演练用）。"""
    monkeypatch.setenv("SPOT_SNAPSHOT_NO_ALERT", "1")
    for _ in range(3):
        run(now=at(IN), fetch=m.Fetch(Fake(fail_at=1)))
    assert box == [] and m.STREAK.read_text() == "3"


# ---------- 命令行 ----------

def cli(*args, store, now, extra_env=None):
    env = dict(os.environ, FMDATA_STORE=str(store), FMDATA_LOG_DIR=str(store / "logs"), SPOT_SNAPSHOT_NOW=now,
               SPOT_SNAPSHOT_NO_ALERT="1", **(extra_env or {}))
    return subprocess.run([sys.executable, str(SCRIPT), *args], capture_output=True, text=True, env=env, timeout=60)


def test_cli_help_and_unknown_flag(tmp_path):
    p = cli("--help", store=tmp_path, now=SAT)
    assert p.returncode == 0 and "--force" in p.stdout and "--dry-run" in p.stdout
    assert cli("--no-such-flag", store=tmp_path, now=SAT).returncode != 0


def test_cli_skips_outside_session_without_touching_anything(tmp_path):
    p = cli(store=tmp_path, now=SAT)
    assert p.returncode == 0 and "skip 非交易时段" in p.stdout
    assert [x.name for x in tmp_path.iterdir()] == []  # 没建目录、没写文件、没读股票清单、没联网


def test_cli_reports_a_broken_universe_in_session(tmp_path):
    p = cli(store=tmp_path, now=IN)
    assert p.returncode == 1 and "FAIL" in p.stdout
    assert (tmp_path / "logs" / ".spot_snapshot_fail_streak").read_text() == "1"


def test_cli_dryrun_env_means_dry_run(tmp_path):
    """演练 cron 行靠它：DRYRUN=1 等同 --dry-run——周六也照样往下走，但不写文件、不动失败计数。"""
    p = cli(store=tmp_path, now=SAT, extra_env={"DRYRUN": "1"})
    assert p.returncode == 1 and "skip" not in p.stdout and "FAIL" in p.stdout   # 空 store，走到读股票清单才失败
    assert [x.name for x in tmp_path.iterdir()] == []
