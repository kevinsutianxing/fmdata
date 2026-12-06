#!/usr/bin/env python3
"""全市场盘中快照（A 股实时行情，只留最新一份）——2026-11-28 起用腾讯自选股 westock（用户定）。

2026-06 的旧生产者（新浪 spot 经 QG 代理）从 06-13 起就没再更新，11-28 退役；这个脚本照它的设计重做：
盘中抓全市场实时行情 → 原子覆盖写 store/market/spot_snapshot.csv。消费者读 GET /data/spot_snapshot（秒回），
不再各自去打上游。非交易时段什么都不做，上一次的快照留在盘上，capture_ts 说明它是几点的。

用法：python3 fetch_spot_snapshot_westock.py [--force] [--dry-run]
  --force    不看交易时段，现在就抓一次（手工补抓；盘后抓到的是收盘行情，看 quote_time 列）
  --dry-run  同样不看交易时段：抓一次、自检、打印摘要，不写文件、不动失败计数
排班：cron 每 5 分钟一次（9–15 点，周一到周五；交易时段由脚本自己判），日志 /data/fmdata/logs/spot_snapshot_cron.log。
取数：westock data_quote，一次最多带 1000 个代码（整份 5500 多个一次调，上游会超时），全市场 6 次调用约 5 秒。
护栏：任一批失败，或取回的行数不到股票清单的 90%，就不覆盖现有快照。交易时段内连续 3 次失败发一次监控群
（【需处理】，之后同一段故障里不再发），成功一次就清零。环境变量 SPOT_SNAPSHOT_NO_ALERT=1 时只记日志不发。
环境变量 SPOT_SNAPSHOT_NOW（如 2026-11-28T10:00，北京时间）只在测试和演练里用来假扮当前时刻。
演练 cron 行（scripts/cron-line-drill.sh）时带 DRYRUN=1：等同 --dry-run，不会写文件、不会动失败计数、不会发消息。
🔴实时快照语义：禁回测 / PIT。"""
import argparse
import csv
import json
import os
import re
import subprocess
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

STORE = Path(os.environ.get("FMDATA_STORE", "/data/fmdata/store"))
LOG_DIR = Path(os.environ.get("FMDATA_LOG_DIR", "/data/fmdata/logs"))
OUT = STORE / "market" / "spot_snapshot.csv"
UNIVERSE = STORE / "reference" / "stock_list.csv"
STREAK = LOG_DIR / ".spot_snapshot_fail_streak"
ALERT = Path("/home/ubuntu/.openclaw/scripts/send_feishu_alert.sh")
FMDATA = "/home/ubuntu/fmdata"  # 装着 westock 客户端和 .env；写死绝对路径，谁来跑都一样
CN = ZoneInfo("Asia/Shanghai")
PREFIX = {"SH": "sh", "SZ": "sz", "BJ": "bj"}
COLS = ["ts_code", "name", "close", "pct_chg", "vol", "amount", "capture_ts", "source", "quote_time"]  # 前 8 列与旧版同序
BATCH = 1000
SESSION = (9 * 60 + 25, 15 * 60 + 5)  # 开市日 09:25–15:05（北京时间）：收开盘集合竞价，也收 15:00 的收盘
ALERT_AFTER = 3


def now_cn():
    fake = os.environ.get("SPOT_SNAPSHOT_NOW")
    return datetime.fromisoformat(fake).replace(tzinfo=CN) if fake else datetime.now(CN)


def redact(text):
    """上游报错里会带它自己的回调地址和 token，写日志前抹掉。"""
    return re.sub(r"(token|key|secret|auth)=[^\s&\"']+", r"\1=***", str(text), flags=re.I)


def log(msg):
    print("%s %s" % (now_cn().strftime("%Y-%m-%d %H:%M:%S"), redact(msg)), flush=True)


def calendar_open_day(day):
    """统一交易日历说这一天开市 True / 休市 False；日历不可用或超出覆盖范围返回 None。"""
    try:
        sys.path.insert(0, str(Path(__file__).resolve().parent))
        import trade_calendar
        return trade_calendar.is_trading_day("A_SHARE", day)
    except Exception:  # noqa: BLE001
        return None


def in_session(now):
    """交易时段：周一到周五 09:25–15:05，且是开市日（日历说不准时按周一到周五算）。"""
    if now.weekday() >= 5:
        return False
    t = now.hour * 60 + now.minute
    if not SESSION[0] <= t <= SESSION[1]:
        return False
    open_day = calendar_open_day(now.date())
    return True if open_day is None else bool(open_day)


def universe():
    """股票清单 → [(ts_code, westock 代码)]，照清单的顺序。"""
    with open(UNIVERSE, encoding="utf-8") as f:
        out = [(r["ts_code"], PREFIX[r["ts_code"][-2:]] + r["ts_code"][:6])
               for r in csv.DictReader(f) if len(r.get("ts_code") or "") == 9 and r["ts_code"][-2:] in PREFIX]
    if len(out) < 1000:
        raise RuntimeError("股票清单不对：%s 里只有 %d 个代码" % (UNIVERSE, len(out)))
    return out


class Fetch:
    """westock data_quote 分批取。client 不给就现建 fmdata 里那个（import 时自己读 .env、401 自动续期）。"""

    def __init__(self, client=None):
        self.client = client

    def quotes(self, codes):
        """返回 {westock 代码: 记录}。任何一批失败就抛错，不返回残缺结果。"""
        if self.client is None:
            sys.path.insert(0, FMDATA)
            from fmdata.recipe_fetcher import _WestockMcpClient
            self.client = _WestockMcpClient()
        got = {}
        for i in range(0, len(codes), BATCH):
            texts = self.client.call("data_quote", {"codes": ",".join(codes[i:i + BATCH])}, timeout=60)
            data = (json.loads(texts[0]).get("data") or {}) if texts else {}
            got.update({k: v for k, v in data.items() if isinstance(v, dict)})
        return got


def build_rows(pairs, quotes):
    """只留取到了记录的股票；价格等字段原样照抄，缺的就是空。"""
    rows = []
    for ts, wc in pairs:
        q = quotes.get(wc)
        if q and "code" in q:
            rows.append({"ts_code": ts, "name": q.get("name", ""), "close": q.get("price"),
                         "pct_chg": q.get("change_percent"), "vol": q.get("volume"), "amount": q.get("amount"),
                         "quote_time": q.get("time")})
    return rows


def write(rows, now):
    """原子覆盖写（tmp + rename）。成交量单位是手、成交额是元（照 westock 的原样）。"""
    OUT.parent.mkdir(parents=True, exist_ok=True)
    tmp = OUT.with_name(".%s.%d.tmp" % (OUT.name, os.getpid()))
    with open(tmp, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(COLS)
        capture = now.strftime("%Y-%m-%d %H:%M:%S")
        for r in rows:
            w.writerow([r["ts_code"], r["name"], "" if r["close"] is None else r["close"],
                        "" if r["pct_chg"] is None else r["pct_chg"],
                        "" if r["vol"] is None else r["vol"], "" if r["amount"] is None else r["amount"],
                        capture, "westock", r["quote_time"] or ""])
    os.replace(tmp, OUT)
    return len(rows)


def bump_streak(ok):
    """交易时段内的失败计数：失败 +1，成功清零；数到 ALERT_AFTER 发一次监控群，之后同一段故障里不再发。"""
    try:
        n = int(STREAK.read_text().strip() or 0) if STREAK.exists() else 0
    except (OSError, ValueError):
        n = 0
    n = 0 if ok else n + 1
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    STREAK.write_text(str(n))
    if n == ALERT_AFTER and os.environ.get("SPOT_SNAPSHOT_NO_ALERT") != "1":
        send_alert("fmdata盘中快照:westock 连续 %d 次取不到全市场行情" % n,
                   "【需处理】 交易时段内连续 %d 次失败（排班每 5 分钟一次），快照停在上一次成功的那一刻（看 capture_ts 列）。"
                   "日志：tail -20 %s" % (n, LOG_DIR / "spot_snapshot_cron.log"))


def send_alert(title, body):
    """发监控群。标记写在正文开头，巡检脚本按它分级（【需处理】才会派排查）。"""
    subprocess.run(["bash", str(ALERT), title, body, "warning"], timeout=60, check=False)


def run(force=False, dry_run=False, now=None, fetch=None):
    """返回退出码：0 = 写了或本来就不该写，1 = 该写但没写成。"""
    now = now or now_cn()
    live = in_session(now)
    if not (force or dry_run) and not live:
        log("skip 非交易时段")
        return 0
    try:
        pairs = universe()
        rows = build_rows(pairs, (fetch or Fetch()).quotes([wc for _, wc in pairs]))
        if len(rows) < len(pairs) * 0.9:
            raise RuntimeError("只取到 %d / %d 只" % (len(rows), len(pairs)))
    except Exception as exc:  # noqa: BLE001
        log("FAIL %s: %s" % (type(exc).__name__, exc))
        if live and not dry_run:
            bump_streak(False)
        return 1
    if dry_run:
        log("dry-run 取到 %d / %d 只，quote_time=%s，没写文件" % (len(rows), len(pairs), rows[0]["quote_time"] if rows else None))
        return 0
    n = write(rows, now)
    bump_streak(True)
    log("OK rows=%d quote_time=%s -> %s" % (n, rows[0]["quote_time"] if rows else None, OUT))
    return 0


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="全市场盘中快照（westock data_quote，只留最新一份）")
    ap.add_argument("--force", action="store_true", help="不看交易时段，现在就抓一次")
    ap.add_argument("--dry-run", action="store_true", help="不看交易时段，抓一次、自检，不写文件、不动失败计数")
    a = ap.parse_args()
    sys.exit(run(a.force, a.dry_run or os.environ.get("DRYRUN") == "1"))
