"""Refresh GVRM fmdata recipes after the A/HK close, with a shared lock."""
from __future__ import annotations
import fcntl
import json
import os
import sys
from datetime import datetime
from urllib.request import Request, urlopen
from dotenv import load_dotenv
from zoneinfo import ZoneInfo

sys.path.insert(0, "/home/ubuntu/fmdata/store/scripts")  # 交易日历模块（只用标准库）
try:
    import trade_calendar
except ImportError:
    trade_calendar = None  # 日历模块缺失时退回原逻辑

# 休市跳过：A 股、港股今天都休市时三张表都不会有新棒，本轮不调上游。
# GVRM_REFRESH_TODAY=YYYY-MM-DD 只给离线测试用（指定「今天」）；--force 强制刷新。
_today = os.environ.get("GVRM_REFRESH_TODAY") or datetime.now(ZoneInfo("Asia/Shanghai")).strftime("%Y-%m-%d")
if "--force" not in sys.argv and trade_calendar is not None and trade_calendar.available() \
        and trade_calendar.is_trading_day("A_SHARE", _today) is False \
        and trade_calendar.is_trading_day("HK", _today) is False:
    print(datetime.now().isoformat(timespec='seconds'),
          f"[calendar] A 股、港股都休市（{_today}），本轮不调上游", flush=True)
    raise SystemExit(0)

load_dotenv('/data/fmdata/.env')
lock = open('/tmp/gvrm-fmdata-refresh.lock', 'w')
try:
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
except BlockingIOError:
    print('another GVRM refresh is active', file=sys.stderr)
    raise SystemExit(1)
key = os.environ.get('FMDATA_ADMIN_KEY')
if not key:
    print('fmdata admin key unavailable', file=sys.stderr)
    raise SystemExit(1)
failed = []
for name in ('gvrm_a500_index', 'gvrm_north_activity', 'gvrm_adjusted_prices'):
    try:
        request = Request('http://127.0.0.1:1934/fetch/' + name, data=b'{}', method='POST',
                          headers={'X-API-Key':key, 'Content-Type':'application/json'})
        with urlopen(request, timeout=650) as response:
            result = json.load(response)
        print(datetime.now().isoformat(timespec='seconds'), name,
              'status=', result.get('status'), 'rows=', result.get('rows'), flush=True)
        if result.get('status') != 'ok':
            failed.append(name)
    except Exception as exc:
        print(datetime.now().isoformat(timespec='seconds'), name,
              'failed:', type(exc).__name__, file=sys.stderr, flush=True)
        failed.append(name)
if failed:
    raise SystemExit(1)
