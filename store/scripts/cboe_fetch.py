#!/usr/bin/env python3
"""两个 Cboe 取数脚本共用的一层: fetch_cboe_historical.py (日线全史) 和 fetch_cboe_iv_surface.py (IV 曲面)。

两边对 Cboe 的规矩必须一样, 所以只写这一份 (2026-12-08 立。此前日线脚本加了限流退避、IV 曲面脚本没加;
日线按交易日历取增量、IV 曲面的归属日还按自然日算 —— 这个改了那个不改)。

  退避    429 / 5xx / 空文件或非 JSON / 源站一时拒掉的 403: 等 15 / 30 / 60 / 60 秒再试, 响应头带
          Retry-After 就至少等那么久 (最多按 RETRY_AFTER_CAP_S 算);
          其它错误 (超时、连接被断、别的 403…): 等 2 / 4 秒快试两次就放弃;
          被拖慢: 只再等 15 秒试一次。
  403     Cboe 的文件是 S3 + CloudFront。2026-12-08 实测: 同一份文件前后几十秒内一会儿回
          403、正文是 XML 的 AccessDenied (CloudFront 的「Error from cloudfront」, 源站一时没给),
          一会儿 200 —— 按限流那一类等一等再试。没带 Referer 的 403 是 Cloudflare 挡的, 正文不一样, 照旧快试两次。
  拖慢    Cboe 限流时不一定回 429, 会把文件拖慢了给 (2026-12-08 实测: 白天点名的整班只有 1~2 KB/s,
          一份 1 MB 多的链十几分钟都下不完; 也有 5~7 KB/s 的, 一份 600 KB 要一两分钟)。读超时按
          「两次收到数据之间」算, 这种情况永远触发不了, 所以边收边看: 第一个字节到了以后收了
          SLOW_AFTER_S 秒、平均还不到 MIN_SPEED_BPS, 这一次就不要了、只再试一次 (限流是冲着这一个
          连接来的, 换一个连接常常就快了)。只是慢一点 (20 多 KB/s) 的照旧等它下完 —— 最大的 RUT 链
          4.5 MB, 28 KB/s 时要 170 秒, 时限短了会把它掐掉 (2026-12-08 演练时 150 秒掐过一次)。
          一次请求到 ATTEMPT_DEADLINE_S 秒还没下完也不要了, 但不再试: 速度正常、只是大, 重试一遍还得
          这么久。响应头不带文件大小 (HTTP/2 流式), 估不了「这一份要多久」, 只能这样判。
  整班    退避等待合计不超过 RETRY_BUDGET_S 秒; 连续 SLOW_STREAK_ABORT 只都因拖慢失败就整班停下
          (抛 AbortRun), 剩下的等下一班 —— 再试下去只是白等。
  间隔    相邻两次请求至少隔 MIN_SPACING_S 秒 (网络本来就慢时不再额外等)。
  交易日  两个数据集只留落在美股交易日上的行 (统一交易日历); 日历判不了的那一天 (范围外、日历不可用)
          照留 —— 宁可多留一行, 不因为日历出问题丢数据。
"""
from __future__ import annotations

import datetime as dt
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))  # -I 模式下脚本目录不在 sys.path
try:
    import trade_calendar
except ImportError:
    trade_calendar = None  # 日历模块缺失时退回原逻辑（回滚日历后脚本仍可用）

BACKOFF_TRANSIENT = (15, 30, 60, 60)  # 限流(429) / 5xx / 空文件或非 JSON / 源站一时拒掉的 403：上游在限流或正在重新生成
BACKOFF_OTHER = (2, 4)                # 其它错误（超时、连接被断、别的 403…）：快试两次
BACKOFF_SLOW = (15,)                  # 被拖慢：只再试一次
RETRY_BUDGET_S = 240                  # 全班的退避等待合计上限（22:33 那班要赶 GVRM 22:40 的同步槽）
RETRY_AFTER_CAP_S = 120               # Retry-After 再长也最多按这个数等
MIN_SPACING_S = 3.5                   # 相邻两次请求至少隔这么久
SLOW_AFTER_S = 15                     # 第一个字节到了以后，收到这么多秒再看平均速度
MIN_SPEED_BPS = 4 * 1024              # 平均不到 4 KB/s 算被拖慢（限流时 1~2 KB/s；正常 60~160 KB/s，慢的时候 20 多 KB/s，偶尔 5~7 KB/s）
ATTEMPT_DEADLINE_S = 300              # 一次请求这么久还没下完就放弃、不再试（最大的 RUT 链 4.5 MB：正常 70 KB/s 用 68 秒，慢的时候 28 KB/s 要 170 秒）
SLOW_STREAK_ABORT = 2                 # 连续这么多只都因拖慢失败 → 整班停下
READ_CHUNK = 16 * 1024


class RetryBudget:
    """全班共用的退避等待额度（秒）：领多少等多少；额度用完领到 0，调用方据此不再重试。"""

    def __init__(self, seconds: float = RETRY_BUDGET_S):
        self.left = float(seconds)

    def take(self, want: float) -> float:
        got = min(float(want), max(self.left, 0.0))
        self.left -= got
        return got


class SlowDownload(Exception):
    """一份文件收得太慢（见文件头的「拖慢」）。retry=True 是被限流拖成 1~2 KB/s（再试一次）；
    False 是速度正常、只是到时限还没下完（不再试）。"""

    def __init__(self, message: str, retry: bool = True):
        super().__init__(message)
        self.retry = retry


class AbortRun(Exception):
    """连续几只都因拖慢失败：整班停下，剩下的等下一班。"""


class SlowFailure(RuntimeError):
    """这一只因拖慢没取到（还没到整班停下的地步）。调用方别为它再换地址试 —— 限流是冲着这一个连接来的。"""


def pause_left(started: float) -> float:
    """这一只从开始取到现在过了多久；不到 MIN_SPACING_S 的部分睡掉（网络慢的时候本来就慢，不再额外等）。"""
    return max(0.0, MIN_SPACING_S - (time.monotonic() - started))


def _calendar():
    if trade_calendar is None or not trade_calendar.available():
        return None
    return trade_calendar


def to_iso(day) -> str:
    """date / datetime / 'YYYY-MM-DD' / 'YYYYMMDD' → 'YYYY-MM-DD'。"""
    if isinstance(day, str):
        return day if len(day) == 10 else f"{day[:4]}-{day[4:6]}-{day[6:8]}"
    if isinstance(day, dt.datetime):
        return day.date().isoformat()
    return day.isoformat()


def off_trading_day(day) -> bool:
    """这一天按统一交易日历不是美股交易日 → True；是交易日，或者日历判不了（范围外、日历不可用）→ False。"""
    cal = _calendar()
    if cal is None:
        return False
    try:
        return cal.is_trading_day("US", to_iso(day)) is False
    except Exception:  # noqa: BLE001 - 日历出任何问题都不丢数据
        return False


def trading_day_on_or_before(day) -> str:
    """'YYYY-MM-DD'。day 本身是交易日就是它；不是（周末、假日）往前挪到最近一个交易日 —— Cboe 周末会把
    文件重新生成一遍, 时间戳落在周末, 内容还是上一个交易日收盘的。日历判不了就原样返回那一天。"""
    iso = to_iso(day)
    cal = _calendar()
    if cal is None:
        return iso
    try:
        if cal.is_trading_day("US", iso) is False:
            return cal.last_trading_day("US", iso) or iso
    except Exception:  # noqa: BLE001
        pass
    return iso


def _origin_denied(exc: urllib.error.HTTPError) -> bool:
    """403 的正文是 S3 的 AccessDenied（源站一时没给，等一等就好）；读不到正文按不是。"""
    try:
        return b"AccessDenied" in exc.read(1024)
    except Exception:  # noqa: BLE001
        return False


def _read_body(resp) -> bytes:
    """边收边看：这一份按现在的速度到时限也下不完，就抛 SlowDownload，不干等。"""
    started = time.monotonic()
    first_byte = None
    chunks: list[bytes] = []
    received = 0
    while True:
        chunk = resp.read(READ_CHUNK)
        if not chunk:
            break
        if first_byte is None:
            first_byte = time.monotonic()
        chunks.append(chunk)
        received += len(chunk)
        now = time.monotonic()
        transfer = now - first_byte
        if transfer >= SLOW_AFTER_S and received / transfer < MIN_SPEED_BPS:
            raise SlowDownload(f"第一个字节到了以后收了 {transfer:.0f} 秒只到 {received // 1024} KB"
                               f"（不到 {MIN_SPEED_BPS // 1024} KB/s，Cboe 在拖慢）")
        if now - started >= ATTEMPT_DEADLINE_S:
            raise SlowDownload(f"{ATTEMPT_DEADLINE_S} 秒还没下完（到了 {received // 1024} KB）", retry=False)
    return b"".join(chunks)


class Fetcher:
    """一个班次建一个：全班共用退避额度，记着连续几只因拖慢失败。"""

    def __init__(self, budget: RetryBudget | None = None, log=print):
        self.budget = budget if budget is not None else RetryBudget()
        self.log = log
        self.slow_streak = 0

    def get_json(self, name: str, url: str, headers: dict, validate, timeout: float = 60) -> dict:
        """取一份 JSON。validate(payload) 回 None 算合格；回字符串是「不合格的原因」，按空文件那一类重试。
        取不到抛 RuntimeError；这一只是被拖慢、而且连着上一只也是，抛 AbortRun（调用方停掉整班）。"""
        attempt = 0
        while True:
            retry_after = None
            slow = False
            try:
                payload = self._read_json(url, headers, timeout)
                problem = validate(payload)
                if problem is None:
                    self.slow_streak = 0
                    return payload
                err, waits = problem, BACKOFF_TRANSIENT
            except urllib.error.HTTPError as exc:
                retry_after = exc.headers.get("Retry-After") if exc.headers else None
                err = f"{type(exc).__name__}: {exc}"
                if retry_after:
                    err += f" (Retry-After: {retry_after})"
                transient = exc.code == 429 or exc.code >= 500 or (exc.code == 403 and _origin_denied(exc))
                waits = BACKOFF_TRANSIENT if transient else BACKOFF_OTHER
            except json.JSONDecodeError as exc:  # 回了空文件或非 JSON（文件重新生成时出现过）
                err, waits = f"{type(exc).__name__}: {exc}", BACKOFF_TRANSIENT
            except SlowDownload as exc:
                slow, waits = exc.retry, (BACKOFF_SLOW if exc.retry else ())
                err = str(exc)
            except Exception as exc:  # noqa: BLE001 - 网络错误逐只隔离
                err, waits = f"{type(exc).__name__}: {exc}", BACKOFF_OTHER
            if attempt >= len(waits):
                self.slow_streak = self.slow_streak + 1 if slow else 0
                if slow and self.slow_streak >= SLOW_STREAK_ABORT:
                    raise AbortRun(f"fetch aborted for {name}: {err}（连续 {self.slow_streak} 只都这样，整班停下）")
                if slow:
                    raise SlowFailure(f"fetch failed for {name}: {err}")
                raise RuntimeError(f"fetch failed for {name}: {err}")
            want = float(waits[attempt])
            if retry_after:
                try:
                    want = max(want, min(float(retry_after), RETRY_AFTER_CAP_S))
                except ValueError:
                    pass  # Retry-After 是日期写法：不认，按原节奏等
            got = self.budget.take(want)
            if got <= 0:
                self.slow_streak = 0
                raise RuntimeError(f"fetch failed for {name}: {err} (全班的退避等待额度已用完)")
            self.log(f"  {name} 第 {attempt + 1} 次失败：{err}；等 {got:g} 秒再试")
            time.sleep(got)
            attempt += 1

    def _read_json(self, url: str, headers: dict, timeout: float) -> dict:
        req = urllib.request.Request(url, headers=headers)
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = _read_body(resp)
        return json.loads(body.decode("utf-8"))
