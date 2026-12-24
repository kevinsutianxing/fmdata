"""Run the audit out of process. Keep last delivered incidents separate from observations."""

import argparse
import fcntl
import json
import os
import re
import subprocess
import sys
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

TZ = ZoneInfo("Asia/Shanghai")
HOME = Path.home()
ROOT = Path(__file__).resolve().parents[1]
STATE = HOME / ".local/state/fmdata-consensus"
LOG = HOME / ".openclaw/logs"
SENDER = HOME / "claude-workspace/scripts/fm_watch_alert.sh"
SYNC = Path("/data/gfclaw/scripts")
WINDOW = HOME / "claude-workspace/scripts/deploy-window-lib.sh"
# Findings that only say the day's rolling data has not arrived yet.
FOLLOW_ON = {"coverage", "raw", "overlap"}
REASON = {
    "synced": "上游还没出这一期，本地已与上游一致",
    "behind": "上游有新发布，等下一刻钟补拉",
    "unknown": "查不到上游状态，下一刻钟再看",
}


def schedule(now):
    night = now.replace(hour=23, minute=25, second=0, microsecond=0)
    am = now.replace(hour=7, minute=40, second=0, microsecond=0)
    if now >= night:
        return night, "consensus-patrol", night.date()
    if now >= am:
        return am, "consensus-morning", am.date() - timedelta(days=1)
    night -= timedelta(days=1)
    return night, "consensus-patrol", night.date()


def collect(day, history):
    try:
        r = subprocess.run(
            [sys.executable, "-m", "scripts.consensus_patrol"],
            cwd=ROOT,
            input=json.dumps({"day": str(day), "history": history}),
            text=True,
            capture_output=True,
            timeout=200,
            check=True,
        )
        data = json.loads(r.stdout)
        if data["stats"]["day"] != str(day) or not isinstance(data["issues"], dict):
            raise ValueError("malformed response")
        return data
    except Exception as exc:  # noqa: BLE001
        return {
            "stats": {"day": str(day)},
            "issues": {"checker": "对账进程失败 " + type(exc).__name__},
        }


def send(body):
    sender = (
        SENDER if SENDER.is_file() else HOME / ".openclaw/scripts/send_feishu_alert.sh"
    )
    try:
        return (
            subprocess.run(
                [str(sender), "fmdata 一致预期巡检", body, "warning"],
                capture_output=True,
                timeout=85,
                check=False,
            ).returncode
            == 0
        )
    except (OSError, subprocess.SubprocessError):
        return False


def missing(result):
    stats, issues = result["stats"], result["issues"]
    return stats.get("coverage") == 0 and bool(issues) and all(
        key in FOLLOW_ON or re.fullmatch(r"[0-9]{4}\.overlap", key) for key in issues
    )


def sync_state():
    """Ask the regular sync, read only, whether the local release is the latest upstream one."""
    try:
        r = subprocess.run(
            [sys.executable, str(SYNC / "sync_from_cos.py"), "--check-only"],
            cwd=SYNC,
            capture_output=True,
            text=True,
            timeout=120,
        )
    except (OSError, subprocess.SubprocessError):
        return {"status": "unknown"}
    remote = re.search(r"Remote release: (\S+)", r.stdout)
    if r.returncode == 0 and "Freshness: up to date" in r.stdout:
        return {"status": "synced"}
    if r.returncode == 0 and remote and "Freshness: not up to date" in r.stdout:
        return {"status": "behind", "remote": remote.group(1)}
    return {"status": "unknown"}


def plan(stats, sync, attempts, unknown):
    """A missing day is upstream's or the sync's timing, not a reconciliation fault."""
    if sync["status"] == "behind":
        return "alert" if len(attempts) >= 2 else "chase"
    if sync["status"] == "unknown":
        return "alert" if unknown >= 2 else "wait"
    # A later day without this one, or two empty days, means the upstream skipped it.
    return "wait" if stats.get("prev_coverage") and not stats.get("next_coverage") else "alert"


def chase(state, now):
    """Run the regular sync once: outside change windows, at most twice in two hours.

    Returns its exit code, or None when it was not attempted."""
    recent = [
        t
        for t in state.get("chase", [])
        if now - datetime.fromisoformat(t) < timedelta(hours=2)
    ]
    if len(recent) >= 2 or (
        recent and now - datetime.fromisoformat(recent[-1]) < timedelta(minutes=20)
    ):
        return None
    try:
        if subprocess.run(
            ["bash", str(WINDOW), "now"], capture_output=True, timeout=30
        ).returncode:
            return None
        with (SYNC.parent / "logs" / "cron.log").open("a") as log:
            code = subprocess.run(
                ["/usr/bin/bash", str(SYNC / "daily_sync.sh")],
                cwd=SYNC,
                stdout=log,
                stderr=subprocess.STDOUT,
                timeout=1500,
            ).returncode
    except (OSError, subprocess.SubprocessError):
        code = 1
    recent.append(now.isoformat())
    state["chase"] = recent
    return code


def fetch(state, result, day, now):
    """Return the result to report and why the day is still missing: None, a reason or ''.

    '' means report it as an incident, with the cause added under 'upstream'."""
    if not missing(result):
        state.pop("waiting", None)
        state.pop("chase", None)
        return result, None
    reference = result["stats"].get("report_reference")
    prior = state.get("waiting", {})
    since = prior.get("since", now.isoformat())
    sync = sync_state()
    unknown = prior.get("unknown", 0) + 1 if sync["status"] == "unknown" else 0
    if plan(result["stats"], sync, state.get("chase", []), unknown) == "chase":
        if chase(state, now) is not None:
            result = collect(day, state.get("history", []))
            if reference is not None:
                result["stats"]["report_reference"] = reference
            if not missing(result):
                state.pop("waiting", None)
                state.pop("chase", None)
                return result, None
            sync = sync_state()
            if sync["status"] == "synced":
                # The sync itself works; only count attempts that failed to catch up.
                state.pop("chase", None)
    attempts = state.get("chase", [])
    if plan(result["stats"], sync, attempts, unknown) != "alert":
        state["waiting"] = {**prior, "since": since, "unknown": unknown}
        return result, REASON[sync["status"]]
    if sync["status"] == "behind":
        cause = f"补拉同步 {len(attempts)} 次仍没跟上上游最新发布 {sync['remote']}"
    elif sync["status"] == "unknown":
        cause = "查不到上游状态（只读检查连续两次失败），而当天滚动数据为 0"
    elif result["stats"].get("next_coverage"):
        cause = f"上游缺了 {day} 这一期：更晚的数已经到了，这一天的没有"
    else:
        cause = f"连续两天没有滚动数据（{day} 和前一天）"
    result["issues"]["upstream"] = cause
    state.pop("waiting", None)
    return result, ""


def closing(state, day):
    """One last look at the day before this slot's, if it was still being waited for.

    Returns that day when it never arrived, so it is said once instead of being
    dropped silently as soon as the next day's data turns up."""
    prior = state.get("waiting")
    previous = (state.get("stats") or {}).get("day")
    if not prior or previous in (None, str(day)):
        return None
    last = collect(date.fromisoformat(previous), [])
    if "checker" in last["issues"]:
        return None                     # could not tell: claim nothing about that day
    state.pop("waiting", None)
    if not missing(last):
        return None
    if send(
        "【通知】"
        + previous
        + " 一致预期这一期到最后也没出（上游缺了这一期）。巡检从现在起看 "
        + str(day)
        + "，不再跟它。"
    ):
        state.setdefault("unresolved", []).append(previous)
    return previous


def transition(state, result, now, notify):
    issues = result["issues"]
    stats = result["stats"]
    day = stats["day"]
    delivered = state.get("delivered", {})
    # Do not report a recovery for checks that did not run.
    if "checker" in issues:
        issues = {**delivered, **issues}
    if "cross" in issues:
        issues = {
            **{
                k: v
                for k, v in delivered.items()
                if k in ("overlap", "spread", "sign", "stale", "ambiguous") or k.split(".")[0].isdigit()
            },
            **issues,
        }
    if not stats.get("coverage") and "api" in delivered:
        issues.setdefault("api", delivered["api"])
    need = issues.keys() != delivered.keys() or (
        issues and now.timestamp() - state.get("sent", 0) >= 86400
    )
    if need:
        if issues:
            note = (
                "【需处理】" + day + " 一致预期对账异常\n" + "\n".join(issues.values())
            )
        else:
            note = (
                "【已恢复】"
                + day
                + " 一致预期对账通过，广发覆盖 "
                + str(stats["coverage"])
                + " 只，线上可比字段 "
                + str(stats["api_fields"])
                + " 个"
            )
        if notify(note):
            state.update(delivered=issues, sent=now.timestamp())
            state.pop("delivery_failed", None)
        else:
            state["delivery_failed"] = True
    else:
        state.pop("delivery_failed", None)
    if not issues:
        history = [v for v in state.get("history", []) if v["day"] != day]
        state["history"] = (history + [stats])[-21:]
    state.update(checked_at=now.isoformat(), stats=stats, issues=issues)
    return state


def write(path, text):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(text)
    os.replace(tmp, path)


def partition_identity(day):
    """A changed or unreadable input always forces a fresh check."""
    from fmdata import consensus as c
    try:
        root = c.gf.GFCLAW_ROOT / c.ROLL
        result = []
        for month in sorted({str(day+timedelta(days=i))[:7] for i in (-7,0,2)}):
            folder = root/("period="+month)
            for path in sorted(folder.glob("*.parquet")):
                stat = path.stat()
                result.append([path.name,stat.st_ino,stat.st_size,stat.st_mtime_ns,stat.st_ctime_ns])
        return result or None
    except OSError:
        return None


def run(now, live=False, force=False):
    stamp, name, day = schedule(now)
    path = STATE / "status.json"
    state = json.loads(path.read_text()) if path.exists() else {}
    if (
        live
        and not force
        and state.get("slot") == stamp.isoformat()
        and not state.get("issues")
        and not state.get("delivery_failed")
    ):
        return 0
    stamp_key = partition_identity(day) if live else None
    previous = state.get("checked_at")
    # Re-probe the remote release on every tick. Reuse only a recent zero-coverage
    # observation. Never cache failures, successful coverage or a changed partition.
    reuse = (stamp_key and not force and previous and state.get("waiting")
             and state.get("slot") == stamp.isoformat()
             and state.get("partition_identity") == stamp_key
             and missing(state) and not state.get("delivery_failed")
             and 0 <= (now-datetime.fromisoformat(state.get("collected_at",previous))).total_seconds() < 3600)
    if reuse:
        result = dict(stats=dict(state["stats"]), issues=dict(state["issues"]))
    else:
        result = collect(day, state.get("history", []))
        state["collected_at"] = now.isoformat()
    if not live:
        print(json.dumps(result, ensure_ascii=False))
        return int(bool(result["issues"]))
    if not reuse:
        try:
            result["stats"]["report_reference"] = subprocess.run(
                [sys.executable, "-m", "scripts.build_consensus_reference"],
                cwd=ROOT,
                check=True,
                timeout=120,
                capture_output=True,
                text=True,
            ).stdout.strip()
        except (OSError, subprocess.SubprocessError):
            result["issues"]["report_reference"] = (
                "研报交叉复核更新失败，请检查研报文件与缓存"
            )
    unresolved = closing(state, day)
    state["partition_identity"] = stamp_key
    # Upstream publishes this table any time from 18:00 to the next morning.
    result, waiting = fetch(state, result, day, now)
    if waiting and name == "consensus-morning" and now.hour >= 12:
        result["issues"] = {"release_deadline": f"{day} 滚动一致预期截至次日中午仍未到达，查询请检查回退日期"}
        # Keep the pending day for the final cross-day check.
        waiting = None
    if waiting:
        state.update(checked_at=now.isoformat(), stats=result["stats"], issues=result["issues"])
        if name == "consensus-morning" and state["waiting"].get("noticed") != str(day):
            if send(
                "【通知】"
                + str(day)
                + " 一致预期这一期还没有（"
                + waiting
                + "）。巡检每 15 分钟看着，上游一出就自动补拉，不用手工重跑。"
            ):
                state["waiting"]["noticed"] = str(day)
    else:
        transition(state, result, now, send)
    state["slot"] = stamp.isoformat()
    write(path, json.dumps(state, ensure_ascii=False, indent=2))
    stats = state["stats"]
    unhealthy = not waiting and bool(state["issues"] or state.get("delivery_failed"))
    # The day view lists 关注 rows in the morning and leaves 观测 ones to the table.
    word = ("异常" if unhealthy else "通过") if not waiting else (
        "关注" if name == "consensus-morning" else "观测"
    )
    line = (
        word
        + f" {day}，覆盖 {stats.get('coverage', 0)} 只，"
        f"原表核对 {stats.get('checked', 0)} 项，线上核对 {stats.get('api_fields', 0)} 项，"
        f"异常 {len(state['issues'])} 项"
        + (f"，{waiting}" if waiting else "")
        + (f"，{unresolved} 那一期到最后也没出" if unresolved else "")
        + ("，通知失败" if state.get("delivery_failed") and not waiting else "")
    )
    write(LOG / f"{name}-{stamp:%Y%m%d-%H%M%S}.log", line + "\n")
    print(line)
    return int(unhealthy)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--live", action="store_true")
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()
    os.umask(0o077)
    STATE.mkdir(exist_ok=True, parents=True)
    LOG.mkdir(exist_ok=True, parents=True)
    with (STATE / "run.lock").open("a") as f:
        try:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            sys.exit(0)
        sys.exit(run(datetime.now(TZ), args.live, args.force))
