"""Run the audit out of process. Keep last delivered incidents separate from observations."""

import argparse
import fcntl
import json
import os
import subprocess
import sys
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

TZ = ZoneInfo("Asia/Shanghai")
HOME = Path.home()
ROOT = Path(__file__).resolve().parents[1]
STATE = HOME / ".local/state/fmdata-consensus"
LOG = HOME / ".openclaw/logs"
SENDER = HOME / "claude-workspace/scripts/fm_watch_alert.sh"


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
                if k in ("overlap", "spread", "sign", "stale")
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
    result = collect(day, state.get("history", []))
    if not live:
        print(json.dumps(result, ensure_ascii=False))
        return int(bool(result["issues"]))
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
    transition(state, result, now, send)
    state["slot"] = stamp.isoformat()
    write(path, json.dumps(state, ensure_ascii=False, indent=2))
    stats = state["stats"]
    unhealthy = bool(state["issues"] or state.get("delivery_failed"))
    line = (
        ("异常" if unhealthy else "通过")
        + f" {day}，覆盖 {stats.get('coverage', 0)} 只，"
        f"原表核对 {stats.get('checked', 0)} 项，线上核对 {stats.get('api_fields', 0)} 项，"
        f"异常 {len(state['issues'])} 项"
        + ("，通知失败" if state.get("delivery_failed") else "")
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
