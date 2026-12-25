"""Spot-check policy. The checker's local I/O, authentication and delivery stay on the host."""

from collections import defaultdict
from datetime import datetime
from pathlib import Path
import json


def financial_keys(rows):
    keys = defaultdict(set)
    for r in rows:
        period, code = r["REPORTDATE"], r["SECURITY_CODE"]
        if not (
            period
            and len(period) == 8
            and period.isdigit()
            and code
            and len(code) == 6
            and code.isdigit()
        ):
            raise ValueError("invalid financial key")
        if code in keys[period]:
            raise ValueError("duplicate financial key")
        keys[period].add(code)
    return {p: sorted(codes) for p, codes in keys.items()}


def review_items(c, name, rows, review):
    """No waiver for lost local keys. A reviewed key must still exist and be labelled."""
    findings = []
    if review is not None and review.get("pending", True):
        problems = review.get("problems") or [review]
        detail = "，".join(
            f"{p.get('period', '?')} 缺 {len(p.get('removed', []))}、重复 {p.get('duplicates', 0)}"
            + ("、主键无效" if p.get("invalid") else "")
            for p in problems
        )
        findings.append(c.Item(name, "待核验", "FAIL", f"上游复查异常，{detail}。保留上次快照"))
        return findings
    expected = {(period, code) for period, codes in (review or {}).get("retained", {}).items()
                for code in codes}
    actual = {(r["REPORTDATE"], r["SECURITY_CODE"]) for r in rows
              if r.get("UPSTREAM_STATUS") == "retained_history"}
    if expected != actual or any(
        "UPSTREAM_STATUS" in r and r["UPSTREAM_STATUS"] not in {"reported", "retained_history"}
        for r in rows
    ):
        findings.append(c.Item(name, "历史留存", "FAIL", "历史标记与审核记录不一致，保留上次基准"))
    return findings


def key_delta(before, after):
    removed = {}
    for period, old in before.items():
        # Only allow the oldest period to roll out when a newer one actually entered.
        if (
            period not in after
            and len(after) >= 4
            and period < min(after)
            and max(after) > max(before)
        ):
            continue
        lost = sorted(set(old) - set(after.get(period, [])))
        if lost:
            removed[period] = lost
    return removed


def retain(previous, candidate, blocked, financials, risk):
    for name in blocked:
        for key in ("rows", "latest"):
            if name in previous.get(key, {}):
                candidate[key][name] = previous[key][name]
            else:
                candidate[key].pop(name, None)
    for name, keys in (
        (financials, ("fin_periods", "fin_keys")),
        (risk, ("fred_series",)),
    ):
        if name in blocked:
            for key in keys:
                candidate[key] = previous.get(key, [] if key == "fred_series" else {})
    return candidate


def run(checker, now=None, retry=None):
    c = checker
    now = now or datetime.now(c.CST)
    today = now.astimezone(c.CST).strftime("%Y%m%d")
    try:
        state = json.loads(c.STATE.read_text(encoding="utf-8"))
    except FileNotFoundError:
        state = {}
    if not isinstance(state, dict):
        raise ValueError("invalid spot baseline")
    c.reset_cache()
    ctx = dict(
        now=now, today=today, state=state, exp=c.expected_sessions(now), cache={}
    )
    keys, losses = {}, {}

    def check(name):
        nonlocal keys, losses
        items = list(c.first_check(name, ctx))
        if name == c.FIN:
            try:
                pending = (Path(c.STORE) / c.REL[name]).with_suffix(".review.json")
                review = json.loads(pending.read_text()) if pending.exists() else None
                rows = list(c.read_rows(name) or [])
                keys = financial_keys(rows)
                items.extend(review_items(c, name, rows, review))
                losses = key_delta(state.get("fin_keys", {}), keys)
                for period, lost in losses.items():
                    items.append(
                        c.Item(
                            name,
                            period,
                            "FAIL",
                            f"减少 {len(lost)} 个证券代码，保留上次基准",
                        )
                    )
            except (KeyError, ValueError, TypeError):
                items.append(c.Item(name, "主键", "FAIL", "报告期或证券代码无效或重复"))
        if not items and name != c.FIN:
            items.append(c.Item(name, "无结果", "NA", "未取得检查结果"))
        return items

    final = {d: check(d) for d in c.ORDER}
    fixed, unresolved = [], {}
    for d in c.ORDER:
        failed = [i for i in final[d] if i.status == "FAIL"]
        if not failed:
            pending = [
                i
                for i in final[d]
                if i.status == "NA" and f"{d}:{i.name}" in state.get("streak", {})
            ]
            if pending:
                unresolved[d] = pending
            continue
        (retry or c.refetch)(d)
        c.reset_cache()
        ctx["cache"].pop("fred_items", None)
        after = check(d)
        if d != c.FIN:
            for missing in {i.name for i in failed} - {i.name for i in after}:
                after.append(c.Item(d, missing, "NA", "复核缺少原检查项"))
        final[d] = after
        remaining = [i for i in after if i.status == "FAIL"]
        unknown = [i for i in after if i.status == "NA"]
        if remaining or unknown:
            unresolved[d] = remaining or unknown
        else:
            fixed.append(f"✓ {d} 已恢复，共 {len(failed)} 项复核通过")

    blocked = {d for d, items in final.items() if any(i.status != "OK" for i in items)}
    na = [
        f"{d}:{i.name}" for d, items in final.items() for i in items if i.status == "NA"
    ]
    streak = c.bump_streak(
        state.get("streak") or {}, state.get("date"), today, unresolved
    )
    candidate = c.build_state(today, streak)
    candidate.update(fin_keys=keys, removed_keys=losses, unverified=na)
    # Persist only keys and counts locally. Never put constituent lists into notifications.
    c.save_state(retain(state, candidate, blocked, c.FIN, c.FRS))
    if unresolved:
        print(
            f"【需处理】fmdata 每日抽查，{len(unresolved)} 个数据集未通过复核，已恢复 {len(fixed)} 个"
        )
        for d, items in unresolved.items():
            print("✗ " + d + " " + "；".join(f"{i.name} {i.detail}" for i in items[:3]))
    elif fixed:
        print("自动恢复 " + str(len(fixed)) + " 个数据集")
    elif not na:
        print(f"全过：{sum(len(v) for v in final.values())} 条通过，没法核 0 条")
    for line in fixed:
        print(line)
    if na:
        print("没法核：" + "、".join(na)[:250])
    return int(bool(unresolved))


def main():
    """Optional entry point for the existing host scheduler."""
    import os
    import sys

    os.umask(0o077)
    try:
        sys.path.insert(
            0, str(Path(os.environ["FMDATA_CHECKER_DIR"]).resolve(strict=True))
        )
        import fmdata_spot_check as checker
        from fm_watch_coord import repair

        return run(checker, retry=lambda name: repair(name, checker.refetch)[1])
    except Exception as exc:
        print("【需处理】fmdata 抽查异常，请检查本地记录", type(exc).__name__)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
