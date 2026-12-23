"""Daily consensus reconciliation against GFClaw, Eastmoney and the live fmdata API."""

import json
from collections import Counter
from datetime import date, timedelta
from statistics import median
from urllib.parse import urlencode
from urllib.request import urlopen

from fmdata import consensus as c
from fmdata.eps_review import exchange_code
from fmdata import stock_research as sr
from scripts.audit_consensus_coverage import compare, source


def field_count(groups):
    return len(
        {
            code
            for code, rows in groups.items()
            for r in rows
            if r["rolling_type_tag"] == "FTTM" and c.number(r["eps_value"]) is not None
        }
    )


def cross_source(groups, day, year=None):
    """Compare identical fiscal years, including FY2 before the annual release."""
    year = day.year if year is None else year
    gf = {}
    for code, rows in groups.items():
        row = c.annual(rows, day).get(year, {})
        if row.get("eps") is not None:
            gf[code] = row["eps"]
    frame = sr._read_small(c.EM)
    path = sr._store_path(c.EM)
    if frame.empty or path is None:
        raise ValueError("missing Eastmoney")
    from datetime import datetime
    from zoneinfo import ZoneInfo

    stamp = datetime.fromtimestamp(
        path.stat().st_mtime, ZoneInfo("Asia/Shanghai")
    ).date()
    em, ambiguous = {}, set()
    for r in frame.to_dict("records"):
        for i in range(1, 5):
            eps = c.number(r.get(f"EPS{i}"))
            if (
                r.get(f"YEAR{i}") == year
                and r.get(f"YEAR_MARK{i}") == "E"
                and eps is not None
            ):
                key = exchange_code(r["SECUCODE"])
                if key in em:
                    ambiguous.add(key)
                em[key] = eps
    for key in ambiguous:
        em.pop(key, None)
    common = gf.keys() & em.keys()
    gaps = {
        k
        for k in common
        if gf[k] != em[k] and abs(gf[k] - em[k]) >= abs(gf[k]) * c.SPREAD
    }
    signs = {k for k in common if gf[k] * em[k] < 0}
    return {
        "year": year,
        "em_date": str(stamp),
        "overlap": len(common),
        "gf_coverage": len(gf),
        "em_coverage": len(em),
        "ambiguous": len(ambiguous),
        "gaps": len(gaps),
        "rate": round(len(gaps) / len(common), 6) if common else None,
        "opposite": len(signs),
    }, signs


def assess(stats, history):
    issues = {}
    count, ref = stats["coverage"], stats["reference"]
    if not count or not ref or count < 0.9 * ref:
        issues["coverage"] = f"广发滚动EPS覆盖 {count} 只，基准 {ref} 只"
    if not stats["checked"] or any(
        stats.get(k, 0) for k in ("missing", "different", "invalid")
    ):
        issues["raw"] = (
            f"汇总层缺失 {stats['missing']}，不一致 {stats['different']}，无效数 {stats['invalid']}"
        )
    if "overlap" not in stats:
        return issues
    d = date.fromisoformat(stats["day"])
    if (d - date.fromisoformat(stats["em_date"])).days > c.MAX_DAYS[c.EM]:
        issues["stale"] = "东财快照超过14天未更新"
    comparable = [
        v for v in history if v["year"] == stats["year"] and v["day"] < stats["day"]
    ][-7:]
    overlap = stats["overlap"]
    ref_overlap = median(v["overlap"] for v in comparable) if comparable else 0
    if overlap < 100 or overlap < ref_overlap * 0.9:
        issues["overlap"] = (
            f"广发与东财同年EPS共同覆盖仅 {overlap} 只，近期基准 {ref_overlap:g}"
        )
    if stats["rate"] is not None:
        base = median(v["rate"] for v in comparable) if comparable else None
        if stats["rate"] >= 0.25 or (
            base is not None and stats["rate"] - base >= 0.05 - 1e-9
        ):
            issues["spread"] = (
                f"同年EPS偏差≥5%的占比 {stats['rate']:.1%}，共 {stats['gaps']}/{overlap} 只"
            )
    prior = median(v["opposite"] for v in comparable) if comparable else None
    if stats["opposite"] >= 10 or (
        prior is not None and stats["opposite"] >= prior + 3
    ):
        issues["sign"] = f"盈亏方向相反 {stats['opposite']} 只"
    return issues


def get(path, **params):
    with urlopen(
        "http://127.0.0.1:1934" + path + "?" + urlencode(params), timeout=55
    ) as res:
        return json.load(res)


def probe(groups, day, stats):
    universe = sorted(groups)
    pinned = [
        "300750.SZ",
        "600519.SH",
        "000001.SZ",
        "002594.SZ",
        "300308.SZ",
        "000166.SZ",
        "300608.SZ",
        "688836.SH",
        "920268.BJ",
    ]
    # Rotate across the full universe without generating one HTTP call per stock.
    pool = sorted(set(universe) - set(pinned))
    start = (day.toordinal() * 31) % max(len(pool), 1)
    sample = [k for k in pinned if k in groups] + (pool[start:] + pool[:start])[:31]
    if not sample:
        raise ValueError("no sample")
    reply = get("/research/consensus/batch", codes=",".join(sample), as_of=str(day))
    items = reply["results"]
    if [r["code"] for r in items] != sample or reply["as_of"] != str(day):
        raise ValueError("partial batch")
    fields = Counter()
    bad = []
    for item in items:
        code = item["code"]
        if item["status"] in {"not_listed", "delisted"}:
            rec, _ = sr._lookup_stock_master(code)
            if not rec or not sr._listing_gate(rec, str(day)):
                bad.append(code)
            continue
        out = {a["year"]: a for a in item["annual"]}
        out["FTTM"] = item.get("fttm")
        for row in item.get("annual", []):
            verdict = row.get("eps_review") or {}
            if verdict.get("status") in ("divergent", "opposite"):
                decision = row.get("recommended", {}).get("eps", {})
                if "value" not in decision or decision["value"] is not None:
                    bad.append(code)
        one = Counter()
        compare(groups[code], out, day, one, True)
        if (
            one["different"]
            or one["missing"]
            or one["invalid"]
            or item.get("source_errors")
        ):
            bad.append(code)
        fields.update(one)
    stats.update(
        api_stocks=len(sample),
        api_fields=fields["checked"],
        api_missing=fields["missing"],
        api_different=fields["different"],
        api_bad=len(bad),
    )
    if bad or not fields["checked"]:
        return f"线上样本 {len(sample)} 只，漏值 {fields['missing']}，不一致 {fields['different']}，请核查 {','.join(bad[:4])}"
    if "300750.SZ" in sample:
        ask = get("/ask", q=f"查宁德时代{day}的滚动一致预期")
        named = ask["results"][0]
        direct = items[sample.index("300750.SZ")]
        if (
            ask.get("resolved_codes") != ["300750.SZ"]
            or ask["as_of"] != str(day)
            or any(
                named.get(k) != direct.get(k)
                for k in ("annual", "fttm", "revisions", "rolling_revisions")
            )
        ):
            return "宁德时代中文查询与批量结果不一致"
    else:
        return "宁德时代不在当日原表，请核查核心样本"
    return None


def forward_checks(groups, day, stats, history, issues):
    # The third fiscal year may not yet exist before annual reporting season.
    stats["forward"] = {}
    for year in (day.year + 1, day.year + 2):
        metrics, _ = cross_source(groups, day, year)
        key = str(year)
        stats["forward"][key] = metrics
        past = [
            v["forward"][key] | {"day": v["day"]}
            for v in history
            if key in v.get("forward", {}) and v["forward"][key].get("rate") is not None
        ]
        if not past and year == day.year + 2 and metrics["gf_coverage"] < 100:
            metrics["state"] = "limited_horizon"
            continue
        current = {**stats, **metrics}
        for name, detail in assess(current, past).items():
            if name in ("spread", "overlap", "sign"):
                issues[key + "." + name] = f"{year}E " + detail
        if metrics["ambiguous"]:
            issues[key + ".ambiguous"] = f"{year}E 存在重复机构快照"


def check(day, history):
    groups = source(day)
    stats = {"day": str(day), "coverage": field_count(groups)}
    issues = {}
    daily = []
    previous = 0
    for offset in range(1, 8):
        try:
            count = field_count(source(day - timedelta(days=offset)))
        except (OSError, ValueError):
            continue
        daily.append(count)
        if offset == 1:
            previous = count
    stats["prev_coverage"] = previous
    if not stats["coverage"]:
        # A later day without this one, or two empty days, is not a late release.
        coming = 0
        for offset in (1, 2):
            try:
                coming = max(coming, field_count(source(day + timedelta(days=offset))))
            except (OSError, ValueError):
                continue
        stats["next_coverage"] = coming
    old = [v["coverage"] for v in history if v["day"] < str(day)][-7:]
    stats["reference"] = max(median(daily) if daily else 0, median(old) if old else 0)
    if len(daily) < 7:
        issues["baseline"] = "过去七天滚动数据存在分区读取异常"
    counts = Counter()
    for rows in groups.values():
        compare(rows, c.annual(rows, day), day, counts)
    stats.update(
        {
            key: counts[key]
            for key in ("checked", "different", "missing", "invalid", "later", "blank")
        }
    )
    signs = set()
    try:
        metrics, signs = cross_source(groups, day)
        stats.update(metrics)
        if metrics["ambiguous"]:
            issues["ambiguous"] = "当年 EPS 存在重复快照"
        forward_checks(groups, day, stats, history, issues)
    except Exception as exc:  # noqa: BLE001
        issues["cross"] = "东财对照失败 " + type(exc).__name__
    issues.update(assess(stats, history))
    if groups:
        try:
            error = probe(groups, day, stats)
            if error:
                issues["api"] = error
        except Exception as exc:  # noqa: BLE001
            issues["api"] = "线上批量或中文接口校验失败 " + type(exc).__name__
    return {"stats": stats, "issues": issues}


if __name__ == "__main__":
    import sys

    request = json.load(sys.stdin)
    print(
        json.dumps(
            check(date.fromisoformat(request["day"]), request["history"]),
            ensure_ascii=False,
        )
    )
