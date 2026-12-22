"""Compare annual EPS forecasts. A forecast cannot be verified as a future actual."""

import json
from collections import defaultdict
from datetime import date, timedelta
from functools import lru_cache
from math import isfinite
from pathlib import Path
from statistics import median


def finite(value):
    try:
        return isfinite(float(value))
    except (TypeError, ValueError):
        return False


def exchange_code(value):
    """Normalize Eastmoney A/B ticker strings, including legacy snapshots."""
    digits = str(value).strip().upper().split(".")[0]
    if not digits.isascii() or not digits.isdigit() or not 1 <= len(digits) <= 6:
        raise ValueError("invalid security code")
    code = digits.zfill(6)
    if code.startswith(("4", "8", "920")):
        return code + ".BJ"
    if code.startswith(("0", "2", "3")):
        return code + ".SZ"
    if code.startswith(("6", "900")):
        return code + ".SH"
    raise ValueError("unknown market")


def listed_eps(ticker, eps, shares):
    """GF EPS on a Ninebot underlying ordinary share vs the listed CDR.

    Issuer 2026 interim report, section 2.1 (689009_20260811_TUTR).
    GF base quantity is in 10,000 underlying shares; never rescale a receipt basis twice.
    """
    if (
        ticker == "689009.SH"
        and finite(eps)
        and finite(shares)
        and 5000 <= float(shares) <= 12000
    ):
        return round(eps / 10, 10)
    return eps


def latest_per_org(reports, year, cutoff, shares):
    """Last eligible report per institution, all net profits rebased on one share count."""
    start = cutoff - timedelta(days=179)
    by_org = defaultdict(list)
    for r in reports:
        if r.get("horizon_day") != f"{year}-12-31":
            continue
        org = r.get("org_id") or r.get("org")
        if not org or str(org).strip() in ("-", "未知", "其他", "nan"):
            continue
        published = date.fromisoformat(str(r["forecast_day"])[:10])
        if start <= published <= cutoff:
            by_org[org].append(r)
    points = []
    for rows in by_org.values():
        last = max(r["forecast_day"] for r in rows)
        vals = {
            float(r["profit_wan"])
            for r in rows
            if r["forecast_day"] == last and finite(r.get("profit_wan"))
        }
        if len(vals) == 1 and finite(shares) and shares > 0:
            points.append((last, vals.pop() / shares))
    numbers = [x for _, x in points]
    return {
        "n": len(points),
        "median": median(numbers) if points else None,
        "mean": sum(numbers) / len(points) if points else None,
        "latest": max((t for t, _ in points), default=None),
        "positive": sum(x > 0 for x in numbers),
        "negative": sum(x < 0 for x in numbers),
        "zero": sum(x == 0 for x in numbers),
    }


def review(primary, reports, year, cutoff, shares=None, threshold=0.05):
    if not primary:
        return None
    values = [primary, *primary.get("comparisons", [])]
    values = [v for v in values if finite(v.get("value"))]
    if not values:
        return None
    base = values[0]["value"]
    lo, hi = min(v["value"] for v in values), max(v["value"] for v in values)
    opposite = lo < 0 < hi
    largest = max(abs(v["value"] - base) for v in values)
    relative = largest / abs(base) if base else None
    conflict = largest > 0 and (not base or relative >= threshold)
    status = (
        "opposite"
        if opposite
        else "divergent"
        if conflict
        else "single"
        if len(values) == 1
        else "within_tolerance"
    )
    result = {
        "status": status,
        "low": lo,
        "high": hi,
        "max_abs_gap": largest,
        "relative_gap": relative,
        "same_snapshot_date": len({v["as_of"] for v in values}) == 1,
        "source_count": len(values),
        "screening_eps": None if conflict else base,
        "source_values": [
            {k: v.get(k) for k in ("source", "value", "as_of", "cutoff_source")}
            for v in values
        ],
    }
    if conflict:
        audit = latest_per_org(reports, year, cutoff, shares)
        result["report_check"] = audit
        if (
            not opposite
            and lo * hi > 0
            and audit["n"] >= 3
            and (cutoff - date.fromisoformat(audit["latest"])).days < 90
        ):
            # Require both mean and median within tolerance of exactly one source.
            matches = [
                v
                for v in values
                if all(
                    abs(v["value"] - audit[key]) < threshold * abs(v["value"])
                    for key in ("median", "mean")
                )
            ]
            if len(matches) == 1 and (audit["negative"] == 0 or audit["positive"] == 0):
                result.update(
                    status="supported",
                    screening_eps=matches[0]["value"],
                    supported_source=matches[0]["source"],
                )
    return result


RC_PATH = Path.home() / ".local/state/fmdata-consensus/annual-report-check.json"


@lru_cache(maxsize=2)
def _read_rc(stamp):
    return json.loads(RC_PATH.read_text())


def report_reference(ticker, year, asof, shares):
    try:
        data = _read_rc(RC_PATH.stat().st_mtime_ns)
        if (
            not 0 <= (asof - date.fromisoformat(data["last"])).days <= 7
            or not shares
            or shares <= 0
        ):
            return None
        n, profit = data["days"][str(asof)][ticker + ":" + str(year)]
        if finite(profit) and isinstance(n, int) and n > 0:
            return {"n": n, "median": profit / shares, "file_last_report": data["last"]}
    except (ValueError, TypeError, KeyError, OSError):
        return None


def confirm(verdict, reference, threshold=0.05):
    """A second collection can veto, never override or break a tie."""
    if not verdict or "report_check" not in verdict:
        return verdict
    verdict["rc_check"] = reference
    if verdict["status"] == "supported":
        selected = verdict["screening_eps"]
        if (
            not reference
            or reference["n"] < 3
            or abs(reference["median"] - selected) >= threshold * abs(selected)
        ):
            verdict.update(
                status="divergent",
                screening_eps=None,
                reason="rc_sparse"
                if not reference or reference["n"] < 3
                else "rc_disagrees",
            )
            verdict.pop("supported_source", None)
    return verdict
