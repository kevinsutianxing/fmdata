"""Same-horizon EPS changes vs. calendar roll. All percentages use positive bases."""

from calendar import isleap
from datetime import date, timedelta

from .consensus import MAX_DAYS, ROLL, annual, day

WINDOWS = (7, 30, 60, 90)


def pct(new, old):
    return round(100 * (new - old) / old, 6) if old > 0 else None


def fixed_pair(rows, when, year, known_by):
    # Never substitute a nearby date, a different fiscal year or another source.
    values = annual(rows, when, known_by=known_by)
    pair = [values.get(y) for y in (year, year + 1)]
    if all(p and day(p["as_of"]) == when and p["eps"] is not None for p in pair):
        return [v["eps"] for v in pair]


def rolling_changes(rows, latest, asof, *, show_restated=False):
    """Reprice the old forecast curve at the final date's fixed calendar weights."""
    if not latest or latest["eps"] is None:
        return []
    end = day(latest["as_of"])
    year = end.year
    weight = (date(year, 12, 31) - end).days / (365 + int(isleap(year)))
    now = fixed_pair(rows, end, year, asof)
    result = []
    for length in WINDOWS:
        target = end - timedelta(days=length)
        item = {
            "window_days": length,
            "target_date": str(target),
            "to_date": str(end),
            "to_eps": latest["eps"],
            "raw_pct": None,
            "adjusted_pct": None,
            "years": [year, year + 1],
            "weights": [weight, 1 - weight],
            "method": "constant_end_calendar_weights",
            "source": ROLL,
        }
        result.append(item)
        old = annual(rows, target).get("FTTM")
        if show_restated:
            updated = annual(rows, target, known_by=asof).get("FTTM")
            if (
                updated
                and day(updated["as_of"]) == target
                and updated["eps"] is not None
                and day(updated["source_updated_at"]) > target
            ):
                item["restated"] = {
                    "from_date": str(target),
                    "source_updated_at": updated["source_updated_at"],
                    "from_eps": updated["eps"],
                    "raw_pct": pct(latest["eps"], updated["eps"]),
                    "eligible_for_backtest": False,
                }
        if not old or old["eps"] is None:
            item["gap"] = f"missing FTTM baseline within {MAX_DAYS[ROLL]} days"
            continue
        start = day(old["as_of"])
        item.update(
            from_date=str(start),
            from_eps=old["eps"],
            raw_pct=pct(latest["eps"], old["eps"]),
        )
        before = fixed_pair(rows, start, year, target)
        if not now or not before:
            item["gap"] = "missing matched fiscal years on endpoint dates"
            continue
        old_fixed, new_fixed = [a * weight + b * (1 - weight) for a, b in (before, now)]
        item.update(
            fixed_from_eps=round(old_fixed, 6),
            fixed_to_eps=round(new_fixed, 6),
            adjusted_pct=pct(new_fixed, old_fixed),
            fixed_change=round(new_fixed - old_fixed, 6),
        )
        if old_fixed <= 0 or old["eps"] <= 0:
            item["gap"] = "nonpositive denominator"
    return result


def series(rows, start, end, frozen):
    """Research shows revisions known by cutoff. PIT excludes updates after each day."""
    grouped = {}
    for row in rows:
        when = day(row.get("sample_day"))
        if when and start <= when <= end and row.get("rolling_type_tag") == "FTTM":
            grouped.setdefault(when, []).append(row)
    points = []
    for when in sorted(grouped):
        known = when if frozen else end
        item = annual(grouped[when], when, known_by=known).get("FTTM")
        if item:
            item["late_update"] = day(item["source_updated_at"]) > when
            points.append(item)
    return points
