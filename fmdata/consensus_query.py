"""Read-only A-share consensus queries. User text is never executed."""

import re
import unicodedata
from collections import defaultdict
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from fastapi import HTTPException

from . import consensus as c
from . import stock_research as sr
from .revisions import series

SYMBOL = re.compile(r"(?<![0-9])(?:SH|SZ|BJ)?[0-9]{6}(?:\.(?:SH|SZ|BJ))?(?![0-9])")
INTENT = re.compile(
    r"一致预期|一致预测|盈利预期|盈利预测|预期修正|预期调整|上调|下调|滚动预期|滚动预测|滚动盈利|滚动净利|滚动EPS|预期盈利|盈利修正|业绩预期|预期净利|未来一年|未来(?:12|十二)个月|FTTM|EPS|CONSENSUS",
    re.IGNORECASE,
)
# Separated dates must have explicit separators. "2026年11月" is a month, never Jan 1.
DATES = re.compile(
    r"(?<!\d)(?:(?P<cy>19\d{2}|20\d{2})(?P<cm>\d{2})(?P<cd>\d{2})"
    r"|(?P<y>19\d{2}|20\d{2})[-./](?P<m>\d{1,2})[-./](?P<d>\d{1,2})"
    r"|(?:(?P<zy>19\d{2}|20\d{2})年)?(?P<zm>\d{1,2})月(?P<zd>\d{1,2})[日号]?"
    r"|(?P<sy>19\d{2}|20\d{2})[-./](?P<sm>\d{1,2})(?![-./]\d)"
    r"|(?:(?P<my>19\d{2}|20\d{2})年)?(?P<mm>\d{1,2})月)(?!\d)"
)


def calendar_bounds(q, as_of, start):
    from calendar import monthrange

    now = today()
    anchor = parse_day(as_of) if as_of else now
    parts = []
    for m in DATES.finditer(q):
        explicit_year = m["cy"] or m["y"] or m["zy"] or m["sy"] or m["my"]
        year = (
            int(explicit_year)
            if explicit_year
            else (parts[-1][0].year if parts else anchor.year)
        )
        month = int(m["cm"] or m["m"] or m["zm"] or m["sm"] or m["mm"])
        dom = m["cd"] or m["d"] or m["zd"]
        if parts and not explicit_year and month < parts[-1][0].month:
            year += 1
        try:
            a = date(year, month, int(dom or 1))
            z = a if dom else date(year, month, monthrange(year, month)[1])
        except ValueError:
            bad("问题中的日期无效")
        parts.append((a, z, not dom))
    relative = re.findall(
        "昨天|昨日|昨晚|前天|今天|今日|上个月|上月|本月|这个月|上周|本周|这周|上星期|上个星期",
        q,
    )
    if len(parts) > 2 or (parts and relative) or len(relative) > 1:
        bad("请给出一个截止日或一对起止日期")
    low, end = None, anchor
    if parts:
        end = parts[-1][1]
        if parts[-1][2] and parts[-1][0] <= anchor <= end:
            end = anchor
        if len(parts) == 2 or parts[0][2]:
            low = parts[0][0]
    if relative:
        value = relative[0]
        end = now
        if value in ("昨天", "昨日", "昨晚", "前天"):
            end -= timedelta(days=2 if value == "前天" else 1)
        elif value in ("上个月", "上月", "本月", "这个月"):
            if value.startswith("上"):
                end = now.replace(day=1) - timedelta(days=1)
            low = end.replace(day=1)
        elif "周" in value or "星期" in value:
            low = now - timedelta(days=now.weekday())
            if value.startswith("上"):
                end = low - timedelta(days=1)
                low -= timedelta(days=7)
    if as_of and end != anchor:
        bad("截止日冲突")
    if start and low and parse_day(start) != low:
        bad("起始日冲突")
    return end, str(low) if low else start


ALIASES = {
    "茅台": "贵州茅台",
    "宁德": "宁德时代",
    "宁王": "宁德时代",
    "中际": "中际旭创",
    "CATL": "宁德时代",
    "BYD": "比亚迪",
}
MAX_CODES = 50


def bad(message):
    raise HTTPException(422, detail=message)


def norm(text):
    return unicodedata.normalize("NFKC", text).upper().strip()


def master():
    names = defaultdict(set)
    for table in ("stock_basic_all", "stock_list"):
        frame = sr._read_small(table)
        if not {"ts_code", "name"} <= set(frame.columns):
            continue
        for code, name in (
            frame[["ts_code", "name"]].dropna().itertuples(index=False, name=None)
        ):
            key = norm(str(name))
            names[key].add(str(code))
            plain = re.sub(r"-(?:U|W|UW|WD|D|V)$", "", key)
            if plain != key:
                names[plain].add(str(code))
            names[str(code).split(".")[0]].add(str(code))
    if not names:
        raise HTTPException(503, "股票主表暂不可用")
    return names


def identify(token, names):
    key = norm(token)
    if re.fullmatch(r"(SH|SZ|BJ)\d{6}", key):
        key = key[2:] + "." + key[:2]
    if re.fullmatch(r"\d{6}\.(SH|SZ|BJ)", key):
        hits = {key} & names.get(key[:6], set())
    else:
        hits = names.get(key) or names.get(ALIASES.get(key), set())
    if len(hits) != 1:
        bad("股票名称或代码不明确，请核对六位代码和交易所：" + key[:32])
    return next(iter(hits))


def symbols(question, names):
    # Longest non-overlapping matches, preserving input order.
    spans = [(m.start(), m.end(), m.group()) for m in SYMBOL.finditer(question)]
    for name in set(names) | set(ALIASES):
        if len(name) < 2 or name.isdecimal() or name not in question:
            continue
        pos = question.index(name)
        spans.append((pos, pos + len(name), name))
    found, end = [], 0
    for lo, hi, token in sorted(spans, key=lambda s: (s[0], -s[1])):
        if lo >= end:
            found.append(identify(token, names))
            end = hi
    if not found:
        bad("请给出A股证券简称或六位代码，例如查宁德时代近30天滚动一致预期")
    # Detect unrecognised list entries without splitting names such as 和而泰.
    masked = question
    for _, _, token in sorted(spans, key=lambda s: -len(s[2])):
        masked = masked.replace(token, "#")
    for part in re.split(r"[、,]|以及|和|与", masked):
        if "#" in part or not re.search(r"[、,和与]|以及", masked):
            continue
        candidate = INTENT.split(part, 1)[0]
        candidate = re.sub(
            r"^(?:帮我|请|看下|查一下|查|对比|比较|一下|看看|从FMDATA)+", "", candidate
        )
        candidate = re.split(r"的|最近|近\d|过去|昨日|昨天|最新", candidate)[0]
        if (
            re.fullmatch(r"[\u4e00-\u9fffA-Z*]{2,8}", candidate)
            and candidate
            not in {
                "今天",
                "回测",
                "滚动",
                "分别",
                "请问",
                "修正",
                "变化",
                "特别是",
                "收益",
                "净利润",
                "营收",
                "收入",
                "利润",
                "净利",
                "EPS",
                "趋势",
            }
            and not re.search(
                r"是否|有没有|分析|分别|滚动|分别|情况|一起|修正|数据|给我|多少|变化|对比|看看|截至|顺便|预测|预期|查询|去掉|剔除|显示|需要",
                candidate,
            )
        ):
            bad("请核对未识别的股票名称或改用股票代码：" + candidate)
    return list(dict.fromkeys(found))


def today():
    return date.fromisoformat(sr._today_shanghai_ymd())


def parse_day(value):
    try:
        return date.fromisoformat(value)
    except (ValueError, TypeError):
        bad("日期请用 YYYY-MM-DD，且必须是有效日期")


# /ask is deliberately a forecast-only adapter. Never infer a forecast
# from an actual, a price target, an earnings notice or a mixed request.
ACTUAL = re.compile(
    r"实际|实绩|披露|快报|预告|年报|季报|中报|半年报|财报|基本每股|基本\s*EPS|稀释|扣非|"
    r"单季|[一二三四1-4]季度|Q[1-4]|去年|上年|去年同期|已实现|每股收益实际|"
    r"ACTUAL|REPORTED|DILUTED|BASIC\s*EPS|(?<!F)TTM|净资产收益率|历史已公布",
    re.I,
)
UNSUPPORTED = re.compile(
    r"股价|目标价|价格|市盈率|市净率|PE\b|股息率|ROE|ROIC|现金流|涨跌|分红|解禁", re.I
)


def forecast_intent(text):
    return (
        INTENT.search(text)
        and not ACTUAL.search(text)
        and not UNSUPPORTED.search(text)
        and re.search(r"预期|预测|修正|FTTM|EPS|CONSENSUS", text, re.I)
    )


def parse(q, mode=None, as_of=None, start=None):
    q = norm(q)
    if ACTUAL.search(q):
        bad(
            "实际业绩与预测须分开查询。实际财报请用 /research/actuals/{code} 并指定 fields 和 period。"
        )
    if not q or len(q) > 512 or not forecast_intent(q):
        bad("当前问答支持A股一致预期，例如查宁德时代和比亚迪最近一个月的滚动一致预期")
    if "EPS" in q and not re.search(
        r"预期|预测|修正|滚动|FTTM|CONSENSUS|回测|冻结|PIT|近.{1,4}(月|日|天|周)", q
    ):
        bad(
            "EPS 口径不明确。预期用 /research/consensus/{code}，实际用 /research/actuals/{code}"
        )
    strict = bool(re.search(r"回测|冻结|防前视|PIT|严格历史", q))
    if strict and mode and mode != "pit":
        bad("回测请用 mode=pit")
    end, start = calendar_bounds(q, as_of, start)
    span = re.search(
        r"(?:最近|近|过去|前)\s*(\d{1,4}|一|两|二|三|半|七|三十|六十|九十)\s*个?(自然日|天|日|周|月|季度|年)",
        q,
    )
    if "交易日" in q:
        bad("滚动序列按自然日提供，请指定起止日期或自然日数")
    if span and start:
        bad("请勿同时指定完整区间和相对天数")
    if span and not start:
        n = {
            "一": 1,
            "两": 2,
            "二": 2,
            "三": 3,
            "半": 0.5,
            "七": 7,
            "三十": 30,
            "六十": 60,
            "九十": 90,
        }.get(span[1], span[1])
        length = int(
            float(n) * {"年": 365, "季度": 90, "月": 30, "周": 7}.get(span[2], 1)
        )
        if not 1 <= length <= 366:
            bad("单次可查1至366个自然日")
        start = str(end - timedelta(days=length - 1))
    if not start and re.search(
        r"滚动|序列|走势|变化|趋势|历史|曲线|每日|每天|逐日|FTTM", q
    ):
        start = str(end - timedelta(days=29))
    codes = symbols(DATES.sub(" ", q), master())
    return codes, str(end), start, mode or ("pit" if strict else "research")


def bounds(as_of, start, mode):
    if mode not in ("pit", "research", "screening"):
        bad("mode 仅支持 research、screening 或 pit")
    end = parse_day(as_of) if as_of is not None else today()
    first = parse_day(start) if start is not None else end
    if end > today() or first > end or first.year < 1990 or (end - first).days >= 366:
        bad("请检查日期顺序，起点不得早于1990年，截止不得晚于今天，单次最多366天")
    return first, end


def fetch_pool(codes, first, end, frozen):
    # A single projected scan per data source for the entire basket.
    pools = {code: {} for code in codes}
    errors = {}
    for table, days in [(c.ROLL, 104), (c.SNAP, 30), (c.EVENT, 179)]:
        low = end - timedelta(days=days)
        if table == c.ROLL:
            low = min(first, low)
        for pool in pools.values():
            pool[table] = []
        try:
            records = c.load(table, codes, low, end, frozen)
            if getattr(records, "missing", None):
                errors[table] = "missing partitions: " + ",".join(records.missing)
            for row in records:
                pools[row["ticker_id"]][table].append(row)
        except (OSError, ValueError, KeyError, TypeError, RuntimeError) as exc:
            errors[table] = type(exc).__name__
            for pool in pools.values():
                pool[table] = []
    return pools, errors


def apply_policy(data, mode):
    """Same decision at all public entry points. Never treat raw comparisons as recommendations."""
    blocked = []
    errors = data.get("source_errors", {})
    data.update(
        query_mode=mode,
        usable_for_backtest=False,
        pit_status="historical_ingestion_unverified" if mode == "pit" else "not_pit",
        value_policy="annual[].recommended is the decision; null means do not substitute",
    )
    for row in data.get("annual", []):
        rec = row["recommended"] = {}
        review = row.get("eps_review") or {}
        for metric in ("eps", "net_profit_cny", "revenue_cny"):
            primary = row.get(metric)
            candidates = [primary, *primary.get("comparisons", [])] if primary else []
            conflict = any(
                w["year"] == row["year"] and w["metric"] == metric
                for w in data.get("divergence", [])
            )
            state = "single" if len(candidates) == 1 else "within_tolerance"
            choice, reason = primary, None
            if not primary:
                state, reason = "missing", "no_eligible_observation"
            elif metric == "eps":
                state = review.get("status", "unreviewed")
                choice = next(
                    (
                        v
                        for v in candidates
                        if v["value"] == review.get("screening_eps")
                        and v["source"]
                        == review.get("supported_source", primary["source"])
                    ),
                    None,
                )
                if not choice or state not in (
                    "single",
                    "within_tolerance",
                    "supported",
                ):
                    choice, reason = None, "unresolved_" + state
            elif conflict:
                choice, state, reason = None, "divergent", "unresolved_divergent"
            if mode == "screening" and errors:
                choice, reason = None, "source_error"
            if mode == "pit":
                choice, reason = None, "historical_ingestion_unverified"
            if (conflict and not choice) or (
                reason and state != "missing" and mode != "pit"
            ):
                blocked.append(dict(year=row["year"], metric=metric, reason=reason))
            rec[metric] = dict(
                value=choice["value"] if choice else None,
                unit=data["units"][metric],
                status=state,
                source=choice["source"] if choice else None,
                as_of=choice["as_of"] if choice else None,
                cutoff_source=choice.get("cutoff_source", "sample_day")
                if choice
                else None,
                source_count=len(candidates),
                missing_reason=reason,
            )
            if mode == "screening":
                row[metric] = (
                    {k: v for k, v in choice.items() if k != "comparisons"}
                    if choice
                    else None
                )
                if metric == "eps" and review:
                    review["screening_eps"] = rec[metric]["value"]
    data["review_required"] = bool(blocked or errors)
    data["blocked_metrics"] = blocked
    data["quality_status"] = (
        "source_error"
        if errors
        else "review_required"
        if blocked
        else "partial"
        if data.get("partial")
        else data["status"]
    )
    if blocked:
        data["partial"] = True
        if data["status"] == "ok":
            data["status"] = "review_required"
    if mode == "screening":
        data["primary_sources"] = sorted(
            {
                v["source"]
                for r in data.get("annual", [])
                for v in r["recommended"].values()
                if v["source"]
            }
            | ({c.ROLL} if data.get("fttm") else set())
        )
        data["revisions"] = [
            rev
            for rev in data.get("revisions", [])
            if any(
                r["year"] == rev["year"]
                and (r.get("eps") or {}).get("source") == c.ROLL
                for r in data.get("annual", [])
            )
        ]
        data["selection_policy"] = (
            "筛选只读 annual[].recommended。FTTM 为单独的广发滚动口径。"
        )


def lookup(
    codes, as_of=None, start=None, mode="research", full=False, include_legacy=True
):
    first, end = bounds(as_of, start, mode)
    frozen = mode == "pit"
    if not 1 <= len(codes) <= MAX_CODES or len(codes) * ((end - first).days + 1) > 5000:
        bad("请拆分为每批最多50只且不超过5000个股票自然日")
    pools, errors = fetch_pool(codes, first, end, frozen)
    items = []
    listed = sr._read_small("stock_list") if end == today() else None
    current = (
        dict(zip(listed.ts_code, listed.name, strict=True))
        if listed is not None and {"ts_code", "name"} <= set(listed.columns)
        else {}
    )
    for code in codes:
        rec, _ = sr._lookup_stock_master(code)
        if rec is None:
            bad("股票主表更新，请重新查询")
        gate = sr._listing_gate(rec, str(end))
        if gate:
            items.append(dict(code=code, as_of=str(end), **gate))
            continue
        name = (
            current.get(code)
            or sr._resolve_name_as_of(code, code[:6], str(end), rec.get("name"))[0]
        )
        data = sr._sec_consensus(
            code, code[:6], str(end), frozen=frozen, pool=pools[code]
        )
        data.update(
            code=code,
            name=name,
            as_of=str(end),
            generated_at=datetime.now(ZoneInfo("Asia/Shanghai")).isoformat(
                timespec="seconds"
            ),
        )
        if errors:
            data["source_errors"].update(errors)
            data["partial"] = True
            if data["status"] == "empty":
                data["status"] = "error"
        if start:
            points = series(pools[code][c.ROLL], first, end, frozen)
            pending = bool(
                not frozen
                and end == today()
                and points
                and points[-1]["as_of"] == str(end - timedelta(days=1))
                and not any(
                    c.day(r.get("sample_day")) == end
                    and r.get("rolling_type_tag") == "FTTM"
                    for r in pools[code][c.ROLL]
                )
            )
            data.update(
                series=points,
                pending_today=pending,
                series_count=len(points),
                series_missing_days=(end - first).days + 1 - len(points) - int(pending),
            )
        if frozen and end.strftime("%Y-%m") == today().strftime("%Y-%m"):
            prev_month_end = str(end.replace(day=1) - timedelta(days=1))
            data["latest_frozen_date"] = prev_month_end
            data["warning"] = (
                f"回测排除本月未冻结分区，最新已冻结截止日为 {prev_month_end}，请检查实际数据日期。"
            )
        apply_policy(data, mode)
        if full and (not include_legacy or mode == "screening"):
            for legacy_key in (
                "机构评级",
                "EPS预测",
                "一致预期明细",
                "EPS预期修正轨迹",
            ):
                data.pop(legacy_key, None)
        if not full:
            data = {
                k: v
                for k, v in data.items()
                if k
                in {
                    "name",
                    "code",
                    "as_of",
                    "mode",
                    "status",
                    "partial",
                    "units",
                    "fttm",
                    "empty_fttm_dates",
                    "annual",
                    "rolling_revisions",
                    "revisions",
                    "revision_gaps",
                    "source_errors",
                    "series",
                    "series_count",
                    "series_missing_days",
                    "pending_today",
                    "warning",
                    "latest_frozen_date",
                    "fallback_days",
                    "divergence",
                    "primary_sources",
                    "query_mode",
                    "quality_status",
                    "review_required",
                    "blocked_metrics",
                    "usable_for_backtest",
                    "pit_status",
                    "value_policy",
                    "stale_groups",
                    "newest_selected",
                    "frozen_only",
                }
            }
        items.append(data)
    return items


def fmt(x, scale=1, places=2):
    if x is None:
        return "缺失"
    return f"{x / scale:z,.{places}f}"


def describe(d):
    title = (d.get("name") or "") + " " + d["code"]
    v = d.get("fttm")
    lines = [title]
    if d.get("status") in {"not_listed", "delisted"}:
        return title + " " + d.get("error", "查询日期不在上市区间。")
    if d.get("empty_fttm_dates"):
        lines.append(
            "广发 "
            + "、".join(d["empty_fttm_dates"])
            + " 的滚动记录为空，以下按实际有效日期展示。"
        )
    if v:
        lines.append(
            f"{v['as_of']} 广发未来12个月 EPS {fmt(v['eps'], 1, 4)} 元，净利润 {fmt(v['net_profit_cny'], 1e8)} 亿元，营收 {fmt(v['revenue_cny'], 1e8)} 亿元。"
        )
    else:
        if c.ROLL in d.get("source_errors", {}):
            lines.append("广发滚动数据读取不完整，请检查来源，不能据此判定没有覆盖。")
        elif d.get("series_count"):
            lines.append("截止日附近无有效滚动值，区间内仍有历史数据。")
        else:
            lines.append("截止日附近无符合日期及可见性要求的滚动记录。")
    for row in d.get("annual", []):

        def field(k, scale=1, row=row):
            obs = row.get(k)
            return fmt(obs["value"], scale) if obs else "缺失"

        changes = {
            r["window_days"]: r["change_pct"]
            for r in d.get("revisions", [])
            if r["year"] == row["year"]
        }
        delta = (
            "，同年EPS修正 "
            + "，".join(
                f"{w}天 {fmt(changes.get(w))}%"
                if changes.get(w) is not None
                else f"{w}天 缺失"
                for w in (7, 30, 60, 90)
            )
            if changes
            else ""
        )
        lines.append(
            f"{row['year']}E {('广发口径' if (row.get('eps_review') or {}).get('status') in ('opposite', 'divergent', 'supported') and (row.get('eps') or {}).get('source') == c.ROLL else '')}每股收益 {field('eps')} 元，净利润 {field('net_profit_cny', 1e8)} 亿元{delta}。"
        )
        verdict = row.get("eps_review") or {}
        if verdict.get("status") in ("opposite", "divergent", "supported"):
            labels = {
                "ana_consensus_rolling_daily": "广发",
                "analyst_consensus": "东财",
                "consensus_detail": "同花顺",
            }
            sources = "，".join(
                f"{labels.get(v['source'], v['source'])} {v['value']:.4f}（{v['as_of']}）"
                for v in verdict["source_values"]
            )
            evidence = verdict["report_check"]
            reason = "盈亏方向相反" if verdict["status"] == "opposite" else "来源分歧"
            recommendation = (
                "暂不取单值"
                if verdict["screening_eps"] is None
                else f"复算支持 {verdict['screening_eps']:.4f}，仅作参考"
            )
            rc = verdict.get("rc_check") or {}
            detail = (
                f"均值 {evidence['mean']:.4f}，中位数 {evidence['median']:.4f}，最近 {evidence['latest']}。"
                if evidence["n"]
                else ""
            )
            detail += (
                f"另一研报库 {rc['n']} 家，中位数 {rc['median']:.4f}。"
                if rc
                else "另一研报库无可比值。"
            )
            lines.append(
                f"{reason}，{sources}。180天每机构取最新，{evidence['n']}家可比。{detail}{recommendation}。"
            )
    if d.get("code") == "689009.SH":
        lines.append(
            "九号公司每股基础股票对应10份CDR，年度及滚动EPS按每份存托凭证列示。"
        )
    if d.get("rolling_revisions"):
        lines.append(
            "EPS变化（原始 / 固定期末权重，单位%） "
            + "，".join(
                f"{x['window_days']}天 {fmt(x['raw_pct'])} / {fmt(x['adjusted_pct'])}"
                for x in d["rolling_revisions"]
            )
        )
    for rev in d.get("rolling_revisions", []):
        if rev.get("from_date") and rev["from_date"] != rev["target_date"]:
            lines.append(
                f"{rev['window_days']}天修正基准取 {rev['from_date']}，目标日 {rev['target_date']}。"
            )
        late = rev.get("restated")
        if late:
            lines.append(
                f"{rev['window_days']}天目标日 {late['from_date']} 的记录于 {late['source_updated_at'][:10]} 补录，按补录值计算的滚动EPS变化为 {fmt(late['raw_pct'])}%，不能用于当时回测。"
            )
    if "series_count" in d:
        lines.append(
            f"滚动序列 {d['series_count']} 天，缺 {d['series_missing_days']} 天。"
        )
    if d.get("pending_today"):
        lines.append("今天尚无新记录，未计作历史缺口。")
    if any(r.get("share_dilution_flag") for r in d.get("rolling_revisions", [])) or any(
        r.get("share_dilution_flag") for r in d.get("revisions", [])
    ):
        lines.append(
            "EPS与净利润修正幅度存在明显背离（≥2pct），可能受送转股或增发稀释影响，请结合净利润修正核实。"
        )
    if d.get("warning"):
        lines.append(d["warning"])
    if d.get("divergence"):
        lines.append("存在同年预测来源偏差至少5%或基准为零的情况，请核对各字段来源。")
    if d.get("partial") or d.get("status") != "ok":
        lines.append("部分数据不可用，请核对缺口和来源。")
    return "\n".join(lines)


def answer(codes, as_of=None, start=None, mode="research"):
    items = lookup(codes, as_of, start, mode)
    return {
        "answer": "\n\n".join(map(describe, items)),
        "results": items,
        "count": len(items),
        "resolved_codes": codes,
        "as_of": items[0]["as_of"],
        "start": start,
        "mode": mode,
        "scope": (
            "排除当月未冻结分区，按日末可见性过滤。没有历史入库版本证明。"
            if mode == "pit"
            else "筛选按 annual[].recommended 取值，不回填空值。"
            if mode == "screening"
            else "日常研究可读本月，不能用于严格回测。"
        ),
        "units": {
            "eps": "see results[].units" if "689009.SH" in codes else "CNY/share",
            "net_profit_cny": "CNY",
            "revenue_cny": "CNY",
            "change_pct": "%",
            "adjusted_pct": "%",
            "raw_pct": "%",
        },
    }


def ask(q, mode=None, as_of=None, start=None):
    return answer(*parse(q, mode, as_of, start))


def basket(codes, as_of=None, start=None, mode="research"):
    if len(codes) > 1024:
        bad("股票列表过长")
    names = master()
    ids = list(
        dict.fromkeys(
            identify(x, names) for x in re.split(r"[,，、;；\s]+", codes.strip()) if x
        )
    )
    return answer(ids, as_of, start, mode)
