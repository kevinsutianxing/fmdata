"""Local factor snapshots. No live fallbacks in the research path."""
from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo
import calendar
import re
import pandas as pd
import pyarrow.parquet as pq


def clock():
    return datetime.now(ZoneInfo("Asia/Shanghai"))


def period(root, raw):
    key = str(raw).upper().replace("-", "").strip()
    if not re.fullmatch(r"[0-9]{6}(?:[0-9]{2}|ME|M15)?", key):
        raise ValueError("use YYYYMM, YYYYMMDD or YYYY-MM-M15")
    ym = key[:6]
    date = datetime.strptime(ym, "%Y%m")
    now = clock()
    if ym > now.strftime("%Y%m"):
        raise ValueError("future month")
    suffix = key[6:]
    if suffix in ("ME", "M15", ""):
        if ym == now.strftime("%Y%m") and (suffix != "M15" or now.day < 15):
            raise ValueError("incomplete period")
        return ym, suffix or "ME"
    d = datetime.strptime(key, "%Y%m%d")
    if d.date() > now.date():
        raise ValueError("future day")
    if d.day == calendar.monthrange(date.year,date.month)[1]:
        return ym, "ME"
    days = calendar_days(root, ym)
    if days:
        if key == max(days):
            return ym, "ME"
        if key == max((v for v in days if v[6:] <= "15"), default=""):
            return ym, "M15"
    return ym, "exact"


def calendar_days(root, ym):
    p = Path(root).parent/"market"/"a_trade_calendar.csv"
    if not p.is_file():
        return []
    cal = pd.read_csv(p, dtype=str)
    days = cal.loc[(cal.is_open == "1") & cal.cal_date.str.startswith(ym), "cal_date"]
    if not (cal.cal_date == ym + str(calendar.monthrange(int(ym[:4]), int(ym[4:]))[1])).any():
        return []
    return days.tolist()


def name_check(name):
    if not name or any(c in name for c in ("/", chr(92), "..", chr(0))):
        raise ValueError("invalid factor name")


def ts_snapshot(root, name, raw, code=""):
    name_check(name)
    root = Path(root)
    td = str(raw).replace("-", "")
    ym, pt = period(root, td)
    paths = [root/"ts202_parquet"/name, root/"midmonth"/"ts202_midmonth_parquet"/name]
    if pt != "exact":
        paths = [paths[pt == "M15"]]
    parts = []
    for folder in paths:
        for p in sorted(folder.glob("*.parquet")):
            filters = [("trade_date", "=", int(td))] if pt == "exact" else [
                ("trade_date", ">=", int(ym+"01")), ("trade_date", "<=", int(ym+"31"))]
            if code:
                filters.append(("ts_code", "in", sorted(set(x.strip() for x in code.split(",")))))
            t = pd.read_parquet(p, filters=filters, columns=["ts_code","trade_date","factor_value"])
            if not t.empty:
                parts.append(t)
    if not parts:
        raise KeyError("no frozen TS snapshot for this date; ts_live.* requires explicit daily request")
    df = pd.concat(parts, ignore_index=True)
    if df.trade_date.nunique()!=1 or df.ts_code.duplicated().any():
        raise ValueError("ambiguous TS snapshot")
    if len(td)==8 and td.isdigit() and str(df.trade_date.iloc[0])!=td and int(td[6:])!=calendar.monthrange(int(ym[:4]),int(ym[4:]))[1]:
        raise ValueError("TS date mismatch")
    return df.sort_values("ts_code").reset_index(drop=True)


def sw_mid(root, name, raw):
    name_check(name)
    ym, pt = period(root, raw)
    for stem in ("sw_raw_midmonth_v2", "sw_chip_midmonth_v2"):
        path = Path(root)/"midmonth"/(stem+".parquet")
        if not path.is_file() or name in ("date", "ts_code", "TRADE_DATE") or name not in pq.read_schema(path).names:
            continue
        iso = ym[:4]+"-"+ym[4:]
        df = pd.read_parquet(path,columns=["date","ts_code",name],
                             filters=[("date",">=",iso+"-01"),("date","<=",iso+"-15")])
        if df.empty or df.date.nunique()!=1 or df.ts_code.duplicated().any():
            raise KeyError("missing or ambiguous SW M15 snapshot")
        td = str(raw).replace("-", "")
        if td.isdigit() and len(td)==8 and df.date.iloc[0].replace("-", "")!=td:
            raise ValueError("SW M15 date mismatch")
        out = df.set_index("ts_code")[name].sort_index()
        out.attrs["observation_date"] = df.date.iloc[0].replace("-", "")
        return out
    raise KeyError("SW factor not materialized at M15")



def release_info(root, factor_id, dates):
    import json
    src, name = factor_id.split(".",1)
    name_check(name)
    meta = {}
    if src not in {"pit","pit_v8","rce","rce_asof"}:
        return meta
    manifest = Path(root) / ("pit_v7" if src=="pit" else src) / "manifest.json"
    spec = json.loads(manifest.read_text()) if manifest.is_file() else {}
    meta["release"] = spec.get("release", "legacy")
    if src == "pit_v8":
        meta.update(pit_verified=False, availability="月末后批量产出，月中观测不得作为当时可交易信号")
    if src == "rce_asof":
        meta.update(pit_verified=False,availability="按已知披露和历史ST重算，未获原始版本存档认证，须按下一交易日使用")
    if src == "rce":
        meta.update(pit_verified=False, availability="仅用于复现旧研究，历史ST及补值有前视风险。新研究请选择 rce_asof.*")
    if src == "pit" and name == "sue_ded_np":
        review=spec.get("sue_review",{})
        selected = {str(t): review[str(t)] for t in dates if str(t) in review}
        if selected:
            meta.update(pit_verified=False, review=selected, availability="复现差异，full 指整期，outside_1800 指中证1800外保留冻结原值")
    return meta
