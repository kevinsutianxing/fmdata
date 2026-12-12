"""SW2021 effective intervals, NOT historical publication vintages.
Keep every episode. CSV out_date is exclusive. Raw API exits are inclusive.
"""
import datetime as dt
import fcntl
import hashlib
import json
import os
from pathlib import Path
import tempfile
import time

import pandas as pd
import tushare as ts

STORE = Path(__file__).resolve().parents[1]
FIELDS = "stock_code in_date out_date l1_code l1_name l2_code l2_name l3_code l3_name".split()


def require(ok, message):
    if not ok:
        raise ValueError(message)


def normalize(raw, tree):
    x = raw.copy()
    x = x.loc[x.ts_code != "T00018.SH"].copy()  # nonnumeric legacy security kept in raw
    require(tree.index_code.nunique() == len(tree) == 31, "invalid SW2021 tree")
    names = tree.set_index("index_code").industry_name
    require(x.l1_code.map(names).eq(x.l1_name).all(), "industry tree mismatch")
    require(x.ts_code.str.fullmatch(r"[0-9]{6}\.(SH|SZ|BJ)", na=False).all(), "bad ticker")
    x["stock_code"] = x.ts_code.str[:6]
    require(x.stock_code.nunique() == x.ts_code.nunique(), "ambiguous ticker")
    require(not x[[k for k in FIELDS if k != "out_date"]].replace("", None).isna().any().any(), "null fields")
    x = x.sort_values(["stock_code", "in_date"]).reset_index(drop=True)
    require(not x.duplicated(["stock_code", "in_date"]).any(), "duplicate event")
    start = pd.to_datetime(x.in_date, format="%Y%m%d")
    end = pd.to_datetime(x.out_date, format="%Y%m%d")
    require((x.is_new == "Y").eq(end.isna()).all(), "open interval flag mismatch")
    require(not (end < start).any(), "reversed interval")
    nxt = start.groupby(x.stock_code).shift(-1)
    require(not (nxt.notna() & (end.isna() | (end > nxt))).any(), "overlap")
    # Same day replacement (e.g. 688691) belongs to the incoming record.
    stop = (end + pd.Timedelta(days=1)).mask(nxt.eq(end), nxt)
    x["out_date"] = stop.dt.strftime("%Y%m%d")
    x["in_date"] = start.dt.strftime("%Y%m%d")
    return x[FIELDS]


def fetch(api):
    def query(method, **kwargs):
        for attempt in range(3):
            try:
                data = api.query(method, **kwargs)
                require(data is not None and len(data) < (6000 if method == "stock_basic" else 2000), "missing/truncated response")
                return data
            except Exception:
                if attempt == 2:
                    raise RuntimeError(f"failed {method} {kwargs}") from None
                time.sleep(4)
    tree = query("index_classify", src="SW2021", level="L1")
    require(len(tree) == tree.index_code.nunique() == 31, "invalid tree")
    parts = []
    for code in sorted(tree.index_code):
        for flag in ("Y", "N"):
            part = query("index_member_all", l1_code=code, is_new=flag)
            require(len(part) or flag == "N", f"empty {code}")
            if len(part):
                require(part.l1_code.eq(code).all() and part.is_new.eq(flag).all(), "wrong partition")
                parts.append(part)
            time.sleep(.42)
    listings = pd.concat([query("stock_basic", list_status=k,
        fields="ts_code,name,list_date,delist_date") for k in ("L","D","P")], ignore_index=True)
    return pd.concat(parts, ignore_index=True), tree, listings


def supplement(data, life, raw, gf):
    """Fill only unoccupied SW2021 intervals. Never extend past the observation.
    Ambiguous GF intervals and unidentifiable L2/L3 tuples stay unfilled.
    """
    from collections import defaultdict
    names = ["l1_name", "l2_name", "l3_name"]
    codes = ["l1_code", "l2_code", "l3_code"]
    dictionary = raw[names+codes].drop_duplicates()
    dictionary = dictionary[~dictionary.duplicated(names, keep=False)]
    g = gf.rename(columns={"ticker_id":"ts_code", "sector_l1_label":"l1_name",
        "sector_l2_label":"l2_name", "sector_l3_label":"l3_name"})
    g = g.merge(dictionary, on=names, how="inner").merge(life, on="ts_code", how="inner")
    limit = (dt.datetime.now(dt.timezone(dt.timedelta(hours=8))) + dt.timedelta(days=1)).strftime("%Y%m%d")
    g["start"] = pd.to_datetime(g.active_from).dt.strftime("%Y%m%d")
    g["stop"] = (pd.to_datetime(g.active_to) + pd.Timedelta(days=1)).dt.strftime("%Y%m%d").fillna(limit)
    primary, events = defaultdict(list), defaultdict(list)
    for r in data.itertuples():
        primary[r.stock_code].append((r.in_date, r.out_date if pd.notna(r.out_date) else "99999999"))
    for r in g.itertuples():
        start = max(r.start, r.list_date)
        end = min(r.stop, limit, r.delist_date if pd.notna(r.delist_date) else limit)
        if start < end:
            events[r.stock_code].append((start, end, tuple(getattr(r,k) for k in FIELDS[3:])))
    extra = []
    for key, rows in events.items():
        pts = sorted({v for r in primary[key]+rows for v in r[:2]})
        for lo, hi in zip(pts, pts[1:]):
            if any(a <= lo < b for a,b in primary[key]):
                continue
            matches = {v for a,b,v in rows if a <= lo < b}
            if len(matches) == 1:
                extra.append([key,lo,hi,*next(iter(matches))])
    return pd.DataFrame(extra, columns=FIELDS)


def publish(raw, tree, listings, root):
    events = normalize(raw, tree)
    life = listings.copy()
    require(life.ts_code.is_unique and life.list_date.notna().all(), "invalid listing history")
    for col in ["list_date","delist_date"]:
        life[col] = pd.to_datetime(life[col], format="%Y%m%d").dt.strftime("%Y%m%d")
    life = life[life.ts_code.str.fullmatch(r"[0-9]{6}\.(SH|SZ|BJ)")].copy()
    life["stock_code"] = life.ts_code.str[:6]
    require(life.stock_code.is_unique and life.delist_date.notna().sum() >= 300, "incomplete listing history")
    events["ts_code"] = events.stock_code.map(raw.set_index(raw.ts_code.str[:6]).ts_code.to_dict())
    x = events.merge(life, how="left", on=["stock_code","ts_code"], validate="m:1")
    start = x.in_date.where(x.in_date >= x.list_date, x.list_date)
    stop = x.out_date.fillna("99999999")
    stop = stop.where(stop <= x.delist_date.fillna("99999999"), x.delist_date)
    valid = start.notna() & (start < stop)
    x["in_date"], x["out_date"] = start, stop.mask(stop.eq("99999999"))
    data = x.loc[valid, FIELDS]
    require(not data.duplicated(["stock_code","in_date"]).any(), "clipped duplicates")
    require(data.out_date.isna().sum() >= 5500, "active coverage loss")
    today = dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).strftime("%Y%m%d")
    active = set(life.loc[(life.list_date <= today) & (life.delist_date.fillna("99999999") > today), "stock_code"])
    covered = set(data.loc[(data.in_date <= today) & (data.out_date.fillna("99999999") > today),"stock_code"])
    require(active == covered, f"active universe mismatch {sorted(active ^ covered)[:10]}")
    require(len(data) >= 7800 and data.out_date.notna().sum() >= 2300, "primary history incomplete")
    gf = pd.read_parquet("/data/gfclaw/local_market_data/eq_sw_class_event")
    extra = supplement(data, life, raw, gf)
    data = pd.concat([data,extra], ignore_index=True).sort_values(["stock_code","in_date"])
    following = data.groupby("stock_code").in_date.shift(-1)
    require(not (following.notna() & (data.out_date.fillna("99999999") > following)).any(), "overlap after merge")
    require(len(data) >= 7800, "event coverage loss")
    require(set(data.l1_code) == set(tree.index_code), "missing sector")
    if not (root / "research_export/sw_vintages").exists():
        require((data.out_date.notna()).sum() >= 2325, "initial history incomplete")

    output = root / "fundamentals/sw_industry_pts.csv"
    if output.exists():
        prior = pd.read_csv(output, dtype=str)
        if prior.stock_code.duplicated().any():
            # Protect complete old coverage, including the end of each interval.
            coverage = {}
            for item in data.itertuples():
                coverage.setdefault(item.stock_code, []).append((item.in_date, item.out_date if pd.notna(item.out_date) else "99999999"))
            for item in prior.itertuples():
                cursor = item.in_date
                stop = min(item.out_date if pd.notna(item.out_date) else today, today)
                for lo, hi in coverage.get(item.stock_code, []):
                    if lo <= cursor < hi:
                        cursor = hi
                require(cursor >= stop, f"coverage regressed {item.stock_code} {cursor}")
            require((set(prior.stock_code[prior.out_date.isna()]) & active).issubset(
                set(data.stock_code[data.out_date.isna()])), "open records lost: review")
    now = dt.datetime.now(dt.timezone.utc)
    folder = root / "research_export/sw_vintages" / now.strftime("%Y%m%dT%H%M%S%fZ")
    folder.mkdir(parents=True)
    extra.to_csv(folder / "gf_supplement.csv", index=False)
    gf.to_csv(folder / "gf_observed.csv", index=False)
    listings.to_csv(folder / "listings.csv", index=False)
    x.loc[~valid].to_csv(folder / "excluded.csv", index=False)
    raw.to_csv(folder / "raw.csv", index=False)
    tree.to_csv(folder / "tree.csv", index=False)
    payload = data.to_csv(index=False).encode()
    (folder / "effective.csv").write_bytes(payload)
    meta = dict(observed_at=now.isoformat(), taxonomy="SW2021", end="exclusive",
                historical_publication_verified=False, rows=len(data),
                hashes={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in folder.glob("*.csv")})
    (folder / "manifest.json").write_text(json.dumps(meta, indent=2))
    with tempfile.NamedTemporaryFile(dir=output.parent, delete=False) as tmp:
        tmp.write(payload)
        tmp.flush()
        os.fsync(tmp.fileno())
    os.chmod(tmp.name, 0o644)
    os.replace(tmp.name, output)
    print(json.dumps(meta))


if __name__ == "__main__":
    with (STORE / "fundamentals/.sw_industry_pts.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        publish(*fetch(ts.pro_api(os.getenv("TUSHARE_TOKEN") or None)), STORE)
