"""Conservative exception for a small number of confirmed NEEQ terminations."""
import csv
import json
import os
import re
import time
from datetime import datetime, timedelta
from pathlib import Path

import requests

URL = "https://www.neeq.com.cn/disclosureInfoController/stockInfoResult.do"


def evidence(code, name, day):
    start = day - timedelta(days=14)
    fields = ["companyCd", "companyName", "disclosureTitle", "destFilePath", "publishDate", "infoId"]
    response = requests.post(URL, headers={"User-Agent": "Mozilla/5.0",
                             "Referer": "https://www.neeq.com.cn/disclosure/vocational.html"},
                             data={"page": 0, "disclosureType": 9506, "companyCd": code,
                                   "isNewThree[]": "4", "xxfcbj[]": "3",
                                   "startTime": start.isoformat(), "endTime": day.isoformat(),
                                   "needFields[]": fields}, timeout=(3, 5), allow_redirects=False)
    if response.status_code != 200:
        return None
    body = response.content.decode().strip()
    if not body.startswith("null(") or not body.endswith(")"):
        return None
    packet, = json.loads(body[5:-1])
    if packet["status"] != 0:
        return None
    matches = []
    for row in packet["listInfo"]["content"]:
        date = datetime.strptime(row["publishDate"], "%Y-%m-%d").date()
        if (row["companyCd"] == code and row["companyName"] == name and start <= date <= day
                and re.fullmatch(r"关于[^，。；\s]{2,80}股份有限公司股票终止挂牌的公告", row["disclosureTitle"])
                and re.fullmatch(f"/disclosure/{date.year}/{date}/[a-fA-F0-9-]+[.]pdf", row["destFilePath"])):
            matches.append({k: row[k] for k in fields})
    return matches[0] if len(matches) == 1 else None


def active(out):
    path = Path(out).resolve().parents[1] / "reference/stock_list.csv"
    if not path.is_file() or path.is_symlink() or not 0 <= time.time() - path.stat().st_mtime <= 48 * 3600:
        return None
    with path.open(encoding="utf-8-sig", newline="") as stream:
        rows = list(csv.DictReader(stream, strict=True))
    names = {}
    for row in rows:
        code = row["symbol"]
        if (not re.fullmatch("[0-9]{6}", code) or code in names or not row["name"]
                or row["ts_code"].split(".")[0] != code):
            return None
        names[code] = row["name"]
    return names if len(names) >= 5000 else None


def prior_auto(root, period, prior, lost):
    """Reuse evidence only while the original retained row remains retained."""
    ledger = root / "automatic.json"
    if not ledger.is_file() or ledger.is_symlink():
        return set()
    st = ledger.stat()
    if st.st_uid != os.getuid() or st.st_mode & 0o077:
        return set()
    entries = json.loads(ledger.read_text())["periods"].get(period, {})
    return {r["SECURITY_CODE"] for r in prior.to_dict("records")
            if r["SECURITY_CODE"] in lost and r.get("UPSTREAM_STATUS") == "retained_history"
            and entries.get(r["SECURITY_CODE"]) == r["SECURITY_NAME_ABBR"]}


def evaluate(out, problems, repeated, previous, now, baseline):
    if not problems or any(p["duplicates"] or p["invalid"] or not p["removed"]
                           or repeated.get(p["period"]) != set(p["removed"]) for p in problems):
        return None
    codes = {c for p in problems for c in p["removed"]}
    if len(codes) > 3 or not all(re.fullmatch("(83|87)[0-9]{4}", c) for c in codes):
        return None
    listed = active(out)
    if not listed or codes.intersection(listed):
        return None
    by_code, periods = {}, {}
    for p in problems:
        period = p["period"]
        old = previous[period].set_index("SECURITY_CODE")
        periods[period] = {}
        for code in p["removed"]:
            name = old.loc[code, "SECURITY_NAME_ABBR"]
            if (not isinstance(name, str) or not name or name in listed.values()
                    or by_code.setdefault(code, name) != name):
                return None
            periods[period][code] = name
    proof = {c: evidence(c, n, now.date()) for c, n in by_code.items()}
    if not all(proof.values()) or active(out) != listed:
        return None
    return dict(reviewed_at=now.isoformat(), reason="Repeated withdrawal and NEEQ termination notice",
                source=URL, snapshot_sha256=baseline, periods=periods, evidence=proof)


def archive(root, review, write):
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    history = root / "decisions"
    history.mkdir(mode=0o700, exist_ok=True)
    path = root / "automatic.json"
    if path.is_symlink() or (path.exists() and (path.stat().st_mode & 0o077 or path.stat().st_uid != os.getuid())):
        raise ValueError("unsafe automatic review ledger")
    ledger = json.loads(path.read_text()) if path.exists() else {"periods": {}}
    for period, entries in review["periods"].items():
        ledger["periods"].setdefault(period, {}).update(entries)
    write(history / (str(time.time_ns()) + ".json"), review)
    write(path, ledger)
