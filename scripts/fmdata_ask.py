#!/usr/bin/env python3
"""Thin stdlib client. Only the server interprets questions and selects data."""

import argparse
import json
import subprocess
import sys
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import urlopen


def main():
    parser = argparse.ArgumentParser(description="fmdata 一致预期问答")
    parser.add_argument("question", nargs="?")
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--mode", choices=("research", "screening", "pit"))
    args = parser.parse_args()
    q = (args.question or sys.stdin.read(2049)).strip()
    if not 1 <= len(q) <= 512:
        parser.error("请提供1到512字的一致预期问题")
    if Path(__file__).resolve() != Path("/data/fmdata/scripts/fmdata_ask.py"):
        cmd = [
            "ssh",
            "-T",
            "-o",
            "BatchMode=yes",
            "-o",
            "ConnectTimeout=8",
            "sz81",
            "python3",
            "/data/fmdata/scripts/fmdata_ask.py",
        ]
        if args.json:
            cmd.append("--json")
        if args.mode:
            cmd.extend(["--mode", args.mode])
        return subprocess.run(cmd, input=q.encode(), timeout=65, check=False).returncode
    url = "http://127.0.0.1:1934/ask?" + urlencode(
        {"q": q, **({"mode": args.mode} if args.mode else {})}
    )
    try:
        with urlopen(url, timeout=50) as response:
            data = json.load(response)
    except HTTPError as exc:
        if exc.code == 422:
            print(json.load(exc).get("detail"), file=sys.stderr)
        else:
            print("fmdata HTTP", exc.code, file=sys.stderr)
        return 1
    except (URLError, TimeoutError):
        print("fmdata 暂时无法连接", file=sys.stderr)
        return 1
    if args.json:
        print(json.dumps(data, ensure_ascii=False))
    else:
        print("查询截至", data["as_of"], data["scope"])
        print(data["answer"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
