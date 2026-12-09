import sys
from pathlib import Path

sys.path.insert(0, "/data/fmdata/scripts")
import watch_upstream_factor_catalogs as mod


def test_parse_htsc_all_factors():
    md = """# 金工因子数据

## 综合价值因子

**数据日期**: 2026-12-08

| 股票名称 | 股票代码 | 因子值 |
| --- | --- | --- |
| 平安银行 | 000001 | 0.12 |

## LLM-FADT因子

**数据日期**: 2026-10-30
"""
    got = mod.parse_htsc_all_factors(md)
    assert got == {"综合价值因子": "2026-12-08", "LLM-FADT因子": "2026-10-30"}


def test_compute_diff_no_change():
    snap = {
        "sources": {
            "ts": {"items": ["a", "b"]},
            "cjpy": {"items": ["x"]},
            "sw2": {"items": ["T__C1"], "meta": {"available_keys": ["估值"]}},
            "htsc": {"items": ["综合价值因子", "LLM-FADT因子"], "meta": {"latest_dates": {"综合价值因子": "2026-12-08", "LLM-FADT因子": "2026-10-30"}}},
        }
    }
    assert mod.compute_diff(snap, snap) == {}


def test_compute_diff_added_removed_and_fadt_resume():
    base = {
        "sources": {
            "ts": {"items": ["a", "b"]},
            "sw2": {"items": ["T__C1"], "meta": {"available_keys": ["估值"]}},
            "htsc": {"items": ["综合价值因子", "LLM-FADT因子"], "meta": {"latest_dates": {"综合价值因子": "2026-12-08", "LLM-FADT因子": "2026-10-30"}}},
        }
    }
    cur = {
        "sources": {
            "ts": {"items": ["a", "c"]},
            "sw2": {"items": ["T__C1", "T__C2"], "meta": {"available_keys": ["估值", "质量"]}},
            "htsc": {"items": ["综合价值因子", "LLM-FADT因子"], "meta": {"latest_dates": {"综合价值因子": "2026-12-09", "LLM-FADT因子": "2026-11-30"}}},
        }
    }
    diff = mod.compute_diff(base, cur)
    assert diff["ts"]["added"] == ["c"]
    assert diff["ts"]["removed"] == ["b"]
    assert diff["sw2"]["added"] == ["T__C2"]
    assert any("质量" in x for x in diff["sw2"]["extra"])
    assert any("LLM-FADT" in x and "2026-11-30" in x for x in diff["htsc"]["extra"])
    # Normal daily factor date advance should NOT trigger noise alert
    assert not any("综合价值因子" in x for x in diff["htsc"]["extra"])


def test_compute_diff_source_error():
    base = {"sources": {"ts": {"items": ["a"]}}}
    cur = {"sources": {"ts": {"error": "timeout"}}}
    diff = mod.compute_diff(base, cur)
    assert diff == {"ts": {"error": "timeout"}}
