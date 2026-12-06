"""build_cb_panel.py 的 fetch_cb_ratings：可转债评级读 tushare cb_basic 的 newest_rating（2026-11-28 换源）。

cb_basic 默认不返回 newest_rating，必须显式用 fields= 要，所以假 fetcher 会记下要了什么。
全部离线：不调 tushare，不读 store 里的文件。"""
import importlib.util
import os
from pathlib import Path

import numpy as np
import pandas as pd

SCRIPT = Path(os.environ.get("CB_SCRIPT", str(Path(__file__).resolve().parents[1] / "scripts" / "build_cb_panel.py")))

spec = importlib.util.spec_from_file_location("build_cb_panel", SCRIPT)
b = importlib.util.module_from_spec(spec)
spec.loader.exec_module(b)


class FakeFetcher:
    """只认 _call 的假 TushareFetcher：记下调用参数，返回预先给定的表。"""

    def __init__(self, frame):
        self.frame = frame
        self.calls = []

    def _call(self, api_name, cache_key=None, **kwargs):
        self.calls.append((api_name, cache_key, kwargs))
        return self.frame


def _frame(rows):
    return pd.DataFrame(rows, columns=["ts_code", "newest_rating"])


def _ratings(frame):
    return b.fetch_cb_ratings(FakeFetcher(frame)).set_index("code")["rating"].to_dict()


def test_asks_for_newest_rating_through_fields():
    fetcher = FakeFetcher(_frame([("110059.SH", "AAA")]))
    out = b.fetch_cb_ratings(fetcher)
    assert fetcher.calls == [("cb_basic", None, {"fields": "ts_code,newest_rating"})]
    assert list(out.columns) == ["code", "rating"]
    assert out.to_dict("records") == [{"code": "110059", "rating": "AAA"}]


def test_code_is_six_digits_without_exchange_suffix():
    assert _ratings(_frame([("113050.SH", "AA+"), ("123089.SZ", "AA-"), ("127019.SZ", "AA")])) == {
        "113050": "AA+", "123089": "AA-", "127019": "AA"}


def test_values_are_uppercased_stripped_and_suffix_kept():
    assert _ratings(_frame([("118063.SH", " aa+sti "), ("113708.SH", "AAASTI"), ("128044.SZ", "c")])) == {
        "118063": "AA+STI", "113708": "AAASTI", "128044": "C"}


def test_missing_ratings_are_dropped():
    frame = _frame([("110081.SH", "BBB-"), ("110085.SH", None), ("110092.SH", ""), ("110095.SH", np.nan)])
    assert _ratings(frame) == {"110081": "BBB-"}


def test_duplicate_codes_keep_the_first():
    assert _ratings(_frame([("127019.SZ", "AA"), ("127019.SZ", "AA-")])) == {"127019": "AA"}


def test_empty_answer_gives_empty_frame_with_the_two_columns(capsys):
    for frame in (None, pd.DataFrame(), pd.DataFrame({"ts_code": ["110059.SH"]})):
        out = b.fetch_cb_ratings(FakeFetcher(frame))
        assert out.empty and list(out.columns) == ["code", "rating"]
    assert capsys.readouterr().out.count("[warn] cb_basic returned no newest_rating") == 3


def test_script_no_longer_mentions_the_old_source():
    src = SCRIPT.read_text(encoding="utf-8")
    for word in ("akshare", "bond_zh_cov", "_get_qg_proxy", "import ak"):
        assert word not in src
