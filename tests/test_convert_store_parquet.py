"""convert_store_parquet.py：CSV 解析失败时要分清「内容是 JSON」和真损坏（2026-11-28）。

背景：store/fundamentals/consensus_panel_full_history.csv 是单行 JSON、扩展名却是 .csv，
研究脚本按 JSON 读它。转换器每晚 04:40 按 CSV 读它必失败、退出码 1，cron 行的告警分支
就天天往监控群发「fmdata Parquet 转换失败」。"""
import importlib.util
import json
import sys
from pathlib import Path

import pyarrow.parquet as pq

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "convert_store_parquet.py"


def _load():
    spec = importlib.util.spec_from_file_location("convert_store_parquet_under_test", SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_looks_like_json(tmp_path):
    mod = _load()
    cases = {  # 文件名 → (内容, 期望)
        "obj.csv": (b'{"a": [1, 2]}', True),
        "arr.csv": (b"  [\n1,\n2\n]  \n", True),
        "mismatch.csv": (b"[1, 2}", False),
        "csv.csv": (b"a,b\n1,2\n", False),
        "empty.csv": (b"", False),
    }
    for name, (content, want) in cases.items():
        p = tmp_path / name
        p.write_bytes(content)
        assert mod.looks_like_json(str(p)) is want, name
    assert mod.looks_like_json(str(tmp_path / "missing.csv")) is False


def test_json_named_csv_is_skipped_not_failed(tmp_path):
    mod = _load()
    p = tmp_path / "panel.csv"
    p.write_text(json.dumps({"a": [1, 2, 3]}))
    status = mod.convert(str(p))[0]
    assert status == "SKIP_JSON"
    assert not (tmp_path / "panel.parquet").exists()   # 不留半成品


def test_broken_csv_still_fails(tmp_path):
    mod = _load()
    p = tmp_path / "broken.csv"
    p.write_bytes(b"a,b\n1\n")
    status = mod.convert(str(p))[0]
    assert status.startswith("FAIL")
    assert not (tmp_path / "broken.parquet").exists()


def test_normal_csv_still_converts(tmp_path):
    mod = _load()
    p = tmp_path / "ok.csv"
    p.write_bytes(b"a,b\n1,2\n3,4\n")
    status, rows = mod.convert(str(p))[:2]
    assert (status, rows) == ("OK", 2)
    assert pq.read_table(str(tmp_path / "ok.parquet")).num_rows == 2


def test_main_exits_zero_when_only_json_file(tmp_path, monkeypatch, capsys):
    mod = _load()
    store = tmp_path / "store"
    (store / "fundamentals").mkdir(parents=True)
    (store / "fundamentals" / "panel.csv").write_text(json.dumps({"a": [1]}))
    manifest = tmp_path / "manifest.json"
    monkeypatch.setattr(mod, "STORE", str(store))
    monkeypatch.setattr(mod, "MANIFEST", str(manifest))
    monkeypatch.setattr(sys, "argv", ["convert_store_parquet.py", "--min-mb", "0"])
    mod.main()   # 失败清单非空时这里会 sys.exit(1)
    out = capsys.readouterr().out
    assert "SKIP fundamentals/panel.csv" in out
    assert "失败 0" in out
    assert json.loads(manifest.read_text())["fundamentals/panel.csv"]["status"] == "SKIP_JSON"
