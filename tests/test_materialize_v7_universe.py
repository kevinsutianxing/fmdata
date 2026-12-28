"""台账 SZ3-099：V7 纯 PIT 因子物化脚本的截面股票池 = 当月截至截面日已有行情的股票。
只用临时目录里的假日情分区；不联网、不读不写生产的因子文件。
环境变量 V7_SCRIPTS_DIR 指定从哪个目录 import 脚本（缺省生产的 scripts 目录），暂存副本也能测。"""
import datetime as dt
import os
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(0, os.environ.get("V7_SCRIPTS_DIR", str(Path.home() / "fmdata" / "scripts")))
import materialize_v7_pit_factors as m  # noqa: E402


def _write_partition_file(root, ym, name, tickers):
    d = root / "eq_quote_daily" / f"period={ym}"
    d.mkdir(parents=True, exist_ok=True)
    day = dt.date.fromisoformat(ym + ("-16" if name=="part-001.parquet" else "-10"))
    table = pa.table({"ticker_id": pa.array(tickers, type=pa.string()),
                      "mark_day": pa.array([day]*len(tickers),type=pa.date32())})
    pq.write_table(table, d / name)


def test_universe_is_sorted_unique_tickers_of_that_month(monkeypatch, tmp_path):
    _write_partition_file(tmp_path, "2026-11", "part-000.parquet", ["000002.SZ", "000001.SZ", None, "000001.SZ"])
    _write_partition_file(tmp_path, "2026-11", "part-001.parquet", ["920067.BJ"])
    _write_partition_file(tmp_path, "2026-10", "part-000.parquet", ["600000.SH"])
    monkeypatch.setattr(m, "GF_ROOT", tmp_path)

    assert m.cross_section_universe("20261130") == ["000001.SZ", "000002.SZ", "920067.BJ"]
    assert m.cross_section_universe("20261113") == ["000001.SZ", "000002.SZ"]
    assert m.cross_section_universe("20261030") == ["600000.SH"]


def test_missing_partition_raises(monkeypatch, tmp_path):
    monkeypatch.setattr(m, "GF_ROOT", tmp_path)

    with pytest.raises(RuntimeError, match=r"period=2026-12"):
        m.cross_section_universe("20261231")


def test_empty_partition_raises(monkeypatch, tmp_path):
    _write_partition_file(tmp_path, "2026-09", "part-000.parquet", [])
    monkeypatch.setattr(m, "GF_ROOT", tmp_path)

    with pytest.raises(RuntimeError, match=r"period=2026-09"):
        m.cross_section_universe("20260930")
