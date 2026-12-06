#!/usr/bin/env python3
"""Low-memory reader and tracking-error helper for /data/fmdata/store/risk_all_a."""

from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path
from typing import Literal

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

ModelKind = Literal["factorlab34", "barra_cne5"]
DEFAULT_RISK_DIR = Path("/data/fmdata/store/risk_all_a")


@dataclass(frozen=True)
class RiskSnapshot:
    """Single-date low-rank risk snapshot (F, fcov, spec_var)."""

    trade_date: str
    model: ModelKind
    codes: list[str]
    factor_names: list[str]
    F: np.ndarray
    fcov: np.ndarray
    spec_var: np.ndarray
    beta_raw: np.ndarray
    in_est_sample: np.ndarray
    pca_loadings: np.ndarray | None = None
    pca_var: np.ndarray | None = None


class AllARiskStore:
    """Column- and date-filtered reader for precomputed All-A risk Parquet bundles."""

    def __init__(self, risk_dir: str | Path = DEFAULT_RISK_DIR, prefer_biweekly: bool = False) -> None:
        self.root = Path(risk_dir)
        self.prefer_biweekly = prefer_biweekly
        vocab = json.loads((self.root / "industry_vocab.json").read_text(encoding="utf-8"))
        self.ind_labels: list[str] = [row["label"] for row in vocab["industries"]]
        self.factor_names: dict[str, list[str]] = {
            "factorlab34": vocab["factor_names_factorlab34"],
            "barra_cne5": vocab["factor_names_barra_cne5"],
        }

    def available_dates(self) -> list[str]:
        """Return sorted available trading dates (YYYYMMDD)."""
        df = pq.read_table(self.root / "meta_daily_stats.parquet", columns=["trade_date"]).to_pandas()
        return sorted(df["trade_date"].astype(str).tolist())

    def load_date(
        self,
        trade_date: str,
        model: ModelKind = "factorlab34",
        codes: list[str] | None = None,
    ) -> RiskSnapshot:
        """Load one trading date cleanly into float64 F/fcov/spec_var."""
        td = trade_date.replace("-", "")
        yr = td[:4]
        bw_exp = self.root / f"biweekly_monthend/exposures_{model}_bw.parquet"
        bw_fcov = self.root / f"biweekly_monthend/fcov_{model}_bw.parquet"

        if self.prefer_biweekly and bw_exp.is_file():
            exp_path, fcov_path = bw_exp, bw_fcov
        else:
            exp_path = self.root / f"exposures_{model}" / f"year={yr}.parquet"
            fcov_path = self.root / f"fcov_{model}.parquet"

        exp_df = pq.read_table(exp_path, filters=[("trade_date", "==", td)]).to_pandas()
        if exp_df.empty:
            raise KeyError(f"trade_date={td} not found in {exp_path}")
        if codes is not None:
            exp_df = exp_df.set_index("ts_code").reindex(codes)
            exp_df["ts_code"] = exp_df.index
            exp_df = exp_df.reset_index(drop=True)

        fcov_df = pq.read_table(fcov_path, filters=[("trade_date", "==", td)]).to_pandas().sort_values("row_idx")
        f_names = self.factor_names[model]
        K = len(f_names)
        cov_cols = [f"c_{j:02d}" for j in range(K)]
        fcov = fcov_df[cov_cols].to_numpy(dtype=np.float64)
        fcov = 0.5 * (fcov + fcov.T)

        style_cols = ["sz", "beta_z", "vol60_z"] if model == "factorlab34" else [
            "sz", "nlsz", "beta_z", "vol60_z", "liq_z", "mom_z", "rev1m_z", "val_z", "gro_z"
        ]
        n_ind = len(self.ind_labels)
        ind_ids = exp_df["ind_id"].fillna(n_ind - 1).astype(int).to_numpy()
        M_ind = np.eye(n_ind, dtype=np.float64)[ind_ids]
        F_style = exp_df[style_cols].fillna(0.0).to_numpy(dtype=np.float64)
        F = np.column_stack([F_style, M_ind])

        med_spec = float(exp_df["spec_var"].median())
        spec_var = exp_df["spec_var"].fillna(med_spec if np.isfinite(med_spec) else 0.04).to_numpy(dtype=np.float64)
        beta_raw = exp_df["beta_raw"].fillna(1.0).to_numpy(dtype=np.float64)
        in_est = exp_df["in_est_sample"].fillna(False).to_numpy(dtype=bool)

        pca_loadings = pca_var = None
        if model == "barra_cne5":
            pca_loadings = exp_df[["pca_0", "pca_1", "pca_2", "pca_3"]].fillna(0.0).to_numpy(dtype=np.float64)
            pca_path = self.root / ("biweekly_monthend/pca_meta_barra_bw.parquet" if exp_path == bw_exp else "pca_meta_barra.parquet")
            pm = pq.read_table(pca_path, filters=[("trade_date", "==", td)]).to_pandas()
            if not pm.empty:
                pca_var = pm.iloc[0][["pca_var_0", "pca_var_1", "pca_var_2", "pca_var_3"]].to_numpy(dtype=np.float64)

        return RiskSnapshot(
            trade_date=td,
            model=model,
            codes=exp_df["ts_code"].tolist(),
            factor_names=f_names,
            F=F,
            fcov=fcov,
            spec_var=spec_var,
            beta_raw=beta_raw,
            in_est_sample=in_est,
            pca_loadings=pca_loadings,
            pca_var=pca_var,
        )


def compute_ex_ante_te(active_weights: pd.Series, snap: RiskSnapshot, include_pca: bool = False) -> float:
    """Compute annualized ex-ante tracking error on the full union of active weights."""
    pos = {c: i for i, c in enumerate(snap.codes)}
    missing = [c for c in active_weights.index if c not in pos and abs(float(active_weights[c])) > 1e-12]
    if missing:
        raise ValueError(f"Risk snapshot {snap.trade_date} missing {len(missing)} active holdings: {missing[:5]}")
    d = np.zeros(len(snap.codes), dtype=np.float64)
    for c, v in active_weights.items():
        if c in pos:
            d[pos[c]] = float(v)
    v_f = d @ snap.F
    var = float(v_f @ snap.fcov @ v_f + np.sum(snap.spec_var * (d ** 2)))
    if include_pca and snap.pca_loadings is not None and snap.pca_var is not None:
        v_p = d @ snap.pca_loadings
        var += float(np.sum(snap.pca_var * (v_p ** 2)))
    return float(np.sqrt(max(var, 0.0)))
