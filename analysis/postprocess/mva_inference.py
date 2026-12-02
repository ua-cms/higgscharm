"""
Post-process MVA Inference module for H+c -> ZZ -> 4l analysis.

Runs MVA inference on parquet files using b-hive model and config.
All feature definitions and class names are read from the config - nothing is hardcoded.

Config should contain:
    - class_names (or labels/classes): List of class names, e.g. ['qqZZ', 'ggZZ', 'Signal', 'Other_Higgs']
    - mass_window: {min: 100, max: 150}
    - global_features, cpf_candidates, vtx_features, etc. for feature definitions

Usage:
    from analysis.postprocess.mva_inference import MVAPostProcessor

    mva_processor = MVAPostProcessor(
        bhive_config_path='/eos/user/s/snandaku/b-hive_ttcc/config/hc_zzto4l_4class.yml',
        bhive_model_path='/eos/user/s/snandaku/b-hive_ttcc/output/.../best_model.pt',
    )
    mva_processor.process_parquets(input_dir)
"""

import os
import threading
import sys
import yaml
import glob
import logging
import numpy as np
import pandas as pd
from pathlib import Path
from typing import Optional, Dict
try:  # 2026-10-28: HcZZ extra classifier inputs (byte-identical to b-hive utils/hczz_extra_features.py)
    from analysis.postprocess.hczz_extra_features import ALL_FEATURES as HCZZ_EXTRA_FEATURES, compute_all as hczz_compute_all
    from analysis.postprocess.hczz_extra_features import MULTIJET_FEATURES as HCZZ_MULTIJET_FEATURES, multijet_kinematics as hczz_multijet_kinematics  # 2026-11-27
except ImportError:
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    from hczz_extra_features import ALL_FEATURES as HCZZ_EXTRA_FEATURES, compute_all as hczz_compute_all
    from hczz_extra_features import MULTIJET_FEATURES as HCZZ_MULTIJET_FEATURES, multijet_kinematics as hczz_multijet_kinematics  # 2026-11-27

logging.basicConfig(level=logging.INFO)

# Try to import PyTorch
try:
    import torch
    import torch.nn as nn
    HAS_PYTORCH = True
except ImportError:
    HAS_PYTORCH = False

# Try to import ONNX
try:
    import onnxruntime as ort
    HAS_ONNX = True
except ImportError:
    HAS_ONNX = False


# =============================================================================
# MLP Model Definition (matches b-hive MLP_HcZZ_MW_Deep)
# =============================================================================
if HAS_PYTORCH:
    class ResidualBlock(nn.Module):
        def __init__(self, dim, dropout=0.3):
            super().__init__()
            self.norm = nn.LayerNorm(dim)
            self.fc1 = nn.Linear(dim, dim * 2)
            self.fc2 = nn.Linear(dim * 2, dim)
            self.dropout = nn.Dropout(dropout)
            self.act = nn.GELU()

        def forward(self, x):
            residual = x
            x = self.norm(x)
            x = self.fc1(x)
            x = self.act(x)
            x = self.dropout(x)
            x = self.fc2(x)
            x = self.dropout(x)
            return x + residual

    class MLP_HcZZ_MW_Deep(nn.Module):
        def __init__(self, input_dim, num_classes=5, hidden_dim=384, num_layers=12, dropout=0.4):
            super().__init__()
            self.input_proj = nn.Sequential(
                nn.Linear(input_dim, hidden_dim),
                nn.BatchNorm1d(hidden_dim),
                nn.ReLU(),
            )
            self.blocks = nn.ModuleList([ResidualBlock(hidden_dim, dropout) for _ in range(num_layers)])
            self.head = nn.Sequential(
                nn.LayerNorm(hidden_dim),
                nn.Linear(hidden_dim, num_classes),
            )

        def forward(self, x):
            x = self.input_proj(x)
            for block in self.blocks:
                x = block(x)
            return self.head(x)

    class DropPath(nn.Module):
        def __init__(self, drop_prob=0.0):
            super().__init__()
            self.drop_prob = drop_prob

        def forward(self, x):
            if self.drop_prob == 0. or not self.training:
                return x
            keep_prob = 1 - self.drop_prob
            shape = (x.shape[0],) + (1,) * (x.ndim - 1)
            random_tensor = keep_prob + torch.rand(shape, dtype=x.dtype, device=x.device)
            random_tensor.floor_()
            return x.div(keep_prob) * random_tensor

    class ImprovedResidualBlockV2(nn.Module):
        def __init__(self, dim, dropout=0.3, drop_path=0.0, expansion=2):
            super().__init__()
            self.norm = nn.LayerNorm(dim)
            self.fc1 = nn.Linear(dim, dim * expansion)
            self.act = nn.SiLU()
            self.fc2 = nn.Linear(dim * expansion, dim)
            self.dropout = nn.Dropout(dropout)
            self.drop_path = DropPath(drop_path) if drop_path > 0. else nn.Identity()
            self.se = nn.Sequential(
                nn.Linear(dim, dim // 4),
                nn.SiLU(),
                nn.Linear(dim // 4, dim),
                nn.Sigmoid(),
            )
            self.gamma = nn.Parameter(torch.ones(dim) * 0.1)

        def forward(self, x):
            residual = x
            x = self.norm(x)
            x = self.fc1(x)
            x = self.act(x)
            x = self.dropout(x)
            x = self.fc2(x)
            x = self.dropout(x)
            se_weight = self.se(residual)
            x = x * se_weight
            return residual + self.drop_path(self.gamma * x)

    class MLP_HcZZ_MW_Deep_4class_Optimized(nn.Module):
        """Matches b-hive MLP_HcZZ_MW_Deep_4class_Optimized for standalone inference."""

        def __init__(self, global_dim, cpf_total, npf_total, vtx_total, lt_total,
                     num_classes=4, hidden_dim=192, num_layers=4, dropout=0.4, drop_path_rate=0.1):
            super().__init__()
            lepton_out_dim = hidden_dim // 2
            z_out_dim = hidden_dim // 4
            global_out_dim = hidden_dim // 2
            global_higgs_dim = global_dim + lt_total

            self.jet_encoder = nn.Sequential(
                nn.Linear(cpf_total, hidden_dim), nn.LayerNorm(hidden_dim), nn.SiLU(), nn.Dropout(dropout),
                nn.Linear(hidden_dim, hidden_dim), nn.LayerNorm(hidden_dim), nn.SiLU(),
            )
            self.lepton_encoder = nn.Sequential(
                nn.Linear(npf_total, lepton_out_dim), nn.LayerNorm(lepton_out_dim), nn.SiLU(), nn.Dropout(dropout),
            )
            self.z_encoder = nn.Sequential(
                nn.Linear(vtx_total, z_out_dim), nn.LayerNorm(z_out_dim), nn.SiLU(), nn.Dropout(dropout),
            )
            self.global_encoder = nn.Sequential(
                nn.Linear(global_higgs_dim, global_out_dim), nn.LayerNorm(global_out_dim), nn.SiLU(), nn.Dropout(dropout),
            )
            fusion_dim = hidden_dim + lepton_out_dim + z_out_dim + global_out_dim
            self.fusion_proj = nn.Sequential(
                nn.Linear(fusion_dim, hidden_dim), nn.LayerNorm(hidden_dim), nn.SiLU(), nn.Dropout(dropout * 0.5),
            )
            dpr = [x.item() for x in torch.linspace(0, drop_path_rate, num_layers)]
            self.blocks = nn.ModuleList([ImprovedResidualBlockV2(hidden_dim, dropout=dropout, drop_path=dpr[i]) for i in range(num_layers)])
            self.head = nn.Sequential(
                nn.LayerNorm(hidden_dim),
                nn.Linear(hidden_dim, hidden_dim // 2),
                nn.SiLU(),
                nn.Dropout(dropout),
                nn.Linear(hidden_dim // 2, num_classes),
            )

        def forward(self, global_f, cpf_f, npf_f, vtx_f, lt_f):
            B = global_f.shape[0]
            jet_enc = self.jet_encoder(cpf_f.reshape(B, -1))
            lepton_enc = self.lepton_encoder(npf_f.reshape(B, -1))
            z_enc = self.z_encoder(vtx_f.reshape(B, -1))
            global_enc = self.global_encoder(torch.cat([global_f, lt_f.reshape(B, -1)], dim=-1))
            x = self.fusion_proj(torch.cat([jet_enc, lepton_enc, z_enc, global_enc], dim=-1))
            for block in self.blocks:
                x = block(x)
            return self.head(x)


# =============================================================================
# MVA Jet Tag Boundaries (for computing jet_is_* features)
# =============================================================================
# BUG FOUND AND FIXED 2026-08-14: this used to be a single fixed boundary set
# (kept below, renamed, as the documented fallback) that turned out to be the
# "BACKUP: hand-optimized boundaries (pre-official-calibration)" set from
# b-hive_ttcc/utils/coffea_processors/lz4_hczz_processor.py -- NOT the real
# per-era boundaries (JET_TAG_BOUNDARIES_BY_ERA in that same file) that the
# actual training-time LZ4 array construction uses. Confirmed via a real
# numeric check on 2023postBPix Signal jets: only 78.5% agreement between the
# two boundary sets -- consistent with (and a strong contributing cause of)
# MVAPostProcessor's scores collapsing to ~99% one class (mean P(Signal) on
# true Signal events = 0.0011, vs the model's own native b-hive ground-truth
# InferenceTask output of 0.5975 for the identical checkpoint). `jet_is_*`
# one-hot flags are 33 of this model's 101 total input features (11 flags x 3
# jet slots), so a wrong categorization here corrupts a third of the vector.
#
# Fixed: real per-era boundaries, copied from the confirmed-correct
# lz4_hczz_processor.py::JET_TAG_BOUNDARIES_BY_ERA (itself cross-checked
# 2026-08-14 against the real HiggsDNA metaconditions HPC_ctag_WPs JSON, the
# same exercise that fixed analysis/corrections/ctag2d.py's identical class of
# bug). _compute_jet_tags() now takes an `era` argument and uses these;
# MVA_JET_TAG_BOUNDARIES_LEGACY_FALLBACK is used only if era is unrecognized
# (matching lz4_hczz_processor.py's own fallback behavior -- not a "safe"
# default, just what the reference implementation does).
JET_TAG_BOUNDARIES_BY_ERA = {
    "2022preEE": {
        "L0": {"x": (0.0,   0.160), "y": (0.0,   1.0)},
        "C0": {"x": (0.160, 0.332), "y": (0.000, 1.000)},
        "C1": {"x": (0.332, 0.706), "y": (0.000, 1.000)},
        "C2": {"x": (0.706, 1.000), "y": (0.090, 0.261)},
        "C3": {"x": (0.706, 1.000), "y": (0.036, 0.090)},
        "C4": {"x": (0.706, 1.000), "y": (0.000, 0.036)},
        "B0": {"x": (0.706, 1.000), "y": (0.261, 0.799)},
        "B1": {"x": (0.706, 1.000), "y": (0.799, 0.933)},
        "B2": {"x": (0.706, 1.000), "y": (0.933, 0.978)},
        "B3": {"x": (0.706, 1.000), "y": (0.978, 0.993)},
        "B4": {"x": (0.706, 1.000), "y": (0.993, 1.000)},
    },
    "2022postEE": {
        "L0": {"x": (0.0,   0.160), "y": (0.0,   1.0)},
        "C0": {"x": (0.160, 0.332), "y": (0.000, 1.000)},
        "C1": {"x": (0.332, 0.706), "y": (0.000, 1.000)},
        "C2": {"x": (0.706, 1.000), "y": (0.090, 0.261)},
        "C3": {"x": (0.706, 1.000), "y": (0.036, 0.090)},
        "C4": {"x": (0.706, 1.000), "y": (0.000, 0.036)},
        "B0": {"x": (0.706, 1.000), "y": (0.261, 0.799)},
        "B1": {"x": (0.706, 1.000), "y": (0.799, 0.932)},
        "B2": {"x": (0.706, 1.000), "y": (0.932, 0.978)},
        "B3": {"x": (0.706, 1.000), "y": (0.978, 0.993)},
        "B4": {"x": (0.706, 1.000), "y": (0.993, 1.000)},
    },
    "2023preBPix": {
        "L0": {"x": (0.0,   0.144), "y": (0.0,   1.0)},
        "C0": {"x": (0.144, 0.292), "y": (0.000, 1.000)},
        "C1": {"x": (0.292, 0.646), "y": (0.000, 1.000)},
        "C2": {"x": (0.646, 1.000), "y": (0.078, 0.240)},
        "C3": {"x": (0.646, 1.000), "y": (0.036, 0.078)},
        "C4": {"x": (0.646, 1.000), "y": (0.000, 0.036)},
        "B0": {"x": (0.646, 1.000), "y": (0.240, 0.752)},
        "B1": {"x": (0.646, 1.000), "y": (0.752, 0.915)},
        "B2": {"x": (0.646, 1.000), "y": (0.915, 0.972)},
        "B3": {"x": (0.646, 1.000), "y": (0.972, 0.992)},
        "B4": {"x": (0.646, 1.000), "y": (0.992, 1.000)},
    },
    "2023postBPix": {
        "L0": {"x": (0.0,   0.144), "y": (0.0,   1.0)},
        "C0": {"x": (0.144, 0.288), "y": (0.000, 1.000)},
        "C1": {"x": (0.288, 0.640), "y": (0.000, 1.000)},
        "C2": {"x": (0.640, 1.000), "y": (0.082, 0.243)},
        "C3": {"x": (0.640, 1.000), "y": (0.036, 0.082)},
        "C4": {"x": (0.640, 1.000), "y": (0.000, 0.036)},
        "B0": {"x": (0.640, 1.000), "y": (0.243, 0.742)},
        "B1": {"x": (0.640, 1.000), "y": (0.742, 0.909)},
        "B2": {"x": (0.640, 1.000), "y": (0.909, 0.969)},
        "B3": {"x": (0.640, 1.000), "y": (0.969, 0.992)},
        "B4": {"x": (0.640, 1.000), "y": (0.992, 1.000)},
    },
    # 2024/2025 (Summer24 NanoAODv15, UParTAK4), added 2026-10-17 for the 2024 v15 model
    # (b-hive config hc_zzto4l_mw_training_4class_nomass_2024v15). OFFICIAL 2D categories:
    # HiggsDNA master d179305, metaconditions/Era2022_v1.json "HPC_ctag_WPs"["2024"], identical to
    # lz4_hczz_processor.py::JET_TAG_BOUNDARIES_BY_ERA["2024"] (the training-time table).
    # 2025 has no official 2D calibration; it reuses the 2024 table so that the scoring inputs
    # match the training (the 2024 model scores 2025; UParT 1D WPs are identical in 2024/2025).
    # 2026-10-22 (user): C1 extended to 0.808, closing the official gap 0.766 < x < 0.808 (as the
    # UParT 2D SF calibration, etsai SFbc-2D); must match the training table (model train_2024v15_catv2).
    # Scores: jet_btagUParTAK4* (see UPART_ERAS below), not PNet.
    "2024": {
        "L0": {"x": (0.000, 0.250), "y": (0.000, 1.000)},
        "C0": {"x": (0.250, 0.452), "y": (0.000, 1.000)},
        "C1": {"x": (0.452, 0.808), "y": (0.000, 1.000)},
        "C2": {"x": (0.808, 1.000), "y": (0.017, 0.055)},
        "C3": {"x": (0.808, 1.000), "y": (0.006, 0.017)},
        "C4": {"x": (0.808, 1.000), "y": (0.000, 0.006)},
        "B0": {"x": (0.808, 1.000), "y": (0.055, 0.761)},
        "B1": {"x": (0.808, 1.000), "y": (0.761, 0.944)},
        "B2": {"x": (0.808, 1.000), "y": (0.944, 0.985)},
        "B3": {"x": (0.808, 1.000), "y": (0.985, 0.995)},
        "B4": {"x": (0.808, 1.000), "y": (0.995, 1.000)},
    },
}
JET_TAG_BOUNDARIES_BY_ERA["2025"] = JET_TAG_BOUNDARIES_BY_ERA["2024"]
JET_TAG_BOUNDARIES_BY_ERA["2026"] = JET_TAG_BOUNDARIES_BY_ERA["2024"]  # 2026-11-13: 2026 (UParT, Summer24 calibration) = 2024 boundaries, as the AFS production checkout
# eras whose jet_is_* inputs come from UParTAK4 scores (the training-time processor swaps
# PNet -> jet_btagUParTAK4* for 2024, lz4_hczz_processor.py::callColumnAccumulator)
UPART_ERAS = ("2024", "2025", "2026")

MVA_JET_TAG_BOUNDARIES_LEGACY_FALLBACK = {
    "C0": {"x": (0.15, 0.4), "y": (0.0, 0.9)},
    "C1": {"x": (0.4, 0.7339), "y": (0.0, 0.9)},
    "C2": {"x": (0.7339, 1.0), "y": (0.1851, 0.2688)},
    "C3": {"x": (0.7339, 1.0), "y": (0.0382, 0.1851)},
    "C4": {"x": (0.7339, 1.0), "y": (0.0, 0.0382)},
    "B0": {"x": (0.7339, 1.0), "y": (0.2688, 0.4057)},
    "B1": {"x": (0.7339, 1.0), "y": (0.4057, 0.4068)},
    "B2": {"x": (0.7339, 1.0), "y": (0.4068, 0.6788)},
    "B3": {"x": (0.7339, 1.0), "y": (0.6788, 0.8406)},
    "B4": {"x": (0.7339, 1.0), "y": (0.8406, 1.0)},
    "L0": {"x": (0.0, 0.15), "y": (0.0, 0.9)},
}



def reorder_jets_by_tag(df):
    """2026-11-25: permute every per-jet list column jet_* of each event with jet_tagorder_idx (indices into the pT-ordered jets, descending b+c score, HiggsDNA hpc_processor convention), so jet_*[0..2] are the three highest-b+c jets. Scalar jet_* columns (jet_ht, jet_multiplicity) are untouched; a list column whose length differs from the jet count raises."""
    if "jet_tagorder_idx" not in df.columns:
        raise KeyError("HCZZ_JET_ORDER=tag needs jet_tagorder_idx (tagrank / tagranknom productions)")
    order = [np.asarray(o, dtype=np.int64) for o in df["jet_tagorder_idx"].to_numpy()]
    df = df.copy()
    for c in df.columns:
        if not c.startswith("jet_") or c == "jet_tagorder_idx" or df[c].dtype != object:
            continue
        v = df[c].to_numpy()
        if any(len(x) != len(o) for x, o in zip(v, order)):
            raise ValueError(f"{c}: list length differs from jet_tagorder_idx")
        df[c] = [np.asarray(x)[o] for x, o in zip(v, order)]
    return df

def reorder_jets_by_pt(df):
    """2026-11-27 (user: jets in pT order, up to 3 jets): the stored jet_* lists are not strictly pT-ordered (5-7% of >= 2-jet events, the sort precedes the final JEC/JER), so permute every per-jet list column jet_* of each event by descending jet_pt (stable: ties keep the stored order); scalar jet_* columns and jet_tagorder_idx are untouched; a list column whose length differs from jet_pt raises."""
    order = [np.argsort(-np.asarray(p, dtype=np.float64), kind="stable") for p in df["jet_pt"].to_numpy()]
    df = df.copy()
    for c in df.columns:
        if not c.startswith("jet_") or c == "jet_tagorder_idx" or df[c].dtype != object:
            continue
        v = df[c].to_numpy()
        if any(len(x) != len(o) for x, o in zip(v, order)):
            raise ValueError(f"{c}: list length differs from jet_pt")
        df[c] = [np.asarray(x)[o] for x, o in zip(v, order)]
    return df

# 2026-11-27 (user: c-jet back, but chosen by the 2D c-tag category, not by the b+c score): candidate = the jet with the most c-pure category
# among the first N_CJET_CAT_SLOTS jets in the order prepare_features sees them (ptsort = exact pT; 3 = the jets the MVA sees and the
# Z+X CR jet slots), rank C4 > C3 > C2 > C1 > C0 > L0 > B0 > ... > B4 (B last so every event with a jet keeps a candidate), ties -> leading pT.
CJET_CAT_RANK = ("C4", "C3", "C2", "C1", "C0", "L0", "B0", "B1", "B2", "B3", "B4")
N_CJET_CAT_SLOTS = 3


def cjets_by_category(df, era, nojet=-1.0):
    """Overwrite cjets_pt/eta/phi (length-1 lists = the candidate, [0.0] if no jet), cjets_h_dphi_inclusive (|wrapped dphi(candidate, 4l)|, nojet if
    no jet) and add cjet_cat_rank (index in CJET_CAT_RANK, -1 if no jet) and cjet_slot (pT slot of the candidate); returns a copy of df."""
    tg = "UParTAK4" if era in UPART_ERAS else "PNet"
    cols = [f"jet_btag{tg}B", f"jet_btag{tg}CvB", f"jet_btag{tg}CvL"]
    missing = [c for c in ["jet_pt", "jet_eta", "jet_phi"] + cols if c not in df.columns]
    if missing:
        raise KeyError(f"cjet_candidate: category needs {missing}")
    if era not in JET_TAG_BOUNDARIES_BY_ERA:
        raise KeyError(f"cjet_candidate: category needs real per-era boundaries, era={era}")
    bnd = JET_TAG_BOUNDARIES_BY_ERA[era]; K = N_CJET_CAT_SLOTS
    def slots(c, fill):
        return np.array([np.pad(np.asarray(v, dtype=np.float64)[:K], (0, max(0, K - len(v[:K]))), constant_values=fill) for v in df[c].to_numpy()])
    pt, eta, phi = slots("jet_pt", 0.0), slots("jet_eta", 0.0), slots("jet_phi", 0.0)
    B, CvB, CvL = (slots(c, np.nan) for c in cols)
    x = np.clip(B + (1.0 - B) * CvL, 0, 1); y = np.clip(1.0 - CvB, 0, 1)   # as _compute_jet_tags
    x, y = np.minimum(x, 1 - 1e-9), np.minimum(y, 1 - 1e-9)   # score == 1 -> top bin (the one-hot inputs leave it uncategorised)
    rank = np.full(x.shape, len(CJET_CAT_RANK), dtype=np.int64)   # NaN score / uncovered -> after B4
    for r, cat in enumerate(CJET_CAT_RANK):
        (x0, x1), (y0, y1) = bnd[cat]["x"], bnd[cat]["y"]
        rank = np.where((x >= x0) & (x < x1) & (y >= y0) & (y < y1) & (rank == len(CJET_CAT_RANK)), r, rank)
    has = np.nan_to_num(pt) > 0
    rank = np.where(has, rank, 99)
    j = np.argmin(rank, axis=1)   # first minimum = leading pT among equal categories
    i = np.arange(len(df)); hj = has[i, j]
    df = df.copy()
    df["cjets_pt"] = [np.array([v]) for v in np.where(hj, pt[i, j], 0.0)]
    df["cjets_eta"] = [np.array([v]) for v in np.where(hj, eta[i, j], 0.0)]
    df["cjets_phi"] = [np.array([v]) for v in np.where(hj, phi[i, j], 0.0)]
    d = np.abs(phi[i, j] - np.asarray(df["zz_phi_inclusive"] if "zz_phi_inclusive" in df.columns else df["phi_4l"], dtype=np.float64)) % (2 * np.pi)
    df["cjets_h_dphi_inclusive"] = np.where(hj, np.minimum(d, 2 * np.pi - d), nojet)
    df["cjet_cat_rank"] = np.where(hj, rank[i, j], -1); df["cjet_slot"] = np.where(hj, j, -1)
    return df

_MODEL_LOAD_LOCK = threading.Lock()   # 2026-12-02: see MVAPostProcessor._load_model

class MVAPostProcessor:
    """Post-processor for MVA inference using b-hive config and model."""

    def __init__(
        self,
        bhive_config_path: str,
        bhive_model_path: str,
        apply_mass_window: bool = True,
        era: str = None,
    ):
        """
        Args:
            bhive_config_path: Path to b-hive config YAML
            bhive_model_path: Path to model file (.pt)
            apply_mass_window: Whether to apply mass window from config
            era: dataset year/era (2022preEE/2022postEE/2023preBPix/2023postBPix),
                selects the real per-era jet-category boundaries in
                JET_TAG_BOUNDARIES_BY_ERA for the jet_is_* features. If None or
                unrecognized, falls back to MVA_JET_TAG_BOUNDARIES_LEGACY_FALLBACK
                (WRONG boundaries -- see that constant's docstring; only kept as a
                fallback to match lz4_hczz_processor.py's own behavior, not because
                it's a safe default). Always pass a real era in production use.
        """
        self.bhive_config_path = bhive_config_path
        self.bhive_model_path = bhive_model_path
        self.apply_mass_window = apply_mass_window
        self.era = era
        if era not in JET_TAG_BOUNDARIES_BY_ERA:
            logging.warning(
                f"MVAPostProcessor: era='{era}' not in JET_TAG_BOUNDARIES_BY_ERA "
                f"{list(JET_TAG_BOUNDARIES_BY_ERA)} -- falling back to the legacy "
                f"(WRONG, pre-official-calibration) single fixed jet-tag boundary "
                f"set. jet_is_* features (33/101 of this model's inputs) will not "
                f"match training. Pass a real era to MVAPostProcessor(era=...)."
            )

        # Load config
        self.config = self._load_config()

        # Get mass window from config
        mw = self.config.get('mass_window', {})
        self.mass_window_min = mw.get('min', 100)
        self.mass_window_max = mw.get('max', 150)

        # Get class names from config (read dynamically, not hardcoded)
        # Try multiple possible keys in the config
        self.class_names = (
            self.config.get('class_names') or
            self.config.get('labels') or
            self.config.get('classes') or
            None  # Will be set from model if not in config
        )
        self._num_classes = None  # Will be set when model is loaded
        self._model_type = 'flat'  # 'flat' or 'optimized', set in _load_model()

        # Model loaded lazily
        self._model = None

    def _load_config(self) -> Dict:
        """Load b-hive config YAML."""
        if not os.path.exists(self.bhive_config_path):
            raise FileNotFoundError(f"Config not found: {self.bhive_config_path}")
        with open(self.bhive_config_path, 'r') as f:
            return yaml.safe_load(f)

    def _load_model(self):
        """Load PyTorch model (thread-safe: run_mva_postprocess scores files in a ThreadPoolExecutor)."""
        if getattr(self, "_model_ready", False):
            return
        # 2026-12-02: the model was published in self._model BEFORE load_state_dict/eval, so a second thread arriving meanwhile returned above
        # and scored its whole file with an unloaded / train-mode model (seen: one file of 33, every score shifted by up to 0.05). Build under
        # a lock and publish only the finished model.
        with _MODEL_LOAD_LOCK:
            if getattr(self, "_model_ready", False):
                return
            self._load_model_locked()
            self._model_ready = True

    def _load_model_locked(self):

        if not HAS_PYTORCH:
            raise ImportError("PyTorch required")

        checkpoint = torch.load(self.bhive_model_path, map_location='cpu', weights_only=False)
        state_dict = checkpoint.get('model_state_dict', checkpoint)

        # Auto-detect architecture from state dict keys
        if any(k.startswith('pair_embed.') for k in state_dict):
            # 2026-11-02: per-object (ParT-style) b-hive models have no standalone copy here -> build the b-hive class
            # itself (needs the b-hive python env, py>=3.10) and feed it through its own get_inpt, as in training.
            # prepare_features() reproduces the training flat vector (validated for the flat MLPs, same layout).
            self._model_type = 'bhive'
            bhive = os.environ.get('HCZZ_BHIVE_DIR', '/eos/user/s/snandaku/b-hive_ttcc')
            os.environ.setdefault('B_HIVE_DIR', bhive)
            if bhive not in sys.path:
                sys.path.insert(0, bhive)
            from utils.config.config_loader import ConfigLoader
            from utils.models.models import BTaggingModels
            name = os.environ.get('HCZZ_BHIVE_MODEL') or os.path.normpath(self.bhive_model_path).split(os.sep)[-4]
            cwd = os.getcwd(); os.chdir(bhive)
            try:
                cfg = ConfigLoader.load_config(os.path.splitext(os.path.basename(self.bhive_config_path))[0])
            finally:
                os.chdir(cwd)
            self._model = BTaggingModels(name, cfg)
            self._model.create_integers_defaults(); self._model.create_feature_shapes()
            self._model.mixed_precision = False; self._model.use_torch_compile = False
            num_classes = len(self._model.classes)
            logging.info(f"Detected b-hive per-object model {name}: {num_classes} classes")
        elif 'jet_encoder.0.weight' in state_dict:
            # MLP_HcZZ_MW_Deep_4class_Optimized — separate encoders per feature group
            self._model_type = 'optimized'
            num_classes = state_dict['head.4.weight'].shape[0]
            hidden_dim = state_dict['jet_encoder.0.weight'].shape[0]
            num_layers = sum(1 for k in state_dict if k.startswith('blocks.') and k.endswith('.norm.weight'))

            # Derive feature group dims from config
            n_cpf = self.config.get('n_cpf_candidates', 3)
            n_npf = self.config.get('n_npf_candidates', 4)
            n_vtx = self.config.get('n_vtx_candidates', 2)
            n_lt  = self.config.get('n_lt_candidates', 1)
            n_global = len(self.config.get('global_features', []))
            cpf_dim = len(self.config.get('cpf_candidates', []))
            npf_dim = len(self.config.get('npf_candidates', []))
            vtx_dim = len(self.config.get('vtx_features', []))
            lt_dim  = len(self.config.get('lt_candidates', []))

            # Offsets into the flat feature vector produced by prepare_features()
            self._global_end = n_global
            self._cpf_end    = n_global + n_cpf * cpf_dim
            # 2026-10-28: prepare_features() order is global, cpf, NPF, VTX, lt (b-hive training order); the
            # slices used to assume vtx before npf (only matters for 'optimized' models; ours are 'flat').
            self._npf_end    = n_global + n_cpf * cpf_dim + n_npf * npf_dim
            self._vtx_end    = self._npf_end + n_vtx * vtx_dim
            self._lt_end     = self._vtx_end + n_lt * lt_dim

            logging.info(f"Detected Optimized model: hidden_dim={hidden_dim}, num_layers={num_layers}, num_classes={num_classes}")
            self._model = MLP_HcZZ_MW_Deep_4class_Optimized(
                global_dim=n_global,
                cpf_total=n_cpf * cpf_dim,
                npf_total=n_npf * npf_dim,
                vtx_total=n_vtx * vtx_dim,
                lt_total=n_lt * lt_dim,
                num_classes=num_classes,
                hidden_dim=hidden_dim,
                num_layers=num_layers,
            )
        else:
            # MLP_HcZZ_MW_Deep — flat input MLP
            self._model_type = 'flat'
            input_dim = state_dict['input_proj.0.weight'].shape[1]
            num_classes = state_dict['head.1.weight'].shape[0]
            hidden_dim = state_dict['input_proj.0.weight'].shape[0]
            num_layers = sum(1 for k in state_dict if k.startswith('blocks.') and k.endswith('.norm.weight'))
            logging.info(f"Detected flat MLP: input_dim={input_dim}, hidden_dim={hidden_dim}, num_layers={num_layers}, num_classes={num_classes}")
            self._model = MLP_HcZZ_MW_Deep(input_dim, num_classes, hidden_dim, num_layers)

        self._num_classes = num_classes

        if self.class_names is None:
            self.class_names = [f'class_{i}' for i in range(num_classes)]
            logging.warning(f"No class_names in config, using defaults: {self.class_names}")
        elif len(self.class_names) != num_classes:
            self.class_names = (list(self.class_names) + [f'class_{i}' for i in range(num_classes)])[:num_classes]

        logging.info(f"Class names: {self.class_names}")
        self._model.load_state_dict(state_dict)
        self._model.eval()   # _load_model sets _model_ready only after this

    def _compute_jet_tags(self, B, CvB, CvL):
        """Compute jet tag categories from PNet scores, using this instance's era
        (see __init__'s `era` docstring -- real per-era boundaries if era is
        recognized, the wrong legacy fallback otherwise)."""
        pBvsC = 1.0 - CvB
        pBplusC = B + (1.0 - B) * CvL
        pBplusC = np.clip(pBplusC, 0, 1)
        pBvsC = np.clip(pBvsC, 0, 1)

        boundaries = JET_TAG_BOUNDARIES_BY_ERA.get(self.era, MVA_JET_TAG_BOUNDARIES_LEGACY_FALLBACK)
        tags = {}
        for cat, bounds in boundaries.items():
            x_min, x_max = bounds["x"]
            y_min, y_max = bounds["y"]
            mask = (pBplusC >= x_min) & (pBplusC < x_max) & (pBvsC >= y_min) & (pBvsC < y_max)
            tags[f'jet_is_{cat}'] = mask.astype(np.float32)
        return tags

    def _get_col(self, df, names, default=0.0, idx=None, allow_missing=False):
        """Get column by trying multiple names. Handles array-valued columns.

        Args:
            df: DataFrame
            names: Column name(s) to try
            default: Default value if column not found
            idx: If column contains arrays, extract this index (None = flatten/take first)
            allow_missing: 2026-10-28 (strict by default): if none of `names` is in the input, raise instead of
                silently returning `default` (that zero-filled e.g. all Z+X lepton ID/iso inputs, whose CR column
                names were never mapped). Only for inputs that are legitimately optional (lepton_mass).
        """
        if isinstance(names, str):
            names = [names]

        for name in names:
            if name not in df.columns:
                continue

            col_data = df[name].values
            if len(col_data) == 0:
                continue

            sample = col_data[0]

            # Check if this is an array-valued column
            is_array_col = isinstance(sample, np.ndarray)

            if is_array_col:
                # Column contains arrays - extract appropriately
                extract_idx = idx if idx is not None else 0
                result = []
                for arr in col_data:
                    if isinstance(arr, np.ndarray):
                        if len(arr) > extract_idx:
                            val = arr[extract_idx]
                        else:
                            # Candidate slot beyond this event's actual candidate
                            # count (e.g. requesting jet index 1 for a 1-jet event)
                            # -- must zero-pad like training time, NOT fall back to
                            # arr[0] (which silently duplicated the leading
                            # candidate into missing slots and corrupted the CPF
                            # block for the ~70% of events with <3 jets; found
                            # 2026-08-04 via direct feature-vector diff against
                            # the true LZ4 training-data ground truth).
                            val = default
                    else:
                        val = arr if arr is not None else default
                    result.append(float(val) if val is not None else default)
                return np.nan_to_num(np.array(result, dtype=np.float32), nan=default)
            else:
                # Scalar values - use directly. 2026-10-28: a scalar column cannot provide candidate slot idx > 0;
                # returning it gave jets 2-3 copies of jet 1 (Z+X, leading-jet-only CR merge) -> refuse.
                if idx is not None and idx > 0:
                    raise ValueError(f"_get_col: {name} is a per-event scalar, cannot provide candidate slot {idx}")
                result = df[name].fillna(default).values
                # Handle any remaining object types
                if result.dtype == object:
                    result = np.array([float(x) if x is not None else default for x in result], dtype=np.float32)
                return np.nan_to_num(result.astype(np.float32), nan=default)

        if not allow_missing:
            raise KeyError(f"_get_col: none of {names} in the input (columns: {len(df.columns)})")
        return np.full(len(df), default, dtype=np.float32)

    def _get_candidate_col(self, df, specific_name, generic_name, j, default=0.0):
        """Get one candidate slot's value, correctly distinguishing two DIFFERENT
        column shapes that both exist in these parquets:

          - a per-candidate-specific column (e.g. `z1_l2_pt`, `z2_pt`) that names
            ONE particular candidate directly -- stored as a length-1 array (not a
            true scalar), so it must always be read at index 0, regardless of
            which candidate SLOT j we're filling.
          - a generic multi-candidate column (e.g. `lepton_pt`, `z_pt`) that holds
            ALL candidates in one array, indexed by slot j.

        BUG FOUND AND FIXED 2026-08-14: `prepare_features()` used to call
        `_get_col(df, [specific_name, generic_name], idx=j)` -- a single idx
        applied to BOTH names. For the specific_name branch this is wrong: it
        looks up index j into a length-1 array, which is only in-bounds for j=0
        and silently returns `default` (0.0) for every other slot. Confirmed on
        real data: `z1_l1_pt`/`z1_l2_pt`/`z2_l1_pt`/`z2_l2_pt` are each
        independent length-1 arrays (one per named lepton role), 0 null/0 zero
        across 12541 real events -- genuinely populated, just misindexed. This
        zeroed leptons 2-4's pt/eta/phi and the entire second Z boson's
        (pt/eta/phi) on EVERY event (12 of 101 total input features), which is
        certainly sufficient to explain the near-total-collapse symptom this fix
        was written to resolve (true-Signal mean P(Signal) was 0.0011 pre-fix vs.
        the model's own native ground truth of 0.5975 for the same checkpoint).
        """
        if specific_name in df.columns:
            return self._get_col(df, [specific_name], default=default, idx=0)
        return self._get_col(df, [generic_name], default=default, idx=j)

    def prepare_features(self, df: pd.DataFrame) -> np.ndarray:
        """Prepare features based on config."""
        # 2026-11-25 (user: pT-ordered vs b+c-ordered first 3 jets, as H+c -> gamma gamma): HCZZ_JET_ORDER=tag feeds the jets in descending b+c order (jet_tagorder_idx, tagrank productions); default pt = unchanged
        if os.environ.get("HCZZ_JET_ORDER", "pt") == "tag":
            df = reorder_jets_by_tag(df)
        elif os.environ.get("HCZZ_JET_ORDER", "pt") == "ptsort":   # 2026-11-27: exact descending-pT order (reorder_jets_by_pt); pt = stored order (unchanged)
            df = reorder_jets_by_pt(df)
        if self.config.get("cjet_candidate", "stored") == "category":   # 2026-11-27: c-jet candidate by 2D c-tag category (cjets_by_category), after the jet re-order
            df = cjets_by_category(df, self.era)
        n = len(df)

        # Get feature lists from config
        global_feats = self.config.get('global_features', [])
        cpf_feats = self.config.get('cpf_candidates', [])
        vtx_feats = self.config.get('vtx_features', [])
        npf_feats = self.config.get('npf_candidates', [])
        lt_feats = self.config.get('lt_candidates', [])

        n_cpf = self.config.get('n_cpf_candidates', 3)
        n_vtx = self.config.get('n_vtx_candidates', 2)
        n_npf = self.config.get('n_npf_candidates', 4)
        n_lt = self.config.get('n_lt_candidates', 1)

        all_features = []

        # Column name mappings
        col_map = {
            'n_jet': ['jet_multiplicity', 'n_jet'],
            'Jet_HT': ['jet_ht', 'Jet_HT'],
            'n_lepton': ['n_lepton'],
            'm4l': ['zz_mass_inclusive', 'm4l'],
            'eta_4l': ['zz_eta_inclusive', 'eta_4l'],
            'pT_4l': ['zz_pt_inclusive', 'pT_4l'],
            'phi_4l': ['zz_phi_inclusive', 'phi_4l'],
            'deltaR_ZZ': ['deltaR_ZZ'],
            'z_pt': ['z1_pt', 'z2_pt'],
            'z_eta': ['z1_eta', 'z2_eta'],
            'z_phi': ['z1_phi', 'z2_phi'],
            'z_mass': ['z1_mass', 'z2_mass'],
        }

        # 2026-10-28: H->ZZ->4l decay angles + 4l/jet kinematics (hczz_extra_features.py, byte-identical to the
        # b-hive copy used in training). Built from the same accessors as the lepton / jet / 4l inputs below; leptons
        # massless, leading jet = jet_* (cjets_* fallback) index 0, leading c jet = cjets_* index 0 (none -> -1).
        extra = {}
        if any(f in HCZZ_EXTRA_FEATURES for f in global_feats):
            pref = ['z1_l1', 'z1_l2', 'z2_l1', 'z2_l2']
            lep = {k: np.column_stack([self._get_candidate_col(df, f'{pref[j]}_{k}', f'lepton_{k}', j) for j in range(4)])
                   for k in ('pt', 'eta', 'phi', 'charge')}
            if not np.all(np.abs(lep['charge']).sum(1) == 4):
                raise KeyError("HcZZ extra features: lepton charges missing (z?_l?_charge / lepton_charge)")
            lt = lambda k: self._get_col(df, col_map[k])
            # 2026-12-02: the c-jet features (kin_*_cj_4l) need cjets_*; productions without a c-jet object (jkin workflows) have none, and a
            # model that does not use those features (kf_dd_jkin_h128l3_trpt) gets NOJET there; a model that uses them still fails on the missing columns
            if 'cjets_pt' in df.columns or any('_cj_' in f for f in global_feats):
                cj = [self._get_col(df, [f'cjets_{k}'], idx=0) for k in ('pt', 'eta', 'phi')]
            else:
                cj = [np.zeros(len(df))] * 3
            extra = hczz_compute_all(lep['pt'], lep['eta'], lep['phi'], np.zeros_like(lep['pt']), lep['charge'],
                                     lt('pT_4l'), lt('eta_4l'), lt('phi_4l'),
                                     self._get_col(df, ['jet_pt', 'cjets_pt'], idx=0), self._get_col(df, ['jet_eta', 'cjets_eta'], idx=0),
                                     self._get_col(df, ['jet_phi', 'cjets_phi'], idx=0), *cj,
                                     m4l=lt('m4l'))  # 2026-10-29: mass-normalised ptbalm/ptfracm

        # 2026-11-27 (user: production-side test): jets 2/3 vs 4l, leading jet pair (hczz_extra_features.multijet_kinematics), from the first 3 jet_* (cjets_* fallback) in the order prepare_features sees them (ptsort = exact pT)
        if any(f in HCZZ_MULTIJET_FEATURES for f in global_feats):
            jk = {k: np.column_stack([self._get_col(df, [f'jet_{k}', f'cjets_{k}'], idx=j) for j in range(3)]) for k in ('pt', 'eta', 'phi')}
            extra = dict(extra, **hczz_multijet_kinematics(self._get_col(df, col_map['eta_4l']), self._get_col(df, col_map['phi_4l']), jk['pt'], jk['eta'], jk['phi']))

        # --- Global features ---
        for feat in global_feats:
            if feat in extra:
                all_features.append(extra[feat])
            elif feat == 'in_mass_window':
                m4l = self._get_col(df, ['zz_mass_inclusive', 'm4l'])
                all_features.append(((m4l >= self.mass_window_min) & (m4l < self.mass_window_max)).astype(np.float32))
            elif feat == 'n_ctagged_jets':
                # Count jets in C categories
                count = np.zeros(n, dtype=np.float32)
                for cat in ['C0', 'C1', 'C2', 'C3', 'C4']:
                    col = f'leadjet_is_{cat}'
                    if col in df.columns:
                        count += df[col].fillna(0).values
                all_features.append(count)
            elif feat == 'n_btagged_jets':
                count = np.zeros(n, dtype=np.float32)
                for cat in ['B0', 'B1', 'B2', 'B3', 'B4']:
                    col = f'leadjet_is_{cat}'
                    if col in df.columns:
                        count += df[col].fillna(0).values
                all_features.append(count)
            elif feat == 'kin_pt_j3':   # 2026-11-28 (dd_jlite): jet-3 pT as a global (its c-tag inputs dropped), same call as the per-jet jet_pt block, idx 2
                all_features.append(self._get_col(df, ['jet_pt', 'cjets_pt'], idx=2))
            elif feat == 'n_lepton':
                all_features.append(np.full(n, 4, dtype=np.float32))
            elif feat == 'is_2024':
                # 2026-11-06: era flag of the combined 2022+2023+2024 training (1 = UParT 2D categories, 0 = PNet)
                all_features.append(np.full(n, 1.0 if self.era in UPART_ERAS else 0.0, dtype=np.float32))
            else:
                names = col_map.get(feat, [feat])
                all_features.append(self._get_col(df, names))

        # --- CPF (c-Jets) features ---
        # Precompute jet tags per jet index (loop order below is feature-major, not jet-major)
        jet_tags_by_j = []
        missing_jet = [c for c in ('jet_pt', 'jet_eta', 'jet_phi') if c not in df.columns]
        if missing_jet:
            logging.warning(f"{missing_jet} not in the input; falling back to cjets_* "
                           f"(c-tagged subset, NOT the training-time jet collection)")
        if self.era in UPART_ERAS:
            # 2026-10-25: _get_col falls back to 0.0, which silently put every 2024 jet in L0
            # (the analysis parquets had no jet_btagUParTAK4CvL); refuse to score instead.
            missing = [c for c in ('jet_btagUParTAK4B', 'jet_btagUParTAK4CvB', 'jet_btagUParTAK4CvL')
                       if c not in df.columns]
            if missing:
                raise KeyError(f"era {self.era}: UParTAK4 jet scores missing from the input {missing}")
        for j in range(n_cpf):
            if self.era in UPART_ERAS:
                B = self._get_col(df, ['jet_btagUParTAK4B'], idx=j)
                CvB = self._get_col(df, ['jet_btagUParTAK4CvB'], idx=j)
                CvL = self._get_col(df, ['jet_btagUParTAK4CvL'], idx=j)
            else:
                # 2026-10-27: jet_* first (all jets, what b-hive trains on); cjets_* is the
                # c-tagged subset and gave ~9% of events the wrong jet inputs.
                B = self._get_col(df, ['jet_btagPNetB', 'cjets_btagPNetB'], idx=j)
                CvB = self._get_col(df, ['jet_btagPNetCvB', 'cjets_btagPNetCvB'], idx=j)
                CvL = self._get_col(df, ['jet_btagPNetCvL', 'cjets_btagPNetCvL'], idx=j)
            jet_tags_by_j.append(self._compute_jet_tags(B, CvB, CvL))

        # NOTE: candidate-major (candidate outer, feat inner) -- verified 2026-08-04
        # empirically against the real model: base_model.py::create_feature_shapes()
        # sets input_dims[1] = (n_cpf_candidates, cpf_dim), i.e. reshape(batch, n_cpf,
        # cpf_dim), which requires the flat vector to already be candidate-major.
        # Direct A/B test (same model, same real events): candidate-major AUC=0.957
        # (matches the model's true ~0.95-0.97 capability) vs feature-major AUC=0.559
        # (near-random). The 2026-08-03 "feature-major fix" was wrong; reverted here.
        for j in range(n_cpf):
            for feat in cpf_feats:
                if feat.startswith('cjet_is_') or feat.startswith('jet_is_'):
                    cat = feat.replace('cjet_is_', '').replace('jet_is_', '')
                    if f'jet_is_{cat}' in jet_tags_by_j[j]:
                        all_features.append(jet_tags_by_j[j][f'jet_is_{cat}'])
                    else:
                        all_features.append(np.zeros(n, dtype=np.float32))
                elif feat in ['cjets_pt', 'jet_pt']:
                    all_features.append(self._get_col(df, ['jet_pt', 'cjets_pt'], idx=j))
                elif feat in ['cjets_eta', 'jet_eta']:
                    all_features.append(self._get_col(df, ['jet_eta', 'cjets_eta'], idx=j))
                elif feat in ['cjets_phi', 'jet_phi']:
                    all_features.append(self._get_col(df, ['jet_phi', 'cjets_phi'], idx=j))
                elif feat in ['cjets_mass', 'jet_mass']:
                    all_features.append(self._get_col(df, ['jet_mass', 'cjets_mass'], idx=j))
                else:
                    # Generic array column with index
                    all_features.append(self._get_col(df, [feat], idx=j))

        # --- NPF (Leptons) features ---
        # Leptons can be stored as z1_l1_*, z1_l2_*, z2_l1_*, z2_l2_* or as lepton_* arrays
        # NOTE: NPF must come BEFORE VTX to match b-hive_ttcc/tasks/dataset.py's training-time
        # concatenation order (cpf_candidates + npf_candidates + vtx_features). Candidate-major
        # (lepton outer, feat inner) -- see cpf block comment above for the empirical evidence.
        lepton_prefixes = ['z1_l1', 'z1_l2', 'z2_l1', 'z2_l2']
        for j in range(n_npf):
            prefix = lepton_prefixes[j] if j < len(lepton_prefixes) else f'lepton_{j}'
            for feat in npf_feats:
                if feat == 'lepton_pt':
                    all_features.append(self._get_candidate_col(df, f'{prefix}_pt', 'lepton_pt', j))
                elif feat == 'lepton_eta':
                    all_features.append(self._get_candidate_col(df, f'{prefix}_eta', 'lepton_eta', j))
                elif feat == 'lepton_phi':
                    all_features.append(self._get_candidate_col(df, f'{prefix}_phi', 'lepton_phi', j))
                elif feat == 'lepton_mass':
                    # Try array column first, then use default 0
                    all_features.append(self._get_col(df, ['lepton_mass'], default=0.0, idx=j, allow_missing=True))
                elif feat == 'lepton_charge':
                    all_features.append(self._get_candidate_col(df, f'{prefix}_charge', 'lepton_charge', j))
                elif feat == 'lepton_pfRelIso03_all':
                    all_features.append(self._get_candidate_col(df, f'{prefix}_pfRelIso03_all', 'lepton_pfRelIso03_all', j))
                elif feat == 'lepton_sip3d':
                    all_features.append(self._get_candidate_col(df, f'{prefix}_sip3d', 'lepton_sip3d', j))
                elif feat == 'lepton_is_tight':
                    all_features.append(self._get_candidate_col(df, f'{prefix}_is_tight', 'lepton_is_tight', j))
                elif feat == 'lepton_mvaHZZIso':
                    all_features.append(self._get_candidate_col(df, f'{prefix}_mvaHZZIso', 'lepton_mvaHZZIso', j))
                elif feat == 'lepton_isPFcand':
                    all_features.append(self._get_candidate_col(df, f'{prefix}_isPFcand', 'lepton_isPFcand', j))
                elif feat == 'lepton_highPtId':
                    all_features.append(self._get_candidate_col(df, f'{prefix}_highPtId', 'lepton_highPtId', j))
                else:
                    all_features.append(self._get_candidate_col(df, f'{feat}_{j}', feat, j))

        # --- VTX (Z bosons) features ---
        # Candidate-major (Z-candidate outer, feat inner) -- see cpf block comment above.
        for j in range(n_vtx):
            for feat in vtx_feats:
                if feat == 'z_pt':
                    all_features.append(self._get_candidate_col(df, f'z{j+1}_pt', 'z_pt', j))
                elif feat == 'z_eta':
                    all_features.append(self._get_candidate_col(df, f'z{j+1}_eta', 'z_eta', j))
                elif feat == 'z_phi':
                    all_features.append(self._get_candidate_col(df, f'z{j+1}_phi', 'z_phi', j))
                elif feat == 'z_mass':
                    all_features.append(self._get_candidate_col(df, f'z{j+1}_mass', 'z_mass', j))
                else:
                    all_features.append(self._get_candidate_col(df, f'{feat}_{j}', feat, j))

        # --- LT (Higgs) features ---
        for feat in lt_feats:
            names = col_map.get(feat, [feat])
            all_features.append(self._get_col(df, names))

        X = np.column_stack(all_features)
        # 2026-10-27: mass-invariant models (b-hive config `mass_scaled_features`, see b-hive
        # utils/torch/mass_decorrelation.py): those inputs are divided by m4l, as LZ4Dataset does at training time.
        # `aux_m4l` (DisCo) is not an input and needs nothing here.
        scaled = set(self.config.get('mass_scaled_features') or [])
        if scaled:
            layout = list(global_feats)
            for grp, nk in (('cpf_candidates', 'n_cpf_candidates'), ('npf_candidates', 'n_npf_candidates'),
                            ('vtx_features', 'n_vtx_candidates'), ('lt_candidates', 'n_lt_candidates')):
                fs, k = list(self.config.get(grp, [])), int(self.config.get(nk, 1))
                layout += [f for _ in range(k) for f in fs]
            if len(layout) != X.shape[1]:
                raise ValueError(f"mass_scaled_features: layout {len(layout)} != {X.shape[1]} inputs")
            idx = [i for i, f in enumerate(layout) if f in scaled]
            if not set(layout) >= scaled:
                raise KeyError(f"mass_scaled_features not among the inputs: {sorted(scaled - set(layout))}")
            m4l = self._get_col(df, ['zz_mass_inclusive', 'm4l'], default=np.nan).astype(np.float64)
            if not np.all(np.isfinite(m4l) & (m4l > 0)):
                raise ValueError("mass_scaled_features: m4l missing or <= 0 for some events")
            X[:, idx] = X[:, idx] / m4l[:, None]
        return X

    def predict(self, features: np.ndarray) -> Dict[str, np.ndarray]:
        """Run inference."""
        self._load_model()

        with torch.no_grad():
            if self._model_type == 'optimized':
                # Split flat feature array into the 5 groups the Optimized model expects.
                # prepare_features() builds jet-major: [jet0_all_feats, jet1_all_feats, ...]
                # b-hive training used feature-major: swapaxes(1,2) → [feat0_all_jets, feat1_all_jets, ...]
                # So we must transpose each candidate block before passing to the model.
                n_cpf = self.config.get('n_cpf_candidates', 3)
                n_npf = self.config.get('n_npf_candidates', 4)
                n_vtx = self.config.get('n_vtx_candidates', 2)
                n_lt  = self.config.get('n_lt_candidates', 1)
                cpf_dim = len(self.config.get('cpf_candidates', []))
                npf_dim = len(self.config.get('npf_candidates', []))
                vtx_dim = len(self.config.get('vtx_features', []))
                lt_dim  = len(self.config.get('lt_candidates', []))

                g   = torch.from_numpy(features[:, :self._global_end]).float()
                # jet-major [B, n*d] → feature-major [B, n*d] via reshape+permute
                cp  = torch.from_numpy(features[:, self._global_end:self._cpf_end]).float()
                cp  = cp.reshape(-1, n_cpf, cpf_dim).permute(0, 2, 1).reshape(-1, n_cpf * cpf_dim)
                np_ = torch.from_numpy(features[:, self._cpf_end:self._npf_end]).float()
                np_ = np_.reshape(-1, n_npf, npf_dim).permute(0, 2, 1).reshape(-1, n_npf * npf_dim)
                vt  = torch.from_numpy(features[:, self._npf_end:self._vtx_end]).float()
                vt  = vt.reshape(-1, n_vtx, vtx_dim).permute(0, 2, 1).reshape(-1, n_vtx * vtx_dim)
                lt  = torch.from_numpy(features[:, self._vtx_end:self._lt_end]).float()
                # n_lt=1 → no swapaxes needed in b-hive either
                logits = self._model(g, cp, np_, vt, lt)
            elif self._model_type == 'bhive':
                logits = []
                for i0 in range(0, len(features), 8192):
                    x = torch.from_numpy(features[i0:i0 + 8192]).float()
                    inpt, _ = self._model.get_inpt(x)
                    logits.append(self._model(inpt).float())
                logits = torch.cat(logits) if logits else torch.zeros(0, self._num_classes)
            else:
                x = torch.from_numpy(features).float()
                logits = self._model(x)
            scores = torch.softmax(logits, dim=1).numpy()

        # Find signal index (try 'Signal', then look for any class containing 'signal')
        signal_idx = None
        for i, name in enumerate(self.class_names):
            if name == 'Signal' or 'signal' in name.lower():
                signal_idx = i
                break
        if signal_idx is None:
            signal_idx = 0  # Default to first class if no signal class found
            logging.warning(f"No 'Signal' class found in {self.class_names}, using class 0 for signal_score")

        return {
            'scores': scores,
            'signal_score': scores[:, signal_idx],
            'class_prediction': np.argmax(scores, axis=1),
        }

    def process_parquet(self, input_file: str, output_file: Optional[str] = None) -> pd.DataFrame:
        """Process single parquet file."""
        df = pd.read_parquet(input_file)
        n = len(df)

        if n == 0:
            return df

        # Load model first to get class names
        self._load_model()

        # Get m4l
        m4l = self._get_col(df, ['zz_mass_inclusive', 'm4l'])

        if self.apply_mass_window:
            mask = (m4l >= self.mass_window_min) & (m4l < self.mass_window_max)
            n_in = mask.sum()

            df['mva_signal_score'] = -1.0
            df['mva_class_prediction'] = -1
            for cls in self.class_names:
                df[f'mva_score_{cls}'] = -1.0

            if n_in > 0:
                features = self.prepare_features(df[mask])
                result = self.predict(features)

                df.loc[mask, 'mva_signal_score'] = result['signal_score']
                df.loc[mask, 'mva_class_prediction'] = result['class_prediction']
                for i, cls in enumerate(self.class_names):
                    df.loc[mask, f'mva_score_{cls}'] = result['scores'][:, i]

                logging.info(f"Processed {n_in}/{n} events in mass window")
        else:
            features = self.prepare_features(df)
            result = self.predict(features)
            df['mva_signal_score'] = result['signal_score']
            df['mva_class_prediction'] = result['class_prediction']
            for i, cls in enumerate(self.class_names):
                df[f'mva_score_{cls}'] = result['scores'][:, i]

        output_path = output_file or input_file
        Path(output_path).parent.mkdir(parents=True, exist_ok=True)
        df.to_parquet(output_path, index=False)
        logging.info(f"Saved: {output_path}")

        return df

    def process_parquets(self, input_dir: str, output_dir: Optional[str] = None, pattern: str = "**/*.parquet"):
        """Process all parquets in directory."""
        files = glob.glob(os.path.join(input_dir, pattern), recursive=True)
        logging.info(f"Found {len(files)} parquet files")

        for f in files:
            out = os.path.join(output_dir, os.path.relpath(f, input_dir)) if output_dir else f
            try:
                self.process_parquet(f, out)
            except Exception as e:
                logging.error(f"Error processing {f}: {e}")


def run_mva_inference(
    workflow: str,
    year: str,
    output_dir: str,
    bhive_config_path: str,
    bhive_model_path: str,
    apply_mass_window: bool = True,
):
    """Convenience function to run MVA inference."""
    input_dir = os.path.join(output_dir, workflow, year)
    if not os.path.exists(input_dir):
        logging.error(f"Not found: {input_dir}")
        return

    processor = MVAPostProcessor(bhive_config_path, bhive_model_path, apply_mass_window)
    processor.process_parquets(input_dir)
    logging.info(f"MVA inference complete for {workflow}/{year}")
