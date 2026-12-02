"""2D non-L0 c-jet requirement applied post hoc (2026-11-24 study, HCZZ_NONL0=1).

install() wraps eos_io.read_parquet: every table read from an era directory (MC nominal and shift dirs, signal, H+b, data,
Z+X) keeps only the events with at least one of the 3 leading jets outside the 2D L0 category (analysis/corrections/ctag2d
_category_np, era boundaries; PNet for 2022/23, UParT for 2024+). The 3 leading jets are the ones the 2D c-tag SF uses and
the ones the Z+X parquets store (jet_btag*_{0,1,2}). Normalisations (sumw tables) are pre-selection, so the cut acts as an
efficiency. Events without jets fail. Purpose: limit with a selection fully inside the 2D calibration (BTV Loose cuts inside L0).
"""
import os
import numpy as np
import pyarrow as pa


def _ctag2d():
    from analysis.corrections.ctag2d import _category_np, CID   # lazy: eos_io installs this filter at import
    return _category_np, CID

ERAS = ("2022preEE", "2022postEE", "2023preBPix", "2023postBPix", "2024", "2025", "2026")
NJ = 3
STATS = {"files": 0, "events": 0, "kept": 0, "sumw": 0.0, "sumw_kept": 0.0}


def _tag(era):
    return "UParTAK4" if era.startswith(("2024", "2025", "2026")) else "PNet"


def _mask_list(tab, era):
    """Jagged jet_btag<tag>CvL/CvB columns (processor parquets)."""
    t = _tag(era)
    a = tab.column(f"jet_btag{t}CvL").combine_chunks()
    b = tab.column(f"jet_btag{t}CvB").combine_chunks()
    off = np.asarray(a.offsets)
    nj = np.minimum(np.diff(off), NJ)
    take = np.concatenate([np.arange(o, o + k) for o, k in zip(off[:-1], nj)]) if nj.sum() else np.array([], dtype=np.int64)
    cvl = np.asarray(a.flatten(), dtype=float)[take]
    cvb = np.asarray(b.flatten(), dtype=float)[take]
    _category_np, CID = _ctag2d()
    cat = _category_np(cvl, cvb, era)
    ok = ((cat != CID["L0"]) & (cat >= 0)).astype(float)
    ev = np.repeat(np.arange(len(nj)), nj)
    return np.bincount(ev, ok, len(nj)) > 0


def _mask_flat(tab, era):
    """Flat jet_btag<tag>CvL_<i>/CvB_<i> columns, i < 3 (Z+X parquets); missing jets are NaN."""
    t = _tag(era)
    _category_np, CID = _ctag2d()
    m = np.zeros(tab.num_rows, dtype=bool)
    for i in range(NJ):
        cvl = np.asarray(tab.column(f"jet_btag{t}CvL_{i}").to_numpy(zero_copy_only=False), dtype=float)
        cvb = np.asarray(tab.column(f"jet_btag{t}CvB_{i}").to_numpy(zero_copy_only=False), dtype=float)
        good = np.isfinite(cvl) & np.isfinite(cvb) & (cvl >= 0) & (cvb >= 0)
        cat = _category_np(np.where(good, cvl, 0.0), np.where(good, cvb, 0.0), era)
        m |= good & (cat != CID["L0"]) & (cat >= 0)
    return m


def install(E):
    orig = E.read_parquet

    def read_parquet(path, columns=None):
        p = str(path)
        era = next((e for e in ERAS if f"/{e}/" in p), None)
        if era is None:
            return orig(path, columns)
        avail = set(E.parquet_columns(path))
        t = _tag(era)
        flat = [f"jet_btag{t}{k}_{i}" for i in range(NJ) for k in ("CvL", "CvB")]
        jag = [f"jet_btag{t}CvL", f"jet_btag{t}CvB"]
        if set(flat) <= avail:
            need, fn = flat, _mask_flat
        elif set(jag) <= avail:
            need, fn = jag, _mask_list
        else:
            return orig(path, columns)
        extra = [] if columns is None else [c for c in need if c not in columns]
        tab = orig(path, None if columns is None else list(columns) + extra)
        keep = fn(tab, era)
        if "weight_nominal" in tab.column_names:
            w = np.nan_to_num(np.asarray(tab.column("weight_nominal").to_numpy(zero_copy_only=False), dtype=float))
            STATS["sumw"] += float(w.sum())
            STATS["sumw_kept"] += float(w[keep].sum())
        STATS["files"] += 1
        STATS["events"] += len(keep)
        STATS["kept"] += int(keep.sum())
        tab = tab.filter(pa.array(keep))
        return tab.drop(extra) if extra else tab

    E.read_parquet = read_parquet
    print("  [nonl0_filter] keeping events with >= 1 of the 3 leading jets outside the 2D L0 category")


def report():
    s = STATS
    if s["files"]:
        f = s["sumw_kept"] / s["sumw"] if s["sumw"] else float("nan")
        print(f"  [nonl0_filter] {s['files']} files, events kept {s['kept']}/{s['events']}, MC sum weight_nominal kept {f:.3f}")
