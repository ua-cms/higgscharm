"""HCZZ_NJET=ge1: >= 1 selected jet (pT > 20, |eta| < 2.5, tightLepVeto, dR(l) > 0.4) on every table the builder reads, Z+X included (the CR has no jet requirement; the SR production already has >= 1 jet).

install() wraps eos_io.read_parquet: every table read from an era directory (MC nominal and shift dirs, signal, H+b, Z+X) keeps only the events with jet_multiplicity >= 1. Normalisations (sumw tables) are pre-selection, so the cut acts as an efficiency.
"""
import os
import numpy as np
import pyarrow as pa

ERAS = ("2022preEE", "2022postEE", "2023preBPix", "2023postBPix", "2024", "2025", "2026")
MODE = os.environ.get("HCZZ_NJET", "")
CUT = {"ge1": lambda n: n >= 1}
STATS = {"files": 0, "events": 0, "kept": 0, "sumw": 0.0, "sumw_kept": 0.0}


def _njet(tab):
    if "jet_multiplicity" in tab.column_names:
        return np.nan_to_num(np.asarray(tab.column("jet_multiplicity").to_numpy(zero_copy_only=False), dtype=float), nan=0.0)
    a = tab.column("jet_pt").combine_chunks()   # processor parquets without jet_multiplicity: count of the jagged jet list
    return np.diff(np.asarray(a.offsets)).astype(float)


def install(E):
    if MODE not in CUT:
        raise ValueError(f"HCZZ_NJET={MODE!r}, expected one of {sorted(CUT)}")
    orig = E.read_parquet
    cut = CUT[MODE]

    def read_parquet(path, columns=None):
        p = str(path)
        if next((e for e in ERAS if f"/{e}/" in p), None) is None:
            return orig(path, columns)
        avail = set(E.parquet_columns(path))
        need = ["jet_multiplicity"] if "jet_multiplicity" in avail else (["jet_pt"] if "jet_pt" in avail else None)
        if need is None:
            raise KeyError(f"[njet_filter] no jet_multiplicity / jet_pt in {p}")
        extra = [] if columns is None else [c for c in need if c not in columns]
        tab = orig(path, None if columns is None else list(columns) + extra)
        keep = cut(_njet(tab))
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
    print(f"  [njet_filter] keeping events with jet_multiplicity {MODE}")


def report():
    s = STATS
    if s["files"]:
        f = s["sumw_kept"] / s["sumw"] if s["sumw"] else float("nan")
        print(f"  [njet_filter] {MODE}: {s['files']} files, events kept {s['kept']}/{s['events']}, MC sum weight_nominal kept {f:.3f}")
