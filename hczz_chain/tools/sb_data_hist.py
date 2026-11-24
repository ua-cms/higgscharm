#!/usr/bin/env python3
"""2026-11-19: observed data in the m4l sideband bins of the sideband card (hczz_chain/sb.sh data).

Same observable as create_datacards_unroll_2d.py with HCZZ_UNROLL_SB (u = (j + (m' - M0) / (M1 - M0)) / K, j = score
category, m' = m4l with the gaps between the sideband windows closed). Only events inside the sideband windows are
counted: the 105-160 GeV signal region is never histogrammed. Data datasets = EGamma/Muon/DoubleMuon/SingleMuon/MuonEG
directories of the scored SR production (the processor removes the primary-dataset overlap).
Usage (from combine/scripts): HCZZ_UNROLL_SB=70,105,160,180 python3 sb_data_hist.py --scored-dir D --eras ... \
       --score-cats c0,..,cK --bin-edges u0,..,uN --out data_obs_sb.json
"""
import argparse, json, os, re, sys
import numpy as np

sys.path.insert(0, os.getcwd())
import eos_io as E

ap = argparse.ArgumentParser()
ap.add_argument("--scored-dir", required=True)
ap.add_argument("--eras", nargs="+", required=True)
ap.add_argument("--score-cats", required=True)
ap.add_argument("--bin-edges", required=True)
ap.add_argument("--out", required=True)
a = ap.parse_args()

SB = [float(x) for x in os.environ["HCZZ_UNROLL_SB"].split(",")]
SB = list(zip(SB[0::2], SB[1::2]))
SHIFT = [sum(b[0] - x[1] for x, b in zip(SB[:k], SB[1:k + 1])) for k in range(len(SB))]
M0, M1 = SB[0][0], SB[-1][1] - SHIFT[-1]
SCAT = np.array([float(x) for x in a.score_cats.split(",")]); SCAT[0], SCAT[-1] = 0.0, 1.0 + 1e-9; K = len(SCAT) - 1
EDGES = np.array([float(x) for x in a.bin_edges.split(",")])
DATA = re.compile(r"^(EGamma|Muon|DoubleMuon|SingleMuon|MuonEG)")


def eff_mass(m):
    out = np.full_like(m, np.nan, dtype=float)
    for (lo, hi), sh in zip(SB, SHIFT):
        w = (m >= lo) & (m < hi)
        out[w] = m[w] - sh
    return out


counts = np.zeros(len(EDGES) - 1); per_era = {}; per_window = {f"{lo:g}-{hi:g}": 0 for lo, hi in SB}; nfiles = 0
for era in a.eras:
    ed = os.path.join(a.scored_dir, era)
    dsets = sorted(d for d in E.listdir(ed) if DATA.match(d))
    c_era = np.zeros_like(counts)
    for d in dsets:
        for f in E.files(os.path.join(ed, d, "base"), ".parquet"):
            t = E.read_parquet(f, ["zz_mass_inclusive", "mva_score_Signal"])
            m = np.asarray(t.column("zz_mass_inclusive").to_numpy(zero_copy_only=False), dtype=float)
            s = np.asarray(t.column("mva_score_Signal").to_numpy(zero_copy_only=False), dtype=float)
            nfiles += 1
            mp = eff_mass(m); ok = np.isfinite(mp) & (s >= 0)
            for lo, hi in SB:
                per_window[f"{lo:g}-{hi:g}"] += int((ok & (m >= lo) & (m < hi)).sum())
            j = np.searchsorted(SCAT, np.clip(s[ok], 0.0, 1.0), side="right") - 1
            u = (j + np.clip((mp[ok] - M0) / (M1 - M0), 0.0, 1.0 - 1e-9)) / K
            c_era += np.histogram(u, bins=EDGES)[0]
    per_era[era] = {"datasets": dsets, "events": int(c_era.sum())}
    counts += c_era
    print(f"{era}: {len(dsets)} datasets, {int(c_era.sum())} sideband events", flush=True)

json.dump({"edges": EDGES.tolist(), "counts": counts.tolist(), "windows": SB, "per_window": per_window, "per_era": per_era,
           "files": nfiles}, open(a.out, "w"), indent=1)
print(f"files {nfiles}, sideband events {int(counts.sum())} {per_window} (signal-region events not histogrammed)")
