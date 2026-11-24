"""2D c-tag SF update without reprocessing (2026-11-18, HCZZ_CTAG2D_SF=202610).

The processor folded the central 2D HF-tagging SF (flavTaggingSF_<era>.json.gz) into weight_nominal and into every full
weight_*Up/Down column. install() wraps eos_io.read_parquet: for every MC file that carries the processor's ctag2d weight
(weight_CMS_ctag2d_<year>) and whose era has an updated file, the per-event SF is recomputed from the stored jets (3 leading
jets, as CTag2DCorrector / rawsf) with the old and the new file, and weight_nominal and every requested weight_*Up/Down column
are multiplied by SF_new / SF_old. correction_files["ctagging_2d"] is pointed to the new files, so the CMS_ctag2d Up/Down built
by rawsf/decorr from weight_nominal come from the new calibration. Eras without an updated file (2023) are untouched.
Updated files (Livio Redard-Jacot 2026-11-18; 2024 = Emily's derivation, etsai 2DCalibration SFbc-2D): placeholders central 1.0
with up/down 2.0/0.5 (old 3.0/0.3), inverted up/down_Stat fixed, more theory systematics.
"""
import os
import numpy as np
import pyarrow as pa
import correctionlib

from analysis.corrections.ctag2d import _category_np, CAT_TO_WP, PT_BINS, correction_name, NUIS_YEAR
from analysis.corrections.utils import correction_files

ING = "/eos/cms/store/group/phys_higgs/cmshgg/ingredients"
VERSIONS = {
    "202610": {
        "2022preEE": f"{ING}/2022/2D_HF_Tagging/flavTaggingSF_2022preEE_202610.json.gz",
        "2022postEE": f"{ING}/2022/2D_HF_Tagging/flavTaggingSF_2022postEE_202610.json.gz",
        "2024": f"{ING}/2024/2D_HF_Tagging/flavTaggingSF_2024_202610.json.gz",
        "2025": f"{ING}/2024/2D_HF_Tagging/flavTaggingSF_2024_202610.json.gz",
        "2026": f"{ING}/2024/2D_HF_Tagging/flavTaggingSF_2024_202610.json.gz",
    },
}
NJ_CAP = 3
STATS = {"files": 0, "events": 0, "sum_old": 0.0, "sum_new": 0.0}
_CS = {}


def _corr(path, era):
    if path not in _CS:
        _CS[path] = correctionlib.CorrectionSet.from_file(path)[correction_name(era)]
    return _CS[path]


def jet_cols(era):
    tag = "UParTAK4" if correction_name(era).startswith("UParT") else "PNet"
    return [f"jet_btag{tag}CvL", f"jet_btag{tag}CvB", "jet_hadronFlavour", "jet_pt"]


def event_sf(tab, era, path):
    """Per-event central SF (product over the 3 leading jets) from a pyarrow table with jet_cols(era)."""
    cols = [tab.column(c).combine_chunks() for c in jet_cols(era)]
    off = np.asarray(cols[0].offsets)
    nj = np.minimum(np.diff(off), NJ_CAP)
    take = np.concatenate([np.arange(o, o + k) for o, k in zip(off[:-1], nj)]) if nj.sum() else np.array([], dtype=np.int64)
    cvl, cvb, flav, pt = (np.asarray(c.flatten())[take] for c in cols)
    cat = _category_np(cvl.astype(np.float64), cvb.astype(np.float64), era)
    wp = np.where(cat >= 0, CAT_TO_WP[np.clip(cat, 0, 10)], -1)
    ok = (wp >= 0) & np.isfinite(pt)
    sf = np.ones(len(take))
    if ok.any():
        sf[ok] = _corr(path, era).evaluate("central", flav[ok].astype(np.int64), wp[ok], np.zeros(ok.sum()),
                                           np.clip(pt[ok].astype(np.float64), *PT_BINS))
    ev = np.repeat(np.arange(len(nj)), nj)
    return np.exp(np.bincount(ev, np.log(np.clip(sf, 1e-9, None)), len(nj)))


def install(E, version):
    new = VERSIONS[version]
    old = {era: correction_files["ctagging_2d"][era] for era in new}
    for era, p in new.items():
        correction_files["ctagging_2d"][era] = p
    orig = E.read_parquet

    def read_parquet(path, columns=None):
        p = str(path)
        era = next((e for e in new if f"/{e}/" in p), None)
        if era is None or columns is None or "weight_nominal" not in columns:
            return orig(path, columns)
        avail = set(E.parquet_columns(path))
        jc = jet_cols(era)
        # 2026-11-23: JES/JER/lepton shift dirs (base/<syst>Up|Down/) store only weight_nominal (old central SF folded in, no weight_CMS_ctag2d_<yr>)
        # -> they were left on the old SF, giving every shift template a spurious normalisation offset (2024 signal JES +4.4/-2.3% vs +3.0/-3.6%)
        in_shift = os.path.basename(os.path.dirname(p)) != "base" and "jet_hadronFlavour" in avail
        if not (f"weight_CMS_ctag2d_{NUIS_YEAR[era]}" in avail or in_shift) or not set(jc) <= avail:
            return orig(path, columns)   # data / Z+X / no processor ctag2d weight
        tab = orig(path, list(dict.fromkeys(list(columns) + jc)))
        s_old, s_new = event_sf(tab, era, old[era]), event_sf(tab, era, new[era])
        r = np.where(s_old > 0, s_new / np.where(s_old > 0, s_old, 1.0), 1.0)
        out = {}
        for name in tab.column_names:
            if name in jc and name not in columns:
                continue
            arr = tab.column(name)
            if name == "weight_nominal" or (name.startswith("weight_") and (name.endswith("Up") or name.endswith("Down"))):
                arr = pa.array(np.asarray(arr.to_numpy(zero_copy_only=False), dtype=float) * r)
            out[name] = arr
        w = np.nan_to_num(np.asarray(tab.column("weight_nominal").to_numpy(zero_copy_only=False), dtype=float))
        STATS["files"] += 1
        STATS["events"] += len(r)
        STATS["sum_old"] += float(w.sum())
        STATS["sum_new"] += float((w * r).sum())
        return pa.table(out)

    E.read_parquet = read_parquet
    print(f"  [ctag2d_sfnew] {version}: central SF old -> new for {sorted(new)} (2023 unchanged)")


def report():
    s = STATS
    if s["files"]:
        print(f"  [ctag2d_sfnew] reweighted {s['files']} files, {s['events']} events, sum weight_nominal "
              f"{s['sum_old']:.4g} -> {s['sum_new']:.4g} ({(s['sum_new'] / s['sum_old'] - 1) * 100:+.2f}%)")
