#!/usr/bin/env python3
"""
Z+X (reducible background) estimate with the opposite-sign (OS) fake-rate method,
reproducing CJLST/ZZAnalysis  AnalysisStep/test/ZpXEstimation  (OSmethod.cpp, run_OS.cpp,
FakeRates.cpp, Run3 branch) step by step:

  per final state, in m4l histograms (40 bins, 70-870 GeV; underflow kept, overflow dropped):
    h3P1F   = sum_{data 3P1F}  f/(1-f)                       (f of the failing lepton)
    hZZ     = sum_{ZZ MC 3P1F} w_MC * f/(1-f)                (MakeZXMCContribution, qqZZ only)
    h2P2F   = sum_{data 2P2F}  f3/(1-f3) * f4/(1-f4)
    final   = h3P1F - hZZ - 2*h2P2F ;  negative bins -> 0     (Remove_NegBins_ZX = true)
    ZX      = final + h2P2F
  errors (PrintZXYields):
    stat      = IntegralAndError of ZX (ROOT Sumw2 propagation through Add, incl. the 2*h2P2F)
    syst      = yield(f -> f+sigma_f) - yield                 (single-sided Up, quoted symmetric)
    syst_comp = 0.30 * yield
    comb      = sqrt(stat^2 + syst^2 + syst_comp^2)

Inputs:
  * fake rates : run_postprocess.py -w zplusl_os_full_debug -y <era> --plot
                 -> <base>/zplusl_os_full_debug/<era>/<cat>/fake_rate_<cat>_<era>.json
  * CR events  : zplusll_os_jet parquets (CR_3P1F[_1jet|_cjet], CR_2P2F[...]); merged files if present,
                 else per-job files of FINISHED jobs only (with <sample>_<job>.coffea marker).
  * MC norm    : lumi (analysis/postprocess/luminosity.yaml) * xsec / sumw  (sumw from the jobs'
                 .coffea metadata); weight_nominal already contains the qqZZ/ggZZ k-factors.

Usage (from ~/higgscharm):
    python3 scripts_OS/estimate_zx_background.py -y 2022preEE
    python3 scripts_OS/estimate_zx_background.py -y 2022preEE 2022postEE --region cjet --fr-variant inclusive
"""

import sys
import json
import glob
import argparse
from pathlib import Path

import numpy as np
import pandas as pd
import yaml
from coffea.util import load

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from analysis.filesets.utils import get_dataset_config  # noqa: E402

BASE = "/eos/user/p/pkatris/higgscharm_outputs"
FINAL_STATES = ["4mu", "4e", "2e2mu", "2mu2e"]
VARIATIONS = {"nominal": 0.0, "up": +1.0, "dn": -1.0}
SUFFIX = {"inclusive": "", "1jet": "_1jet", "cjet": "_cjet"}
BKG_COMPOSITION_SYST = 0.30


# --------------------------------------------------------------------------- #
# fake rates  (FakeRates.cpp)
# --------------------------------------------------------------------------- #
class FakeRates:
    def __init__(self, base, fr_workflow, year, variant):
        self.maps, self.files = {}, []
        for flavour, pdg in (("electron", 11), ("muon", 13)):
            cat = f"{flavour}{SUFFIX[variant]}"
            fname = Path(base) / fr_workflow / year / cat / f"fake_rate_{cat}_{year}.json"
            if not fname.exists():
                raise FileNotFoundError(
                    f"{fname} not found. Run first:\n  python3 run_postprocess.py "
                    f"-w {fr_workflow} -y {year} --postprocess --plot"
                )
            with open(fname) as f:
                fr = json.load(f)
            if fr.get("err_definition") != "ZZAnalysis_OSmethod":
                print(f"  WARNING {cat}: FR file has the old error definition -> rerun "
                      f"'run_postprocess.py -w {fr_workflow} -y {year} --plot' (no --postprocess needed)")
            # electrons: the 5-7 GeV bin is never used (electron pT > 7)
            nfilled = sum(fr["barrel"]["filled"][1 if pdg == 11 else 0:]) + sum(
                fr["endcap"]["filled"][1 if pdg == 11 else 0:])
            if nfilled:
                print(f"  NOTE {cat}: {nfilled} empty/unphysical FR bin(s) filled from neighbours")
            self.maps[pdg] = {
                "edges": np.asarray(fr["pt_edges"]),
                # rows: pT bins, columns: [endcap, barrel]  (column index = isbarrel)
                "fr": np.stack([fr["endcap"]["fake_rate"], fr["barrel"]["fake_rate"]], axis=1),
                "err": np.stack([fr["endcap"]["fake_rate_err"], fr["barrel"]["fake_rate_err"]], axis=1),
            }
            self.files.append(str(fname))

    def __call__(self, pt, isbarrel, pdgid, shift=0.0):
        """FakeRates::GetFakeRate(_Up/_Dn): pT >= 80 -> 79, bins (lo, hi], f +- sigma, no clamping"""
        pt = np.asarray(pt, float)
        pt = np.where(pt >= 80.0, 79.0, pt)
        isb = np.asarray(isbarrel).astype(int)
        pdg = np.abs(np.asarray(pdgid)).astype(int)
        out = np.zeros(len(pt))
        for code, m in self.maps.items():
            sel = pdg == code
            if not sel.any():
                continue
            ibin = np.clip(np.searchsorted(m["edges"], pt[sel], side="left") - 1, 0, len(m["edges"]) - 2)
            out[sel] = m["fr"][ibin, isb[sel]] + shift * m["err"][ibin, isb[sel]]
        # only guard against f >= 1 (f/(1-f) undefined); the reference does not clamp
        return np.minimum(out, 0.999)


# --------------------------------------------------------------------------- #
# inputs
# --------------------------------------------------------------------------- #
def finished_jobs(era_dir, sample):
    return {Path(f).stem.rsplit("_", 1)[1] for f in glob.glob(str(era_dir / sample / f"{sample}_*.coffea"))}


def sample_files(era_dir, sample, category):
    merged = sorted(glob.glob(str(era_dir / f"parquets_{sample}" / category / "*.parquet")))
    if merged:
        return merged, "merged"
    files = []
    for job in finished_jobs(era_dir, sample):
        files += glob.glob(str(era_dir / f"{sample}_{job}" / category / "*.parquet"))
    return sorted(files), "per-job"


def read_category(era_dir, sample, category, columns):
    files, kind = sample_files(era_dir, sample, category)
    frames = []
    for f in files:
        df = pd.read_parquet(f)
        # the merge writes 0-row / 0-column files for jobs without events in this category
        if df.empty or not set(columns) - {"weight_nominal"} <= set(df.columns):
            continue
        frames.append(df[[c for c in columns if c in df.columns]])
    if not frames:
        return pd.DataFrame(columns=columns), kind
    return pd.concat(frames, ignore_index=True), kind


def sumw(era_dir, sample):
    total = 0.0
    for f in glob.glob(str(era_dir / sample / f"{sample}_*.coffea")):
        out = load(f)
        if out and "metadata" in out:
            total += float(out["metadata"].get("sumw", 0.0))
    return total


def final_state(z1_pdg, z2_pdg):
    z1 = np.abs(np.asarray(z1_pdg)).astype(int)
    z2 = np.abs(np.asarray(z2_pdg)).astype(int)
    fs = np.full(len(z1), "unknown", dtype=object)
    fs[(z1 == 13) & (z2 == 13)] = "4mu"
    fs[(z1 == 11) & (z2 == 11)] = "4e"
    fs[(z1 == 11) & (z2 == 13)] = "2e2mu"
    fs[(z1 == 13) & (z2 == 11)] = "2mu2e"
    return fs


def columns_for(cr):
    s = f"_{cr}"
    cols = [f"m4l{s}", f"z1_l1_pdgid{s}", "weight_nominal"]
    for lep in ("l3", "l4"):
        cols += [f"{lep}_pt{s}", f"{lep}_isbarrel{s}", f"{lep}_pdgid{s}"]
        if cr == "3p1f":
            cols.append(f"{lep}_istight{s}")
    return cols


def apply_m4l(df, cr, m4l_min, m4l_max):
    m4l = df[f"m4l_{cr}"]
    mask = np.ones(len(df), bool)
    if m4l_min is not None:
        mask &= m4l >= m4l_min
    if m4l_max is not None:
        mask &= m4l <= m4l_max
    return df[mask].reset_index(drop=True)


# --------------------------------------------------------------------------- #
# per-event weights (MakeHistogramsZX / MakeZXMCContribution)
# --------------------------------------------------------------------------- #
def ratio_3p1f(df, fr, shift):
    """f/(1-f) of the failing lepton: if l4 passes use l3, else l4 (OSmethod.cpp)"""
    l4_passes = df["l4_istight_3p1f"].astype(bool).values
    f3 = fr(df["l3_pt_3p1f"], df["l3_isbarrel_3p1f"], df["l3_pdgid_3p1f"], shift)
    f4 = fr(df["l4_pt_3p1f"], df["l4_isbarrel_3p1f"], df["l4_pdgid_3p1f"], shift)
    f = np.where(l4_passes, f3, f4)
    return f / (1.0 - f)


def ratio_2p2f(df, fr, shift):
    f3 = fr(df["l3_pt_2p2f"], df["l3_isbarrel_2p2f"], df["l3_pdgid_2p2f"], shift)
    f4 = fr(df["l4_pt_2p2f"], df["l4_isbarrel_2p2f"], df["l4_pdgid_2p2f"], shift)
    return (f3 / (1.0 - f3)) * (f4 / (1.0 - f4))


class Hist:
    """TH1F with Sumw2: 40 bins 70-870 (+ underflow); overflow is dropped by IntegralAndError"""

    def __init__(self, nbins, lo, hi):
        self.edges = np.linspace(lo, hi, nbins + 1)
        self.sumw = np.zeros(nbins + 1)   # index 0 = underflow
        self.sumw2 = np.zeros(nbins + 1)

    def fill(self, x, w):
        x, w = np.asarray(x, float), np.asarray(w, float)
        idx = np.searchsorted(self.edges, x, side="right")  # 0 = underflow, nbins+1 = overflow
        keep = idx <= len(self.edges) - 1
        np.add.at(self.sumw, idx[keep], w[keep])
        np.add.at(self.sumw2, idx[keep], w[keep] ** 2)


def zx_from_hists(h3, hzz, h2, remove_negative_bins=True):
    """FillZXInclusive + PrintZXYields for one final state: returns (yield, stat^2)"""
    s3, szz, s2 = h3.sumw.copy(), hzz.sumw.copy(), h2.sumw.copy()
    if remove_negative_bins:
        s3, szz, s2 = (np.clip(a, 0, None) for a in (s3, szz, s2))
    final = s3 - szz - 2.0 * s2
    var_final = h3.sumw2 + hzz.sumw2 + 4.0 * h2.sumw2      # TH1::Add(h, c): err^2 += c^2 err_h^2
    if remove_negative_bins:
        final = np.clip(final, 0, None)                    # content -> 0, error kept (as in ROOT)
    zx = final + s2
    var_zx = var_final + h2.sumw2
    return float(zx.sum()), float(var_zx.sum())


# --------------------------------------------------------------------------- #
# one era
# --------------------------------------------------------------------------- #
def estimate_era(args, year):
    print(f"\n{'=' * 78}\n  {year}   region: {args.region}   FR: {args.fr_variant}   "
          f"ZZ MC: {'+'.join(args.zz_processes)}\n{'=' * 78}")
    era_dir = Path(args.base) / args.workflow / year
    fr = FakeRates(args.base, args.fr_workflow, year, args.fr_variant)

    with open(Path.cwd() / "analysis" / "postprocess" / "luminosity.yaml") as f:
        lumi = yaml.safe_load(f)[year]  # pb^-1
    config = get_dataset_config(year)
    samples = sorted(d.name for d in era_dir.iterdir()
                     if d.is_dir() and d.name in config and glob.glob(str(d / "*.coffea")))
    if not samples:
        raise RuntimeError(f"no finished jobs found in {era_dir}")

    data = {"3p1f": [], "2p2f": []}
    zz3 = []
    mc_yield = {"3p1f": {}, "2p2f": {}}
    kinds = set()
    for sample in samples:
        is_data = config[sample]["era"] not in ("mc", "signal")
        proc = config[sample]["process"]
        norm = 1.0
        if not is_data:
            sw = sumw(era_dir, sample)
            norm = lumi * float(config[sample]["xsec"]) / sw if sw else 0.0
        for cr in ("3p1f", "2p2f"):
            category = f"CR_{cr.upper()}{SUFFIX[args.region]}"
            df, kind = read_category(era_dir, sample, category, columns_for(cr))
            kinds.add(kind)
            df = df.dropna(subset=[c for c in columns_for(cr) if c != "weight_nominal"])
            df = apply_m4l(df, cr, args.m4l_min, args.m4l_max)
            if is_data:
                data[cr].append(df)
            elif len(df):
                df = df.assign(w=df["weight_nominal"].astype(float) * norm)
                mc_yield[cr][proc] = mc_yield[cr].get(proc, 0.0) + float(df["w"].sum())
                if cr == "3p1f" and proc in args.zz_processes:
                    zz3.append(df)
    print(f"  inputs: {', '.join(sorted(kinds))} parquets, {len(samples)} samples")

    def cat(frames, cr):
        return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=columns_for(cr) + ["w"])

    d3, d2, z3 = cat(data["3p1f"], "3p1f"), cat(data["2p2f"], "2p2f"), cat(zz3, "3p1f")
    for df, cr in ((d3, "3p1f"), (d2, "2p2f"), (z3, "3p1f")):
        df["final_state"] = final_state(df[f"z1_l1_pdgid_{cr}"], df[f"l3_pdgid_{cr}"]) if len(df) else []

    # ---- histograms per variation and final state
    nb, lo, hi = args.m4l_hist
    res = {v: {} for v in VARIATIONS}
    for var, shift in VARIATIONS.items():
        w3 = ratio_3p1f(d3, fr, shift) if len(d3) else np.array([])
        wz = (z3["w"].values * ratio_3p1f(z3, fr, shift)) if len(z3) else np.array([])
        w2 = ratio_2p2f(d2, fr, shift) if len(d2) else np.array([])
        if var == "nominal":
            d3["zx_w3p1f"], d2["zx_w2p2f"] = w3, w2
            z3["zx_wzz"] = wz
        for fs in FINAL_STATES:
            h3, hz, h2 = Hist(nb, lo, hi), Hist(nb, lo, hi), Hist(nb, lo, hi)
            m = (d3["final_state"] == fs).values
            h3.fill(d3["m4l_3p1f"].values[m], w3[m])
            m = (z3["final_state"] == fs).values
            hz.fill(z3["m4l_3p1f"].values[m], wz[m])
            m = (d2["final_state"] == fs).values
            h2.fill(d2["m4l_2p2f"].values[m], w2[m])
            y, var2 = zx_from_hists(h3, hz, h2, not args.keep_negative_bins)
            res[var][fs] = {"zx": y, "stat2": var2, "sum_3p1f": h3.sumw.sum(),
                            "sum_zz": hz.sumw.sum(), "sum_2p2f": h2.sumw.sum()}

    # ---- PrintZXYields
    table = {}
    for fs in FINAL_STATES + ["4l"]:
        fss = FINAL_STATES if fs == "4l" else [fs]
        y = sum(res["nominal"][k]["zx"] for k in fss)
        stat = np.sqrt(sum(res["nominal"][k]["stat2"] for k in fss))
        y_up = sum(res["up"][k]["zx"] for k in fss)
        y_dn = sum(res["dn"][k]["zx"] for k in fss)
        syst = y_up - y
        comp = BKG_COMPOSITION_SYST * y
        table[fs] = {"zx": y, "stat": float(stat), "syst": syst, "syst_dn": y_dn - y,
                     "syst_comp": comp, "comb": float(np.sqrt(stat ** 2 + syst ** 2 + comp ** 2))}

    nom = res["nominal"]
    print(f"  data events      3P1F: {len(d3):8d}    2P2F: {len(d2):8d}")
    print("  MC expectation (normalised) in the CRs:")
    for p in sorted(set(mc_yield["3p1f"]) | set(mc_yield["2p2f"])):
        print(f"    {p:12s} 3P1F: {mc_yield['3p1f'].get(p, 0):9.2f}    2P2F: {mc_yield['2p2f'].get(p, 0):9.2f}")
    print(f"  {'':6s} {'sum3P1F':>9s} {'ZZ(3P1F)':>9s} {'sum2P2F':>9s} | {'Z+X':>7s} {'stat':>6s} "
          f"{'syst(FR)':>8s} {'comp30%':>8s} {'comb':>6s}")
    for fs in FINAL_STATES + ["4l"]:
        t = table[fs]
        parts = (sum(nom[k][q] for k in (FINAL_STATES if fs == "4l" else [fs]))
                 for q in ("sum_3p1f", "sum_zz", "sum_2p2f"))
        a, b, c = parts
        print(f"  {fs:6s} {a:9.2f} {b:9.2f} {c:9.2f} | {t['zx']:7.2f} {t['stat']:6.2f} "
              f"{t['syst']:+8.2f} {t['syst_comp']:8.2f} {t['comb']:6.2f}")

    result = {
        "year": year, "region": args.region, "fr_variant": args.fr_variant,
        "zz_processes": args.zz_processes, "m4l_window": [args.m4l_min, args.m4l_max],
        "m4l_hist": [nb, lo, hi], "remove_negative_bins": not args.keep_negative_bins,
        "n_data_3p1f": len(d3), "n_data_2p2f": len(d2),
        "mc_3p1f": mc_yield["3p1f"], "mc_2p2f": mc_yield["2p2f"],
        "table": table, "fake_rate_files": fr.files,
    }

    out_dir = Path(args.output) / year / f"{args.region}_fr-{args.fr_variant}"
    out_dir.mkdir(parents=True, exist_ok=True)
    d3.assign(m4l=d3["m4l_3p1f"], cr="3P1F").to_parquet(out_dir / "zx_3p1f.parquet", index=False)
    d2.assign(m4l=d2["m4l_2p2f"], cr="2P2F").to_parquet(out_dir / "zx_2p2f.parquet", index=False)
    z3.assign(m4l=z3["m4l_3p1f"], cr="3P1F_ZZMC").to_parquet(out_dir / "zx_zz_3p1f.parquet", index=False)
    with open(out_dir / "zx_summary.json", "w") as f:
        json.dump(result, f, indent=2, default=float)
    print(f"  saved to {out_dir}")
    return result


def print_table(results):
    print(f"\n{'=' * 104}\n  Z+X yield, OS method  (value +- comb;  comb = sqrt(stat^2 + syst_FR^2 + (0.3 Y)^2))\n{'=' * 104}")
    print(f"  {'era':14s}" + "".join(f"{fs:>18s}" for fs in FINAL_STATES + ["4l"]))
    for r in results:
        t = r["table"]
        print(f"  {r['year']:14s}" + "".join(f"{t[fs]['zx']:9.2f} +-{t[fs]['comb']:6.2f}" for fs in FINAL_STATES + ["4l"]))
    if len(results) > 1:
        cells = ""
        for fs in FINAL_STATES + ["4l"]:
            y = sum(r["table"][fs]["zx"] for r in results)
            e = np.sqrt(sum(r["table"][fs]["comb"] ** 2 for r in results))
            cells += f"{y:9.2f} +-{e:6.2f}"
        print(f"  {'sum':14s}{cells}")
    print("=" * 104)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("-y", "--year", nargs="+", required=True, help="one or more eras, e.g. 2022preEE 2022postEE")
    p.add_argument("--region", default="inclusive", choices=list(SUFFIX),
                   help="CR jet requirement: CR_3P1F/CR_2P2F (inclusive), _1jet or _cjet")
    p.add_argument("--fr-variant", default=None, choices=list(SUFFIX), help="FR to use (default: same as --region)")
    p.add_argument("--zz-processes", nargs="+", default=["qqToZZ"],
                   help="MC subtracted from 3P1F (reference run_OS.cpp: qqZZ only; add ggToZZ to include it)")
    p.add_argument("--workflow", default="zplusll_os_jet")
    p.add_argument("--fr-workflow", default="zplusl_os_full_debug")
    p.add_argument("--base", default=BASE)
    p.add_argument("--output", default=f"{BASE}/zx_background")
    p.add_argument("--m4l-hist", nargs=3, type=float, default=[40, 70, 870], metavar=("NBINS", "MIN", "MAX"),
                   help="m4l histogram of the reference (Plots.h: 40, 70, 870); events above MAX are not counted")
    p.add_argument("--keep-negative-bins", action="store_true",
                   help="do NOT set negative m4l bins to 0 (reference: Remove_NegBins_ZX = true)")
    p.add_argument("--m4l-min", type=float, default=None, help="optional extra m4l window (data AND MC)")
    p.add_argument("--m4l-max", type=float, default=None)
    args = p.parse_args()
    args.fr_variant = args.fr_variant or args.region
    args.m4l_hist = [int(args.m4l_hist[0]), args.m4l_hist[1], args.m4l_hist[2]]

    results = [estimate_era(args, year) for year in args.year]
    print_table(results)


if __name__ == "__main__":
    main()
