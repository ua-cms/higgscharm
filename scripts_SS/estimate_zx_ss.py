#!/usr/bin/env python3
"""
Z+X (reducible background) estimate with the same-sign (SS) method, reproducing
CJLST/ZZAnalysis AnalysisStep/test/ZpXEstimation SSmethod.cpp step by step, per jet category.

  1. Fake rates in Z+l  (FillFRHistos / SubtractWZ / RemoveNegativeBins2D / ProduceFakeRates)
       pass/fail in 1-GeV pT bins (0-80) x {barrel, endcap}; data weight 1
       muons: subtract normalised WZ MC, then set negative 1-GeV bins to 0 (both flavours)
       f = NP / (NP + NF) per pT bin [lo, hi); electrons have no 5-7 GeV bin
       barrel: |eta| < 1.479 (e), < 1.2 (mu)
  2. Electron conversion correction  (CorrectElectronFakeRate)
       Z+l electrons (data), per (eta, pT) bin: FR and <n_missing_hits> in four windows
         40 < mZ1 < 120 | |mZ1 - 91.2| < 7 | 60 < mZ1 < 120 | |m(3l) - 91.2| < 5
       straight-line fit FR = a <MH> + b (TGraphErrors chi2, effective variance)
       SS CR, 4e data events, both Z2 electrons: <MH> per (eta, pT) bin
       corrected f = fit(<MH>_SS),  sigma_f = fit(<MH>) - fit(<MH> - sigma_<MH>)
  3. OS/SS ratio from data  (Calculate_SSOS_Ratio, subtractMC = true)
       R(fs) = [N_data(3P1F) + N_data(2P2F) - N_qqZZ(3P1F + 2P2F)] / N_data(SS)
  4. Yield  (MakeHistogramsZX + printout)
       N_ZX(fs) = R(fs) * sum_{SS CR data, m4l > 70} f(l3) f(l4)
       stat = Y / sqrt(N_CR events);  syst = Y(f +- sigma_f) - Y;  comp = 0.30 Y
       comb = sqrt(stat^2 + syst^2 + comp^2)   (up / down separately)

Inputs (all under --base, default /eos/user/p/pkatris/higgscharm_outputs):
  zplusl_ss_jet_pq   Z+l parquets      categories electron{,_1jet,_cjet} / muon{...}
  zplusll_ss_jet     SS CR parquets    CR_SS{,_1jet,_cjet}            (m4l > 70)
  zplusll_os_jet     OS CR parquets    CR_3P1F{...}, CR_2P2F{...}     (m4l > 70)
Merged parquets (parquets_<sample>/) are used if present, else per-job files of FINISHED jobs.

Usage (from ~/higgscharm, LCG_110 environment):
    python3 scripts_SS/estimate_zx_ss.py -y 2022preEE 2022postEE --region cjet
    python3 scripts_SS/estimate_zx_ss.py -y 2022postEE --region cjet --fr-variant inclusive --ratio-region inclusive
"""

import sys
import json
import glob
import argparse
from pathlib import Path

import numpy as np
import pandas as pd
import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from analysis.filesets.utils import get_dataset_config  # noqa: E402
from scripts_OS.estimate_zx_background import (  # noqa: E402
    read_category, sumw, final_state, SUFFIX, FINAL_STATES, BKG_COMPOSITION_SYST,
)

BASE = "/eos/user/p/pkatris/higgscharm_outputs"
PT_EDGES = np.array([5.0, 7.0, 10.0, 20.0, 30.0, 40.0, 50.0, 80.0])   # run_SS.cpp / Set_pT_binning
ELE_PT_EDGES = PT_EDGES[1:]                                            # electrons: no 5-7 GeV bin
REGIONS = ("endcap", "barrel")                                         # index = is_barrel
MZ, MZ_WINDOW_NAMES = 91.2, ("40<mZ1<120", "|mZ1-91.2|<7", "60<mZ1<120", "|m3l-91.2|<5")
FLAVOURS = {"electron": 11, "muon": 13}


# --------------------------------------------------------------------------- #
# inputs
# --------------------------------------------------------------------------- #
class Era:
    """samples of one workflow/era with MC normalisation (lumi * xsec / sumw)"""

    def __init__(self, base, workflow, year, lumi, config):
        self.dir = Path(base) / workflow / year
        if not self.dir.is_dir():
            raise FileNotFoundError(f"{self.dir} not found -- has '{workflow}' been run for {year}?")
        self.config, self.lumi = config, lumi
        self.samples = sorted(d.name for d in self.dir.iterdir()
                              if d.is_dir() and d.name in config and glob.glob(str(d / "*.coffea")))
        if not self.samples:
            raise RuntimeError(f"no finished jobs found in {self.dir}")
        self._norm = {}

    def is_data(self, s):
        return self.config[s]["era"] not in ("mc", "signal")

    def process(self, s):
        return self.config[s]["process"]

    def norm(self, s):
        if s not in self._norm:
            sw = sumw(self.dir, s)
            self._norm[s] = self.lumi * float(self.config[s]["xsec"]) / sw if sw else 0.0
        return self._norm[s]

    def read(self, category, columns, which="data", processes=None):
        """concatenated rows of data (which='data') or of MC processes (adds normalised weight 'w')"""
        frames = []
        for s in self.samples:
            if which == "data" and not self.is_data(s):
                continue
            if which == "mc" and (self.is_data(s) or self.process(s) not in processes):
                continue
            df, _ = read_category(self.dir, s, category, columns)
            df = df.dropna(subset=[c for c in columns if c != "weight_nominal"])
            if not len(df):
                continue
            if which == "mc":
                df = df.assign(w=df["weight_nominal"].astype(float) * self.norm(s))
            frames.append(df)
        if not frames:
            return pd.DataFrame(columns=columns + (["w"] if which == "mc" else []))
        return pd.concat(frames, ignore_index=True)


# --------------------------------------------------------------------------- #
# 1. Z+l fake rates
# --------------------------------------------------------------------------- #
ZL_COLS = ["probe_lepton_pt", "is_barrel_lepton", "is_passing_lepton", "n_missing_hits",
           "zcand_mass", "trilepton_mass", "weight_nominal"]


class PassFail:
    """TH2F(80, 0, 80, 2, 0, 2) pass / fail with sum of weights and sum of weights^2"""

    def __init__(self):
        self.w = np.zeros((2, 2, 80))    # [pass/fail][is_barrel][1-GeV bin]
        self.w2 = np.zeros((2, 2, 80))

    def fill(self, df, weights):
        pt = df["probe_lepton_pt"].to_numpy(float)
        keep = (pt >= 0) & (pt < 80)                      # under/overflow never enter the integrals
        ipt = np.floor(pt[keep]).astype(int)
        isb = df["is_barrel_lepton"].to_numpy().astype(int)[keep]
        ips = 1 - df["is_passing_lepton"].to_numpy().astype(int)[keep]   # 0 = passing
        w = np.asarray(weights, float)[keep]
        np.add.at(self.w, (ips, isb, ipt), w)
        np.add.at(self.w2, (ips, isb, ipt), w ** 2)

    def subtract(self, other):
        self.w -= other.w
        self.w2 += other.w2

    def remove_negative_bins(self):
        self.w = np.clip(self.w, 0, None)                 # content -> 0, error kept (as in ROOT)

    def fake_rate(self, edges):
        """ProduceFakeRates: f, sigma_f per [lo, hi) bin for (endcap, barrel)"""
        f = np.zeros((2, len(edges) - 1))
        e = np.zeros_like(f)
        n_den = np.zeros_like(f)
        for isb in (0, 1):
            for i, (lo, hi) in enumerate(zip(edges[:-1], edges[1:])):
                sl = slice(int(lo), int(hi))
                np_, nf = self.w[0, isb, sl].sum(), self.w[1, isb, sl].sum()
                enp, enf = np.sqrt(self.w2[0, isb, sl].sum()), np.sqrt(self.w2[1, isb, sl].sum())
                n = np_ + nf
                n_den[isb, i] = n
                if n <= 0:
                    continue
                f[isb, i] = np_ / n
                e[isb, i] = np.sqrt((nf / n ** 2) ** 2 * enp ** 2 + (np_ / n ** 2) ** 2 * enf ** 2)
        return f, e, n_den


def zl_fake_rates(zl, variant, subtract_wz=True):
    """returns {flavour: {"edges", "fr", "err", "n_den"}} (uncorrected), and the Z+l electron data"""
    out, ele_data = {}, None
    for flavour in FLAVOURS:
        cat = f"{flavour}{SUFFIX[variant]}"
        data = zl.read(cat, ZL_COLS, "data")
        h = PassFail()
        h.fill(data, np.ones(len(data)))
        if flavour == "muon" and subtract_wz:             # SSmethod::SubtractWZ: muons only
            wz = zl.read(cat, ZL_COLS, "mc", processes={"WZ"})
            hwz = PassFail()
            hwz.fill(wz, wz["w"].to_numpy())
            h.subtract(hwz)
        h.remove_negative_bins()
        edges = ELE_PT_EDGES if flavour == "electron" else PT_EDGES
        f, e, n = h.fake_rate(edges)
        out[flavour] = {"edges": edges, "fr": f, "err": e, "n_den": n}
        if flavour == "electron":
            ele_data = data
        print(f"  Z+l {cat:14s} data probes: {len(data):8d}  (pass {int(data['is_passing_lepton'].sum())})")
    return out, ele_data


# --------------------------------------------------------------------------- #
# 2. electron conversion correction (missing hits)
# --------------------------------------------------------------------------- #
def ele_pt_bin(pt):
    """Find_Ele_pT_bin: (7,10]->0 ... (50,80)->5, pT >= 80 -> dropped (-1)"""
    pt = np.asarray(pt, float)
    idx = np.searchsorted(ELE_PT_EDGES, pt, side="left") - 1
    idx = np.where(pt <= ELE_PT_EDGES[0], 0, idx)
    return np.where(pt >= ELE_PT_EDGES[-1], -1, idx)


def avg_mh(n, mh_sum):
    """<MH> and its error as in Calculate_FR_nMissingHits / Correct_Final_FR"""
    if n <= 0:
        return np.nan, np.nan
    x = mh_sum / n
    ex = np.sqrt((1.0 / n) ** 2 * mh_sum + (mh_sum / n ** 2) ** 2 * n)
    return x, ex


def fit_line(x, y, ex, ey):
    """TGraphErrors::Fit('[0]*x+[1]'): chi2 with effective variance ey^2 + (a ex)^2"""
    ok = np.isfinite(x) & np.isfinite(y)
    x, y, ex, ey = x[ok], y[ok], ex[ok], ey[ok]
    ey = np.where(ey > 0, ey, np.nan)
    ey = np.where(np.isfinite(ey), ey, np.nanmin(ey) if np.isfinite(ey).any() else 1.0)
    if len(x) < 2 or np.ptp(x) == 0:
        return None
    a, b = 0.0, float(np.average(y, weights=1 / ey ** 2))
    for _ in range(50):
        w = 1.0 / (ey ** 2 + (a * ex) ** 2)
        A = np.vstack([x, np.ones_like(x)]).T
        cov = np.linalg.inv(A.T @ (A * w[:, None]))
        a_new, b_new = cov @ (A.T @ (w * y))
        if abs(a_new - a) < 1e-10 and abs(b_new - b) < 1e-10:
            a, b = a_new, b_new
            break
        a, b = a_new, b_new
    return {"a": float(a), "b": float(b), "cov": cov.tolist(),
            "points": {"x": x.tolist(), "y": y.tolist(), "ex": ex.tolist(), "ey": ey.tolist()}}


def missing_hits_fits(ele):
    """Calculate_FR_nMissingHits + Fit_FRnMH_graphs on Z+l electron data"""
    pt = ele["probe_lepton_pt"].to_numpy(float)
    ipt = ele_pt_bin(pt)
    isb = ele["is_barrel_lepton"].to_numpy().astype(int)
    ps = ele["is_passing_lepton"].to_numpy().astype(bool)
    mh = ele["n_missing_hits"].to_numpy(float)
    mz = ele["zcand_mass"].to_numpy(float)
    m3 = ele["trilepton_mass"].to_numpy(float)
    windows = [(mz > 40) & (mz < 120), np.abs(mz - MZ) < 7, (mz > 60) & (mz < 120), np.abs(m3 - MZ) < 5]
    fits = {}
    for b in (0, 1):
        for i in range(len(ELE_PT_EDGES) - 1):
            xs, ys, exs, eys = [], [], [], []
            for win in windows:
                sel = win & (isb == b) & (ipt == i)
                n, npass = sel.sum(), (sel & ps).sum()
                x, ex = avg_mh(n, mh[sel].sum())
                y = npass / n if n else np.nan
                nf = n - npass
                ey = np.sqrt((nf / n ** 2) ** 2 * npass + (npass / n ** 2) ** 2 * nf) if n else np.nan
                xs.append(x), ys.append(y), exs.append(ex), eys.append(ey)
            fits[(b, i)] = fit_line(np.array(xs), np.array(ys), np.array(exs), np.array(eys))
    return fits


def zl_avg_mh(ele):
    """<MH> of the Z+l electron probes per (barrel, pT) bin (window 40<mZ1<120)"""
    ipt = ele_pt_bin(ele["probe_lepton_pt"].to_numpy(float))
    isb = ele["is_barrel_lepton"].to_numpy().astype(int)
    mh = ele["n_missing_hits"].to_numpy(float)
    mz = ele["zcand_mass"].to_numpy(float)
    win = (mz > 40) & (mz < 120)
    return {(b, i): avg_mh((sel := win & (isb == b) & (ipt == i)).sum(), mh[sel].sum())[0]
            for b in (0, 1) for i in range(len(ELE_PT_EDGES) - 1)}


def correct_electron_fr(fr_ele, fits, ss, ref_mh=None):
    """Correct_Final_FR: <MH> of both Z2 electrons in 4e SS-CR data -> corrected f, sigma_f

    ref_mh=None : nominal, f = line(<MH>_SS)  (fit made on the same Z+l sample as the FR)
    ref_mh=dict : fit taken from another Z+l sample, applied as a ratio to this FR:
                  f = f_unc * line(<MH>_SS) / line(<MH>_Z+l of this category)
    """
    fs = final_state(ss["z1_l1_pdgid_sscr"], ss["l3_pdgid_sscr"]) if len(ss) else np.array([])
    s4e = ss[fs == "4e"] if len(ss) else ss
    pts = np.concatenate([s4e["l3_pt_sscr"].to_numpy(float), s4e["l4_pt_sscr"].to_numpy(float)])
    etas = np.concatenate([s4e["l3_eta_sscr"].to_numpy(float), s4e["l4_eta_sscr"].to_numpy(float)])
    mhs = np.concatenate([s4e["l3_missing_hits_sscr"].to_numpy(float), s4e["l4_missing_hits_sscr"].to_numpy(float)])
    isb = (np.abs(etas) < 1.479).astype(int)          # Find_Ele_eta_bin
    ipt = ele_pt_bin(pts)
    f, e = fr_ele["fr"].copy(), fr_ele["err"].copy()
    info = {}
    for (b, i), fit in fits.items():
        sel = (isb == b) & (ipt == i)
        x, ex = avg_mh(sel.sum(), mhs[sel].sum())
        key = f"{REGIONS[b]}_pt{ELE_PT_EDGES[i]:g}-{ELE_PT_EDGES[i + 1]:g}"
        info[key] = {"n_ss_electrons": int(sel.sum()), "avg_mh_ss": x, "avg_mh_ss_err": ex,
                     "fr_uncorrected": float(f[b, i]), "fit": fit}
        if fit is None or not np.isfinite(x):
            print(f"  WARNING electron FR {key}: no fit or no SS electrons -> uncorrected FR kept")
            info[key]["fr_corrected"] = None
            continue
        line = lambda v: fit["a"] * v + fit["b"]  # noqa: E731
        if ref_mh is None:
            f[b, i] = line(x)
            e[b, i] = abs(line(x) - line(x - ex))
        else:
            den = line(ref_mh[(b, i)])
            if not np.isfinite(den) or den <= 0:
                print(f"  WARNING electron FR {key}: fit <= 0 at reference <MH> -> uncorrected FR kept")
                info[key]["fr_corrected"] = None
                continue
            f0 = f[b, i]
            f[b, i] = f0 * line(x) / den
            e[b, i] = f0 * abs(line(x) - line(x - ex)) / den
            info[key]["ref_avg_mh_zl"] = float(ref_mh[(b, i)])
        if f[b, i] < 0:
            print(f"  WARNING electron FR {key}: corrected FR {f[b, i]:.4f} < 0 -> set to 0")
            info[key]["fr_corrected_raw"] = float(f[b, i])
            f[b, i] = 0.0
        info[key]["fr_corrected"] = float(f[b, i])
        info[key]["fr_corrected_err"] = float(e[b, i])
    print(f"  electron FR corrected with <MH> from {len(s4e)} 4e SS-CR data events")
    return {"edges": fr_ele["edges"], "fr": f, "err": e, "n_den": fr_ele["n_den"]}, info


class FakeRates:
    """FakeRates::GetFakeRate(_Up/_Dn): pT >= 80 -> 79, bins (lo, hi]"""

    def __init__(self, maps):
        self.maps = {FLAVOURS[k]: v for k, v in maps.items()}

    def __call__(self, pt, isbarrel, pdgid, shift=0.0):
        pt = np.where(np.asarray(pt, float) >= 80.0, 79.0, np.asarray(pt, float))
        isb = np.asarray(isbarrel).astype(int)
        pdg = np.abs(np.asarray(pdgid)).astype(int)
        out = np.zeros(len(pt))
        for code, m in self.maps.items():
            sel = pdg == code
            if not sel.any():
                continue
            ibin = np.clip(np.searchsorted(m["edges"], pt[sel], side="left") - 1, 0, len(m["edges"]) - 2)
            out[sel] = m["fr"][isb[sel], ibin] + shift * m["err"][isb[sel], ibin]
        return out


# --------------------------------------------------------------------------- #
# 3. OS/SS ratio from data
# --------------------------------------------------------------------------- #
def os_ss_ratio(os_era, ss_data, ratio_region, zz_processes):
    sfx = SUFFIX[ratio_region]
    n_os = {fs: 0.0 for fs in FINAL_STATES}
    n_zz = {fs: 0.0 for fs in FINAL_STATES}
    n_os_data = {fs: 0 for fs in FINAL_STATES}
    for cr in ("3p1f", "2p2f"):
        cols = [f"m4l_{cr}", f"z1_l1_pdgid_{cr}", f"l3_pdgid_{cr}", "weight_nominal"]
        d = os_era.read(f"CR_{cr.upper()}{sfx}", cols, "data")
        z = os_era.read(f"CR_{cr.upper()}{sfx}", cols, "mc", processes=set(zz_processes))
        fd = final_state(d[f"z1_l1_pdgid_{cr}"], d[f"l3_pdgid_{cr}"]) if len(d) else np.array([])
        fz = final_state(z[f"z1_l1_pdgid_{cr}"], z[f"l3_pdgid_{cr}"]) if len(z) else np.array([])
        for fs in FINAL_STATES:
            n_os_data[fs] += int((fd == fs).sum())
            n_zz[fs] += float(z["w"].to_numpy()[fz == fs].sum()) if len(z) else 0.0
    fss = final_state(ss_data["z1_l1_pdgid_sscr"], ss_data["l3_pdgid_sscr"]) if len(ss_data) else np.array([])
    ratio = {}
    for fs in FINAL_STATES:
        n_os[fs] = n_os_data[fs] - n_zz[fs]
        n_ss = int((fss == fs).sum())
        r = n_os[fs] / n_ss if n_ss else np.nan
        err = r * np.sqrt(1.0 / n_os[fs] + 1.0 / n_ss) if (n_ss and n_os[fs] > 0) else np.nan
        ratio[fs] = {"R": r, "R_err": err, "N_OS_data": n_os_data[fs], "N_OS_ZZ": n_zz[fs],
                     "N_OS": n_os[fs], "N_SS": n_ss}
    tot_os, tot_ss = sum(n_os.values()), sum(v["N_SS"] for v in ratio.values())
    ratio["4l"] = {"R": tot_os / tot_ss if tot_ss else np.nan, "N_OS": tot_os, "N_SS": tot_ss,
                   "R_err": (tot_os / tot_ss) * np.sqrt(1 / tot_os + 1 / tot_ss) if tot_ss and tot_os > 0 else np.nan}
    return ratio


# --------------------------------------------------------------------------- #
# plots
# --------------------------------------------------------------------------- #
def make_plots(out_dir, year, variant, fr_unc, fr_cor, mh_info, fr_mu_nowz=None):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    pdir = out_dir / "plots"
    pdir.mkdir(exist_ok=True)
    for flavour in FLAVOURS:
        fig, ax = plt.subplots(figsize=(6, 5))
        for b, col in ((1, "tab:blue"), (0, "tab:red")):
            curves = ((fr_unc[flavour], "-", "uncorrected"), (fr_cor[flavour], "--", "corrected"))
            if flavour == "muon":
                curves = ((fr_mu_nowz, "-", "data"), (fr_unc["muon"], "--", "data - WZ")) if fr_mu_nowz else curves[:1]
            for m, ls, lab in curves:
                e = m["edges"]
                ctr, hw = 0.5 * (e[1:] + e[:-1]), 0.5 * np.diff(e)
                ax.errorbar(ctr, m["fr"][b], xerr=hw, yerr=m["err"][b], fmt="o", ms=3, color=col,
                            ls="none", alpha=1.0 if ls == "--" or (flavour == "muon" and not fr_mu_nowz) else 0.45,
                            label=f"{REGIONS[b]} {lab}" if (flavour == "electron" or fr_mu_nowz) else REGIONS[b])
        ax.set_xlabel(f"$p_T$ [GeV]"), ax.set_ylabel("Fake rate (SS method)")
        ax.set_ylim(0, 0.35), ax.set_xlim(5, 80), ax.legend(fontsize=8)
        ax.set_title(f"{flavour}, {variant}, {year}" + (" (WZ subtracted)" if flavour == "muon" and not fr_mu_nowz else ""), fontsize=9)
        fig.tight_layout()
        fig.savefig(pdir / f"FR_SS_{flavour}_{variant}_{year}.png", dpi=120)
        plt.close(fig)

    keys = list(mh_info)
    fig, axes = plt.subplots(2, len(keys) // 2, figsize=(3.2 * len(keys) // 2, 6.4), squeeze=False)
    for ax, key in zip(axes.flat, keys):
        it = mh_info[key]
        fit = it["fit"]
        if fit:
            p = fit["points"]
            ax.errorbar(p["x"], p["y"], xerr=p["ex"], yerr=p["ey"], fmt="o", ms=3)
            xx = np.linspace(0, max(max(p["x"]), it["avg_mh_ss"] if np.isfinite(it["avg_mh_ss"]) else 0) * 1.2 + 0.05, 50)
            ax.plot(xx, fit["a"] * xx + fit["b"], "k-", lw=1)
            if it.get("fr_corrected") is not None:
                ax.axvline(it["avg_mh_ss"], color="tab:red", ls="--", lw=1)
                ax.plot([it["avg_mh_ss"]], [it["fr_corrected"]], "r*", ms=8)
        ax.set_title(key, fontsize=8)
        ax.tick_params(labelsize=7)
    fig.supxlabel("<# missing hits>"), fig.supylabel("electron fake rate")
    fig.tight_layout()
    fig.savefig(pdir / f"FR_vs_missing_hits_{variant}_{year}.png", dpi=110)
    plt.close(fig)


# --------------------------------------------------------------------------- #
# one era
# --------------------------------------------------------------------------- #
SS_COLS = ["m4l_sscr", "z1_l1_pdgid_sscr", "weight_nominal"] + [
    f"{l}_{v}_sscr" for l in ("l3", "l4") for v in ("pt", "eta", "isbarrel", "pdgid", "missing_hits")]


def estimate_era(args, year):
    print(f"\n{'=' * 84}\n  {year}   region: {args.region}   FR: {args.fr_variant}   "
          f"OS/SS ratio: {args.ratio_region}   electron MH correction: {not args.no_ele_correction}\n{'=' * 84}")
    with open(Path.cwd() / "analysis" / "postprocess" / "luminosity.yaml") as f:
        lumi = yaml.safe_load(f)[year]
    config = get_dataset_config(year)
    zl = Era(args.base, args.zl_workflow, year, lumi, config)
    ss_era = Era(args.base, args.ss_workflow, year, lumi, config)
    os_era = Era(args.base, args.os_workflow, year, lumi, config)

    # ---- SS CR data (application region)
    ss = ss_era.read(f"CR_SS{SUFFIX[args.region]}", SS_COLS, "data")
    ss = ss[ss["m4l_sscr"] > 70.0].reset_index(drop=True)            # MakeHistogramsZX: ZZMass > 70
    ss["final_state"] = final_state(ss["z1_l1_pdgid_sscr"], ss["l3_pdgid_sscr"]) if len(ss) else []

    # ---- 1. fake rates  /  2. electron correction (with the SS CR of the region it is applied to)
    fr_unc, ele_zl = zl_fake_rates(zl, args.fr_variant, subtract_wz=not args.no_wz_subtraction)
    fr_mu_nowz = None
    if not args.no_wz_subtraction:                                    # muon FR before WZ subtraction, for reference
        fr_mu_nowz = zl_fake_rates(zl, args.fr_variant, subtract_wz=False)[0]["muon"]
    fr_cor, mh_info = dict(fr_unc), {}
    if not args.no_ele_correction:
        if args.mh_fit_variant == args.fr_variant:
            fits = missing_hits_fits(ele_zl)
            fr_cor["electron"], mh_info = correct_electron_fr(fr_unc["electron"], fits, ss)
        else:
            ele_fit = zl.read(f"electron{SUFFIX[args.mh_fit_variant]}", ZL_COLS, "data")
            print(f"  missing-hits fits from Z+l electron{SUFFIX[args.mh_fit_variant]} ({len(ele_fit)} probes),"
                  f" applied as ratio to the {args.fr_variant} FR")
            fits = missing_hits_fits(ele_fit)
            fr_cor["electron"], mh_info = correct_electron_fr(fr_unc["electron"], fits, ss, zl_avg_mh(ele_zl))
    fr = FakeRates(fr_cor)

    # ---- 3. OS/SS ratio
    if args.ratio_region == args.region:
        ss_for_ratio = ss
    else:
        ss_for_ratio = ss_era.read(f"CR_SS{SUFFIX[args.ratio_region]}", SS_COLS, "data")
        ss_for_ratio = ss_for_ratio[ss_for_ratio["m4l_sscr"] > 70.0]
    ratio = os_ss_ratio(os_era, ss_for_ratio, args.ratio_region, args.zz_processes)

    # ---- 4. yield
    res = {}
    for shift_name, shift in (("nominal", 0.0), ("up", 1.0), ("dn", -1.0)):
        if len(ss):
            f3 = fr(ss["l3_pt_sscr"], ss["l3_isbarrel_sscr"], ss["l3_pdgid_sscr"], shift)
            f4 = fr(ss["l4_pt_sscr"], ss["l4_isbarrel_sscr"], ss["l4_pdgid_sscr"], shift)
            r = ss["final_state"].map(lambda k: ratio.get(k, {}).get("R", np.nan)).to_numpy(float)
            w = r * f3 * f4
        else:
            w = np.array([])
        if shift_name == "nominal":
            ss["zx_weight"] = w
        res[shift_name] = {fs: float(np.nansum(w[(ss["final_state"] == fs).to_numpy()])) if len(ss) else 0.0
                           for fs in FINAL_STATES}
    table = {}
    for fs in FINAL_STATES + ["4l"]:
        fss = FINAL_STATES if fs == "4l" else [fs]
        y = sum(res["nominal"][k] for k in fss)
        n_cr = int(ss["final_state"].isin(fss).sum()) if len(ss) else 0
        stat = y / np.sqrt(n_cr) if n_cr else 0.0
        su = sum(res["up"][k] for k in fss) - y
        sd = y - sum(res["dn"][k] for k in fss)
        comp = BKG_COMPOSITION_SYST * y
        table[fs] = {"zx": y, "n_cr": n_cr, "stat": stat, "syst_up": su, "syst_dn": sd, "syst_comp": comp,
                     "comb_up": float(np.sqrt(stat ** 2 + su ** 2 + comp ** 2)),
                     "comb_dn": float(np.sqrt(stat ** 2 + sd ** 2 + comp ** 2))}

    # ---- printout
    print("  OS/SS ratio (data):")
    print(f"    {'':6s} {'N_OS data':>10s} {'- ZZ MC':>9s} {'N_SS':>7s} {'R_OS/SS':>16s}")
    for fs in FINAL_STATES + ["4l"]:
        r = ratio[fs]
        extra = f"{r['N_OS_data']:10d} {r['N_OS_ZZ']:9.2f}" if fs != "4l" else f"{'':10s} {'':9s}"
        print(f"    {fs:6s} {extra} {r['N_SS']:7d} {r['R']:7.3f} +- {r['R_err']:5.3f}")
    print(f"  {'':6s} {'N_CR':>6s} | {'Z+X':>7s} {'stat':>6s} {'syst(FR)':>13s} {'comp30%':>8s} {'comb':>13s}")
    for fs in FINAL_STATES + ["4l"]:
        t = table[fs]
        print(f"  {fs:6s} {t['n_cr']:6d} | {t['zx']:7.2f} {t['stat']:6.2f} +{t['syst_up']:5.2f}/-{t['syst_dn']:5.2f} "
              f"{t['syst_comp']:8.2f} +{t['comb_up']:5.2f}/-{t['comb_dn']:5.2f}")

    # ---- save
    def frjson(m):
        return {"pt_edges": m["edges"].tolist(),
                **{REGIONS[b]: {"fake_rate": m["fr"][b].tolist(), "fake_rate_err": m["err"][b].tolist(),
                                "n_den": m["n_den"][b].tolist()} for b in (0, 1)}}

    tag = f"{args.region}_fr-{args.fr_variant}_ratio-{args.ratio_region}"
    if args.mh_fit_variant != args.fr_variant and not args.no_ele_correction:
        tag += f"_mhfit-{args.mh_fit_variant}"
    out_dir = Path(args.output) / year / tag
    out_dir.mkdir(parents=True, exist_ok=True)
    result = {
        "year": year, "method": "SS", "region": args.region, "fr_variant": args.fr_variant,
        "ratio_region": args.ratio_region, "electron_mh_correction": not args.no_ele_correction,
        "mh_fit_variant": args.mh_fit_variant,
        "wz_subtraction_muons": not args.no_wz_subtraction, "zz_processes_in_ratio": args.zz_processes,
        "os_ss_ratio": ratio, "table": table,
        "fake_rates": {"uncorrected": {k: frjson(v) for k, v in fr_unc.items()},
                       "applied": {k: frjson(v) for k, v in fr_cor.items()},
                       **({"muon_no_wz": frjson(fr_mu_nowz)} if fr_mu_nowz else {})},
        "missing_hits_correction": mh_info,
        "inputs": {"zl": str(zl.dir), "ss": str(ss_era.dir), "os": str(os_era.dir)},
    }
    with open(out_dir / "zx_ss_summary.json", "w") as f:
        json.dump(result, f, indent=2, default=lambda o: None if (isinstance(o, float) and not np.isfinite(o)) else float(o))
    ss.to_parquet(out_dir / "zx_ss_events.parquet", index=False)
    if not args.no_plots:
        make_plots(out_dir, year, args.fr_variant, fr_unc, fr_cor, mh_info, fr_mu_nowz)
    print(f"  saved to {out_dir}")
    return result


def print_table(results):
    print(f"\n{'=' * 112}\n  Z+X yield, SS method  (value +comb/-comb; comb = sqrt(stat^2 + syst_FR^2 + (0.3 Y)^2))\n{'=' * 112}")
    print(f"  {'era':14s}" + "".join(f"{fs:>20s}" for fs in FINAL_STATES + ["4l"]))
    for r in results:
        t = r["table"]
        print(f"  {r['year']:14s}" + "".join(f"{t[fs]['zx']:8.2f} +{t[fs]['comb_up']:4.2f}/-{t[fs]['comb_dn']:4.2f}"
                                             for fs in FINAL_STATES + ["4l"]))
    print("=" * 112)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("-y", "--year", nargs="+", required=True)
    p.add_argument("--region", default="inclusive", choices=list(SUFFIX), help="SS CR jet requirement")
    p.add_argument("--fr-variant", default=None, choices=list(SUFFIX), help="Z+l FR category (default: --region)")
    p.add_argument("--ratio-region", default=None, choices=list(SUFFIX),
                   help="jet category for R_OS/SS (default: --region; 'inclusive' = more statistics)")
    p.add_argument("--zz-processes", nargs="+", default=["qqToZZ"], help="MC subtracted from N_OS (reference: qqZZ)")
    p.add_argument("--zl-workflow", default="zplusl_ss_jet_pq")
    p.add_argument("--ss-workflow", default="zplusll_ss_jet")
    p.add_argument("--os-workflow", default="zplusll_os_jet")
    p.add_argument("--base", default=BASE)
    p.add_argument("--output", default=f"{BASE}/zx_background_ss")
    p.add_argument("--mh-fit-variant", default=None, choices=list(SUFFIX),
                   help="Z+l category for the FR-vs-missing-hits fits (default: --fr-variant; "
                        "'inclusive' = more statistics, applied as a ratio to the category FR)")
    p.add_argument("--no-ele-correction", action="store_true", help="skip the missing-hits electron FR correction")
    p.add_argument("--no-wz-subtraction", action="store_true", help="do not subtract WZ from the muon FR")
    p.add_argument("--no-plots", action="store_true")
    args = p.parse_args()
    args.fr_variant = args.fr_variant or args.region
    args.ratio_region = args.ratio_region or args.region
    args.mh_fit_variant = args.mh_fit_variant or args.fr_variant
    print_table([estimate_era(args, y) for y in args.year])


if __name__ == "__main__":
    main()
