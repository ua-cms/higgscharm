#!/usr/bin/env python3
"""
All fake-rate and Z+X plots of the OS and SS methods, for one or more eras.

Reads the outputs of run_postprocess.py (zplusl_os_full_debug), estimate_zx_background.py (OS) and
estimate_zx_ss.py (SS). It computes nothing new. Inputs that do not exist yet are reported and skipped.

Per era:
  FR_<flav>[_1jet|_cjet]_<era>.pdf      OS fake rate, as made by run_postprocess.py
  pt_<flav>[_1jet|_cjet]_<era>.pdf      OS probe pT, as made by run_postprocess.py
  FRcomp_<flav>_<era>.pdf               OS fake rate, jet categories overlaid
  FRSS_<flav>_<cat>_<era>.png           SS fake rate per category, as made by estimate_zx_ss.py
  FRSS_<flav>_<era>.pdf                 SS fake rate, jet categories overlaid
  MHfit_<cat>_<era>.png                 electron missing-hits fit, each category's own fit
  OSvsSS_<era>.pdf                      OS and SS yields per final state
Comparison of the eras (two or more eras given):
  FRera_<flav>.pdf                      OS fake rates
  ZXperlumi_eras.pdf                    4l Z+X yield per fb^-1, OS and SS

Usage (from the top folder of the repository, after `source setup.sh`):
    python3 scripts_plots/plot_zx.py -y 2022preEE 2022postEE 2024 --base $HC_OUT --output figures
"""
import argparse
import json
import os
import shutil
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import mplhep as hep
import numpy as np
import yaml

REPO = Path(__file__).resolve().parents[1]
FR_WORKFLOW = "zplusl_os_full_debug"
FLAVOURS = {"electron": "e", "muon": r"\mu"}
REGIONS = ("barrel", "endcap")
# category, suffix in the Z+l outputs, label, colour, marker
CATS = [("inclusive", "", "inclusive", "#1565C0", "o"),
        ("1jet", "_1jet", r"$\geq$1 jet", "#2E7D32", "s"),
        ("cjet", "_cjet", r"$\geq$1 c-jet", "#CC0000", "^")]
ERA_STYLES = [("#9E9E9E", "D"), ("#172642", "s"), ("#E65100", "o"), ("#1565C0", "^"), ("#2E7D32", "v")]
FINAL_STATES = {"4mu": r"$4\mu$", "4e": r"$4e$", "2e2mu": r"$2e2\mu$", "2mu2e": r"$2\mu2e$"}
# eras with enough c-jet electrons for the c-jet's own missing-hits fit; the others use the inclusive fit
CJET_OWN_FIT_ERAS = {"2024"}


class Inputs:
    """Paths and summaries under the base folder ($HC_OUT); a missing file gives None and one message"""

    def __init__(self, base, cjet_fit):
        self.base, self.cjet_fit = Path(base), cjet_fit
        self.reported = set()

    def exists(self, path):
        if path.is_file():
            return True
        if path not in self.reported:
            print(f"  missing, skipped: {path}")
            self.reported.add(path)
        return False

    def load(self, path):
        return json.loads(path.read_text()) if self.exists(path) else None

    def copy(self, src, dst):
        if self.exists(src):
            shutil.copy(src, dst)

    def zl_dir(self, era, flav, suf):
        return self.base / FR_WORKFLOW / era / f"{flav}{suf}"

    def ss_dir(self, era, cat, own_fit=False):
        tag = f"{cat}_fr-{cat}_ratio-{cat}"
        if cat == "cjet" and not own_fit:
            own_fit = era in CJET_OWN_FIT_ERAS if self.cjet_fit == "auto" else self.cjet_fit == "own"
            tag += "" if own_fit else "_mhfit-inclusive"
        return self.base / "zx_background_ss" / era / tag

    def os_fr(self, era, flav, suf):
        return self.load(self.zl_dir(era, flav, suf) / f"fake_rate_{flav}{suf}_{era}.json")

    def os_yields(self, era, cat):
        d = self.load(self.base / "zx_background" / era / f"{cat}_fr-{cat}" / "zx_summary.json")
        return d and d["table"]

    def ss(self, era, cat):
        return self.load(self.ss_dir(era, cat) / "zx_ss_summary.json")


# --------------------------------------------------------------------------- #
# helpers
# --------------------------------------------------------------------------- #
def header(ax_left, ax_right, text, fontsize=21):
    ax_left.text(0, 1.01, r"$\bf{CMS}$ $\it{Preliminary}$", transform=ax_left.transAxes,
                 ha="left", va="bottom", fontsize=fontsize)
    ax_right.text(1, 1.01, text, transform=ax_right.transAxes, ha="right", va="bottom", fontsize=fontsize)


def era_text(era, lumi):
    return f"{lumi[era]:.1f} fb$^{{-1}}$, {era} (13.6 TeV)"


def save(fig, path):
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)
    print(f"  {path}")


def draw_fr(ax, d, reg, shift, **style):
    """fake rate against pT; shift [GeV] separates overlaid points"""
    edges = np.array(d["pt_edges"])
    ax.errorbar(0.5 * (edges[1:] + edges[:-1]) + shift, d[reg]["fake_rate"],
                yerr=np.abs(d[reg]["fake_rate_err"]), capsize=3, **style)


def offsets(n, step):
    return (np.arange(n) - (n - 1) / 2) * step


# --------------------------------------------------------------------------- #
# plots of one era
# --------------------------------------------------------------------------- #
def copy_ready_plots(inp, era, out):
    for cat, suf, *_ in CATS:
        for flav in FLAVOURS:
            src = inp.zl_dir(era, flav, suf)
            inp.copy(src / f"{FR_WORKFLOW}_{flav}{suf}_FR_{era}.pdf", out / f"FR_{flav}{suf}_{era}.pdf")
            inp.copy(src / f"{FR_WORKFLOW}_{flav}{suf}_probe_lepton_pt_{era}.pdf", out / f"pt_{flav}{suf}_{era}.pdf")
            inp.copy(inp.ss_dir(era, cat) / "plots" / f"FR_SS_{flav}_{cat}_{era}.png",
                     out / f"FRSS_{flav}_{cat}_{era}.png")
        inp.copy(inp.ss_dir(era, cat, own_fit=True) / "plots" / f"FR_vs_missing_hits_{cat}_{era}.png",
                 out / f"MHfit_{cat}_{era}.png")


def plot_fr_categories(inp, era, lumi, out, method):
    """OS (data - WZ) or SS (applied) fake rates with the jet categories overlaid"""
    for flav, sym in FLAVOURS.items():
        curves = []
        for (cat, suf, lab, col, mk), shift in zip(CATS, offsets(3, 1.1 if (method, flav) == ("SS", "muon") else 0.6)):
            style = dict(color=col, fmt=mk, ms=8)
            if method == "OS":
                if d := inp.os_fr(era, flav, suf):
                    curves.append((d, shift, dict(style, label=lab)))
            elif s := inp.ss(era, cat):
                fr = s["fake_rates"]
                curves.append((fr["applied"][flav], shift,
                               dict(style, label=lab + (r" (data$-$WZ)" if flav == "muon" else ""))))
                if flav == "muon" and "muon_no_wz" in fr:
                    curves.append((fr["muon_no_wz"], shift + 0.45,
                                   dict(style, mfc="none", alpha=0.6, label=f"{lab} (data)")))
        if not curves:
            continue
        fig, axes = plt.subplots(1, 2, figsize=(16, 7), sharey=True)
        for ax, reg in zip(axes, REGIONS):
            for d, shift, style in curves:
                draw_fr(ax, d, reg, shift, **style)
            ax.set_xlabel(rf"$p_T({sym})$ [GeV]")
            ax.set_xlim(5, 80)
            ax.text(0.04, 0.93, reg, transform=ax.transAxes, fontsize=20)
            ax.grid(alpha=0.3)
        axes[0].set_ylabel("Fake rate (data $-$ WZ)" if method == "OS" else
                           "SS fake rate" + (" (MH-corrected)" if flav == "electron" else ""))
        axes[0].set_ylim(0, 1.35 * axes[0].get_ylim()[1])
        many = len(curves) > 3
        axes[1].legend(loc="upper right", fontsize=13 if many else 17, ncol=2 if many else 1)
        header(axes[0], axes[1], era_text(era, lumi))
        save(fig, out / f"{'FRcomp' if method == 'OS' else 'FRSS'}_{flav}_{era}.pdf")


def plot_os_vs_ss(inp, era, lumi, out):
    tables = {cat: (inp.os_yields(era, cat), (inp.ss(era, cat) or {}).get("table")) for cat, *_ in CATS}
    if not any(t for pair in tables.values() for t in pair):
        return
    x = np.arange(len(FINAL_STATES))
    fig, axes = plt.subplots(1, 3, figsize=(24, 8))
    for ax, (cat, _, lab, col, _) in zip(axes, CATS):
        top = 0
        for t, dx, (dn, up), mk, c, name in zip(tables[cat], (-0.12, 0.12), (("comb", "comb"), ("comb_dn", "comb_up")),
                                                "os", ("#172642", "#E65100"), ("OS method", "SS method")):
            if t is None:
                continue
            y, lo, hi = (np.array([t[k][v] for k in FINAL_STATES]) for v in ("zx", dn, up))
            ax.errorbar(x + dx, y, yerr=[lo, hi], fmt=mk, color=c, ms=9, capsize=4, label=name)
            top = max(top, (y + hi).max())
        ax.set_xticks(x, list(FINAL_STATES.values()))
        ax.set_xlim(-0.5, len(x) - 0.5)
        ax.set_ylim(0, 1.45 * top or 1)
        ax.text(0.96, 0.93, lab, color=col, fontsize=24, ha="right", transform=ax.transAxes)
        ax.grid(alpha=0.3, axis="y")
    axes[0].set_ylabel("Z+X yield (events)")
    if axes[0].get_legend_handles_labels()[0]:
        axes[0].legend(loc="upper left", bbox_to_anchor=(0, 0.9), fontsize=17)
    header(axes[0], axes[2], era_text(era, lumi))
    save(fig, out / f"OSvsSS_{era}.pdf")


# --------------------------------------------------------------------------- #
# comparison of the eras
# --------------------------------------------------------------------------- #
def plot_fr_eras(inp, eras, out):
    for flav, sym in FLAVOURS.items():
        fig, axes = plt.subplots(3, 2, figsize=(16, 17), sharex=True)
        for row, (_, suf, lab, *_) in zip(axes, CATS):
            for ax, reg in zip(row, REGIONS):
                for era, shift, (col, mk) in zip(eras, offsets(len(eras), 0.6), ERA_STYLES):
                    if d := inp.os_fr(era, flav, suf):
                        draw_fr(ax, d, reg, shift, fmt=mk, color=col, label=era, ms=7)
                ax.set_xlim(5, 80)
                ax.set_ylim(0, 1.4 * ax.get_ylim()[1])
                ax.text(0.04, 0.88, f"{lab}, {reg}", transform=ax.transAxes, fontsize=18)
                ax.grid(alpha=0.3)
            row[0].set_ylabel("FR (data $-$ WZ)", fontsize=18)
        for ax in axes[-1]:
            ax.set_xlabel(rf"$p_T({sym})$ [GeV]")
        if axes[0][1].get_legend_handles_labels()[0]:
            axes[0][1].legend(loc="upper right", fontsize=15)
        header(axes[0][0], axes[0][1], "13.6 TeV", fontsize=18)
        save(fig, out / f"FRera_{flav}.pdf")


def plot_yield_per_lumi(inp, eras, lumi, out):
    fig, axes = plt.subplots(1, 3, figsize=(24, 7.5), sharey=True)
    for ax, (cat, _, lab, col, _) in zip(axes, CATS):
        for era, dx, (ecol, mk) in zip(eras, offsets(len(eras), 0.15), ERA_STYLES):
            tables = (inp.os_yields(era, cat), (inp.ss(era, cat) or {}).get("table"))
            for x0, t, dn, up in zip((0, 1), tables, ("comb", "comb_dn"), ("comb", "comb_up")):
                if t is not None:
                    y, lo, hi = (t["4l"][k] / lumi[era] for k in ("zx", dn, up))
                    ax.errorbar(x0 + dx, y, yerr=[[lo], [hi]], fmt=mk, color=ecol, ms=10, capsize=4)
            ax.errorbar([], [], yerr=[], fmt=mk, color=ecol, ms=10, capsize=4, label=era)
        ax.set_xticks([0, 1], ["OS", "SS"])
        ax.set_xlim(-0.5, 1.5)
        ax.text(0.96, 0.93, lab, color=col, fontsize=24, ha="right", transform=ax.transAxes)
        ax.grid(alpha=0.3, axis="y")
    axes[0].set_ylabel(r"Z+X ($4\ell$) / $\mathcal{L}$  [events / fb$^{-1}$]")
    axes[0].set_ylim(0, 1.5 * axes[0].get_ylim()[1])
    axes[0].legend(loc="upper left", bbox_to_anchor=(0, 0.9), fontsize=17)
    header(axes[0], axes[2], "13.6 TeV")
    save(fig, out / "ZXperlumi_eras.pdf")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("-y", "--year", nargs="+", required=True, help="one or more eras, e.g. 2022preEE 2022postEE 2024")
    p.add_argument("--base", default=os.environ.get("HC_OUT"), help="folder with the outputs (default: $HC_OUT)")
    p.add_argument("--output", default="figures", help="folder for the plots (default: figures)")
    p.add_argument("--cjet-fit", default="auto", choices=["auto", "own", "inclusive"],
                   help="which SS c-jet result to plot: with its own missing-hits fit or the inclusive one "
                        f"(auto: own for {', '.join(sorted(CJET_OWN_FIT_ERAS))}, inclusive otherwise)")
    args = p.parse_args()
    if not args.base:
        p.error("set $HC_OUT or give --base")
    if len(args.year) > len(ERA_STYLES):
        p.error(f"at most {len(ERA_STYLES)} eras")
    with open(REPO / "analysis" / "postprocess" / "luminosity.yaml") as f:
        lumi = {str(era): value / 1000 for era, value in yaml.safe_load(f).items()}   # fb^-1
    if unknown := [era for era in args.year if era not in lumi]:
        p.error(f"no luminosity for {unknown}")

    hep.style.use("CMS")
    out = Path(args.output)
    out.mkdir(parents=True, exist_ok=True)
    inp = Inputs(args.base, args.cjet_fit)
    for era in args.year:
        print(f"== {era}")
        copy_ready_plots(inp, era, out)
        plot_fr_categories(inp, era, lumi, out, "OS")
        plot_fr_categories(inp, era, lumi, out, "SS")
        plot_os_vs_ss(inp, era, lumi, out)
    if len(args.year) > 1:
        print("== comparison of the eras")
        plot_fr_eras(inp, args.year, out)
        plot_yield_per_lumi(inp, args.year, lumi, out)


if __name__ == "__main__":
    main()
