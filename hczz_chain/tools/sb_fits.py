#!/usr/bin/env python3
"""2026-11-19: fits with the m4l sidebands (hczz_chain/sb.sh fits), run in the CMSSW combine environment.

1. Split the sideband card (one channel, K score categories x m' bins) into SB_low (m4l 70-105) and SB_high (160-180),
   each with an Asimov data_obs (sum of the nominal templates) and the observed sideband data (data_obs_sb.json).
2. Cross-check (all blind, ZZ theory priors kept): AsymptoticLimits of SR, SR+SB_low, SR+SB_high, SR+SB_low+SB_high
   (nuisances shared by name, autoMCStats per channel).
3. Felix-style (thesis section 4.5.3): background-only fit (FitDiagnostics, r = 0) to the OBSERVED sideband data, then
   the SR blind limit with the background nuisances (those acting on qqZZ/ggZZ/ZX in the sideband card and present in
   the SR card) frozen at the sideband best fit (F1); F0 freezes the same nuisances at 0 (removes their uncertainty only).
Outputs in --out: cards, limits.txt, sb_fit_pulls.txt, sb_yields.txt.
"""
import argparse, json, os, re, shutil, subprocess, sys
import ROOT

ROOT.gROOT.SetBatch(True)
ap = argparse.ArgumentParser()
ap.add_argument("--sr", required=True, help="nominal SR card dir (datacard_mva_with_zx.txt)")
ap.add_argument("--sb", required=True, help="sideband card dir (datacard, histograms, layout.txt, data_obs_sb.json)")
ap.add_argument("--out", required=True)
ap.add_argument("--split", type=float, default=105.0, help="m' boundary between SB_low and SB_high")
a = ap.parse_args()
os.makedirs(a.out, exist_ok=True)
CARD = "datacard_mva_with_zx.txt"
OPT = "-m 120 --rAbsAcc 0.00001 --rRelAcc 0.00001"
BKG = ("qqZZ", "ggZZ", "ZX")


def run(cmd, log):
    with open(os.path.join(a.out, log), "w") as f:
        rc = subprocess.call(cmd, shell=True, cwd=a.out, stdout=f, stderr=subprocess.STDOUT)
    if rc:
        sys.exit(f"FAILED ({rc}): {cmd}  -> {a.out}/{log}")


def parse_card(path):
    lines = open(path).read().splitlines()
    pl = [l.split() for l in lines if l.startswith("process")]
    procs = pl[0][1:]
    rows = {}
    for l in lines:
        t = l.split()
        if len(t) >= 2 + len(procs) and t[1] in ("lnN", "shape", "shape?", "lnU", "shapeN"):
            rows[t[0]] = dict(zip(procs, t[2:2 + len(procs)]))
    return lines, procs, rows


# --- 1. split the sideband card ---
lay = open(os.path.join(a.sb, "layout.txt")).read().split()
sc = lay[lay.index("--unroll-score-cats") + 1].split(","); K = len(sc) - 1
U = [float(x) for x in lay[lay.index("bin-edges") + 1].split(",")]
me = [float(x) for x in lay[lay.index("edges") + 1].split(",")]; M0, M1 = me[0], me[-1]
part = []
for i in range(len(U) - 1):
    c = 0.5 * (U[i] + U[i + 1]) * K; j = int(c)
    part.append("low" if M0 + (c - j) * (M1 - M0) < a.split else "high")
data = json.load(open(os.path.join(a.sb, "data_obs_sb.json")))
assert len(data["counts"]) == len(U) - 1 and all(abs(x - y) < 1e-7 for x, y in zip(data["edges"], U)), "data binning != card"

lines, procs, rows = parse_card(os.path.join(a.sb, CARD))
fin = ROOT.TFile.Open(os.path.join(a.sb, "histograms_mva_with_zx.root"))
names = [k.GetName() for k in fin.GetListOfKeys()]
yields = {}
for p in ("low", "high"):
    idx = [i for i, x in enumerate(part) if x == p]
    fo = ROOT.TFile.Open(os.path.join(a.out, f"sb_{p}.root"), "RECREATE")
    nom = {}
    zneg = [k for k, i in enumerate(idx) if fin.Get("h_ZX").GetBinContent(i + 1) < 0]   # negative Z+X bins (2P2F-dominated): floored
    if zneg:                                                                           # to 0 in nominal + templates (no effect in the SR)
        print(f"SB_{p}: Z+X negative in bins {zneg} -> 0")
    for n in names:
        h = fin.Get(n)
        if not isinstance(h, ROOT.TH1) or n in ("h_data_obs",):
            continue
        g = ROOT.TH1D(n, n, len(idx), 0, len(idx))
        for k, i in enumerate(idx):
            v = 0.0 if (k in zneg and (n == "h_ZX" or n.startswith("h_ZX_"))) else h.GetBinContent(i + 1)
            g.SetBinContent(k + 1, v); g.SetBinError(k + 1, h.GetBinError(i + 1))
        g.Write()
        if n[2:] in procs:
            nom[n[2:]] = g.Integral()
    asim = ROOT.TH1D("h_data_obs", "h_data_obs", len(idx), 0, len(idx))
    obs = ROOT.TH1D("h_data_obs_real", "h_data_obs_real", len(idx), 0, len(idx))
    for k, i in enumerate(idx):
        asim.SetBinContent(k + 1, sum(0.0 if (q == "ZX" and k in zneg) else fin.Get(f"h_{q}").GetBinContent(i + 1) for q in procs))
        obs.SetBinContent(k + 1, data["counts"][i])
    asim.Write(); obs.Write()
    yields[p] = {"procs": nom, "pred": asim.Integral(), "data": obs.Integral(), "nbins": len(idx)}
    fo.Close()   # deletes the histograms owned by the file
    for kind, dname in (("asimov", "h_data_obs"), ("data", "h_data_obs_real")):
        out = []
        for l in lines:
            if l.startswith("shapes"):
                out.append(f"shapes * * sb_{p}.root h_$PROCESS h_$PROCESS_$SYSTEMATIC")
                out.append(f"shapes data_obs * sb_{p}.root {dname}")
            elif l.startswith("rate"):
                out.append("rate        " + " ".join(f"{nom.get(q, 0.0):<15.6f}" for q in procs))
            else:
                out.append(l)
        open(os.path.join(a.out, f"sb_{p}_{kind}.txt"), "w").write("\n".join(out) + "\n")
fin.Close()
shutil.copy(os.path.join(a.sr, CARD), os.path.join(a.out, "sr.txt"))
shutil.copy(os.path.join(a.sr, "histograms_mva_with_zx.root"), os.path.join(a.out, "histograms_mva_with_zx.root"))
with open(os.path.join(a.out, "sb_yields.txt"), "w") as f:
    for p, y in yields.items():
        f.write(f"SB_{p}: {y['nbins']} bins, prediction {y['pred']:.2f}, data {y['data']:.0f}, "
                + ", ".join(f"{q} {v:.3f}" for q, v in y["procs"].items()) + "\n")
print(open(os.path.join(a.out, "sb_yields.txt")).read())

# --- 2. simultaneous blind limits ---
LIM = os.path.join(a.out, "limits.txt")


def limit(card, name, extra=""):
    run(f"text2workspace.py {card} -o ws_{name}.root", f"t2w_{name}.log")
    run(f"combine -M AsymptoticLimits {OPT} --run blind ws_{name}.root -n {name} {extra}", f"limit_{name}.log")
    exp = [l for l in open(os.path.join(a.out, f"limit_{name}.log")) if "Expected 50.0%" in l]
    with open(LIM, "a") as f:
        f.write(f"{name}: {exp[-1].strip() if exp else 'FAILED'}\n")
    print(f"{name}: {exp[-1].strip() if exp else 'FAILED'}", flush=True)


combos = {"sr_sbl": "sr=sr.txt sbl=sb_low_asimov.txt", "sr_sbh": "sr=sr.txt sbh=sb_high_asimov.txt",
          "sr_sbl_sbh": "sr=sr.txt sbl=sb_low_asimov.txt sbh=sb_high_asimov.txt"}
open(LIM, "a").write(f"# {os.popen('date').read().strip()}  SR {a.sr}\n")
limit("sr.txt", "sr")
for n, c in combos.items():
    run(f"combineCards.py {c} > {n}.txt", f"cc_{n}.log")
    limit(f"{n}.txt", n)

# --- 3. Felix-style: B-only fit to the observed sideband data, freeze the background nuisances in the SR limit ---
run("combineCards.py sbl=sb_low_data.txt sbh=sb_high_data.txt > sb_data.txt", "cc_sb_data.log")
run("text2workspace.py sb_data.txt -o ws_sb_data.root", "t2w_sb_data.log")
run("combine -M FitDiagnostics ws_sb_data.root -m 120 -n _sbdata --skipSBFit --saveShapes --saveWithUncertainties "
    "--cminDefaultMinimizerStrategy 0", "fit_sb_data.log")
fd = ROOT.TFile.Open(os.path.join(a.out, "fitDiagnostics_sbdata.root"))
fb = fd.Get("fit_b")
if not fb or fb.status() != 0:
    print(f"WARNING: fit_b status {fb.status() if fb else 'missing'}")
pars = {p.GetName(): (p.getVal(), p.getError()) for p in fb.floatParsFinal()}
_, _, sr_rows = parse_card(os.path.join(a.out, "sr.txt"))
_, sb_procs, sb_rows = parse_card(os.path.join(a.out, "sb_low_data.txt"))
bkg_np = sorted(n for n, r in sb_rows.items() if n in sr_rows and n in pars and any(r.get(q, "-") not in ("-", "0") for q in BKG))
with open(os.path.join(a.out, "sb_fit_pulls.txt"), "w") as f:
    f.write(f"# B-only fit to the observed sideband data (fit_b status {fb.status()}, minNll {fb.minNll():.3f}); "
            f"* = frozen in F0/F1 ({len(bkg_np)})\n")
    for n, (v, e) in sorted(pars.items(), key=lambda x: -abs(x[1][0])):
        if n.startswith("prop_bin"):
            continue
        f.write(f"{'*' if n in bkg_np else ' '} {n:<45} {v:+.3f} +- {e:.3f}\n")
fz = ",".join(bkg_np)
limit("sr.txt", "F0_frozen0", f"--freezeParameters {fz}")
limit("sr.txt", "F1_felix", f"--setParameters {','.join(f'{n}={pars[n][0]:.6f}' for n in bkg_np)} --freezeParameters {fz}")
print(open(LIM).read())
