#!/usr/bin/env python3
"""2026-11-20: 2022/23 + 2024 combination with the m4l sidebands (hczz_chain/sb.sh combo), CMSSW combine environment.

Inputs are the fits dirs of sb_fits.py (sr.txt, sb_{low,high}_{asimov,data}.txt + shapes) of both periods. The 2024 cards
are copied through decorrelate_2024.py (experimental nuisances suffixed _2024, as run.sh combo). Then, all blind:
  comb_sr      SR 2022/23 + SR 2024 (= run.sh combo kappa, 234.5 on 2026-11-20)
  comb_sr_sb   + the four sideband channels (ZZ theory priors kept)
  F0 / F1      Felix-style on the combination: B-only fit to the observed sideband data of both periods, the background
               nuisances (acting on qqZZ/ggZZ/ZX in a sideband card, present in the SR cards) frozen at 0 / at the best fit
Outputs in --out: limits.txt, sb_fit_pulls.txt.
"""
import argparse, os, shutil, subprocess, sys
import ROOT

ROOT.gROOT.SetBatch(True)
ap = argparse.ArgumentParser()
ap.add_argument("--f2223", required=True); ap.add_argument("--f2024", required=True)
ap.add_argument("--decorrelate", required=True); ap.add_argument("--out", required=True)
a = ap.parse_args()
os.makedirs(a.out, exist_ok=True)
OPT = "-m 120 --rAbsAcc 0.00001 --rRelAcc 0.00001"
BKG = ("qqZZ", "ggZZ", "ZX")
CARDS = ["sr.txt", "sb_low_asimov.txt", "sb_high_asimov.txt", "sb_low_data.txt", "sb_high_data.txt"]
LIM = os.path.join(a.out, "limits.txt")


def run(cmd, log):
    with open(os.path.join(a.out, log), "w") as f:
        rc = subprocess.call(cmd, shell=True, cwd=a.out, stdout=f, stderr=subprocess.STDOUT)
    if rc:
        sys.exit(f"FAILED ({rc}): {cmd}  -> {a.out}/{log}")


def rows(path):
    lines = open(path).read().splitlines()
    procs = [l.split() for l in lines if l.startswith("process")][0][1:]
    out = {}
    for l in lines:
        t = l.split()
        if len(t) >= 2 + len(procs) and t[1] in ("lnN", "shape", "shape?", "lnU", "shapeN"):
            out[t[0]] = list(zip(procs, t[2:2 + len(procs)]))   # list: process names repeat across channels
    return out


def limit(card, name, extra=""):
    run(f"text2workspace.py {card} -o ws_{name}.root", f"t2w_{name}.log")
    run(f"combine -M AsymptoticLimits {OPT} --run blind ws_{name}.root -n {name} {extra}", f"limit_{name}.log")
    exp = [l for l in open(os.path.join(a.out, f"limit_{name}.log")) if "Expected 50.0%" in l]
    with open(LIM, "a") as f:
        f.write(f"{name}: {exp[-1].strip() if exp else 'FAILED'}\n")
    print(f"{name}: {exp[-1].strip() if exp else 'FAILED'}", flush=True)


# --- inputs: 2022/23 as is, 2024 decorrelated ---
y23, y24 = os.path.join(a.out, "y2223"), os.path.join(a.out, "y2024")
if os.path.isdir(y23):
    shutil.rmtree(y23)
shutil.copytree(a.f2223, y23, ignore=shutil.ignore_patterns("ws_*", "higgsCombine*", "fitDiagnostics*", "*.log"))
for c in CARDS:
    subprocess.check_call([sys.executable, a.decorrelate, a.f2024, c, y24], stdout=subprocess.DEVNULL)
open(LIM, "a").write(f"# {os.popen('date').read().strip()}  2022/23 {a.f2223}  2024 {a.f2024}\n")

SR = "y2223=y2223/sr.txt y2024=y2024/sr.txt"
SBA = " ".join(f"{y}_{p}=y{y[1:]}/sb_{p}_asimov.txt" for y in ("y2223", "y2024") for p in ("low", "high"))
SBD = " ".join(f"{y}_{p}=y{y[1:]}/sb_{p}_data.txt" for y in ("y2223", "y2024") for p in ("low", "high"))
run(f"combineCards.py {SR} > comb_sr.txt", "cc_sr.log")
run(f"combineCards.py {SR} {SBA} > comb_sr_sb.txt", "cc_sr_sb.log")
limit("comb_sr.txt", "comb_sr")
limit("comb_sr_sb.txt", "comb_sr_sb")

# --- Felix-style on the combination ---
run(f"combineCards.py {SBD} > comb_sb_data.txt", "cc_sb_data.log")
run("text2workspace.py comb_sb_data.txt -o ws_sb_data.root", "t2w_sb_data.log")
run("combine -M FitDiagnostics ws_sb_data.root -m 120 -n _sbdata --skipSBFit --cminDefaultMinimizerStrategy 0", "fit_sb_data.log")
fd = ROOT.TFile.Open(os.path.join(a.out, "fitDiagnostics_sbdata.root"))
fb = fd.Get("fit_b")
pars = {p.GetName(): (p.getVal(), p.getError()) for p in fb.floatParsFinal()}
sr_np = set(rows(os.path.join(a.out, "comb_sr.txt")))
sb_rows = rows(os.path.join(a.out, "comb_sb_data.txt"))
bkg_np = sorted(n for n, r in sb_rows.items() if n in sr_np and n in pars and any(v not in ("-", "0") for k, v in r if k in BKG))
with open(os.path.join(a.out, "sb_fit_pulls.txt"), "w") as f:
    f.write(f"# B-only fit to the observed sideband data 2022/23 + 2024 (fit_b status {fb.status()}); * = frozen in F0/F1 ({len(bkg_np)})\n")
    for n, (v, e) in sorted(pars.items(), key=lambda x: -abs(x[1][0])):
        if not n.startswith("prop_bin"):
            f.write(f"{'*' if n in bkg_np else ' '} {n:<45} {v:+.3f} +- {e:.3f}\n")
fz = ",".join(bkg_np)
limit("comb_sr.txt", "comb_F0_frozen0", f"--freezeParameters {fz}")
limit("comb_sr.txt", "comb_F1_felix", f"--setParameters {','.join(f'{n}={pars[n][0]:.6f}' for n in bkg_np)} --freezeParameters {fz}")
print(open(LIM).read())
