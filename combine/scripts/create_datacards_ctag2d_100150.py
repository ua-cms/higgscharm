#!/usr/bin/env python3
"""
Create combine histograms and datacards for H+c → ZZ → 4l -- ctag2d COMPARISON VARIANT.

Byte-identical to create_datacards.py except: (1) the c-tag systematics block swaps the
1D fixed-WP CMS_ctag_b/CMS_ctag_c nuisances for the single CMS_ctag2d nuisance (2D
pseudo-continuous SF, analysis/corrections/ctag2d.py) -- this variant is meant to be run
against parquets produced by the hplusc_mva_4class_ctag2d workflow (event_weights.ctagging_2d:
true), NOT the production hplusc_mva_4class workflow, which never writes a weight_CMS_ctag2d_*
column. (2) default --scored-dir/--sumw-dir/--output point at the ctag2d workflow's own
output tree so this never collides with or reads production data. See README_HcZZ.md "Open
items" and second-brain memory hczz_pnet_ctag_sf_migration. Created 2026-08-14; do not promote
by renaming over create_datacards.py -- keep both while comparing.

Canonical copy as of 2026-08-17: this file, under Higgscharmnew/higgscharm/combine/scripts/ (part of
the consolidated ctag2d pipeline -- see ../README.md and ../run_pipeline.sh for the
one-command build+combine flow). The original b-hive_ttcc/combine/create_datacards_ctag2d.py
is now a historical snapshot predating the --merge-bin-ranges/--skip-zx options below;
edit THIS copy going forward.

2026-08-17 additions (see outputs/combine_run3_90160_ctag2d_negbin_rebinning/README.md for
the full investigation these came from):
  --merge-bin-ranges  "surgical rebin" -- merges specific sparse low-score quantile bins
                       into wide bins post-hoc, fixing the negative-bin issue found in
                       Signal's templates at zero measured sensitivity cost. Empirically
                       tuned for the current data; re-diagnose (see
                       outputs/.../scripts/01-05) if the underlying parquets change enough
                       to shift the quantile edges.
  --skip-zx            excludes Z+X entirely (no process/row), writes datacard_no_zx.txt.
  Both default OFF (unchanged original 20-bin, with-ZX behavior) for backward compatibility.
  Recommended production settings, per the 2026-08-16 investigation:
  --merge-bin-ranges "2-4,7-10" --skip-zx  (r=309.5, 0/46 negative-bin histograms).

Original docstring follows unchanged:

5 processes: qqZZ, ggZZ, Signal (H+c), Other_Higgs, ZX (reducible background)
Discriminant: mva_score_Signal (4-class MLP output, P(H+c))
Mass window: [90, 160] GeV

Normalization strategy
  MC: xs × lumi × (window_weight / sumw_generated), where sumw_generated is the
      true pre-selection sum of genWeight for the full processed MC sample
      (read from the sumw/*.json sidecars written by the coffea processor),
      NOT the post-selection weight sum of the scored parquets. Using the
      post-selection sum as the denominator would silently divide out the
      baseline analysis selection efficiency (>=1 ZZ candidate, >=1 c-jet),
      which differs a lot between signal and background.
  ZX: sum of zx_weight from 3P1F + 2P2F parquets (already in mass window)

Using the TEST set only (via test filelist) avoids overtraining bias in shapes.
The scored parquets provide mva_score_Signal; normalization uses xs × lumi scaling.
"""

import os
import re
import glob
import argparse
import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import uproot
import hist
from collections import defaultdict
import eos_io as E   # server-side EOS listings, xrootd read fallback


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

ERAS = ["2022preEE", "2022postEE", "2023preBPix", "2023postBPix"]

LUMINOSITY_PB = {
    "2022preEE":    7980.4,
    "2022postEE":  26671.7,
    "2023preBPix": 18062.7,   # 2026-11-25 brilcalc normtag_PHYSICS, Run2023C only (was 17794.0, pre-recalibration), = analysis/postprocess/luminosity.yaml
    "2023postBPix": 9693.1,   # 2026-11-25 brilcalc normtag_PHYSICS (was 9450.0)
}
TOTAL_LUMI_PB = sum(LUMINOSITY_PB.values())  # 62407.9 pb^-1 (61896.1 before 2026-11-25)

# Cross-sections (pb)
PROCESS_XS_PB = {
    "Signal":      2.6381e-05,
    "ggZZ":        3 * 0.003 + 3 * 0.006,
    "qqZZ":        1.39,
    "Other_Higgs": (
        0.01434 + 0.00112 + 0.0007062 + 0.000156 + 0.000244   # 11-04: ZH, ttH = CJLST (yamls)
        + 0.0004383 + 0.000144 + 0.000173
    ),
}
# gg->ZZ is generated at LO (GluGluToContinto2Z*_mcfm701-pythia8, loop-induced
# MCFM701 sample) -- the physical yield needs the NNLO/LO k-factor CMS applies
# to this process (HNNLO-computed, ~2.0-2.6 depending on m(ZZ), ~2.27 at
# m(ZZ)=125 GeV, per CMS-PAS-HIG-19-001 and related H->ZZ->4l convention).
# Found missing 2026-09-13 (physicsdays_systematics.pdf audit, slides 9-10
# "higher-order reweighting"): the "kfactor_ggZZ" 1.10 lnN below is the
# UNCERTAINTY on this k-factor's determination (HIG-24-013 Table 15,
# "gg->ZZ k-factor 10%"), not the k-factor itself -- it was never applied as a
# central-value correction anywhere in the pipeline. See
# hczz_physicsdays_systematics_audit memory for the full investigation.
GGZZ_KFACTOR = 2.27
# 2026-11-03: productions with `zz_kfactors` (workflows *_lepsf_*) carry the m(ZZ)-dependent gg->ZZ NNLO k-factor
# (and qq->ZZ NNLO/NLO) in weight_nominal (analysis/corrections/zz_kfactor.py) -> HCZZ_ZZ_KFACTOR_WEIGHTS=1: no flat
# factor here, and the 10% kfactor_ggZZ lnN is replaced by the computed shape variations kfactor_ggZZ_<source>.
ZZ_KFACTOR_WEIGHTS = os.environ.get("HCZZ_ZZ_KFACTOR_WEIGHTS") == "1"
if ZZ_KFACTOR_WEIGHTS:
    GGZZ_KFACTOR = 1.0

EXPECTED_YIELDS = {p: xs * TOTAL_LUMI_PB for p, xs in PROCESS_XS_PB.items()}
EXPECTED_YIELDS["ggZZ"] *= GGZZ_KFACTOR

# ---------------------------------------------------------------------------
# Per-(dataset, era) normalisation (2026-09-25).
#
# Until 2026-09-24 every event of a process was scaled by ONE factor,
# EXPECTED_YIELDS[proc] / (sumw summed over all samples AND eras of proc).
# That is only right if each (sample, era) was generated with sumw
# proportional to xs * lumi_era, which is not the case: ggZZ 4e/4mu
# (0.003 pb) have ~2x the sumw of 2e2mu (0.006 pb), and Other_Higgs pooled
# ggH/VBF/VH/ttH + private H+b with one summed xs (ttH came out ~25x too
# small, ggH 0.4-3x off per era; ggZZ SR yield 6.68 -> 4.90 per dataset).
# Now each event gets xs_group * lumi_era / sumw(era, group), where a group
# is one official dataset (xs from analysis/filesets/<era>_nanov12.yaml) or
# one private process (xs below), with all its partitions/versions pooled
# within the era. EXPECTED_YIELDS above is kept only for older scripts.
# ---------------------------------------------------------------------------
FILESET_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), "analysis", "filesets")  # this repository (MC xsec identical to the Higgscharmnew copy, checked 2026-11-16)
# Private samples, not in the fileset yamls. H+c: PROCESS_XS_PB["Signal"];
# H+b: the last term of PROCESS_XS_PB["Other_Higgs"] (the 0.000144 term there
# is bbH_Hto2Zto4L, whose sample is not in the scored production).
PRIVATE_XS_PB = {"HplusC": 2.6381e-05, "HplusB": 0.000173}
_FILESET_CACHE = {}


# 2026-10-25: 2024 is NanoAOD v15 (2024_nanov15.yaml); every other era keeps <era>_nanov12.yaml
FILESET_YAML = {"2024": "2024_nanov15.yaml"}


def _fileset_config(era):
    if era not in _FILESET_CACHE:
        import yaml
        with open(os.path.join(FILESET_DIR, FILESET_YAML.get(era, f"{era}_nanov12.yaml"))) as fh:
            _FILESET_CACHE[era] = yaml.safe_load(fh)
    return _FILESET_CACHE[era]


def norm_group(sample_name):
    """Normalisation group of a sample directory / sumw partition name."""
    proc = get_process_from_path(sample_name)
    if proc is None:
        return None
    base = re.sub(r"_\d+$", "", sample_name)  # drop the condor partition suffix
    if proc == "Signal":                      # HPlusCharm*, SomeSMSignal
        return "HplusC"
    if "HPlusBottom" in base or base.endswith("HB"):   # HPlusBottom*, <era>HB
        return "HplusB"
    return base                               # official dataset name


def group_xs_pb(era, group):
    if group in PRIVATE_XS_PB:
        return PRIVATE_XS_PB[group]
    cfg = _fileset_config(era)
    if group not in cfg or "xsec" not in cfg[group]:
        raise KeyError(f"no xsec for {group} in {FILESET_YAML.get(era, f'{era}_nanov12.yaml')}")
    xs = float(cfg[group]["xsec"])
    if get_process_from_path(group) == "ggZZ":
        xs *= GGZZ_KFACTOR
    return xs


def event_scale(era, sample_name, sumw_by_group):
    """xs * lumi_era / sumw(era, group) for every event of this sample."""
    g = norm_group(sample_name)
    sw = sumw_by_group.get((era, g), 0.0)
    if sw <= 0:
        raise RuntimeError(f"no sumw for ({era}, {g}) [sample {sample_name}]")
    return group_xs_pb(era, g) * LUMINOSITY_PB[era] / sw

CLASS_NAMES = ["qqZZ", "ggZZ", "Signal", "Other_Higgs"]

# Sample name (substring) → process name
PROCESS_MAPPING = {
    "SomeSMSignal":                 "Signal",
    "HPlusCharm":                   "Signal",
    "ZZto4L":                       "qqZZ",
    "GluGlutoContinto2Zto4E":       "ggZZ",
    "GluGlutoContinto2Zto4Mu":      "ggZZ",
    "GluGlutoContinto2Zto4Tau":     "ggZZ",
    "GluGluToContinto2Zto2E2Mu":    "ggZZ",
    "GluGluToContinto2Zto2E2Tau":   "ggZZ",
    "GluGluToContinto2Zto2Mu2Tau":  "ggZZ",
    "GluGlu2Zto":                   "ggZZ",   # 2024 v15 names (GluGlu2Zto4Mu, ...), 2026-10-25
    "GluGluHtoZZto4L":              "Other_Higgs",
    "VBFHto2Zto4L":                 "Other_Higgs",
    "WminusH_Hto2Zto4L":           "Other_Higgs",
    "WplusH_Hto2Zto4L":            "Other_Higgs",
    "ZHto2Zto4L":                   "Other_Higgs",
    "TTH_Hto2Z":                    "Other_Higgs",
    "bbH_Hto2Zto4L":               "Other_Higgs",
    "HPlusBottom":                  "Other_Higgs",
    "2022preEEHB":                  "Other_Higgs",
    "2022postEEHB":                 "Other_Higgs",
    "2023preBPixHB":                "Other_Higgs",
    "2023postBPixHB":               "Other_Higgs",
}

MASS_WINDOW = (100, 150)
# Placeholder default; main() overwrites this at runtime (equal-width or
# qqZZ-weighted quantile bins, see --binning / compute_quantile_bins()).
MVA_BINS = np.linspace(0, 1, 21)  # 20 bins

# ---------------------------------------------------------------------------
# Shape systematics from per-event weight variations already in the scored
# parquets. "col" is the base weight column name (Up/Down appended); era_dep
# means the column name is suffixed by year (2022 vs 2023).
# ---------------------------------------------------------------------------
# 2026-12-02 (user): HCZZ_HIGGS_HF=1 -> Higgs+HF uncertainty higgs_HF (ggH/VBF events with a c OR b GEN jet, lepton-cleaned, as HiggsDNA;
# analysis/corrections/higgs_hf.py add_higgs_hf_combined_weight) instead of higgs_plus_c (c GEN jet only, no cleaning; productions before 12-02)
# 2026-12-03 (user, as H+c gamma gamma / WW Run 2: one 50% on the inclusive ggH yield, not on VBF): HCZZ_HIGGS_HF=ggh_lnN -> no per-event shape, lnN higgs_HF_ggH 0.5/1.5 on ggH (create_datacards_ctag2d_100150_stitched.py)
# 2026-12-04 (user, after reading the source of the 50%, Manzoni et al. arXiv:2307.09992: NLO scale unc of gg->H+bb̄, applied there only to the true-b part of ggH): HCZZ_HIGGS_HF=ggh -> per-event higgs_HF shape (c OR b GEN jet) on ggH only, not on VBF
HF_NAME = "higgs_HF" if os.environ.get("HCZZ_HIGGS_HF") in ("1", "ggh_lnN", "ggh") else "higgs_plus_c"
HF_PROCS = ("ggH",) if os.environ.get("HCZZ_HIGGS_HF") == "ggh" else ("ggH", "VBF")
SYSTEMATICS = {
    "lhe_pdf":        {"col": "weight_lhe_pdf",       "era_dep": False},
    "lhe_alphaS":     {"col": "weight_lhe_alphaS",    "era_dep": False},
    "scalevar_muR":   {"col": "weight_scalevar_muR",  "era_dep": False},
    "scalevar_muF":   {"col": "weight_scalevar_muF",  "era_dep": False},
    "ps_isr":         {"col": "weight_ps_isr",        "era_dep": False},
    "ps_fsr":         {"col": "weight_ps_fsr",        "era_dep": False},
    "CMS_pileup":     {"col": "weight_CMS_pileup",    "era_dep": True},
    # ctag2d variant: the 2D pseudo-continuous SF (analysis/corrections/ctag2d.py) is ONE
    # per-jet, per-event weight already covering b/c/light flavors together (unlike the
    # production 1D scheme's three separate CMS_ctag_b/CMS_ctag_c/CMS_ctag_light nuisances,
    # the last of which is excluded there for the eff/(1-eff) sign-flip bug -- see
    # create_datacards.py). It has no analogous light-flavor sign-flip failure mode (no
    # eff-based tagged/untagged split at all), so there is nothing to exclude here.
    "CMS_ctag2d":     {"col": "weight_CMS_ctag2d",    "era_dep": True},
    "CMS_eff_e_reco_20to75":  {"col": "weight_CMS_eff_e_reco_20to75",  "era_dep": True},
    "CMS_eff_e_reco_above75": {"col": "weight_CMS_eff_e_reco_above75", "era_dep": True},
    "CMS_eff_e_reco_below20": {"col": "weight_CMS_eff_e_reco_below20", "era_dep": True},
    # Muon ID efficiency SF (loose WP, see hplusc_mva_4class_ctag2d.yaml's
    # `muon:` block, wired 2026-08-21). Detector-level correction like
    # CMS_eff_e_reco above, not an LHE-generator weight -- unaffected by the
    # private-sample lhe_pdf/scalevar bugs, usable for every process.
    "CMS_eff_m_id":           {"col": "weight_CMS_eff_m_id",           "era_dep": True},
    # 2026-11-03: HZZ electron selection SF (BDT ID + SIP; analysis/corrections/hzz_lepton.py, workflows
    # *_lepsf_*); with hzz_leptons the muon one above is the HZZ muon SF and both act on the 4 candidate leptons
    "CMS_eff_e_id":           {"col": "weight_CMS_eff_e_id",           "era_dep": True},
    # 2026-11-03: gg->ZZ NNLO k-factor variations (scale, PDF, alpha_s), HCZZ_ZZ_KFACTOR_WEIGHTS
    "kfactor_ggZZ_QCDScale":   {"col": "weight_kfactor_ggZZ_QCDScale",   "era_dep": False},
    "kfactor_ggZZ_PDFScale":   {"col": "weight_kfactor_ggZZ_PDFScale",   "era_dep": False},
    "kfactor_ggZZ_As":         {"col": "weight_kfactor_ggZZ_As",         "era_dep": False},
    # 2026-11-09: no PDFReplica in the CJLST Run-3 ggZZ table (PDF + PDF_aS + QCD_mu; zz_kfactor.py), entry removed
    # Higgs+HF (ggH/VBF heavy-flavor-composition) uncertainty, computed by
    # analysis/corrections/higgs_hf.py (ported from HiggsDNA, AN-23-102
    # section 7.1) and confirmed present + correctly scoped in the real
    # production parquets 2026-09-01 (flat +-50% on ggH/VBF events with a
    # true gen-level c-jet, exactly 1.0 elsewhere -- verified directly:
    # weight_higgs_plus_cUp/weight_nominal == 1.5 for ~19.7% of VBFHto2Zto4L
    # events, 1.0 for the rest; column absent entirely from qqZZ). The
    # deck/README's "still missing" note calling this absent from the
    # ctag2d tree is STALE (that check was 2026-08-21; higgsHFWeight: true
    # was enabled in the workflow yaml by 2026-08-28) -- it was just never
    # wired into this SYSTEMATICS dict, which is the actual gap fixed here.
    HF_NAME:                  {"col": f"weight_{HF_NAME}",             "era_dep": False},
}
if os.environ.get("HCZZ_HIGGS_HF") == "ggh_lnN":
    del SYSTEMATICS[HF_NAME]

# Per-process usable systematics, based on empirical sanity checks (2026-08-03/04):
# 2026-11-04 CORRECTION: the '/99' below was WRONG for every sample -- all LHEPdfWeight sets are MC-Hessian
# (325300 official, 325500 private H+c), so lhepdf.py's /99 made qqZZ/Other_Higgs lhe_pdf sqrt(99) too small; fixed in
# lhepdf.py 11-04, older productions corrected on read with HCZZ_PDF_HESSIAN_FIX=1 (eos_io.py). The private-sample
# problem is different (members 1-100 normalised differently from member 0) and stays excluded.
# Signal's lhe_pdf/lhe_alphaS/scalevar_muR/scalevar_muF are anomalous.
# lhe_pdf: root cause confirmed (missing 1/sqrt(N-1) NNPDF-replica
# normalization in analysis/corrections/lhepdf.py, now fixed there for
# future reprocessing) -- but an algebraic downstream correction of the
# EXISTING parquets' weight_lhe_pdfUp/Down still left Signal's PDF
# uncertainty at ~88% (vs qqZZ's 4.3%, Other_Higgs's 1.8%), well outside any
# sane range. Rather than retrofit an unverified correction onto data not
# independently confirmed to need exactly this factor, Signal's lhe_pdf
# stays excluded until a genuine reprocessing with the fixed source code can
# be validated. lhe_alphaS is separately degenerate (Signal's PDF set has
# only 101 members, no alphaS variation at all). scalevar_muR/muF show a
# DIFFERENT, still-undiagnosed bug (Up and Down both shifted the same
# direction relative to nominal, unlike the symmetric +/-delta pattern seen
# for qqZZ/Other_Higgs) -- likely specific to how this private sample's
# LHEScaleWeight branch was filled. CMS_ctag_b was degenerate for Signal
# under the OLD 1D scheme (Up==nominal) -- NOT re-verified for CMS_ctag2d,
# since that observation was specific to the 1D corrector's per-flavor SF
# lookup; re-check once real ctag2d-reprocessed Signal parquets exist before
# trusting this systematic for Signal. ggZZ has no LHEScaleWeight branch at
# all and degenerate lhe_pdf/lhe_alphaS -- verified directly 2026-09-11 (v8
# production): weight_lhe_pdfUp == weight_lhe_alphaSUp == weight_lhe_pdf_alphaSUp
# == weight_nominal exactly, for every ggZZ event, because each modifier's own
# contribution is flat 1.0 (lhepdf.py's no-real-PDF-variation fallback), not a
# column-aliasing bug -- weight_CMS_pileupUp/weight_ps_isrUp on the same events
# genuinely differ from nominal, ruling out a broader aliasing issue.
#
# Other_Higgs is a pooled process that includes HPlusBottom (private H+b,
# same LHE production chain as Signal/HPlusCharm) alongside official
# centrally-produced samples (ggH/VBF/WH/ZH/ttH/bbH to 4l). Decomposed by
# sub-sample (2026-08-04, [115,135] window): the official samples are sane
# (lhe_pdf +2.8%/-2.8%, scalevar_muR +16.4%/-12.5%, properly antisymmetric),
# but HPlusBottom alone shows the *identical* two bugs already diagnosed for
# Signal -- lhe_pdf blown up and asymmetric (+857%/-657%) and scalevar_muR/muF
# with Up and Down both shifted the same direction (+70.7%/+73.7% and
# +51.2%/+85.4%). HPlusBottom is only ~4% of Other_Higgs's nominal yield but
# dominates the shape variation, which is what caused Combine's "Bogus norm"
# crash on Other_Higgs's lhe_pdf Down once the per-event ratio clip (that had
# been masking this) was removed. Excluding lhe_pdf/scalevar_muR/scalevar_muF
# from Other_Higgs here, matching the treatment already given to Signal for
# the same underlying private-sample production bug. lhe_alphaS and
# CMS_ctag_b are larger for HPlusBottom than the official samples but not
# pathological (no sign flip, no same-direction Up/Down) -- kept.
# lhe_alphaS was EXCLUDED EVERYWHERE from 2026-08-19 to 2026-09-11:
# analysis/corrections/lhepdf.py's delta_alpha = 0.5 * np.abs(w_as_high -
# w_as_low) took an absolute value before symmetrizing, which forced
# w_up_alpha = 1 + delta_alpha >= 1 and w_down_alpha = 1 - delta_alpha <= 1 for
# EVERY event of EVERY process unconditionally -- the true sign of the alphaS
# variation was destroyed, so "Up" was mathematically guaranteed to raise
# every process's yield and "Down" to lower it, regardless of actual physics.
# This is why qqZZ and Other_Higgs were seen moving in lockstep (rank #3
# impact, 17.6) -- not a real correlated physics effect, an artifact of the
# abs(). lhe_pdf's use of a symmetric envelope (sqrt(sum of squared diffs)) is
# correct for its 100-eigenvector PDF4LHC convention; alphaS has only 2
# members and needs a genuinely signed shift instead -- different case, same
# function, only alphaS was broken. See README_HcZZ.md's 2026-08-19 dated
# update under Systematics for the original writeup.
#
# RE-INCLUDED 2026-09-11: the np.abs() was dropped in commit 167ebca
# (2026-08-28), 9 days after the exclusion above was written -- the exclusion
# was never revisited once the fix landed. Re-verified directly against the
# current v8 production (scored 2026-09-08, i.e. built from the already-fixed
# lhepdf.py): weight_lhe_alphaSUp >= 1 for only 57% of qqZZ events (not the
# 100% the bug forced), confirming the sign is genuinely mixed again. Spot-
# checked every Other_Higgs sub-sample in the [100,150] window -- all sane,
# signed, small variations (GluGluHtoZZto4L/TTH ~+-2.7%, VBF/WH/ZH ~+-0.9%,
# HPlusBottom ~+-7.7%, same private-sample-elevated-but-not-pathological
# pattern already noted for it above) -- none of the same-direction-Up/Down
# signature that flagged the original bug.
#
# RE-INCLUDED 2026-09-20 (lhe_pdf/scalevar_muR/scalevar_muF, Other_Higgs
# only): closes the gap documented in second-brain memory
# hczz_other_higgs_scale_gap -- Other_Higgs was the only process with NEITHER
# a real shape systematic NOR a compensating QCDscale_gg/pdf_gg-style lnN for
# these three. The exclusion above was correctly diagnosed as being driven
# entirely by HPlusBottom (~4% of Other_Higgs's yield, same private-LHE-chain
# bug as Signal) -- but unlike Signal, Other_Higgs is a POOLED process whose
# other ~96% (official ggH/VBF/WH/ZH/ttH/bbH centrally-produced samples) has
# already been spot-checked sane above (2026-09-11 lhe_alphaS check covered
# the same sub-samples). Rather than exclude the whole pool or add a flat
# lnN placeholder, load_mc_scored_parquets() now overrides these 3
# systematics to nominal (no variation) PER-SAMPLE for HPlusBottom files only
# (see HPLUSBOTTOM_BUGGY_SYST / is_hplusbottom below) -- the pooled
# Other_Higgs shape now carries a real, mostly-official-sample lhe_pdf/
# scalevar_muR/scalevar_muF variation instead of being flat everywhere.
EFF_E_RECO = {"CMS_eff_e_reco_20to75", "CMS_eff_e_reco_above75", "CMS_eff_e_reco_below20"}
USABLE_SYST = {
    # higgs_plus_c is deliberately narrow-scoped to ggH/VBF only (see
    # higgs_hf.py's own docstring) -- excluded here since qqZZ has no such
    # sub-component; Other_Higgs pools ggH+VBF so it's left in (not excluded)
    # and correctly falls back to nominal for its non-ggH/VBF sub-samples via
    # load_mc_scored_parquets' existing missing-column handling. ggZZ/Signal
    # use an explicit allow-list below and already don't include it (their
    # lhe_alphaS is separately degenerate -- Signal's PDF set has only 101
    # members with no alphaS variation at all, and ggZZ has no LHEScaleWeight
    # branch and degenerate lhe_pdf/lhe_alphaS -- unrelated to the abs() bug,
    # re-including wouldn't add real information for either).
    "qqZZ":        set(SYSTEMATICS.keys()) - {HF_NAME} - {k for k in SYSTEMATICS if k.startswith("kfactor_ggZZ_")},
    "Other_Higgs": set(SYSTEMATICS.keys()) - {k for k in SYSTEMATICS if k.startswith(("kfactor_ggZZ_", "kfactor_qqZZ_"))},
    "ggZZ":        {"ps_isr", "ps_fsr", "CMS_pileup", "CMS_ctag2d", "CMS_eff_m_id", "CMS_eff_e_id"} | EFF_E_RECO,
    # (kfactor_ggZZ_* added below for HCZZ_ZZ_KFACTOR_WEIGHTS; they exist only in gg->ZZ parquets)
    "Signal":      {"ps_isr", "ps_fsr", "CMS_pileup", "CMS_ctag2d", "CMS_eff_m_id", "CMS_eff_e_id"} | EFF_E_RECO,
}
if ZZ_KFACTOR_WEIGHTS:
    USABLE_SYST["ggZZ"] |= {k for k in SYSTEMATICS if k.startswith("kfactor_ggZZ_")}
# 2026-11-09: qq->ZZ k-factor uncertainties of the CJLST Run-3 tables (analysis/corrections/zz_kfactor.py since
# 11-09: kfactor_qqZZ_EW/_smoothing/_As = 1 +- relative value, kfactor_qqZZ_QCD = QCD_up|dn, multiplicative factors since 2026-11-24), qqZZ only.
# Opt in with HCZZ_RUN3_KFACTORS=1 (productions made with the 11-09 zz_kfactor.py; older ones have no such columns).
# In 105-160: EW = 0 (EW factor 1 below 2 mZ), smoothing 0.3-0.6%, alpha_S 1.7%. kfactor_qqZZ_QCD is NOT included by
# default (HCZZ_QQZZ_KFAC_QCD=1 adds it): it overlaps QCDscale_qqZZ (4%) + scalevar_muR/muF_qqZZ, and HIG-24-013 uses only
# the EW one. (Before 2026-11-24 zz_kfactor.py divided QCD_up/dn by the nominal, so both lay below it, 0.97 / 0.94; the
# table values are already multiplicative factors, ~+-1.5% in 105-160, as CJLST and coffea-2026 kfactors.py use them.)
RUN3_KFACTORS = os.environ.get("HCZZ_RUN3_KFACTORS") == "1"
QQZZ_KFACTOR_SYST = []
if RUN3_KFACTORS:
    if not ZZ_KFACTOR_WEIGHTS:
        raise SystemExit("HCZZ_RUN3_KFACTORS=1 needs HCZZ_ZZ_KFACTOR_WEIGHTS=1")
    QQZZ_KFACTOR_SYST = ["kfactor_qqZZ_EW", "kfactor_qqZZ_smoothing", "kfactor_qqZZ_As"]
    if os.environ.get("HCZZ_QQZZ_KFAC_QCD") == "1":
        QQZZ_KFACTOR_SYST.append("kfactor_qqZZ_QCD")
    for _k in QQZZ_KFACTOR_SYST:
        SYSTEMATICS[_k] = {"col": f"weight_{_k}", "era_dep": False}
    USABLE_SYST["qqZZ"] |= set(QQZZ_KFACTOR_SYST)

# Per-sample (not per-process) override: HPlusBottom is the ~4% private-LHE
# sub-sample of Other_Higgs sharing Signal's confirmed lhe_pdf-normalization
# and scalevar_muR/muF same-direction bugs (see the block comment above).
# lhe_alphaS is NOT in this set -- verified sane (not pathological) for
# HPlusBottom specifically, 2026-09-11.
# 2026-11-09: + lhe_alphaS (old-gridpack H+b alphaS members are mis-normalised too, +8%), and the check now also
# catches the local <era>HB samples (is_old_hplusbottom): "HPlusBottom" in name missed them, so their broken
# lhe_pdf (Up 8.4x / Down -6.4x nominal in the PDF-fixed productions) and lhe_alphaS entered every card.
HPLUSBOTTOM_BUGGY_SYST = {"lhe_pdf", "lhe_alphaS", "scalevar_muR", "scalevar_muF"}
# 2026-11-09: productions made after analysis/corrections/hb_syst_transfer.py carry, for the old H+b samples, scale/
# PDF/alphaS weights transferred from the official H+b -> gamma gamma 5FS FxFx sample -> HCZZ_HB_TRANSFER=1 keeps them
# (and gives HPlusB its own scalevar_muR/muF_HPlusB in split_other_higgs). Older productions: leave unset.
HB_TRANSFER = os.environ.get("HCZZ_HB_TRANSFER") == "1"
if HB_TRANSFER:
    HPLUSBOTTOM_BUGGY_SYST = set()

# 2026-11-26: HCZZ_PDF_EIG=1 = Hessian PDF uncertainty on the bin yields. The per-event weight_lhe_pdf (lhepdf.py
# add_lhepdf_weight) takes the eigenvector quadrature PER EVENT and the templates then sum over events, which
# overestimates (VBF 7.05% vs 0.84%, ZH 5.22 vs 1.15, qqZZ 4.22 vs 0.71, ggH 1.77 vs 1.23 on 2022postEE NanoAOD, >= 1 jet,
# >= 4 leptons; Notes/hczz-2026-11-25-session.md section 14). With this switch the 100 eigenvector ratios stored by
# productions made after 2026-11-26 (lhepdf_eig001..100) enter as temporary systematics lhe_pdf_eig<k> (eos_io.py
# synthesises weight_lhe_pdf_eig<k>Up = w r_k, Down = w (2 - r_k)), are histogrammed like any weight systematic and are
# collapsed at the end of build_histograms into the usual lhe_pdf Up/Down = H_0 +- sqrt(sum_k (H_k - H_0)^2) per bin
# (sum over events first, then quadrature; same name, so cards / decorrelation / impacts are unchanged downstream).
PDF_EIG = os.environ.get("HCZZ_PDF_EIG") == "1"
PDF_EIG_NAMES = [f"lhe_pdf_eig{k:03d}" for k in range(1, 101)]
if PDF_EIG:
    for _n in PDF_EIG_NAMES:
        SYSTEMATICS[_n] = {"col": f"weight_{_n}", "era_dep": False}
    for _p, _u in USABLE_SYST.items():
        if "lhe_pdf" in _u:
            _u |= set(PDF_EIG_NAMES)
    if "lhe_pdf" in HPLUSBOTTOM_BUGGY_SYST:
        HPLUSBOTTOM_BUGGY_SYST |= set(PDF_EIG_NAMES)


def collapse_pdf_eig(histograms, histograms_var):
    """HCZZ_PDF_EIG=1: replace lhe_pdf by the principal components of the 100 Hessian eigenvector shifts, taken JOINTLY over all
    processes and bins of this card: D[k, (p, b)] = H_k - H_0, SVD D = U S V^T, component j shifts every (p, b) by S_j V_j (Up)
    and -S_j V_j (Down). Sum_j over all components reproduces the Hessian covariance D^T D exactly (bin-bin and process-process
    correlations included, total yield uncertainty = sqrt(sum_k (sum D_k)^2)); components are kept until 99% of the trace AND
    99% of every process' own Hessian total (at most 20), named lhe_pdf_pc<j>_<2223|2024> (the basis differs per card, so they are not correlated between cards).
    2026-11-26: replaces the first version (per-bin envelope sqrt(sum_k D_kb^2) per process, which drops the bin-bin correlation
    and overstated the rate effect by 1.1-2.3x on the smoke-test samples). Variance of the new templates = that of the nominal."""
    procs = sorted({k[: -len(f"_{PDF_EIG_NAMES[0]}Up")] for k in histograms if k.endswith(f"_{PDF_EIG_NAMES[0]}Up")})
    if not procs:
        return
    tag = "2024" if all(e.startswith("2024") for e in ERAS) else "2223"
    blocks, D = [], []
    for proc in procs:
        h0 = histograms[proc]
        ups = [histograms.get(f"{proc}_{n}Up") for n in PDF_EIG_NAMES]
        if any(u is None for u in ups):
            raise RuntimeError(f"collapse_pdf_eig: {proc} lacks some lhe_pdf_eig templates")
        blocks.append((proc, len(h0)))
        D.append(np.vstack(ups) - h0)
    D = np.hstack(D)                       # (100, sum of bins)
    U, Sv, Vt = np.linalg.svd(D, full_matrices=False)
    var = Sv ** 2
    frac = np.cumsum(var) / max(var.sum(), 1e-300)
    # keep components until the joint variance is >= 99% AND every process reproduces >= 99% of its own Hessian total
    # (a global threshold alone is dominated by the largest process and drops the PDF uncertainty of small ones), at most 20
    npc = 0
    if var.sum() > 0:
        tots, off_ = [], 0
        for _, nb in blocks:
            tots.append((off_, nb, np.sqrt((D[:, off_:off_ + nb].sum(1) ** 2).sum()))); off_ += nb
        for npc in range(1, min(20, len(Sv)) + 1):
            ok = frac[npc - 1] >= 0.99
            for o_, nb, h in tots:
                if h > 0:
                    kept_ = np.sqrt(sum(((Sv[j] * Vt[j, o_:o_ + nb]).sum()) ** 2 for j in range(npc)))
                    ok &= kept_ >= 0.99 * h
            if ok:
                break
    print(f"\n  PDF (HCZZ_PDF_EIG=1): joint PCA of {len(PDF_EIG_NAMES)} Hessian eigenvectors over {len(procs)} processes x bins: "
          f"keep {npc} component(s), {100 * frac[npc - 1] if npc else 0:.2f}% of the variance")
    print(f"  {'process':<12} {'old lhe_pdf Up':>14} {'Hessian total':>14} {'kept PCs total':>15}")
    names = [f"lhe_pdf_pc{j}_{tag}" for j in range(npc)]
    off = 0
    for proc, nb in blocks:
        h0 = histograms[proc]; tot = h0.sum()
        Dp = D[:, off:off + nb]
        hess = np.sqrt((Dp.sum(1) ** 2).sum())
        kept = np.sqrt(sum(((Sv[j] * Vt[j, off:off + nb]).sum()) ** 2 for j in range(npc)))
        old = histograms.get(f"{proc}_lhe_pdfUp")
        old_s = f"{100 * (old.sum() / tot - 1):+.2f}%" if old is not None and tot > 0 else "-"
        print(f"  {proc:<12} {old_s:>14} {100 * hess / max(tot, 1e-30):>13.2f}% {100 * kept / max(tot, 1e-30):>14.2f}%")
        for j, n in enumerate(names):
            shift = Sv[j] * Vt[j, off:off + nb]
            histograms[f"{proc}_{n}Up"] = h0 + shift
            histograms[f"{proc}_{n}Down"] = np.maximum(h0 - shift, 0.0)
            histograms_var[f"{proc}_{n}Up"] = histograms_var[proc].copy()
            histograms_var[f"{proc}_{n}Down"] = histograms_var[proc].copy()
        for d in ("Up", "Down"):
            histograms.pop(f"{proc}_lhe_pdf{d}", None); histograms_var.pop(f"{proc}_lhe_pdf{d}", None)
            for n in PDF_EIG_NAMES:
                histograms.pop(f"{proc}_{n}{d}", None); histograms_var.pop(f"{proc}_{n}{d}", None)
        off += nb
    for n in PDF_EIG_NAMES + ["lhe_pdf"]:
        SYSTEMATICS.pop(n, None)
    for n in names:
        SYSTEMATICS[n] = {"col": None, "era_dep": False}   # card row only (templates built above)
    for p in USABLE_SYST:
        had = p in procs
        USABLE_SYST[p] = USABLE_SYST[p] - set(PDF_EIG_NAMES) - {"lhe_pdf"}
        if had:
            USABLE_SYST[p] |= set(names)


def is_old_hplusbottom(sample_name):
    """Private H+b sample from the OLD gridpack (broken LHE weights): HPlusBottom_<era>[_n], HPlusBottom_new_<era>[_n],
    HPlusBottom_<year>[_n], <era>HB[_n]. The fixed 4FS samples (HPlusBottom4FS_*, from gridpack afd1d440) are NOT matched."""
    base = re.sub(r"_\d+$", "", sample_name)
    return bool(re.match(r"^HPlusBottom(_new)?_\d{4}", base) or re.match(r"^\d{4}\w*HB$", base))


# ---------------------------------------------------------------------------
# JES/JER (and lepton scale/res) object-shift systematics -- architecturally
# different from every systematic in SYSTEMATICS above: those are per-event
# weight-ratio shapes computed on the SAME selected sample (a shifted jet pT
# never changes which events pass selection). Object shifts are a DIFFERENT
# selected sample per direction -- shifting jet pT before selection changes
# which events/jets pass cuts, so the Up/Down variant must come from an
# independently-reprocessed-and-rescored parquet tree
# (hplusc_mva_4class_ctag2d_jecshifts workflow), not a weight column on the
# nominal tree. Loaded and histogrammed separately (load_jecshifts_scored_
# parquets / build_histograms's jec_data argument) but written into the same
# `histograms` dict under the same f"{proc}_{syst}{direction}" convention as
# every other shape systematic, so write_root_file/write_datacard need only
# know the systematic names below, not the mechanism.
#
# Real category directory naming (confirmed against the live jecshifts
# production, 2026-09-08): <era>/<dataset>_<n>/base/<name>_<year>{Up,Down}/,
# year = "2022" (shared by 2022preEE+2022postEE) or "2023" (shared by
# 2023preBPix+2023postBPix) -- same era_year() convention as the era_dep
# entries in SYSTEMATICS above, just realized as a directory/file split
# instead of a column-name split.
JECSHIFTS_SYSTEMATICS = ["CMS_scale_j", "CMS_res_j", "CMS_scale_m", "CMS_res_m"]
# 2026-10-30: electron energy scale/resolution shift dirs (CMS_scale_e/CMS_res_e) exist only in the productions
# made with the corrected lepton scale/smearing (workflows *_lepss_*); opt in with HCZZ_ELE_SHIFTS=1 so that cards
# from the older productions (no such dirs) still build unchanged.
if os.environ.get("HCZZ_ELE_SHIFTS") == "1":
    JECSHIFTS_SYSTEMATICS = JECSHIFTS_SYSTEMATICS + ["CMS_scale_e", "CMS_res_e"]
# 2026-11-03: JME Regrouped JES sources + JER per era (productions with `jes_regrouped` in the workflow,
# shift dirs CMS_scale_j_<source>{Up,Down} and CMS_res_j_<era>{Up,Down}); opt in with HCZZ_JES_REGROUPED=1.
# Sources without an era suffix are one nuisance for all eras; suffixed sources and JER exist only in their era,
# and their templates take the NOMINAL events of the other eras (shift_dir() -> None).
JES_REGROUPED = os.environ.get("HCZZ_JES_REGROUPED") == "1"
JES_ERA_SUFFIX = {"2022preEE": "2022", "2022postEE": "2022EE", "2023preBPix": "2023", "2023postBPix": "2023BPix"}
JES_CORR_SOURCES = ["Absolute", "BBEC1", "EC2", "FlavorQCD", "HF", "RelativeBal"]
JES_ERA_SOURCES = ["Absolute", "BBEC1", "EC2", "HF", "RelativeSample"]
if JES_REGROUPED:
    JECSHIFTS_SYSTEMATICS = (
        [f"CMS_scale_j_{s}" for s in JES_CORR_SOURCES]
        + [f"CMS_scale_j_{s}_{x}" for x in JES_ERA_SUFFIX.values() for s in JES_ERA_SOURCES]
        + [f"CMS_res_j_{e}" for e in JES_ERA_SUFFIX]
        + [s for s in JECSHIFTS_SYSTEMATICS if s not in ("CMS_scale_j", "CMS_res_j")]
    )
# 2026-11-25: HCZZ_NO_SHIFTS=1 drops every shift-directory nuisance (JES/JER, lepton scale/res) for productions without shift dirs (e.g. *_tagranknom, object_shifts: false); weight-based systematics stay; for model/selection comparisons only, never a nominal card
if os.environ.get("HCZZ_NO_SHIFTS") == "1":
    JECSHIFTS_SYSTEMATICS = []


def shift_dir(syst, era, direction):
    """Shift directory name of `syst` in `era` (under <sample>/base/), or None when the nuisance does not
    act on that era (its template then uses the era's nominal events)."""
    if JES_REGROUPED:
        if syst.startswith("CMS_scale_j_"):
            sfx = syst.rsplit("_", 1)[1]
            if sfx in JES_ERA_SUFFIX.values() and sfx != JES_ERA_SUFFIX[era]:
                return None
            return f"{syst}{direction}"
        if syst.startswith("CMS_res_j_"):
            return f"{syst}{direction}" if syst == f"CMS_res_j_{era}" else None
    return f"{syst}_{era_year(era)}{direction}"

# All 4 process classes were reprocessed under the same 84 (era,dataset)
# target list as the main ctag2d campaign (see second-brain memory
# hczz_jesjer_campaign_status) -- no per-process exclusion known yet, unlike
# the LHE-weight systematics above. Revisit if a process is found missing
# jecshifts coverage.
JECSHIFTS_USABLE_PROCS = {"Signal", "ggZZ", "qqZZ", "Other_Higgs"}
# MC processes written to the card, in column order (ZX appended when included), and the
# Higgs-boson background processes (BR_HZZ4l). split_other_higgs() replaces Other_Higgs by
# one process per production mode (2026-10-15).
CARD_MC_PROCS = ["Signal", "ggZZ", "qqZZ", "Other_Higgs"]
HIGGS_BKG_PROCS = ["Other_Higgs"]


def era_year(era):
    if era.startswith("2024"):   # 2026-10-25: 2024 columns/shift dirs carry the suffix _2024
        return "2024"
    return "2022" if era.startswith("2022") else "2023"


def syst_col(syst_name, direction, era):
    """direction: 'Up' or 'Down'. Returns the parquet column name for this
    systematic/direction/era."""
    spec = SYSTEMATICS[syst_name]
    base = spec["col"]
    if spec["era_dep"]:
        base = f"{base}_{era_year(era)}"
    return f"{base}{direction}"


# 2026-11-26 (user): HCZZ_DROP_BBH=1 drops the official bbH (BBH-Hto2Zto4L jhugen) samples: they double count the
# b-associated Higgs with H+b (HPlusB, stitched 4FS 0b + 5FS); H+c -> gamma gamma (Run 2 + Run 3) uses only one H+b sample and
# CJLST disabled the Run-3 official bbH ("Buggy; unusable", 86868d74). Not in the MVA training (k-fold builders' SAMPLES).
DROP_BBH = os.environ.get("HCZZ_DROP_BBH") == "1"


def get_process_from_path(filepath):
    if DROP_BBH and "bbH_Hto2Zto4L" in filepath:
        return None
    # Match longest key first: "ZZto4L" is a literal substring of
    # "GluGluHtoZZto4L" (a different, Other_Higgs-class process), so naive
    # dict-insertion-order matching silently misrouted every GluGluHtoZZto4L
    # event into qqZZ for the entire session (found 2026-08-04 via a
    # mean-mva_score_Signal per-subdirectory diagnostic: GluGluHtoZZto4L
    # scored ~0.29 vs true ZZto4L's ~0.04, dragging the whole qqZZ AUC down).
    for key in sorted(PROCESS_MAPPING, key=len, reverse=True):
        if key in filepath:
            return PROCESS_MAPPING[key]
    return None


# ---------------------------------------------------------------------------
# Load true pre-selection sumw (from base.py's sumw/*.json sidecars)
# ---------------------------------------------------------------------------

# Sidecar key used by load_sumw. "sumw" is post-jet-veto; the 2024 builder
# (create_datacards_2024.py, 2026-10-25) sets "sumw_preveto" (pre-veto, as the 2022/23 sumw table).
SUMW_KEY = "sumw"


def load_sumw(sumw_dir, key_fn=None):
    """
    Walk <sumw_dir>/<era>/<dataset_partition>/sumw/*.json and aggregate the
    pre-selection sum of genWeight per process (summed over all partitions
    and eras). This is the true full-generated-sample denominator, as opposed
    to the post-selection weight sum available in the scored parquets.

    key_fn(era, dataset_partition) -> key (or None to skip) replaces the
    per-process key; load_sumw_by_group uses it for per-(era, group) sumw.
    """
    import json

    sumw_by_proc = defaultdict(float)
    n_files = defaultdict(int)

    for era in ERAS:
        era_dir = os.path.join(sumw_dir, era)
        if not E.isdir(era_dir):
            print(f"  WARNING: sumw era dir not found: {era_dir}")
            continue

        # Collect (guid, chunk_range) -> (json_path, mtime, proc) across ALL
        # dataset partitions in this era before summing. Two distinct things
        # can make the same source-file guid appear more than once here, and
        # they need OPPOSITE treatment:
        #   1. Condor resubmission writes a fresh, differently-numbered
        #      partition dir per round (e.g. HPlusCharm_2022postEE, _10,
        #      _37, ...) without removing the old one, so the exact same
        #      chunk's sumw/*.json sidecar can appear under several
        #      partition dirs -- these ARE true duplicates and summing all
        #      of them double/triple counts sumw. Keep only the most
        #      recently written copy of each exact (guid, start, end).
        #   2. `sumw = ak.sum(events.genWeight)` (analysis/processors/
        #      base.py:110) is computed per coffea PROCESSING CHUNK, not per
        #      source file -- a large ROOT file legitimately splits into
        #      several non-overlapping entry-range chunks
        #      (`_%2FEvents%3B1_<start>-<end>.json`), each writing its own
        #      partial-sum sidecar. These are NOT duplicates: the correct
        #      total sumw for that file is the SUM over all its chunks.
        #      Deduping by guid alone (as this function originally did,
        #      same bug as the pre-fix dedupe_parquet_files_by_source in
        #      run_mva_postprocess.py) collapsed every multi-chunk file down
        #      to one chunk's partial sumw, undercounting the denominator by
        #      the same ~13-27%-per-era margin measured on the parquet side.
        _chunk_re = re.compile(r'_(\d+)-(\d+)\.json$')
        latest_by_chunk = {}
        for dataset_partition in E.listdir(era_dir):
            proc = (key_fn(era, dataset_partition) if key_fn
                    else get_process_from_path(dataset_partition))
            if proc is None:
                continue

            sumw_dir_p = os.path.join(era_dir, dataset_partition, "sumw")
            sumw_files = E.files(sumw_dir_p, ".json")
            if not sumw_files and E.isdir(sumw_dir_p):
                raise RuntimeError(f"sumw dir is empty on the server: {sumw_dir_p}")
            for jf in sumw_files:
                base = os.path.basename(jf)
                guid = base.split("_%2F")[0]
                m = _chunk_re.search(base)
                chunk_range = (m.group(1), m.group(2)) if m else None
                key = (guid, chunk_range)
                mtime = E.mtime(jf)
                prev = latest_by_chunk.get(key)
                if prev is None or mtime > prev[1]:
                    latest_by_chunk[key] = (jf, mtime, proc)

        for jf, _mtime, proc in latest_by_chunk.values():
            rec = E.read_json(jf)
            sumw_by_proc[proc] += rec[SUMW_KEY]
            n_files[proc] += 1

    if key_fn is None:
        print(f"\n  {'Process':<15} {'n_sumw_files':>14} {'sumw_generated':>16}")
        print("  " + "-" * 47)
        for proc in CLASS_NAMES:
            print(f"  {proc:<15} {n_files.get(proc, 0):>14} {sumw_by_proc.get(proc, 0.0):>16.2f}")

    return sumw_by_proc


def load_sumw_by_group(sumw_dir):
    """Pre-selection sumw per (era, norm_group), see event_scale()."""
    sumw = load_sumw(sumw_dir, key_fn=lambda era, part: (era, norm_group(part)) if norm_group(part) else None)
    print(f"\n  {'era':<14} {'group':<32} {'xs [pb]':>11} {'sumw':>14} {'xs*L/sumw':>11}")
    print("  " + "-" * 86)
    for (era, g), sw in sorted(sumw.items()):
        xs = group_xs_pb(era, g)
        print(f"  {era:<14} {g:<32} {xs:>11.4g} {sw:>14.4g} {xs * LUMINOSITY_PB[era] / sw:>11.4g}")
    return dict(sumw)


# ---------------------------------------------------------------------------
# Load MC from test-set scored parquets
# ---------------------------------------------------------------------------

# 2026-11-09: a systematic column missing from a parquet used to fall back SILENTLY to nominal, so a process whose
# production never made the weight got a dummy Up = Down = nominal row (CMS_eff_e_id in the 2024 cards). Every loader
# now records each fallback here and the build stops (check_missing_syst) unless the systematic is listed in
# HCZZ_ALLOW_MISSING_SYST (comma separated, or "all"), which downgrades it to a warning.
_MISSING_SYST = defaultdict(lambda: [0.0, 0.0, set()])   # (proc, syst+dir) -> [sum|w| missing, sum|w| total, samples]


def note_syst_col(proc, syst, direction, present, nominal_w, sample):
    rec = _MISSING_SYST[(proc, syst + direction)]
    w = float(np.abs(nominal_w).sum())
    rec[1] += w
    if not present:
        rec[0] += w
        rec[2].add(re.sub(r"_\d+$", "", sample))


# Partial coverage by design (never an error unless missing for the WHOLE process): higgs_plus_c exists only in
# ggH/VBF parquets (higgs_hf.py), so a pooled Other_Higgs is partly without it.
PARTIAL_BY_DESIGN = {HF_NAME}


def check_missing_syst():
    allow = {a.strip() for a in os.environ.get("HCZZ_ALLOW_MISSING_SYST", "").split(",") if a.strip()}
    bad = []
    for (proc, sd), (miss, tot, samples) in sorted(_MISSING_SYST.items()):
        if miss <= 0:
            continue
        syst = re.sub(r"(Up|Down)$", "", sd)
        if syst in PARTIAL_BY_DESIGN and miss < tot:
            continue
        line = (f"{proc:12s} {sd:34s} missing in {miss / tot:6.1%} of the in-window weight "
                f"({'ALL' if miss >= tot else 'part'}), samples: {', '.join(sorted(samples)[:6])}")
        if "all" in allow or syst in allow:
            print("  WARNING (allowed) syst column missing -> nominal:", line)
        else:
            bad.append(line)
    if bad:
        raise SystemExit("Systematic weight columns missing (would give dummy/partial rows); fix the production or "
                         "set HCZZ_ALLOW_MISSING_SYST=<syst,...>:\n  " + "\n  ".join(bad))


def load_mc_scored_parquets(scored_dir, sumw_by_group):
    """
    Walk all eras/samples in scored_dir, read mva_score_Signal + weight_nominal.
    Normalization: every event is scaled by event_scale(era, sample) =
    xs_group * lumi_era / sumw(era, group) (per dataset and era, 2026-09-25),
    so the histogram integral equals the expected physics yield in the mass window.

    Returns dict: proc → (scores array, scaled_weights array)
    """
    # Two-pass: first collect all data, then apply xs scaling
    raw_weight  = defaultdict(float)
    proc_scores = defaultdict(list)
    proc_weights = defaultdict(list)
    # proc_syst_weights[proc][syst][direction] -> list of arrays, same event
    # order/mask as proc_scores/proc_weights so they align 1:1
    proc_syst_weights = defaultdict(lambda: defaultdict(lambda: defaultdict(list)))

    for era in ERAS:
        era_dir = os.path.join(scored_dir, era)
        if not E.isdir(era_dir):
            print(f"  WARNING: era dir not found: {era_dir}")
            continue

        for sample_name in E.listdir(era_dir):
            proc = get_process_from_path(sample_name)
            if proc is None:
                continue

            sample_dir = os.path.join(era_dir, sample_name, "base")
            if not E.isdir(sample_dir):
                continue

            scale = event_scale(era, sample_name, sumw_by_group)
            usable = USABLE_SYST.get(proc, set())
            # HPlusBottom-specific override -- see HPLUSBOTTOM_BUGGY_SYST above.
            # Don't even request these 3 columns for HPlusBottom files (avoids
            # reading the known-buggy values); the loop below still iterates
            # the FULL `usable` set per file so proc_syst_weights arrays stay
            # aligned 1:1 with proc_scores/proc_weights across every file of
            # this process, HPlusBottom or not.
            is_hplusbottom = (proc != "Signal" and is_old_hplusbottom(sample_name))
            requestable = usable - HPLUSBOTTOM_BUGGY_SYST if is_hplusbottom else usable
            syst_cols_wanted = []
            for syst in requestable:
                for direction in ("Up", "Down"):
                    syst_cols_wanted.append(syst_col(syst, direction, era))

            for pq_file in E.files(sample_dir, ".parquet"):
                base_cols = ["zz_mass_inclusive", "mva_score_Signal", "weight_nominal"]
                # Systematic columns missing from a file are dropped from the
                # request by E.read_parquet (handled as nominal below); any
                # read failure raises instead of skipping the file.
                df = E.read_parquet(pq_file, base_cols + syst_cols_wanted).to_pandas()

                w_all = df["weight_nominal"].fillna(0).values
                raw_weight[proc] += w_all.sum() * scale

                # Apply mass window
                mask = (df["zz_mass_inclusive"] >= MASS_WINDOW[0]) & \
                       (df["zz_mass_inclusive"] < MASS_WINDOW[1])
                df_win = df[mask]
                valid = df_win["mva_score_Signal"] >= 0
                df_win = df_win[valid]
                if len(df_win) == 0:
                    continue

                proc_scores[proc].append(df_win["mva_score_Signal"].values)
                nominal_win = df_win["weight_nominal"].fillna(0).values * scale
                proc_weights[proc].append(nominal_win)

                for syst in usable:
                    for direction in ("Up", "Down"):
                        col = syst_col(syst, direction, era)
                        if is_hplusbottom and syst in HPLUSBOTTOM_BUGGY_SYST:
                            # Force nominal (no variation) for HPlusBottom's
                            # known-buggy lhe_pdf/scalevar_muR/scalevar_muF,
                            # even though the column itself exists -- keeps
                            # this file's contribution to Other_Higgs's pooled
                            # shape flat for these 3 systs, same convention as
                            # the missing-column fallback below.
                            proc_syst_weights[proc][syst][direction].append(nominal_win)
                        elif col in df_win.columns:
                            note_syst_col(proc, syst, direction, True, nominal_win, sample_name)
                            proc_syst_weights[proc][syst][direction].append(
                                df_win[col].fillna(0).values * scale
                            )
                        else:
                            # Column missing for this file -- nominal so array lengths align; recorded and
                            # checked in finalize_mc_data (check_missing_syst).
                            note_syst_col(proc, syst, direction, False, nominal_win, sample_name)
                            proc_syst_weights[proc][syst][direction].append(nominal_win)

    return finalize_mc_data(proc_scores, proc_weights, proc_syst_weights, raw_weight)


def finalize_mc_data(proc_scores, proc_weights, proc_syst_weights, raw_weight):
    """Concatenate the per-file arrays (already scaled per dataset and era by
    event_scale) into mc_data[proc] = (scores, weights, {syst: {dir: w}}).
    Shared by the rawsf/decorr loader copies. `raw_weight` is the scaled yield
    after the baseline selection (all m4l), printed next to the in-window one.
    No ratio clipping of the syst weights: an out-of-range per-event weight
    variation is a symptom of a real bug upstream (see CMS_ctag_light above)."""
    check_missing_syst()
    mc_data = {}
    print(f"\n  {'Process':<15} {'yield_all_m4l':>14} {'in_win_yield':>14}")
    print("  " + "-" * 45)
    for proc in CLASS_NAMES:
        scores = np.concatenate(proc_scores[proc]) if proc_scores[proc] else np.array([])
        weights = np.concatenate(proc_weights[proc]) if proc_weights[proc] else np.array([])
        syst_scaled = defaultdict(dict)
        for syst, by_dir in proc_syst_weights[proc].items():
            for direction, arrs in by_dir.items():
                syst_scaled[syst][direction] = np.concatenate(arrs) if arrs else np.array([])
        mc_data[proc] = (scores, weights, syst_scaled)
        print(f"  {proc:<15} {raw_weight.get(proc, 0.0):>14.4f} {weights.sum():>14.4f}")
    return mc_data


# ---------------------------------------------------------------------------
# Load JES/JER (object-shift) systematics
# ---------------------------------------------------------------------------

def load_jecshifts_scored_parquets(jecshifts_dir, sumw_by_group):
    """
    Walk <jecshifts_dir>/<era>/<sample>/base/<syst>_<year>{Up,Down}/*.parquet
    for each of JECSHIFTS_SYSTEMATICS and build raw (scores, weights) arrays
    per process/systematic/direction -- same per-(dataset, era) event_scale as
    load_mc_scored_parquets, and reusing the SAME sumw_by_group (genWeight is a
    generator-level quantity, unaffected by reco-level jet/muon corrections,
    so the true-sumw denominator computed once from the un-shifted raw
    production is valid for every shift variant too -- no separate sumw
    sidecar needed for jecshifts output).

    Unlike the SYSTEMATICS mechanism (a weight-ratio column on the SAME
    selected sample), each direction here comes from an independently
    reprocessed-and-rescored sample (shifting jet pT before selection changes
    which events pass cuts) -- these Up/Down histograms stand alone as
    absolute-normalization templates, paired against the ordinary nominal
    histogram from the main (non-jecshifts) production, exactly like any
    other CMS shape systematic; jecshifts' own nominal-conditions
    reprocessing (the loose files directly under base/, sibling to the
    per-category subdirs) is not read here and is not needed for the
    datacard.

    Returns dict: proc -> syst -> direction -> (scores array, scaled weights array)
    """
    # proc -> syst -> direction -> list of (scores_arr, weights_arr) per file
    raw = defaultdict(lambda: defaultdict(lambda: defaultdict(lambda: {"scores": [], "weights": []})))
    raw_sum = defaultdict(lambda: defaultdict(lambda: defaultdict(float)))

    for era in ERAS:
        era_dir = os.path.join(jecshifts_dir, era)
        if not E.isdir(era_dir):
            print(f"  WARNING: jecshifts era dir not found: {era_dir}")
            continue
        year = era_year(era)

        for sample_name in E.listdir(era_dir):
            proc = get_process_from_path(sample_name)
            if proc is None or proc not in JECSHIFTS_USABLE_PROCS:
                continue
            scale = event_scale(era, sample_name, sumw_by_group)

            for syst in JECSHIFTS_SYSTEMATICS:
                for direction in ("Up", "Down"):
                    sd = shift_dir(syst, era, direction)
                    # sd None: nuisance not acting on this era -> its nominal events (files directly in base/)
                    cat_dir = os.path.join(era_dir, sample_name, "base", *([sd] if sd else []))
                    if not E.isdir(cat_dir):
                        continue

                    for pq_file in E.files(cat_dir, ".parquet"):
                        cols = ["zz_mass_inclusive", "mva_score_Signal", "weight_nominal"]
                        df = E.read_parquet(pq_file, cols).to_pandas()

                        raw_sum[proc][syst][direction] += df["weight_nominal"].fillna(0).values.sum()

                        mask = (df["zz_mass_inclusive"] >= MASS_WINDOW[0]) & \
                               (df["zz_mass_inclusive"] < MASS_WINDOW[1])
                        df_win = df[mask]
                        df_win = df_win[df_win["mva_score_Signal"] >= 0]
                        if len(df_win) == 0:
                            continue

                        raw[proc][syst][direction]["scores"].append(df_win["mva_score_Signal"].values)
                        raw[proc][syst][direction]["weights"].append(df_win["weight_nominal"].fillna(0).values * scale)

    jec_data = defaultdict(lambda: defaultdict(dict))
    print(f"\n  {'Process':<15} {'Systematic':<16} {'Dir':<6} {'n_files_sum':>12} {'in_win_yield':>14}")
    print("  " + "-" * 66)
    for proc in JECSHIFTS_USABLE_PROCS:
        for syst in JECSHIFTS_SYSTEMATICS:
            for direction in ("Up", "Down"):
                scores_list = raw[proc][syst][direction]["scores"]
                weights_list = raw[proc][syst][direction]["weights"]
                if not scores_list:
                    print(f"  WARNING: no jecshifts events for {proc}/{syst}{direction}")
                    jec_data[proc][syst][direction] = (np.array([]), np.array([]))
                    continue
                scores = np.concatenate(scores_list)
                weights = np.concatenate(weights_list)
                jec_data[proc][syst][direction] = (scores, weights)
                print(f"  {proc:<15} {syst:<16} {direction:<6} "
                      f"{raw_sum[proc][syst][direction]:>12.2f} {weights.sum():>14.4f}")

    return jec_data


# ---------------------------------------------------------------------------
# Load Z+X
# ---------------------------------------------------------------------------

def load_zx_parquets(zx_dir):
    """
    Load all eras, 3P1F + 2P2F, applying MASS_WINDOW to the Z+X events here.
    Returns (scores array, weights array).

    Found 2026-09-23: this used to assume the input was already windowed.
    That holds for estimate_zx_background.py output, but pkatris's
    zx_background_mva_pkatris files are inclusive in m4l (70-2231 GeV), so
    every with-ZX card built on them carried the inclusive Z+X yield (133.24)
    instead of the [100,150] one (43.83). Cutting here makes the card
    independent of how the Z+X producer windowed its output. Same edge
    convention as the MC loader: [lo, hi).
    """
    all_scores, all_weights = [], []
    n_in = n_out = 0
    for era in ERAS:
        for cr in ("3p1f", "2p2f"):
            fp = os.path.join(zx_dir, era, f"zx_{cr}_{era}_mva.parquet")
            if os.path.basename(fp) not in E.listdir(os.path.dirname(fp)):
                raise FileNotFoundError(f"missing Z+X input {fp}")
            df = E.read_parquet(fp).to_pandas()
            if "m4l" not in df.columns:
                raise KeyError(f"{fp} has no 'm4l' column -- cannot apply the "
                               f"{MASS_WINDOW} GeV window to Z+X")
            m4l = np.array([x[0] if hasattr(x, "__len__") and len(x) else
                            (np.nan if hasattr(x, "__len__") else x)
                            for x in df["m4l"].values], dtype=float)
            win = (m4l >= MASS_WINDOW[0]) & (m4l < MASS_WINDOW[1])
            n_in += int(win.sum())
            n_out += int((~win).sum())
            all_scores.append(df["mva_score_Signal"].values[win])
            all_weights.append(df["zx_weight"].values[win])
    if n_out:
        print(f"  ZX: dropped {n_out} of {n_in + n_out} events outside "
              f"m4l {MASS_WINDOW} GeV")

    if not all_scores:
        return np.array([]), np.array([])

    scores  = np.concatenate(all_scores)
    weights = np.concatenate(all_weights)
    print(f"  ZX (all eras)  n_events={len(scores)}  net_yield={weights.sum():.2f}")
    return scores, weights


# ---------------------------------------------------------------------------
# Variable-width ("quantile") binning
# ---------------------------------------------------------------------------

def compute_quantile_bins(mc_data, n_bins=20, reference_proc="qqZZ"):
    """
    Equal-width [0,1] bins waste most of their resolution on mva_score_Signal:
    the score distribution is heavily skewed toward 0 for both signal and
    background (found 2026-08-04: 71.8% of qqZZ and 41.4% of Signal fall in
    the single first equal-width bin, leaving 14/20 bins with <1% of events
    each). This crushes most of the shape information Combine can exploit
    into one bin, even though the classifier's raw separation power (AUC
    ~0.66, on par with the single-variable leadingjet_cvsl tagger at ~0.67)
    is fine -- it's a binning problem, not a classifier problem.

    Build bin edges as weighted quantiles of `reference_proc`'s score
    distribution (qqZZ, since it's ~91% of background and this is the
    standard "roughly-equal background yield per bin" convention) so
    resolution concentrates where the dominant background actually has
    statistics, rather than being wasted on empty equal-width bins.
    """
    scores, weights, _ = mc_data[reference_proc]
    w = np.abs(weights)  # rank by magnitude; sign doesn't affect quantile position
    order = np.argsort(scores)
    scores_sorted, w_sorted = scores[order], w[order]
    cumw = np.cumsum(w_sorted)
    cumw /= cumw[-1]

    quantiles = np.linspace(0, 1, n_bins + 1)
    edges = np.interp(quantiles, cumw, scores_sorted)
    edges[0], edges[-1] = 0.0, 1.0
    edges = np.unique(edges)  # dedupe if a point-mass spike collides multiple quantiles

    if len(edges) - 1 < n_bins:
        print(f"  NOTE: requested {n_bins} quantile bins on '{reference_proc}', "
              f"got {len(edges)-1} after deduping degenerate edges (point-mass spike).")
    return edges


# ---------------------------------------------------------------------------
# Surgical rebinning -- merge specific sparse bins post-hoc (2026-08-17)
#
# Found 2026-08-16: Signal's private HPlusCharm/SomeSMSignal LHE sample carries a
# ~26% negative-weight event fraction. In the score region where Signal has almost
# no statistics (qqZZ-quantile binning concentrates resolution where qqZZ lives,
# not Signal), a handful of raw events per bin lets that fraction fluctuate hard
# enough to flip individual bins negative -- 9 of 46 histograms (Signal nominal +
# 8 systematic variants) on the original 20-bin scheme. Never crashed combine
# (process totals stay positive) but a real, undiagnosed negative bin all the same.
#
# Fix: merge only the specific sparse bins that go negative into wide bins, leaving
# every other bin at full original resolution -- unlike uniform coarsening (10 or 8
# bins), this costs zero measured sensitivity (r unchanged at 309.5) because both
# merged regions were places Signal had essentially no statistics regardless of
# sign. Full diagnosis, event-by-event tracing, and the uniform-coarsening
# comparison that ruled it out: outputs/combine_run3_90160_ctag2d_negbin_rebinning/
# README.md and its scripts/01-05.
# ---------------------------------------------------------------------------

def parse_merge_ranges(spec):
    """Parse '2-4,7-10' into [(2, 4), (7, 10)] -- inclusive, 0-based bin-index
    ranges referring to bins in the just-computed quantile edges array."""
    ranges = []
    for part in spec.split(","):
        part = part.strip()
        if not part:
            continue
        lo, hi = part.split("-")
        lo, hi = int(lo), int(hi)
        if lo > hi:
            raise ValueError(f"--merge-bin-ranges: invalid range '{part}' (lo > hi)")
        ranges.append((lo, hi))
    return ranges


def merge_bin_edges(edges, merge_ranges):
    """Given quantile bin edges (n_bins+1 values) and a list of inclusive
    bin-index ranges to merge, drop the interior edges inside each range so
    each range becomes one wide bin. Ranges must not overlap."""
    n_bins = len(edges) - 1
    drop_idx = set()
    for lo, hi in merge_ranges:
        if not (0 <= lo <= hi <= n_bins - 1):
            raise ValueError(
                f"--merge-bin-ranges: range {lo}-{hi} out of bounds for "
                f"{n_bins} bins (valid bin indices: 0-{n_bins - 1})"
            )
        for i in range(lo + 1, hi + 1):
            if i in drop_idx:
                raise ValueError(
                    f"--merge-bin-ranges: overlapping ranges detected at edge index {i}"
                )
            drop_idx.add(i)
    return np.array([e for i, e in enumerate(edges) if i not in drop_idx])


# ---------------------------------------------------------------------------
# Build histograms
# ---------------------------------------------------------------------------

# Systematics whose normalization component is already covered by a separate
# flat lnN row (see write_datacard's QCDscale_qqZZ) -- decoupled here per the
# standard CMS LHE-scale treatment (drop normalization, keep acceptance+shape
# only: physicsdays_systematics.pdf slide 5 / HIG XS handbook Sec I.4.2) by
# rescaling the varied histogram back to the nominal integral before writing
# it out. Confirmed 2026-09-11 this was needed: qqZZ's scalevar_muR/muF
# combined normalization shift (quadrature ~+3.4%/-4.2%) closely matches the
# flat QCDscale_qqZZ lnN (4%) -- without this, Combine would see the same
# ~4% normalization uncertainty twice, once via the lnN and once baked into
# the shape template. Every other shape systematic here has no matching lnN
# and correctly keeps its full norm+acceptance+shape effect undecoupled.
NORM_DECOUPLED = {
    ("qqZZ", "scalevar_muR"),
    ("qqZZ", "scalevar_muF"),
}
# 2026-11-25: integral ratio varied/nominal of every NORM_DECOUPLED template before its rescaling, {(proc, syst, direction): r}; with HCZZ_QQZZ_SCALE_ASYM=1 write_datacard takes the QCDscale_qqZZ lnN from the qqZZ entries (asymmetric, our selection) instead of the flat 4%.
NORM_SHIFT = {}
# 2026-12-10: {(proc, syst, direction): inclusive (pre-selection) varied/nominal ratio}; a NORM_DECOUPLED template with an entry here is divided by it instead of rescaled to the in-window nominal integral, so it keeps its acceptance effect (Physics Days recipe: drop only the inclusive normalisation). Filled by the stitched builder for the Higgs scale templates (HCZZ_HIGGS_SCALE_INCL).
NORM_TARGET = {}
QQZZ_SCALE_ASYM = os.environ.get("HCZZ_QQZZ_SCALE_ASYM") == "1"


# ---------------------------------------------------------------------------
# Other_Higgs split into one process per production mode (2026-10-15)
# ---------------------------------------------------------------------------
# As in F. Heyen's cH(ZZ->4mu) thesis: every Higgs production mode its own process and
# templates, instead of one pooled Other_Higgs. Normalisation is unchanged (already per
# (era, dataset) via event_scale). second-brain Notes/hczz-scale-uncertainty-conventions-2026-10-15.md
HIGGS_SPLIT = {   # sample substring -> process (longest match wins in get_process_from_path)
    "GluGluHtoZZto4L":   "ggH",
    "VBFHto2Zto4L":      "VBF",
    "WminusH_Hto2Zto4L": "WminusH",
    "WplusH_Hto2Zto4L":  "WplusH",
    "ZHto2Zto4L":        "ZH",
    "TTH_Hto2Z":         "ttH",
    "bbH_Hto2Zto4L":     "bbH",
    "HPlusBottom":       "HPlusB",
    "2022preEEHB":       "HPlusB",
    "2022postEEHB":      "HPlusB",
    "2023preBPixHB":     "HPlusB",
    "2023postBPixHB":    "HPlusB",
}
PER_PROCESS_SCALE = ("scalevar_muR", "scalevar_muF")


def split_other_higgs(per_process_scale=False):
    """Replace Other_Higgs by the HIGGS_SPLIT processes everywhere (mapping, CLASS_NAMES,
    USABLE_SYST, JECSHIFTS_USABLE_PROCS, card columns, BR_HZZ4l). higgs_plus_c stays on ggH/VBF
    only. per_process_scale: the background scalevar_muR/muF become one pair per process
    (scalevar_muR_<proc>, same parquet column), qqZZ included (its normalisation stays
    decoupled into QCDscale_qqZZ); HPlusB gets none (weights broken, HPLUSBOTTOM_BUGGY_SYST) unless HCZZ_HB_TRANSFER=1."""
    global CLASS_NAMES, CARD_MC_PROCS, HIGGS_BKG_PROCS
    new = list(dict.fromkeys(HIGGS_SPLIT.values()))
    for k, v in HIGGS_SPLIT.items():
        assert PROCESS_MAPPING.get(k) == "Other_Higgs", k
        PROCESS_MAPPING[k] = v
    base = USABLE_SYST.pop("Other_Higgs")
    for p in new:
        USABLE_SYST[p] = set(base) - ({HF_NAME} if p not in HF_PROCS else set())
    CLASS_NAMES[:] = [c for c in CLASS_NAMES if c != "Other_Higgs"] + new
    CARD_MC_PROCS[:] = [c for c in CARD_MC_PROCS if c != "Other_Higgs"] + new
    HIGGS_BKG_PROCS[:] = new
    JECSHIFTS_USABLE_PROCS.discard("Other_Higgs")
    JECSHIFTS_USABLE_PROCS.update(new)
    if per_process_scale:
        for proc in ["qqZZ"] + new:
            for s_ in PER_PROCESS_SCALE:
                USABLE_SYST[proc].discard(s_)
                if proc == "HPlusB" and not HB_TRANSFER:
                    continue
                name = f"{s_}_{proc}"
                SYSTEMATICS[name] = dict(SYSTEMATICS[s_])     # same parquet column weight_scalevar_mu*
                USABLE_SYST[proc].add(name)
                if (proc, s_) in NORM_DECOUPLED:
                    NORM_DECOUPLED.add((proc, name))
        for s_ in PER_PROCESS_SCALE:
            if not any(s_ in u for u in USABLE_SYST.values()):
                del SYSTEMATICS[s_]
    print(f"Other_Higgs split into {new}; per-process background scale: {per_process_scale}")
    return new


def build_histograms(mc_data, zx_scores, zx_weights, jec_data=None):
    """
    Returns (histograms, histograms_var): parallel dicts, same keys.
    `histograms[name]` is the per-bin sum-of-weights (as before).
    `histograms_var[name]` is the per-bin sum-of-weights-SQUARED -- the true
    statistical variance of a weighted-MC bin. Needed so write_root_file can
    populate each template's real TH1::fSumw2 (see its docstring for why this
    matters for autoMCStats).
    """
    histograms = {}
    histograms_var = {}
    n_bins = len(MVA_BINS) - 1

    print(f"\n  {'Process':<15} {'n_events':>10} {'hist_integral':>14}")
    print("  " + "-" * 42)

    for proc in CLASS_NAMES:
        scores, weights, syst_scaled = mc_data[proc]
        if len(scores) == 0:
            histograms[proc] = np.zeros(n_bins)
            histograms_var[proc] = np.zeros(n_bins)
            print(f"  {proc:<15} {'(empty)':>10}")
            continue
        h, _ = np.histogram(scores, bins=MVA_BINS, weights=weights)
        h2, _ = np.histogram(scores, bins=MVA_BINS, weights=weights ** 2)
        histograms[proc] = h.astype(np.float64)
        histograms_var[proc] = h2.astype(np.float64)
        print(f"  {proc:<15} {len(scores):>10} {h.sum():>14.4f}")

        for syst, by_dir in syst_scaled.items():
            for direction, w in by_dir.items():
                if len(w) != len(scores):
                    print(f"  WARNING: {proc}/{syst}{direction} length mismatch "
                          f"({len(w)} vs {len(scores)}) -- skipping")
                    continue
                hs, _ = np.histogram(scores, bins=MVA_BINS, weights=w)
                hs2, _ = np.histogram(scores, bins=MVA_BINS, weights=w ** 2)
                if (proc, syst) in NORM_DECOUPLED and hs.sum() > 0:
                    # Rescale the whole template to the nominal integral --
                    # removes the normalization shift (already covered by
                    # this (proc,syst)'s matching flat lnN), keeps only the
                    # per-bin acceptance+shape distortion. Variance scales as
                    # the square of the same factor: Var(c*X) = c^2 * Var(X).
                    NORM_SHIFT[(proc, syst, direction)] = hs.sum() / h.sum()
                    c = 1.0 / NORM_TARGET[(proc, syst, direction)] if (proc, syst, direction) in NORM_TARGET else h.sum() / hs.sum()
                    hs = hs * c
                    hs2 = hs2 * c ** 2
                histograms[f"{proc}_{syst}{direction}"] = hs.astype(np.float64)
                histograms_var[f"{proc}_{syst}{direction}"] = hs2.astype(np.float64)

        # JES/JER (and other object-shift) systematics: independent samples,
        # not a weight ratio on `scores`/`weights` above -- histogram their
        # own (scores, weights) arrays directly against the same MVA_BINS.
        if jec_data is not None:
            for syst in JECSHIFTS_SYSTEMATICS:
                for direction in ("Up", "Down"):
                    jscores, jweights = jec_data.get(proc, {}).get(syst, {}).get(
                        direction, (np.array([]), np.array([]))
                    )
                    if len(jscores) == 0:
                        continue
                    hs, _ = np.histogram(jscores, bins=MVA_BINS, weights=jweights)
                    hs2, _ = np.histogram(jscores, bins=MVA_BINS, weights=jweights ** 2)
                    histograms[f"{proc}_{syst}{direction}"] = hs.astype(np.float64)
                    histograms_var[f"{proc}_{syst}{direction}"] = hs2.astype(np.float64)

    if len(zx_scores) > 0:
        h, _ = np.histogram(zx_scores, bins=MVA_BINS, weights=zx_weights)
        h2, _ = np.histogram(zx_scores, bins=MVA_BINS, weights=zx_weights ** 2)
        histograms["ZX"] = h.astype(np.float64)
        histograms_var["ZX"] = h2.astype(np.float64)
        print(f"  {'ZX':<15} {len(zx_scores):>10} {h.sum():>14.4f}")
    else:
        histograms["ZX"] = np.zeros(n_bins)
        histograms_var["ZX"] = np.zeros(n_bins)

    if PDF_EIG:
        collapse_pdf_eig(histograms, histograms_var)
    return histograms, histograms_var


# ---------------------------------------------------------------------------
# Write ROOT file
# ---------------------------------------------------------------------------

def write_root_file(histograms, histograms_var, output_dir,
                     filename="histograms_mva_with_zx.root", include_zx=True):
    """
    Each MC/ZX template is written as a Weight()-storage `hist.Hist` so its true
    per-bin variance (sum of w^2, from build_histograms) lands in the ROOT
    file's TH1::fSumw2 array -- NOT the previous bare-(values,edges)-tuple
    write, which leaves fSumw2 empty. Confirmed by direct round-trip test
    (2026-09-17): with an empty fSumw2, ROOT/uproot readback falls back to a
    Poisson proxy (variance = max(content, 0)) -- EXACTLY ZERO for any
    negative-content bin (already known to occur in Signal's low-score-tail
    templates, see scan_negative_bins/--merge-bin-ranges), and a systematic
    underestimate everywhere else a bin mixes large positive- and
    negative-weight MC events (true variance = sum(w^2) can be ~2x the naive
    Poisson mean=variance assumption for this analysis's ~25%-negative-weight
    Signal/HPlusBottom MC). Combine's Barlow-Beeston-lite autoMCStats nuisance
    needs a well-defined, non-degenerate effective event count
    (n_eff = content^2/variance) per bin -- the old zero/wrong-Sumw2 files
    could never supply one, at any --automcstats-threshold. This is the
    concrete mechanism behind the non-convergence documented in
    README_HcZZ.md's 2026-08-19 update (11.5h test, thresholds 10/50/100,
    zero quantiles produced). Fixed here 2026-09-17.
    """
    path = os.path.join(output_dir, filename)
    nominal_procs = CARD_MC_PROCS + (["ZX"] if include_zx else [])
    # 2026-11-26: build the file on local disk, verify every object, then copy to the output dir and byte-compare (direct uproot.recreate on /eos left a stale 43-byte FreeSegments fragment inside h_qqZZ_ps_fsrUp of tagrank_tag 2024_kappa_hbst: eosxd reordered uproot's overlapping in-place writes)
    import tempfile, shutil
    tmpdir = tempfile.mkdtemp(prefix="hczz_root_", dir=os.environ.get("_CONDOR_SCRATCH_DIR") or os.environ.get("TMPDIR") or "/tmp")
    final_path, path = path, os.path.join(tmpdir, filename)
    with uproot.recreate(path, compression=None) as f:
        for proc, h in histograms.items():
            if proc == "ZX" and not include_zx:
                continue  # --skip-zx: never write the ZX histogram at all
            hw = hist.Hist(hist.axis.Variable(MVA_BINS), storage=hist.storage.Weight())
            hw.view().value = h
            hw.view().variance = histograms_var[proc]
            f[f"h_{proc}"] = hw
        # Asimov data_obs = sum of NOMINAL process histograms only -- must not
        # include the systematic-varied Up/Down histograms also stored here.
        # Left as a plain (values, edges) tuple deliberately: Combine's binned
        # likelihood treats observed data as Poisson-counted by construction
        # (RooDataHist), it does not read Sumw2 off data_obs the way it does
        # for autoMCStats' MC templates above.
        data_obs = sum(histograms[p] for p in nominal_procs if p in histograms)
        f["h_data_obs"] = (data_obs, MVA_BINS)
    expected = {f"h_{p}": h for p, h in histograms.items() if include_zx or p != "ZX"}
    expected["h_data_obs"] = data_obs
    with uproot.open(path) as f:
        keys = set(f.keys(cycle=False))
        missing = sorted(set(expected) - keys)
        bad = [k for k, h in expected.items() if k in keys and not np.allclose(f[k].values(), h, rtol=1e-6, atol=0.0)]
    if missing or bad:
        raise RuntimeError(f"write_root_file: local readback failed, missing {missing[:5]} wrong {bad[:5]}")
    with open(path, "rb") as fl:
        local_bytes = fl.read()
    for attempt in range(3):
        shutil.copyfile(path, final_path + ".tmp")
        with open(final_path + ".tmp", "rb") as fl:
            if fl.read() == local_bytes:
                break
        print(f"  WARNING: copy {attempt + 1} of {filename} differs from the local file, retrying")
    else:
        raise RuntimeError(f"write_root_file: {final_path} differs from the verified local file after 3 copies")
    os.replace(final_path + ".tmp", final_path)
    shutil.rmtree(tmpdir, ignore_errors=True)
    print(f"\n  ROOT file: {final_path} ({len(expected)} objects verified, byte-identical copy)")
    return final_path


# ---------------------------------------------------------------------------
# Write datacard
# ---------------------------------------------------------------------------

def check_jecshift_yields(histograms, max_rel=0.15):
    """Refuse to write a card whose JES/JER template yield is >15% off nominal.
    On 2026-09-24 an EOS listing flake silently dropped ~21% of the
    Other_Higgs CMS_res_m Up files (43.06 vs 55.24); that card had CMS_res_m
    as the #1 impact (126.6) and a limit of 412 instead of 342."""
    bad = []
    for p in CARD_MC_PROCS:
        nom = histograms.get(p)
        if nom is None or nom.sum() <= 0:
            continue
        for syst in JECSHIFTS_SYSTEMATICS:
            for d in ("Up", "Down"):
                h = histograms.get(f"{p}_{syst}{d}")
                # 2026-11-19 sidebands: HCZZ_JECCHECK_MIN_EVENTS skips templates within that many events of the nominal (signal/H+b
                # ~1e-3 events outside 105-160 give "0.000 vs 0.000" failures); default 0 = unchanged check
                if h is not None and abs(h.sum() - nom.sum()) <= float(os.environ.get("HCZZ_JECCHECK_MIN_EVENTS", "0")):
                    continue
                if h is not None and abs(h.sum() / nom.sum() - 1) > max_rel:
                    bad.append(f"{p}_{syst}{d}: {h.sum():.3f} vs nominal {nom.sum():.3f}")
    if bad:
        raise RuntimeError("JES/JER template yield >15% off nominal (incomplete read?):\n  " + "\n  ".join(bad))


def write_datacard(histograms, root_filename, output_dir, include_zx=True, automcstats_threshold=None):
    check_jecshift_yields(histograms)
    dc_path = os.path.join(output_dir, "datacard_mva_with_zx.txt" if include_zx else "datacard_no_zx.txt")

    empty = [p for p in CARD_MC_PROCS if p not in histograms or histograms[p].sum() <= 0]
    if empty:   # e.g. bbH after split_other_higgs: no scored sample (2026-10-15)
        print(f"  NOTE: processes with no events left out of the card: {empty}")
    procs    = [p for p in CARD_MC_PROCS if p not in empty] + (["ZX"] if include_zx else [])
    proc_idx = list(range(len(procs)))
    yields   = {p: histograms[p].sum() for p in procs}

    col_w = 16

    def row(label, values):
        return label + "".join(f"{v:<{col_w}}" for v in values) + "\n"

    with open(dc_path, "w") as dc:
        dc.write(f"# H+c → ZZ → 4l: MVA shape analysis "
                 f"{'with Z+X background' if include_zx else '-- NO Z+X (MC-only, --skip-zx)'}\n")
        dc.write(f"# Mass window: {MASS_WINDOW[0]}–{MASS_WINDOW[1]} GeV  |  Lumi: {TOTAL_LUMI_PB:.1f} pb^-1\n")
        dc.write(f"# Discriminant: mva_score_Signal (4-class MLP)\n")
        dc.write(f"imax 1\njmax {len(procs)-1}\nkmax *\n")
        dc.write("-" * 80 + "\n")
        dc.write(f"shapes * * {root_filename} h_$PROCESS h_$PROCESS_$SYSTEMATIC\n")
        dc.write("-" * 80 + "\n")
        dc.write("bin         hczz\n")
        dc.write("observation -1\n")
        dc.write("-" * 80 + "\n")
        dc.write(row("bin         ", ["hczz"] * len(procs)))
        dc.write(row("process     ", procs))
        dc.write(row("process     ", [str(i) for i in proc_idx]))
        dc.write(row("rate        ", [f"{yields[p]:.6f}" for p in procs]))
        dc.write("-" * 80 + "\n")

        def syst_row(name, stype, vals):
            line = f"{name:<24} {stype:<8}"  # 2026-11-10: always a separator (CMS_scale_j_Absolute_2022 = 25 chars ran into "shape")
            for p in procs:
                line += f"{vals.get(p, '-'):<{col_w}}"
            return line + "\n"

        if os.environ.get("HCZZ_LUMI_RUN3") == "1":
            # 2026-11-25: LUM POG Run-3 recommendation (TWiki LumiRecommendationsRun3 r39, 2026-06-11; indico 1617597): 2022/2023/2024 = 1.4/1.3/1.6%, correlated via 3 reduced lnN's lumi_1..3 (restricted to 2022+2023 it equals the official 2-year table). A card summing several years gets 1 + sum_y f_y (k_iy - 1), f_y = year share of the card lumi (exact to first order); the same names in the 2022/23 and 2024 cards give the official correlation in combineCards (decorrelate_2024.py leaves lumi_* alone). Not on ZX (data-driven). 2025 (5%, uncorrelated) not in the scheme -> SystemExit.
            lumi_pog = {"2022": (1.0138, 1.0, 1.0), "2023": (1.0017, 1.0127, 1.0), "2024": (1.0020, 1.0068, 1.0144)}
            lumi_year = defaultdict(float)
            for era in ERAS:
                lumi_year[era[:4]] += LUMINOSITY_PB[era]
            missing = sorted(set(lumi_year) - set(lumi_pog))
            if missing:
                raise SystemExit(f"HCZZ_LUMI_RUN3: no LUM POG scheme for {missing}")
            tot = sum(lumi_year.values())
            for i in range(3):
                k = 1 + sum((lumi_pog[yr][i] - 1) * lum / tot for yr, lum in lumi_year.items())
                if k > 1.00005:
                    dc.write(syst_row(f"lumi_13p6TeV_{i + 1}", "lnN", {p: f"{k:.4f}" for p in procs if p != "ZX"}))
        elif os.environ.get("HCZZ_LUMI_SPLIT"):
            # 2026-11-03: one lnN per data-taking year, HCZZ_LUMI_SPLIT="2022:1.014,2023:<k>" (official values,
            # no default). Each MC process gets 1 + (k - 1) * f_year with f_year = that year's share of the
            # luminosity in the card's eras (MC yields scale with lumi). Not on ZX: it is estimated from data.
            unc = dict(t.split(":") for t in os.environ["HCZZ_LUMI_SPLIT"].split(","))
            lumi_year = defaultdict(float)
            for era in ERAS:
                lumi_year[era_year(era)] += LUMINOSITY_PB[era]
            tot = sum(lumi_year.values())
            for yr, lum in sorted(lumi_year.items()):
                if yr not in unc:
                    raise SystemExit(f"HCZZ_LUMI_SPLIT has no value for {yr}")
                val = f"{1 + (float(unc[yr]) - 1) * lum / tot:.4f}"
                dc.write(syst_row(f"lumi_13p6TeV_{yr}", "lnN", {p: val for p in procs if p != "ZX"}))
        else:
            dc.write(syst_row("lumi_Run3",     "lnN", {p: "1.014" for p in procs}))
        # QCDscale_gg / pdf_gg / kfactor_ggZZ: rate lnN's retained only where a
        # real per-event shape systematic isn't available (Signal's LHE
        # weights are anomalous -- see analysis/corrections/lhepdf.py note;
        # ggZZ has no LHEScaleWeight branch at all). Values matched to
        # HIG-24-013 (AN2023_157_v10) Table 15 2026-08-28: QCD scale (gg)
        # 3.9%, PDF set (gg) 3.2%, gg->ZZ k-factor 10% -- three separate
        # nuisances in the official analysis, previously collapsed into one
        # 5% pdf_gg placeholder plus a mislabeled "QCDscale_ggZZ" (that 10%
        # value was already correct, just named after the wrong physics --
        # it's the k-factor uncertainty, not a QCD-scale uncertainty).
        # kfactor_ggZZ below is the UNCERTAINTY on the GGZZ_KFACTOR=2.27
        # central-value correction now applied to ggZZ's EXPECTED_YIELDS
        # above (fixed 2026-09-13 -- previously this 10% lnN was the only
        # place the k-factor appeared at all, i.e. the ~2.27x central-value
        # correction itself was silently missing from every histogram).
        dc.write(syst_row("QCDscale_gg",   "lnN", {"ggZZ": "1.039", "Signal": "1.039"}))
        dc.write(syst_row("pdf_gg",        "lnN", {"ggZZ": "1.032", "Signal": "1.032"}))
        if not ZZ_KFACTOR_WEIGHTS:   # else: computed kfactor_ggZZ_<source> shapes (SYSTEMATICS)
            dc.write(syst_row("kfactor_ggZZ",  "lnN", {"ggZZ": "1.10"}))
        # Added 2026-08-17, sourced from Felix Heyen thesis Appendix D (no
        # per-event weight column exists for either -- pure rate lnN):
        # BR_HZZ4l=2% CHASED 2026-09-14, inconclusive-but-plausible (not a
        # clean confirm like QCDscale_qqZZ, not a bug): the real HIG-24-013
        # text (arXiv:2501.14849) does NOT apply this at all -- "The effect
        # of theoretical uncertainties on the signal is negligible for the
        # present analysis and is not included in the fit." Checked the
        # primary source instead (LHCHWG "SM Higgs-Boson Branching Ratios
        # with Uncertainties", arXiv:1107.5909): "Both TU and PU on the
        # important channels H->ZZ and H->WW remain at the level of 1% over
        # the full mass range, giving rise to a total uncertainty below 3%"
        # -- a 1-3% range, not a single quoted point value. 2% sits inside
        # that range (plausible) but isn't independently pinned down the way
        # QCDscale_qqZZ was. HIG-24-013 not using this uncertainty at all
        # doesn't make 2% wrong here -- this is a coupling-extraction search
        # (kappa_c), more sensitive to the assumed B(H->ZZ->4l) than a
        # fiducial-xsec measurement is, so including it (per the Heyen
        # thesis) is a reasonable, independent methodological choice, not
        # something HIG-24-013 itself validates or contradicts. No numeric
        # change. See hczz_physicsdays_systematics_audit memory.
        dc.write(syst_row("BR_HZZ4l",      "lnN", {"Signal": "1.02", **{p: "1.02" for p in HIGGS_BKG_PROCS}}))
        # QCDscale_qqZZ=4% CONFIRMED EXACT 2026-09-14 against the real HIG-24-013
        # text (arXiv:2501.14849, "Measurements of Higgs boson production cross
        # section in the four-lepton final state... 13.6 TeV"): "this yields an
        # overall 4% effect" for the qq->ZZ renormalization/factorization scale
        # variation. High confidence, not a placeholder.
        if QQZZ_SCALE_ASYM:
            # 2026-11-25: rate part of our own qqZZ muR/muF variations (the shift removed from the scalevar templates, NORM_SHIFT), per nuisance the largest upward / downward shift of its Up/Down pair, muR and muF in quadrature -> kdown/kup. Same construction as the 2026-09-11 check (+3.4/-4.2%); HIG-24-013 uses +3.25/-4.2% (AN-23-157 Table 15).
            up = dn = 0.0
            for s_ in sorted({s for (p, s, d) in NORM_SHIFT if p == "qqZZ" and s.startswith("scalevar_mu")}):
                rs_ = [NORM_SHIFT[("qqZZ", s_, d)] - 1 for d in ("Up", "Down") if ("qqZZ", s_, d) in NORM_SHIFT]
                up += max([0.0] + rs_) ** 2
                dn += max([0.0] + [-r for r in rs_]) ** 2
            if up == 0 and dn == 0:
                raise SystemExit("HCZZ_QQZZ_SCALE_ASYM: no qqZZ scalevar rate shifts recorded (NORM_SHIFT empty)")
            qq_val = f"{1 - dn ** 0.5:.4f}/{1 + up ** 0.5:.4f}"
            print(f"  QCDscale_qqZZ from our muR/muF rate shifts: {qq_val} ({ {k: round(v, 4) for k, v in NORM_SHIFT.items() if k[0] == 'qqZZ'} })")
            dc.write(syst_row("QCDscale_qqZZ", "lnN", {"qqZZ": qq_val}))
        else:
            dc.write(syst_row("QCDscale_qqZZ", "lnN", {"qqZZ": "1.04"}))
        # DECOUPLED from scalevar_muR/muF 2026-09-11 (see NORM_DECOUPLED in
        # build_histograms): this lnN carries the qqZZ QCD-scale
        # NORMALIZATION only; the matching per-event scalevar_muR/muF shape
        # templates are rescaled to the nominal integral before being
        # written, so they contribute acceptance+shape only. Before this fix
        # the two nuisances double-counted the same ~4% normalization
        # uncertainty (scalevar_muR/muF's own undecoupled normalization shift
        # measured at quadrature ~+3.4%/-4.2%, right on top of this lnN).
        # NOTE (checked 2026-08-21, no code change): HIG-24-013 (AN2023_157_v10,
        # Table 15) quotes a separate "PDF set (qq->ZZ): +3.1/-3.4%" rate
        # uncertainty alongside pdf_gg above -- but unlike ggZZ/Signal (whose
        # lhe_pdf is excluded from USABLE_SYST, hence the pdf_gg lnN
        # placeholder), qqZZ DOES have a real, validated per-event lhe_pdf
        # shape systematic already wired in below (USABLE_SYST["qqZZ"]
        # includes lhe_pdf, measured ~2.8% -- see hczz_combine_systematics
        # memory). Adding a pdf_qq lnN on top would double-count the same
        # PDF uncertainty via two different nuisances. No gap here.
        if include_zx:
            # ZX_norm=30% -- previously uncited (unlike every other lnN above).
            # Investigated + cited 2026-09-14 (physicsdays_systematics.pdf
            # framework audit follow-up): the real HIG-24-013 text
            # (arXiv:2501.14849) states the reducible Z+X background's
            # normalization uncertainty is a quadrature combination of THREE
            # sources -- CR statistics, misID-rate +/-1sigma variation, and
            # background-composition difference -- "between 25% and 46%,
            # depending on the final state" (per-4e/4mu/2e2mu/2mu2e in the
            # official analysis, which this single-bin "hczz" card does not
            # split out). 30% sits inside that real range. Independently
            # cross-checked the CR-statistics component alone directly from
            # pkatris's actual production data (the same
            # zx_background_mva_pkatris parquets this datacard reads):
            # sqrt(sum(zx_weight_sq))/sum(zx_weight) = 5.61% across all 4 eras
            # (net yield 133.2386, matches this script's own load_zx_parquets
            # output exactly -- NOTE 2026-09-23: 133.24 is pkatris's inclusive-
            # m4l yield, fed in unwindowed by the old load_zx_parquets; the
            # [100,150] yield is 43.83, and the current CR_merged estimate is
            # 32.60). That's much smaller than 30%, consistent with
            # the official uncertainty being dominated by the misID-rate/
            # composition systematics rather than raw CR statistics for a
            # large real dataset -- not a contradiction. The misID-variation
            # and composition-difference components are not independently
            # derived in this codebase; 30% is accepted as a defensible
            # representative point in the real 25-46% range, not a precisely
            # derived single-bin-equivalent number. See
            # hczz_physicsdays_systematics_audit memory for the full
            # investigation.
            dc.write(syst_row("ZX_norm", "lnN", {"ZX": "1.30"}))

        dc.write(f"\n# Shape systematics from per-event weight variations (Up/Down\n")
        dc.write(f"# histograms in the ROOT file); coefficient 1 = process has it.\n")
        for syst in SYSTEMATICS:
            vals = {p: "1" for p in procs if syst in USABLE_SYST.get(p, set())}
            if not vals:
                continue
            dc.write(syst_row(syst, "shape", vals))

        # JES/JER (object-shift) shape systematics -- independent-sample
        # templates, not per-event weight ratios (see JECSHIFTS_SYSTEMATICS'
        # docstring). Only written for a (process, syst) pair whose Up/Down
        # histograms actually exist (i.e. --jecshifts-dir was passed and real
        # events were found there) -- silently absent otherwise, so this is a
        # no-op, backward-compatible default when the flag isn't used.
        jec_rows_written = False
        for syst in JECSHIFTS_SYSTEMATICS:
            vals = {
                p: "1" for p in procs
                if f"{p}_{syst}Up" in histograms and f"{p}_{syst}Down" in histograms
            }
            if not vals:
                continue
            if not jec_rows_written:
                dc.write(f"\n# JES/JER object-shift shape systematics (independently\n")
                dc.write(f"# reprocessed-and-rescored samples, not weight ratios)\n")
                jec_rows_written = True
            dc.write(syst_row(syst, "shape", vals))

        # No free ZX rateParam (removed 2026-09-23). There is no Z+X control
        # region in this fit, so a free ZX_rate [0.1,10] was constrained only by
        # the SR Asimov itself (-42%/+55% at 32.6 events), double-counting
        # ZX_norm (whose impact it reduced to ~0) and inflating the Z+X impact
        # (#3, 83). The fake-rate Z+X normalization is carried by the ZX_norm
        # lnN alone, as in HIG-24-013 (25-46% lnN) and Felix Heyen's thesis
        # (100% lnN). Limit effect: 353.0 -> 352.5.

        # autoMCStats: OFF BY DEFAULT since 2026-08-19 (was silently on-by-default
        # 2026-08-18/19, a real regression against the standing decision below --
        # caught and fixed the same day). Root-caused: at every threshold tested
        # (10/50/100), AsymptoticLimits fails to converge at all (11.5h, zero
        # quantiles produced) -- this analysis's ~25% negative-weight Signal/
        # HPlusBottom MC makes autoMCStats's Barlow-Beeston nuisances numerically
        # degenerate. NOT a resolved gap -- per-bin MC-stat uncertainty currently
        # has no coverage at all; see README_HcZZ.md's 2026-08-19 dated update
        # under Systematics for the open follow-up items. Pass
        # --automcstats-threshold <n> explicitly to opt back in for testing.
        if automcstats_threshold is not None:
            dc.write(f"\nhczz autoMCStats {automcstats_threshold}\n")

    print(f"  Datacard:  {dc_path}")
    return dc_path


# ---------------------------------------------------------------------------
# Print summary
# ---------------------------------------------------------------------------

def print_summary(histograms, include_zx=True):
    procs = CARD_MC_PROCS + (["ZX"] if include_zx else [])
    print(f"\n{'Process':<15} {'Yield in [{},{}] GeV'.format(*MASS_WINDOW):>20}")
    print("-" * 38)
    total_bkg = 0
    for p in procs:
        y = histograms[p].sum()
        if p != "Signal":
            total_bkg += y
        print(f"  {p:<13} {y:>12.4f}")
    print("-" * 38)
    print(f"  {'Total bkg':<13} {total_bkg:>12.4f}")
    sig = histograms["Signal"].sum()
    if total_bkg > 0:
        print(f"  S/sqrt(B) = {sig/total_bkg**0.5:.4f}")


# ---------------------------------------------------------------------------
# Negative-bin scan -- automatic post-build safety net (2026-08-17). Never
# blocks/clips anything (per this project's standing "root-cause, don't paper
# over" rule) -- just reports, so a future negative bin gets noticed
# immediately instead of sitting undiagnosed the way this one did.
# ---------------------------------------------------------------------------

def scan_negative_bins(histograms, include_zx=True):
    print("\n[Negative-bin scan]")
    n_checked, flagged = 0, []
    for name, h in histograms.items():
        if name == "ZX" and not include_zx:
            continue
        n_checked += 1
        neg = np.where(h < 0)[0]
        if len(neg):
            flagged.append((name, [(int(i), float(h[i])) for i in neg], float(h.sum())))
    print(f"  Histograms checked: {n_checked}  |  with negative bins: {len(flagged)}")
    for name, bins, total in flagged:
        print(f"    h_{name}: total={total:.4e}  negative_bins={bins}")
    if not flagged:
        print("  Clean -- no negative bins in any process/systematic template.")
    return flagged


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(
        description="Build combine histograms and datacards from test-set scored parquets"
    )
    parser.add_argument(
        "--scored-dir",
        default="/eos/user/s/snandaku/higgscharm/outputs/hplusc_mva_4class_ctag2d_scored_v4",
        help="Directory with MVA-scored parquets from the ctag2d WORKFLOW VARIANT "
             "(hplusc_mva_4class_ctag2d.yaml) -- NOT the production hplusc_mva_4class "
             "scored dir, which never has a weight_CMS_ctag2d_* column. Does not exist "
             "until that workflow has been run + scored. _v4 (default since 2026-08-29) "
             "is the first rebuild built on a genuinely complete (100% of every "
             "PROCESS_MAPPING-relevant dataset) production tree AND the first to carry "
             "the lhescale.py Up/Down-swap fix (see README_HcZZ.md 2026-08-29 dated "
             "entry) -- production reference is now r=219.0/kappa_c=40.64, down from "
             "_v2's r=301.0/kappa_c=54.86. _v2/_v3 predate the lhescale.py fix and "
             "silently reproduce the stale swapped-label result.",
    )
    parser.add_argument(
        "--sumw-dir",
        default="/eos/user/s/snandaku/higgscharm/outputs/hplusc_mva_4class_ctag2d",
        help="Base parquet production directory (ctag2d workflow variant) containing "
             "<era>/<dataset>/sumw/*.json sidecars (true pre-selection sum of genWeight "
             "per chunk)",
    )
    parser.add_argument(
        "--jecshifts-dir",
        default=None,
        help="Directory with JES/JER (object-shift) MVA-scored parquets from the "
             "hplusc_mva_4class_ctag2d_jecshifts workflow "
             "(<era>/<dataset>_<n>/base/<syst>_<year>{Up,Down}/*.parquet). Adds "
             "CMS_scale_j/CMS_res_j/CMS_scale_m/CMS_res_m as shape systematics, built "
             "from independently reprocessed-and-rescored samples rather than a "
             "weight-ratio column (see JECSHIFTS_SYSTEMATICS docstring). Default: not "
             "included (backward-compatible; the datacard/combine numbers are "
             "unaffected unless this is passed).",
    )
    parser.add_argument(
        "--zx-dir",
        default="/eos/user/s/snandaku/Analysis/zx_background_mva_os_90160_featmajor",
        help="Directory with ZX MVA parquets (zx_background_mva_ss or _os). Default "
             "fixed 2026-08-17: the inherited default (from create_datacards.py's own "
             "'_ss_90160' -- same-sign) does NOT match what every documented reference "
             "result in this repo was actually built with (OS/opposite-sign, "
             "'_featmajor'). Confirmed the hard way: with the old SS default, the "
             "otherwise-identical --original preset in ../run_pipeline.sh silently gives "
             "r=364.5, not the documented r=317.0. create_datacards.py itself (the "
             "separate 1D-SF production script, untouched) still carries the stale SS "
             "default -- this divergence is deliberate, ctag2d-pipeline-local only.",
    )
    parser.add_argument(
        "--output",
        default="/eos/user/s/snandaku/Higgscharmnew/higgscharm/combine/outputs/combine_run3_100150_ctag2d",
        help="Output directory for ROOT file and datacard (ctag2d variant -- kept "
             "separate from the production combine_run3_90160/ dir). Note: this "
             "deliberately diverges from create_datacards.py's own default "
             "(/eos/user/s/snandaku/Analysis/combine_run3_90160_v5), which still follows "
             "the project's long-standing Analysis/combine_run3_* results-archive "
             "convention documented in README_HcZZ.md -- ctag2d's output was moved under "
             "Higgscharmnew/higgscharm/combine/ instead, by explicit user request 2026-08-16, to keep "
             "it colocated with the combine software build it was produced with.",
    )
    parser.add_argument(
        "--binning",
        choices=["equal", "quantile"],
        default="quantile",
        help="'equal': fixed 20 equal-width [0,1] bins (old default, wastes most "
             "bins on the mva_score_Signal distribution's low-score pile-up). "
             "'quantile': variable-width bins from qqZZ-weighted quantiles "
             "(default) -- see compute_quantile_bins().",
    )
    parser.add_argument(
        "--n-bins", type=int, default=20,
        help="Number of bins (equal-width) or quantile bins requested (quantile "
             "may return fewer after deduping degenerate edges).",
    )
    parser.add_argument(
        "--bin-edges", default=None,
        help="Explicit comma-separated mva_score_Signal bin edges (must start at 0 "
             "and end at 1, strictly increasing), e.g. the optimised binning of "
             "Analysis/optbin_2026_10_21. Overrides --binning/--n-bins. Default: "
             "none (quantile binning as before).",
    )
    parser.add_argument(
        "--merge-bin-ranges", default=None,
        help="'Surgical rebin' (2026-08-17): comma-separated inclusive bin-index "
             "ranges (0-based, into the just-computed --n-bins quantile edges) to "
             "merge into single wide bins, e.g. '2-4,7-10'. Fixes the negative-bin "
             "issue found in Signal's low-score-tail templates at zero measured "
             "sensitivity cost (see outputs/combine_run3_90160_ctag2d_negbin_"
             "rebinning/README.md). Empirically tuned for --n-bins 20 on the current "
             "data -- re-diagnose (scripts/01-05 in that README) if the underlying "
             "parquets change enough to shift the quantile edges. Default: no "
             "merging (original behavior, may contain negative bins).",
    )
    parser.add_argument(
        "--skip-zx", action="store_true",
        help="Exclude Z+X (reducible background) entirely: don't read --zx-dir, no "
             "ZX process/row/rateParam in the datacard. Writes datacard_no_zx.txt "
             "instead of datacard_mva_with_zx.txt.",
    )
    parser.add_argument(
        "--automcstats-threshold", type=int, default=None,
        help="autoMCStats effective-event-count cutoff. OFF by default (2026-08-19) "
             "-- confirmed non-convergent at every threshold tested (10/50/100, "
             "11.5h each, zero quantiles produced), see the USABLE_SYST comment "
             "above and README_HcZZ.md. Pass a value to opt back in for testing.",
    )
    args = parser.parse_args()

    os.makedirs(args.output, exist_ok=True)

    print("=" * 70)
    print("H+c → ZZ → 4l  |  Combine datacard builder")
    print(f"Mass window : {MASS_WINDOW[0]}–{MASS_WINDOW[1]} GeV")
    print(f"Total lumi  : {TOTAL_LUMI_PB:.1f} pb^-1")
    print(f"Binning     : {args.binning} ({args.n_bins} bins requested)")
    print("=" * 70)

    # 1a. True pre-selection sumw per process (for correct xs*lumi normalization)
    print(f"\n[1a] Pre-selection sumw per (era, dataset group)\n    Dir: {args.sumw_dir}")
    sumw_by_group = load_sumw_by_group(args.sumw_dir)

    # 1b. MC: shapes + normalization from all scored parquets (xs × lumi scaled)
    print(f"\n[1b] MC scored parquets\n    Dir: {args.scored_dir}")
    mc_data = load_mc_scored_parquets(args.scored_dir, sumw_by_group)

    # 1c. Bin edges -- must happen after mc_data is loaded (quantile binning
    # is data-driven) and before any histogram is filled.
    global MVA_BINS
    if args.bin_edges:
        MVA_BINS = np.array([float(x) for x in args.bin_edges.split(",")])
        if MVA_BINS[0] != 0.0 or MVA_BINS[-1] != 1.0 or np.any(np.diff(MVA_BINS) <= 0):
            raise ValueError(f"--bin-edges must start at 0, end at 1 and increase: {MVA_BINS}")
    elif args.binning == "quantile":
        MVA_BINS = compute_quantile_bins(mc_data, n_bins=args.n_bins)
    else:
        MVA_BINS = np.linspace(0, 1, args.n_bins + 1)
    print(f"\n[1c] Bin edges ({len(MVA_BINS)-1} bins):\n    {np.round(MVA_BINS, 4)}")

    if args.merge_bin_ranges:
        merge_ranges = parse_merge_ranges(args.merge_bin_ranges)
        MVA_BINS = merge_bin_edges(MVA_BINS, merge_ranges)
        print(f"\n[1c'] Surgical rebin applied ({args.merge_bin_ranges}) -> "
              f"{len(MVA_BINS)-1} bins:\n    {np.round(MVA_BINS, 4)}")

    # 2. Z+X
    if args.skip_zx:
        print("\n[2] Z+X background: SKIPPED (--skip-zx)")
        zx_scores, zx_weights = np.array([]), np.array([])
    else:
        print(f"\n[2] Z+X background\n    Dir: {args.zx_dir}")
        zx_scores, zx_weights = load_zx_parquets(args.zx_dir)

    # 2b. JES/JER (object-shift systematics), optional
    # 2026-11-26: HCZZ_NO_SHIFTS=1 skips the shift loading itself too (the stitched loader needs per-shift sumw-table entries that a nominal-only production has not; failed the tagrank card2223 with "no 'jec' entries")
    if args.jecshifts_dir and os.environ.get("HCZZ_NO_SHIFTS") == "1":
        print("\n[2b] JES/JER object-shift systematics: SKIPPED (HCZZ_NO_SHIFTS=1)")
        jec_data = None
    elif args.jecshifts_dir:
        print(f"\n[2b] JES/JER object-shift systematics\n    Dir: {args.jecshifts_dir}")
        jec_data = load_jecshifts_scored_parquets(args.jecshifts_dir, sumw_by_group)
    else:
        print("\n[2b] JES/JER object-shift systematics: SKIPPED (--jecshifts-dir not set)")
        jec_data = None

    # 3. Build histograms
    print("\n[3] Building histograms")
    histograms, histograms_var = build_histograms(mc_data, zx_scores, zx_weights, jec_data=jec_data)
    if args.skip_zx:
        histograms.pop("ZX", None)
        histograms_var.pop("ZX", None)

    # 4. Write output
    print("\n[4] Writing output")
    root_filename = "histograms_mva_with_zx.root" if not args.skip_zx else "histograms_no_zx.root"
    root_file = write_root_file(histograms, histograms_var, args.output, filename=root_filename, include_zx=not args.skip_zx)
    dc_path = write_datacard(histograms, os.path.basename(root_file), args.output, include_zx=not args.skip_zx, automcstats_threshold=args.automcstats_threshold)

    print_summary(histograms, include_zx=not args.skip_zx)
    scan_negative_bins(histograms, include_zx=not args.skip_zx)

    print(f"\n[Done]  All files in: {args.output}")
    print(f"\nTo run combine:")
    print(f"  cd {args.output}")
    print(f"  combine -M AsymptoticLimits -m 120 --run blind --rAbsAcc 0.00001 --rRelAcc 0.00001 \\")
    print(f"    {os.path.basename(dc_path)} -n HcZZ_ctag2d{'_no_ZX' if args.skip_zx else '_with_ZX'}")


if __name__ == "__main__":
    main()
