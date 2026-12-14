# HcZZ chain configuration: every external location and analysis choice of the chain in one place.
# Sourced by hczz_chain/run.sh; any variable can be overridden from the environment (export HCZZ_...=... before running).

HCZZ_REPO=${HCZZ_REPO:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}

# --- production (parquets) ---
export HCZZ_OUTPUTS=${HCZZ_OUTPUTS:-/eos/user/s/snandaku/higgscharm/outputs}             # submit_condor.py writes <outputs>/<workflow>/<era>/<dataset>/ (analysis/utils/path_handler.py reads HCZZ_OUTPUTS)
# one workflow for backgrounds, data, H+c signal (4FS + 3FS, stitched by n_genc10) and H+b (5FS + 4FS, stitched by n_genb10), every era; the 2026-11 production
# that made the final result has the same content split into hplusc_mva_4class_ctag2d_tagrank_{bkg,fschad,hb}: set HCZZ_WF_SR/SIG/HB to those to rebuild its cards
HCZZ_WF_SR=${HCZZ_WF_SR:-hplusc_mva_4class_ctag2d_jkin}
HCZZ_WF_SIG=${HCZZ_WF_SIG:-hplusc_mva_4class_ctag2d_jkin}
HCZZ_WF_CR=${HCZZ_WF_CR:-hplusc_mva_4class_CR_merged_final}                            # Z+X control regions (2P2F, 3P1F, SS)
HCZZ_WF_HB=${HCZZ_WF_HB:-hplusc_mva_4class_ctag2d_jkin}
HCZZ_NFILES=${HCZZ_NFILES:-15}; HCZZ_JOBFLAVOR=${HCZZ_JOBFLAVOR:-workday}
export HCZZ_CONDOR_DIRS=${HCZZ_CONDOR_DIRS:-$HCZZ_REPO/condor:$HOME/condor_$(basename $HCZZ_REPO):/afs/cern.ch/user/s/snandaku/Higgscharmnew/higgscharm/condor}  # partitions.json of the jobs (Σw table, completeness check)
export X509_USER_PROXY=${X509_USER_PROXY:-$HOME/private/x509up_u$(id -u)}

# --- run directory (Σw table, Z+X estimate, scored Z+X, cards, limits) ---
HCZZ_RUN=${HCZZ_RUN:-/eos/user/${USER:0:1}/$USER/Analysis/hczz_chain_run}   # the 2026-12-01 result is in /eos/user/s/snandaku/Analysis/hczz_chain_run_final_jkin (do not reuse it)

# --- MVA (models/registry.yaml) and discriminant ---
HCZZ_MODEL=${HCZZ_MODEL:-kf_dd_jkin_h128l3_trpt}                                           # registry name; k-fold entries score every event out-of-fold; the registry sets HCZZ_JET_ORDER
HCZZ_KAPPA=${HCZZ_KAPPA:-0.40,0.15,0.45}                                               # D = P(S) / (P(S) + k_qq P(qqZZ) + k_gg P(ggZZ) + k_OH P(OH))

# --- Z+X: fake rates of pkatris (opposite-sign method, 2 |eta| bins: e 1.479 / mu 1.2), read in place ---
HCZZ_FR_DIR=${HCZZ_FR_DIR:-/eos/user/p/pkatris/higgscharm/outputs/fake_rates_nocjet/OS}  # <dir>/<era>/fake_rates.pkl; 2022/23 per era (--year all reads all four), 2024 own
HCZZ_ZX_MASS=${HCZZ_ZX_MASS:-"105 160"}

# --- cards ---
HCZZ_ERAS_2223=${HCZZ_ERAS_2223:-"2022preEE 2022postEE 2023preBPix 2023postBPix"}
HCZZ_SIGMA_4FS_FB=97.62; HCZZ_SIGMA_3FS_FB=55.0; HCZZ_SIGMA_TOTAL_FB=73.30; HCZZ_PDF_CH=1.065; HCZZ_ALPHAS_CH=${HCZZ_ALPHAS_CH-1.02}   # FS-stitched H+c -> ZZ* signal (Heyen FS envelope), pdf_cH lnN (PDF only), alphas_cH lnN (Delta alpha_s 0.0015, 3FS + 4FS measured 2026-12-08)
HCZZ_FS_PRESCRIBED=${HCZZ_FS_PRESCRIBED:-shape}   # H+c signal muR/muF (2026-12-10, CMS Physics Days recipe): shape = each scale point divided by its inclusive stitched total + QCDscale_ccH 0.973/1.044 lnN (MiNNLOPS NNLO); expected r 394.5 / 313.0 / 241.0 (2022/23 / 2024 / comb, rebuild 2026-12-12); full = unrenormalised NLO envelope, 410.0 / 326.0 / 252.0 (the 2026-12-08 final cards, reproduced by the 2026-12-12 validation)
HCZZ_OPT=${HCZZ_OPT:-"--km 16 --ks 8 --budgets 20,30,40,50 --bmin 0.1 --relmax 0.5"}       # 2D (D, m4l) bin optimiser; the 40-bin layout is the nominal card
HCZZ_SIGNAL_2024=${HCZZ_SIGNAL_2024:-stitched}   # 2024 signal: stitched (4FS 0c + 3FS >=1c, 3FS samples since 2026-11-16) or 4fs
HCZZ_HB_MODE=${HCZZ_HB_MODE:-stitched}   # H+b background: stitched (5FS n_genb10 == 0 + 4FS >= 1, K = NNLO/NLO, sum = bbH NNLO 574.8 fb; combine/scripts/hb_stitch.py; 2024 5FS only; cards/combos get the suffix _hbst) or pooled (5FS samples at the fileset xsec)
HCZZ_ALLOW_MISSING_SYST_2024=${HCZZ_ALLOW_MISSING_SYST_2024:-scalevar_muR_bbH,scalevar_muF_bbH}
# builder switches matching the final production (as exported by models.sh of the 2026-11 production chains; 2026-11-17: missing here
# made the branch card stage look for the old single-JES shift dirs CMS_scale_j_<year>, "missing shift dir"): electron scale/res shifts
# CMS_scale_e/res_e, the 11 regrouped JES sources (CMS_scale_j_<source>[_<year>]) + JER per era, ZZ k-factors in weight_nominal
export HCZZ_ELE_SHIFTS=${HCZZ_ELE_SHIFTS:-1} HCZZ_JES_REGROUPED=${HCZZ_JES_REGROUPED:-1} HCZZ_ZZ_KFACTOR_WEIGHTS=${HCZZ_ZZ_KFACTOR_WEIGHTS:-1}
# final result (2026-12-01): >= 1 jet also on Z+X, no bbH (H+b stitched instead), Hessian PDF per bin from the eigenvector columns, 2D c-tag SF 202610 with
# per era/sample renormalisation and the L0 rules, LUM POG Run-3 correlations, asymmetric qqZZ scale
export HCZZ_NJET=${HCZZ_NJET:-ge1} HCZZ_DROP_BBH=${HCZZ_DROP_BBH:-1} HCZZ_PDF_EIG=${HCZZ_PDF_EIG:-1} HCZZ_CTAG2D_SF=${HCZZ_CTAG2D_SF:-202610}
export HCZZ_CTAG_RENORM=${HCZZ_CTAG_RENORM:-1} HCZZ_CTAG_DROP_L0=${HCZZ_CTAG_DROP_L0:-1} HCZZ_CTAG_L0_PROP=${HCZZ_CTAG_L0_PROP:-1} HCZZ_LUMI_RUN3=${HCZZ_LUMI_RUN3:-1} HCZZ_QQZZ_SCALE_ASYM=${HCZZ_QQZZ_SCALE_ASYM:-1}
# final rebuild (2026-12-04): Higgs+HF = per-event ±50% higgs_HF shape on ggH events with a c or b GEN jet, ggH only (ggh; needs the higgs_HF weight in the production; =1 also on VBF, =ggh_lnN one 50% lnN on the inclusive ggH yield as HIG-23-010 / HIG-24-009),
# YR4 PDF+alphas normalisation lnN with shape-only lhe_pdf/lhe_alphaS, alphas +-0.0015 (x0.75), gg->ZZ k-factor PDF/alphas shapes normalised (QCD-scale shape kept = HIG-24-013 kfactor_ggzz)
export HCZZ_HIGGS_HF=${HCZZ_HIGGS_HF:-ggh} HCZZ_PDF_NORM=${HCZZ_PDF_NORM:-1} HCZZ_ALPHAS_SCALE=${HCZZ_ALPHAS_SCALE:-0.75} HCZZ_GGZZ_KFAC_NORM=${HCZZ_GGZZ_KFAC_NORM:-pdf}

# --- environments ---
HCZZ_LCG_PROD=${HCZZ_LCG_PROD:-/cvmfs/sft.cern.ch/lcg/views/LCG_110/x86_64-el9-gcc13-opt/setup.sh}   # coffea-2026 production (setup.sh)
HCZZ_LCG_POST=${HCZZ_LCG_POST:-/cvmfs/sft.cern.ch/lcg/views/LCG_107/x86_64-el9-gcc13-opt/setup.sh}   # Z+X, Σw, card building
HCZZ_CONDA=${HCZZ_CONDA:-/eos/user/s/snandaku/miniforge3/etc/profile.d/conda.sh}; HCZZ_CONDA_ENV=${HCZZ_CONDA_ENV:-b_hive_new}  # MVA scoring (torch)
HCZZ_COMBINE_SRC=${HCZZ_COMBINE_SRC:-/eos/user/s/snandaku/Analysis/combine/CMSSW_14_1_0_pre4/src}   # CMSSW area with HiggsAnalysis/CombinedLimit (scram b python done)
