#!/usr/bin/env python3
"""2026-11-25 (user: pT- vs b+c-ordered first 3 jets on the tagranknom production): register the 5 k-fold models of one jet order as models/kf_dd_cjdphi_h128l3_tr<pt|tag>/ + registry entry (md5); copy of register_3fs24.py. usage: register_tagrank.py <pt|tag>; the tag models need HCZZ_JET_ORDER=tag at scoring (mva_inference.prepare_features)."""
import hashlib, os, shutil, sys, yaml
ORD = sys.argv[1]; assert ORD in ("pt", "tag", "ptfin", "jkin", "jprod", "jkin1", "jcat", "jlite", "jlite2", "jlite3", "jkm4l"); JO = "tag" if ORD == "tag" else "pt"   # 2026-11-26: ptfin = final model (pT order, card 4FS/3FS signal mix, HCZZ_KF_NAME=ptfin)
REPO = "/eos/user/s/snandaku/Higgscharm2026/HcZZ_eossync"; N = "/eos/user/s/snandaku/Analysis/tagrank_2026_11_25"
T = "/eos/user/s/snandaku/b-hive_ttcc/output/TrainingTask/hc_zzto4l_mw_training_4class_fsextv2_comb2224_noid_nomult_dd_cjdphi_kfold"
C = "hc_zzto4l_mw_training_4class_fsextv2_comb2224_noid_nomult_dd_cjdphi_kfold"; NAME = f"kf_dd_cjdphi_h128l3_tr{ORD}"; M = f"{REPO}/models/{NAME}"
if ORD in ("jkin", "jprod", "jkin1", "jcat", "jlite", "jlite2", "jlite3", "jkm4l"):   # 2026-12-01: jkm4l = dd_jkin + m4l input, no DisCo (side test)   # 2026-11-28: jlite (50) / jlite2 (45) = dd_jprod minus the unimportant inputs (importance_jprod)
      # 2026-11-27 (user): no cjets inputs, pT-ordered jets, dd_jkin / dd_jprod (+ 8 production-side inputs) recipe (HCZZ_KF_RECIPE = HCZZ_KF_NAME = ORD)
    C = f"hc_zzto4l_mw_training_4class_fsextv2_comb2224_noid_nomult_dd_{ORD}_kfold"; T = f"/eos/user/s/snandaku/b-hive_ttcc/output/TrainingTask/{C}"
    NAME = f"kf_dd_{ORD}_h128l3_trpt"; M = f"{REPO}/models/{NAME}"; JO = "ptsort"   # scoring needs HCZZ_JET_ORDER=ptsort
md5 = lambda p: hashlib.md5(open(p, "rb").read()).hexdigest()
os.makedirs(M, exist_ok=True); shutil.copy(f"/eos/user/s/snandaku/b-hive_ttcc/config/{C}.yml", M)
for k in range(5):
    os.makedirs(f"{M}/kf{k}", exist_ok=True)
    shutil.copy(f"{T}/hcZZ_kf{k}_tr{ORD}/kf{k}_h128l3_tr{ORD}/MLP_HcZZ_MW_Deep_4class/epochs_40/nominal/best_model.pt", f"{M}/kf{k}/")
    shutil.copy(f"{N}/train_eval_{ORD}/kf{k}/auc.txt", f"{M}/kf{k}/heldout_auc.txt")
if os.path.exists(f"{N}/heldout_pt_vs_tag.txt"):
    shutil.copy(f"{N}/heldout_pt_vs_tag.txt", f"{M}/heldout_pt_vs_tag.txt")
reg = f"{REPO}/models/registry.yaml"; s = open(reg).read()
assert f"  {NAME}:" not in s, "already registered"
rel = [f"models/{NAME}/kf{k}/best_model.pt" for k in range(5)]
NIN_REG = {'jlite': 50, 'jlite2': 45, 'jlite3': 61, 'jkm4l': 67}.get(ORD, 68 if ORD == 'jcat' else (70 if ORD == 'jprod' else (66 if ORD == 'jkin' else (38 if ORD == 'jkin1' else 62))))
e = f"""  {NAME}:
    status: candidate  # 2026-11-25 (user): pT- vs b+c-ordered first 3 jets on the tagranknom production (no BTV Loose, >= 1 jet, c-jet = highest b+c as H+c -> gamma gamma), nominal-only comparison cards
    description: '= kf_dd_cjdphi_h128l3_3fs24 recipe (62 inputs, MLP 128 x 3, DisCo 1.42) retrained on the tagranknom production (cjets = all jets sorted by b+c, c-jet candidate [0]), first 3 jets in {"pT" if JO == "pt" else ("exact pT (re-sorted, HCZZ_JET_ORDER=ptsort)" if JO == "ptsort" else "descending b+c")} order{"; signal class with the card 4FS/3FS mix (HCZZ_SIG_MIX=card), FINAL model 2026-11-26" if ORD == "ptfin" else ""}{"; dd_jkin: NO cjets inputs (cjets_h_dphi_inclusive, kin_deta_cj_4l -> kin_dphi/deta_j{1,2,3}_4l for all 3 pT-ordered jets, 66 inputs), card signal mix, stitched H+b in training, 2026-11-27" if ORD in ("jkin", "jprod", "jkin1", "jcat") else ""}{"; dd_jkin1: jet 1 only (n_cpf_candidates 1, no kin_dphi/deta_j2/j3_4l, 38 inputs), 2026-11-27" if ORD == "jkin1" else ""}{"; dd_jcat: + cjets_h_dphi_inclusive, kin_deta_cj_4l of the 2D-category-ranked c-jet candidate (config cjet_candidate: category, C4 > ... > C0 > L0 > B0..B4 among the first 3 pT jets, 68 inputs)" if ORD == "jcat" else ""}{"; dd_jprod: + kin_ptbalm/ptfracm_j_4l, kin_dphi/deta_j2_4l, kin_dphi/deta_j3_4l, kin_dR_j1j2, kin_mjj (70 inputs)" if ORD == "jprod" else ""}'
    jet_order: {JO}  # scoring: export HCZZ_JET_ORDER={JO} (Z+X: + HCZZ_ZX_TAGRANK=1)
    config: models/{NAME}/{C}.yml
    model: {rel[0]}
    kfold_models:
""" + "".join(f"      - {r}\n" for r in rel) + f"""    md5:
      config: {md5(f"{M}/{C}.yml")}
      model: {md5(f"{REPO}/{rel[0]}")}
      kfold: [{", ".join(md5(f"{REPO}/{r}") for r in rel)}]
    fold: int(md5(parquet chunk file name)) % 5 (analysis/postprocess/kfold.py chunk_fold); Z+X rows by row index % 5
    architecture: MLP_HcZZ_MW_Deep_4class (HCZZ_MLP_HIDDEN=128, HCZZ_MLP_LAYERS=3 in training)
    classes: [qqZZ, ggZZ, Signal, Other_Higgs]
    signal_class: Signal
    n_inputs: {NIN_REG}
    eras: [2022preEE, 2022postEE, 2023preBPix, 2023postBPix, 2024, 2025, 2026]
    tagger: {{PNet: [2022preEE, 2022postEE, 2023preBPix, 2023postBPix], UParTAK4: [2024, 2025, 2026]}}
    training:
      rows: Analysis/tagrank_2026_11_25/kfold_{ORD} (build_kfold_tagrank.py, HCZZ_JET_ORDER={JO}, HCZZ_KF_NAME={ORD}), datasets hcZZ_kf<k>_tr{ORD}, training_version kf<k>_h128l3_tr{ORD}
      settings: 40 epochs, lr 5e-4, batch 4096, train/val 0.8, class weighting, DisCo lambda 1.42 on qqZZ+ggZZ in 105 < m4l < 160 GeV
      date: 2026-11-25
"""
if ORD == "jkm4l":   # 2026-12-01: no DisCo in this side test (m4l is an input)
    e = e.replace("DisCo lambda 1.42 on qqZZ+ggZZ in 105 < m4l < 160 GeV", "NO DisCo (m4l is an input; 2026-12-01 side test vs jkin)").replace("DisCo 1.42", "+ m4l input, no DisCo")
s = s.replace("  kf_dd_cjdphi_h128l3:\n", e + "  kf_dd_cjdphi_h128l3:\n", 1); open(reg, "w").write(s)
import sys; sys.path.insert(0, REPO)
from analysis.postprocess.mva_registry import resolve_model
print(resolve_model(NAME)["kfold_models"])
