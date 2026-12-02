#!/usr/bin/env python3
"""Register the 5 k-fold models of a jkin training (train_kfold_jkin.sh <k> <name>, k = 0..4) as models/kf_dd_jkin_h128l3_tr<name>/ (config,
kf<k>/best_model.pt, kf<k>/heldout_auc.txt) and append their entry (md5 sums) to models/registry.yaml. The nominal model kf_dd_jkin_h128l3_trpt
was registered this way from the rows HCZZ_KF_NAME=jkin. usage: register_model.py <name> [registry name]"""
import hashlib, os, shutil, sys
ORD = sys.argv[1]
REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
BH = os.environ.get("HCZZ_BHIVE", "/eos/user/s/snandaku/b-hive_ttcc")
N = os.environ.get("HCZZ_KF_OUT", "/eos/user/s/snandaku/Analysis/tagrank_2026_11_25")   # held-out evaluation of train_kfold_jkin.sh: <N>/train_eval_<name>/kf<k>/auc.txt
C = "hc_zzto4l_mw_training_4class_fsextv2_comb2224_noid_nomult_dd_jkin_kfold"; T = f"{BH}/output/TrainingTask/{C}"
NAME = sys.argv[2] if len(sys.argv) > 2 else f"kf_dd_jkin_h128l3_tr{ORD}"; M = f"{REPO}/models/{NAME}"
md5 = lambda p: hashlib.md5(open(p, "rb").read()).hexdigest()
reg = f"{REPO}/models/registry.yaml"; s = open(reg).read()
assert f"  {NAME}:" not in s, f"{NAME} already registered"
os.makedirs(M, exist_ok=True); shutil.copy(f"{BH}/config/{C}.yml", M)
for k in range(5):
    os.makedirs(f"{M}/kf{k}", exist_ok=True)
    shutil.copy(f"{T}/hcZZ_kf{k}_tr{ORD}/kf{k}_h128l3_tr{ORD}/MLP_HcZZ_MW_Deep_4class/epochs_40/nominal/best_model.pt", f"{M}/kf{k}/")
    shutil.copy(f"{N}/train_eval_{ORD}/kf{k}/auc.txt", f"{M}/kf{k}/heldout_auc.txt")
rel = [f"models/{NAME}/kf{k}/best_model.pt" for k in range(5)]
e = f"""  {NAME}:
    status: candidate
    description: 'jkin recipe (as kf_dd_jkin_h128l3_trpt) trained on the rows kfold_{ORD}'
    jet_order: ptsort  # the scorer sets HCZZ_JET_ORDER from this key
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
    n_inputs: 66
    eras: [2022preEE, 2022postEE, 2023preBPix, 2023postBPix, 2024, 2025, 2026]
    tagger: {{PNet: [2022preEE, 2022postEE, 2023preBPix, 2023postBPix], UParTAK4: [2024, 2025, 2026]}}
    training:
      rows: {N}/kfold_{ORD} (hczz_chain/training/kfold_jkin_rows.sh), datasets hcZZ_kf<k>_tr{ORD}, training_version kf<k>_h128l3_tr{ORD}
      settings: 40 epochs, lr 5e-4, batch 4096, train/val 0.8, class weighting, DisCo lambda 1.42 on qqZZ+ggZZ in 105 < m4l < 160 GeV
"""
open(reg, "w").write(s.rstrip("\n") + "\n" + e)
sys.path.insert(0, REPO)
from analysis.postprocess.mva_registry import resolve_model
print(resolve_model(NAME)["kfold_models"])
