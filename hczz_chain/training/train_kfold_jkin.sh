#!/bin/bash
# Training of k-fold model k of the nominal recipe (GPU, b-hive branch HcZZ-mva-2026-10): dd_jkin config, MLP 128 x 3, DisCo 1.42 on qqZZ+ggZZ in 105-160 GeV,
# 40 epochs, lr 5e-4, on the datasets hcZZ_kf<k>_tr<name> of kfold_jkin_rows.sh; model k is trained without fold k, then evaluated on it (auc.txt).
# usage: train_kfold_jkin.sh <k> <name> (nominal: name = jkin, k = 0..4); then register_model.py <name>
K=$1; ORD=$2; export HCZZ_MLP_HIDDEN=128 HCZZ_MLP_LAYERS=3 HCZZ_DISCO_LAMBDA=1.42 HCZZ_DECORR_TYPE=disco HCZZ_DECORR_WINDOW=105,160
hostname; date; nvidia-smi -L; env | grep HCZZ_
CFG=hc_zzto4l_mw_training_4class_fsextv2_comb2224_noid_nomult_dd_jkin_kfold; DS=hcZZ_kf${K}_tr${ORD}; TR=kf${K}_h128l3_tr${ORD}
cd ${HCZZ_BHIVE:-/eos/user/s/snandaku/b-hive_ttcc}
source /eos/user/s/snandaku/miniforge3/etc/profile.d/conda.sh; source /eos/user/s/snandaku/miniforge3/etc/profile.d/mamba.sh
mamba activate b_hive_new; source setup.sh; law index
law run TrainingTask --config $CFG --dataset-version $DS --model-name MLP_HcZZ_MW_Deep_4class --epochs 40 --training-version $TR \
  --learning-rate 0.0005 --mixed-precision True --torch-compile-mode True --train-val-split 0.8 --loss-weighting True --batch-size 4096 \
  || { echo "TRAINING FAILED"; exit 1; }
echo "training done $(date)"
N=output/TrainingTask/$CFG/$DS/$TR/MLP_HcZZ_MW_Deep_4class/epochs_40/nominal; M=$N/best_model.pt; [ -s $M ] || { echo "NO best_model.pt"; exit 2; }
O=${HCZZ_KF_OUT:-/eos/user/s/snandaku/Analysis/tagrank_2026_11_25}/train_eval_${ORD}/kf$K; mkdir -p $O
python3 ${HCZZ_REPO:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)}/hczz_chain/training/infer_heldout.py $CFG $M output/DatasetConstructorTask/$CFG/${DS}_test $O cuda 2>&1 | grep -vE "Inference\.\.\.|^\s*$" | tail -1
python3 - $O <<'PY' | tee $O/auc.txt
import sys, numpy as np
o = sys.argv[1]; p = np.load(f"{o}/prediction.npy"); t = np.load(f"{o}/truth.npy"); t = t.argmax(1) if t.ndim > 1 else t.astype(int)
def auc(s, b):
    x = np.concatenate([s, b]); r = np.empty(len(x)); r[x.argsort(kind="mergesort")] = np.arange(1, len(x) + 1)
    return (r[:len(s)].sum() - len(s) * (len(s) + 1) / 2) / (len(s) * len(b))
ps = p[:, 2]; print("held-out fold", o.rsplit("/", 1)[-1], "events per class", np.bincount(t, minlength=4).tolist())
print("AUC P(S): S/qqZZ %.4f S/ggZZ %.4f S/OH %.4f S/all %.4f" % tuple(auc(ps[t == 2], ps[m]) for m in (t == 0, t == 1, t == 3, t != 2)))
PY
rm -f $N/model_[0-9]*.pt; echo "exit 0 $(date)"
