#!/bin/bash
# Training rows of the nominal model kf_dd_jkin_h128l3_trpt: dd_jkin recipe (66 inputs, first 3 jets in exact pT order) on the nominal base/ files of the production
# HCZZ_WF_TRAIN (default hplusc_mva_4class_ctag2d_jkin + _jkin_trainonly; the model itself was built from the same content split by sample type:
# HCZZ_WF_TRAIN=hplusc_mva_4class_ctag2d_tagranknom), card signal mix, stitched H+b. Rows go to $HCZZ_KF_OUT/kfold_jkin (default Analysis/tagrank_2026_11_25).
# usage: kfold_jkin_rows.sh extract <era> (x5 eras) | compose
hostname; date; source ${HCZZ_CONDA:-/eos/user/s/snandaku/miniforge3/etc/profile.d/conda.sh}; conda activate b_hive_new
export HCZZ_JET_ORDER=ptsort HCZZ_KF_NAME=jkin
REPO=${HCZZ_REPO:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)}
cd ${HCZZ_KF_OUT:-/eos/user/s/snandaku/Analysis/tagrank_2026_11_25} && python3 -W ignore -u $REPO/hczz_chain/training/build_kfold.py "$@"; rc=$?; echo "exit $rc $(date)"; exit $rc
