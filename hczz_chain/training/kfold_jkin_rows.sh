#!/bin/bash
# Training rows of the nominal model kf_dd_jkin_h128l3_trpt (2026-11-27): dd_jkin recipe (66 inputs, no cjets inputs, first 3 jets in exact pT order) on
# the nominal-only production hplusc_mva_4class_ctag2d_jkinnom + _jkinnom_trainonly (HCZZ_WF_TRAIN; the model itself was built from the split ..._tagranknom_{bkg,fschad,hb,trainonly}: HCZZ_WF_TRAIN=hplusc_mva_4class_ctag2d_tagranknom), card signal mix, stitched H+b in training. Runs build_kfold_tagrank.py in its
# output dir HCZZ_KF_OUT (default Analysis/tagrank_2026_11_25 as for the model); conda env b_hive_new. usage: kfold_jkin_rows.sh extract <era> | compose
hostname; date; source ${HCZZ_CONDA:-/eos/user/s/snandaku/miniforge3/etc/profile.d/conda.sh}; conda activate b_hive_new
export HCZZ_JET_ORDER=ptsort HCZZ_KF_NAME=jkin HCZZ_SIG_MIX=card HCZZ_KF_RECIPE=jkin HCZZ_HB_TRAIN=stitched
REPO=${HCZZ_REPO:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)}
cd ${HCZZ_KF_OUT:-/eos/user/s/snandaku/Analysis/tagrank_2026_11_25} && python3 -W ignore -u $REPO/hczz_chain/training/build_kfold_tagrank.py "$@"; rc=$?; echo "exit $rc $(date)"; exit $rc
