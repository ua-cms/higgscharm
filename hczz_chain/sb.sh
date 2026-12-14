#!/bin/bash
# HcZZ m4l sidebands (2026-11-19): 70-105 + 160-180 GeV next to the 105-160 signal region, ZZ theory priors kept; windows and m' edges overridable (HCZZ_SB_WINDOWS, HCZZ_SB_MEDGES), e.g. the 2026-12-09 ZZ control region 70,105,160,350 with 70,85,95,105,125,145,195,295 (m4l 160-180-200-250-350)
# Separate from run.sh so the running card jobs (bash reads run.sh lazily) are not touched. One stage per call, P = 2223 | 2024:
#   sb.sh zx <P>     Z+X estimate in 70-180 GeV (the builder keeps the sideband windows only), MVA-scored, own dirs (*_sb...)
#   sb.sh card <P>   sideband card: same D_kappa categories as the nominal 2D card of P, m4l bins 70-85-95-105 | 160-180 per category
#   sb.sh data <P>   observed data in the sideband bins (the 105-160 signal region is not read: blinding unchanged)
#   sb.sh fits <P>   split the card into SB_low / SB_high, (a) SR+SB simultaneous blind limits, (b) Felix-style: B-only fit
#                    to the sideband data, background nuisances frozen at the best fit (and at 0) in the SR limit
#   sb.sh combo      2022/23 + 2024 (2024 experimental nuisances decorrelated as run.sh combo): SR, SR+SB, Felix-style
# 2024 = the D_kappa card (run.sh card2024 kappa, stitched signal, pooled H+b), as the 2026-11-20 combination 234.5.
set -o pipefail
HERE=${HCZZ_REPO:+$HCZZ_REPO/hczz_chain}; HERE=${HERE:-$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)}; source $HERE/config.sh
TOOLS=$HERE/tools; INPUTS=$HERE/inputs; SCRIPTS=$HCZZ_REPO/combine/scripts; cd $HCZZ_REPO
RAWB=$HCZZ_OUTPUTS/$HCZZ_WF_SR; RAWS=$HCZZ_OUTPUTS/$HCZZ_WF_SIG; BKG=${RAWB}_scored_$HCZZ_MODEL; SIG=${RAWS}_scored_$HCZZ_MODEL
MO=$HCZZ_OUTPUTS/${HCZZ_WF_CR}_merged_perjet; SUMW=$HCZZ_RUN/sumw; KT=k$(echo $HCZZ_KAPPA | tr -d . | tr , _)
# 2026-11-30 (user: m4l sideband fit with the final jkin chain as a cross-check): card suffixes + stitched H+b exactly as run.sh (CTSFX, HBSFX)
CTSFX=${HCZZ_CTAG2D_SF:+_ctsf$HCZZ_CTAG2D_SF}$([ "${HCZZ_CTAG2D_TOTAL:-0}" = 1 ] && echo _cttot); KT=$KT$CTSFX
RAWH=$HCZZ_OUTPUTS/$HCZZ_WF_HB; HBS=${RAWH}_scored_$HCZZ_MODEL; HBSFX=; [ "$HCZZ_HB_MODE" = stitched ] && HBSFX=_hbst
CARDS=$HCZZ_RUN/cards/${HCZZ_MODEL}_$KT
SBW=${HCZZ_SB_WINDOWS:-70,105,160,180}; SBM=${HCZZ_SB_MEDGES:-70,85,95,105,125}            # windows; per-category edges in m' (= m4l, m4l - 55 above 160)
TAG=sb$(echo $SBW | tr -d ,); ZXEST=$HCZZ_RUN/zx_estimate_$TAG; ZX=$HCZZ_RUN/zx_mva_${HCZZ_MODEL}_$TAG
lcg() { source $HCZZ_LCG_POST >/dev/null 2>&1; }
log() { echo "[$(date '+%F %T')] $*"; }
LO=$(echo $SBW | cut -d, -f1); HI=$(echo $SBW | awk -F, '{print $NF}')
layout() {  # SC = score categories of the nominal card, U = unrolled sideband bin edges (K categories x m' edges $SBM)
  SC=$(awk '{print $3}' $SR/layout.txt); [ -n "$SC" ] || { log "no layout in $SR"; exit 1; }
  U=$(python3 -c "
sc = '$SC'.split(','); K = len(sc) - 1; e = [float(x) for x in '$SBM'.split(',')]; m0, m1 = e[0], e[-1]
print(','.join(f'{x:.9f}' for x in sorted({round((j + (m - m0) / (m1 - m0)) / K, 9) for j in range(K) for m in e})))")
}

stage=$1; P=${2:-2223}; shift
case $P in
2223) SR=$CARDS/2223$HBSFX/card_b0p1r0p5cat40; W=$CARDS/2223${HBSFX}_$TAG; ERAS="$HCZZ_ERAS_2223"; UNROLL=create_datacards_unroll_2d.py ;;   # nominal r < 448.0
2024) SR=$CARDS/2024_kappa$HBSFX/card_b0p1r0p5cat40; W=$CARDS/2024_kappa${HBSFX}_$TAG; ERAS=2024; UNROLL=create_datacards_unroll_2d_2024.py ;;  # nominal r < 282.0
*) [ $stage = combo ] || { echo "period: 2223 | 2024"; exit 1; } ;;
esac
KC=$W/card_sb
case $stage in
zx)   # as run.sh zx <P>, without the CR re-merge (the merged per-jet CR parquets of the nominal chain are read)
  lcg; mkdir -p $ZXEST $ZX; export HCZZ_ZX_SUMW_BASE=$RAWB
  if [ $P = 2223 ]; then Y=all; FRF=$HCZZ_FR_DIR/2022preEE/fake_rates.pkl; O2=$ZXEST; else Y=2024; FRF=$HCZZ_FR_DIR/2024/fake_rates.pkl; O2=$ZXEST/2024; fi
  [ -f $FRF ] || { log "fake rates not readable: $FRF"; exit 1; }
  python3 -u scripts/estimate_zx_background.py --workflow $HCZZ_WF_CR --merged-base $MO --fake-rates $FRF --year $Y --mass-window $LO $HI \
    --output $O2 > $ZXEST/estimate_$P.log 2>&1 || { log "ESTIMATE FAILED"; exit 2; }
  python3 $TOOLS/check_zx_jets.py $ZXEST $ERAS || { log "Z+X JET CHECK FAILED"; exit 3; }
  python3 -u scripts/run_zx_inference.py --model-name $HCZZ_MODEL --input $ZXEST --output $ZX --eras $ERAS > $ZX/inference_$P.log 2>&1
  rc=$?; log "Z+X inference rc $rc, errors: $(grep -ci error $ZX/inference_$P.log)"; exit $rc ;;
card)  # builder arguments of run.sh card2223 / card2024 kappa except the mass window / Z+X; score categories from the nominal card layout
  mkdir -p $W $KC; lcg; export HCZZ_KAPPA HCZZ_UNROLL_SB=$SBW HCZZ_JECCHECK_MIN_EVENTS=${HCZZ_JECCHECK_MIN_EVENTS:-0.05}
  layout
  echo "sb $SBW m' edges $SBM --unroll-score-cats $SC bin-edges $U" > $KC/layout.txt
  if [ $P = 2223 ]; then
    A="--scored-dir $BKG --jecshifts-dir $BKG --automcstats-threshold 10 --eras $ERAS --zx-dir $ZX --mass-window $LO $HI --sumw-table $SUMW/sumw_table.json --fs-scored-dir $SIG --sumw-4fs-dir $RAWS"
    A="$A --signal-mode stitched --sigma-4fs-fb $HCZZ_SIGMA_4FS_FB --sigma-3fs-fb $HCZZ_SIGMA_3FS_FB --sigma-total-fb $HCZZ_SIGMA_TOTAL_FB --sumw-3fs-dir $RAWS --preveto-genc-4fs $INPUTS/preveto_genc_4fs.json --pdf-ch $HCZZ_PDF_CH ${HCZZ_ALPHAS_CH:+--alphas-ch $HCZZ_ALPHAS_CH} --gg-scale-json-dir $INPUTS/gg_scale_new4fs"
    A="$A --ctag2d-capfix none --fs-prescribed $HCZZ_FS_PRESCRIBED --fs-scale-mode separate --split-other-higgs --per-process-bkg-scale --higgs-scale-norm"
    [ -n "$HBSFX" ] && A="$A --hb-mode stitched --hb-scored-dir $HBS --hb-sumw-dir $RAWH"
  else
    export HCZZ_ALLOW_MISSING_SYST=$HCZZ_ALLOW_MISSING_SYST_2024
    A="--scored-dir $BKG --jecshifts-dir $BKG --sumw-dir $RAWB --zx-dir $ZX --automcstats-threshold 10 --eras 2024 --mass-window $LO $HI --fs-scored-dir $BKG --sumw-4fs-dir $RAWB --sumw-3fs-dir $RAWB"
    A="$A --signal-mode stitched --sigma-4fs-fb $HCZZ_SIGMA_4FS_FB --sigma-3fs-fb $HCZZ_SIGMA_3FS_FB --sigma-total-fb $HCZZ_SIGMA_TOTAL_FB --preveto-genc-4fs $INPUTS/preveto_genc_4fs.json --gg-scale-json-dir $INPUTS/gg_scale_new4fs --fs-prescribed $HCZZ_FS_PRESCRIBED --fs-scale-mode separate"
    A="$A --pdf-ch $HCZZ_PDF_CH ${HCZZ_ALPHAS_CH:+--alphas-ch $HCZZ_ALPHAS_CH} --ctag2d-capfix none --split-other-higgs --per-process-bkg-scale --higgs-scale-norm"
    [ -n "$HBSFX" ] && A="$A --hb-mode stitched --hb-scored-dir $BKG --hb-sumw-dir $RAWB"
  fi
  ( cd $SCRIPTS; python3 -u $TOOLS/$UNROLL --unroll-score-cats $SC $A --bin-edges $U --output $KC > $KC/build.log 2>&1 )
  grep -q "\[Done\]" $KC/build.log || { log "CARD BUILD FAILED ($KC/build.log)"; exit 3; }
  log "sideband card $KC" ;;
data)
  mkdir -p $KC; lcg; export HCZZ_KAPPA; layout   # eos_io turns mva_score_Signal into D_kappa on read, as for the MC
  ( cd $SCRIPTS; HCZZ_UNROLL_SB=$SBW python3 -u $TOOLS/sb_data_hist.py --scored-dir $BKG --eras $ERAS --score-cats $SC --bin-edges $U \
      --out $KC/data_obs_sb.json > $KC/data.log 2>&1 ) || { log "DATA HIST FAILED ($KC/data.log)"; exit 1; }
  tail -3 $KC/data.log ;;
fits)
  env -i HOME=$HOME USER=$USER PATH=/usr/bin:/bin bash -c "
  source /cvmfs/cms.cern.ch/cmsset_default.sh >/dev/null 2>&1; cd $HCZZ_COMBINE_SRC; eval \$(scramv1 runtime -sh 2>/dev/null)
  python3 -u $TOOLS/sb_fits.py --sr $SR --sb $KC --out $W/fits" 2>&1 | tee $W/fits.log; exit ${PIPESTATUS[0]} ;;
combo)
  O=$HCZZ_RUN/combo/${HCZZ_MODEL}_${KT}_2024kappa${HBSFX}_$TAG; mkdir -p $O
  env -i HOME=$HOME USER=$USER PATH=/usr/bin:/bin bash -c "
  source /cvmfs/cms.cern.ch/cmsset_default.sh >/dev/null 2>&1; cd $HCZZ_COMBINE_SRC; eval \$(scramv1 runtime -sh 2>/dev/null)
  python3 -u $TOOLS/sb_combo.py --f2223 $CARDS/2223${HBSFX}_$TAG/fits --f2024 $CARDS/2024_kappa${HBSFX}_$TAG/fits --decorrelate $TOOLS/decorrelate_2024.py --out $O" 2>&1 | tee $O/combo.log
  exit ${PIPESTATUS[0]} ;;
*) sed -n 2,10p $0; exit 1 ;;
esac
