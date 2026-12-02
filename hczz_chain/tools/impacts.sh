#!/bin/bash
# Impacts as for the final results (2026-12-01): Asimov at r = expected median limit, robustFit, r in [0, 1500], top-30 plot; the 2022-2024
# card is rebuilt as run.sh combo (2024 nuisances decorrelated, 2024 card copied locally first). Called by run.sh impacts inside the CMSSW/combine env.
# usage: impacts.sh <tag> <2022/23 card dir|-> <2024 card dir|-> <output dir>
TAG=$1; C23=$2; C24=$3; OUT=$4; [ "$C23" = - ] && C23=; [ "$C24" = - ] && C24=
TOOLS=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd); mkdir -p $OUT; hostname; date
W=$(mktemp -d /tmp/hczz_imp_XXXX); cd $W
if [ -n "$C23" ] && [ -n "$C24" ]; then
  mkdir y2223 y2024 src2024; cp $C23/datacard_mva_with_zx.txt $C23/histograms_mva_with_zx.root y2223/; cp $C24/datacard_mva_with_zx.txt $C24/histograms_mva_with_zx.root src2024/
  python3 $TOOLS/decorrelate_2024.py src2024 datacard_mva_with_zx.txt y2024 > decorrelate.log 2>&1 || { cat decorrelate.log; exit 1; }
  combineCards.py y2223=y2223/datacard_mva_with_zx.txt y2024=y2024/datacard_mva_with_zx.txt > card.txt
else
  C=${C23:-$C24}; cp $C/datacard_mva_with_zx.txt card.txt; cp $C/histograms_mva_with_zx.root .
fi
text2workspace.py card.txt -o workspace.root > t2w.log 2>&1 || { tail t2w.log; exit 1; }
combine -M AsymptoticLimits -m 120 --run blind --rAbsAcc 0.00001 --rRelAcc 0.00001 workspace.root -n $TAG > limit.log 2>&1
grep Expected limit.log; MED=$(grep "Expected 50.0%" limit.log | awk '{print $NF}'); [ -n "$MED" ] || exit 2
COMMON="-M Impacts -d workspace.root -m 120 -t -1 --expectSignal $MED --setParameterRanges r=0,1500 --robustFit 1"
combineTool.py $COMMON --doInitialFit > imp_init.log 2>&1
combineTool.py $COMMON --doFits --parallel 16 > imp_fits.log 2>&1
combineTool.py $COMMON -o impacts_$TAG.json > imp_collect.log 2>&1
plotImpacts.py -i impacts_$TAG.json -o impacts_$TAG > imp_plot.log 2>&1
plotImpacts.py -i impacts_$TAG.json -o impacts_${TAG}_top30 --max-pages 1 --per-page 30 > imp_plot30.log 2>&1
cp -p card.txt limit.log t2w.log imp_*.log impacts_$TAG*.json impacts_$TAG*.pdf $OUT/ 2>/dev/null
ls -la $OUT; rm -rf $W; date; [ -s $OUT/impacts_$TAG.json ]
