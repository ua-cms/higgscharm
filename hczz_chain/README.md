# hczz_chain: H+c → ZZ* → 4ℓ, from NanoAOD to limits

`config.sh` holds every location and setting (its defaults are those of the final result); `run.sh <stage>` runs one stage;
`make_dag.sh` writes the HTCondor DAG of everything after the production.

```
produce ──> prodcheck ──┬─> score (per era) ──> sumw ──┐
 (parquets)  (all jobs) │                              ├─> card2223 ──┐
                        └─> zx 2223 ───────────────────┘              ├─> combo ──> impacts
                        ├─> score 2024 (per dataset) ──┬─> card2024 ──┘
                        └─> zx 2024 ───────────────────┘
```

## 0. Setup (once per lxplus session, AlmaLinux 9)
```bash
git clone -b HcZZ_full_c26 git@github.com:ua-cms/higgscharm.git && cd higgscharm
export HCZZ_RUN=/eos/user/${USER:0:1}/$USER/Analysis/hczz_chain_run_<tag>   # a NEW run directory
source hczz_chain/config.sh                                                   # check the locations it prints/sets
voms-proxy-init -voms cms -valid 192:00 -out ~/private/x509up_u$(id -u); export X509_USER_PROXY=~/private/x509up_u$(id -u)
```
Environments (`run.sh` sets them per stage): production `setup.sh` (LCG_110 + rucio); Z+X, Σw, cards `$HCZZ_LCG_POST` (LCG_107);
scoring and training conda env `b_hive_new` (`$HCZZ_CONDA`); limits `$HCZZ_COMBINE_SRC` (CMSSW_14_1_0_pre4 + CombinedLimit v10.5.0).
Space: the scored copies need ~75 GB (2022/23) + ~200 GB (2024) on EOS; condor logs go to AFS (`fs lq ~`).

## 1. Production (coffea-2026, HTCondor)
```bash
for e in 2022preEE 2022postEE 2023preBPix 2023postBPix 2024; do
  hczz_chain/run.sh produce $e all            # dry run: every (workflow, era, dataset) job
  hczz_chain/run.sh produce $e all --submit   # sr (MC + data), sig (H+c), hb (H+b), cr (Z+X CRs + data); recorded in $HCZZ_RUN/submitted.txt
done
hczz_chain/run.sh prodcheck 2223 2024         # every job wrote its .coffea (--wait blocks until complete)
```
The MC datasets are listed in `datasets.yaml`; data = every data key of the era fileset. Outputs: `$HCZZ_OUTPUTS/<workflow>/<era>/<dataset>/`
(`base/` = nominal, one dir per variation). Jobs are cut in chunks of 100k events not aligned to ROOT clusters (`submit.py`): the chunk
name fixes the k-fold fold of an event, so this must stay as the production the model was trained on. Failed jobs (XRootD, AFS proxy
race at a start burst): resubmit that dataset with `submit_condor.py` (same arguments), then `prodcheck` again. Submit files must be
submitted from their AFS directory (the schedd refuses an `/eos` working directory).

## 2. Scoring, Z+X, Σw, cards, limits, impacts: one DAG
```bash
HCZZ_IMPACTS=1 hczz_chain/make_dag.sh all      # 2223 | 2024 | all -> ~/condor_hczz_chain/$(basename $HCZZ_RUN)/chain.dag
cd ~/condor_hczz_chain/$(basename $HCZZ_RUN) && condor_submit_dag chain.dag
```
Nodes: gates (`prodcheck --wait`) → out-of-fold scoring (2022/23 one node per era, 2024 one node per dataset, the production must be on
disk when the DAG is written) → Z+X (merge, estimate, score) → Σw → `card2223`, `card2024 kappa|plain` → `combo kappa|plain` → impacts.
Every node gets the `HCZZ_*` settings of the submitting shell. Card building with all shift dirs takes ~17 h (2022/23) and ~26 h
(2024). Watch with `condor_q -dag -nobatch`; node logs are next to `chain.dag`. Never poll `condor_q` from inside a job (not available on
the worker nodes): wait on files (dagman.out, logs) instead.

The same stages by hand:
```bash
for e in 2022preEE 2022postEE 2023preBPix 2023postBPix 2024; do hczz_chain/run.sh score $e bkg; done
hczz_chain/run.sh zx 2223; hczz_chain/run.sh zx 2024; hczz_chain/run.sh sumw
hczz_chain/run.sh card2223; hczz_chain/run.sh card2024 kappa; hczz_chain/run.sh combo kappa
hczz_chain/run.sh impacts 2223|2024|comb
```

## Stages
| stage | what | code | output |
|---|---|---|---|
| `produce <era> [sr\|sig\|hb\|cr\|all]` | parquets with every variation | `submit_condor.py`, workflows `hplusc_mva_4class_ctag2d_jkin`, `hplusc_mva_4class_CR_merged_final` | `$HCZZ_OUTPUTS/<workflow>/<era>/<dataset>/` |
| `prodcheck <eras> [--wait]` | every job of `partitions.json` wrote its `.coffea` (reruns count) | `tools/prodcheck.py` | gate |
| `score <era> bkg` | MVA scores, each chunk by the fold model that did not train on it; then every raw parquet must have a complete scored copy (rc 5) and no per-file errors (rc 4) | `analysis/postprocess/run_mva_postprocess.py`, `tools/check_scored.py` | `<workflow>_scored_<model>/` |
| `sumw` | pre-jet-veto generated Σw per sample and variation (card normalisation) | `tools/make_sumw_table.py` | `$HCZZ_RUN/sumw/sumw_table.json` |
| `zx <2223\|2024>` | merge CR parquets, 2P2F + 3P1F estimate in 105–160 GeV with the opposite-sign fake rates (`$HCZZ_FR_DIR`), jet check, MVA scores (fold = row index % 5) | `scripts/merge_cr_parquets.py`, `estimate_zx_background.py`, `run_zx_inference.py`, `tools/check_zx_jets.py` | `$HCZZ_RUN/zx_estimate/`, `zx_mva_<model>/` |
| `card2223` | event dump → 2D (D_κ, m4ℓ) bin optimiser (40 bins) → datacard with all systematics → blind expected limit | `tools/dump_events_2d.py`, `optimise_2d.py`, `create_datacards_unroll_2d.py` → `combine/scripts/create_datacards_ctag2d_100150_stitched_decorr.py` | `cards/<model>_<kappa>/2223_hbst/` |
| `card2024 <kappa\|plain>` | the same for 2024 (UParTAK4 categories) | `tools/*_2024.py` → `combine/scripts/create_datacards_2024.py` | `cards/.../2024_<kind>_hbst/` |
| `combo <kappa\|plain>` | 2022/23 + 2024, 2024 experimental nuisances decorrelated | `tools/decorrelate_2024.py`, `combineCards.py` | `combo/.../limits.txt` |
| `impacts <2223\|2024\|comb>` | Asimov at the expected limit, robustFit | `tools/impacts.sh` | `impacts/<model>_<kappa>/<period>/` |

Limits: `combine -M AsymptoticLimits -m 120 --run blind --rAbsAcc 1e-5 --rRelAcc 1e-5`. Results: `limits.txt` in each card/combo dir; a
card dir has the datacard, histograms, `limit.log`, the bin layout and the optimiser log.

## Plots and yield tables (optional)
Not part of the DAG. Cutflows, yields (csv/tex) and m4ℓ / D_κ plots (blind 115–135 GeV unless `--unblind`):
```bash
source $HCZZ_LCG_POST
python3 analysis/postprocess/bookkeeping.py \
  --source $HCZZ_OUTPUTS/$HCZZ_WF_SR $HCZZ_OUTPUTS/${HCZZ_WF_SR}_scored_$HCZZ_MODEL all \
  --eras 2022preEE 2022postEE 2023preBPix 2023postBPix --sumw-table $HCZZ_RUN/sumw/sumw_table.json \
  --stitched-signal $HCZZ_RUN/cards/<model>_<kappa>/2223_hbst/card_b0p1r0p5cat40/stitch_summary.json \
  --stages bookkeep,plot --output-dir <out>
```
`--stitched-signal` takes the signal of that card (4FS with 0 GEN c-jets + 3FS with ≥ 1, `n_genc10`, 73.30 fb; matches the card within
0.2% for 2022/23); without it the signal is the plain 4FS sample at NLO (~1.33× the card). H+b is not stitched in the plots yet.
The same stages exist as `run_mva_postprocess.py --stages bookkeep,plot`.

## Settings (`config.sh`)
- Workflows `HCZZ_WF_SR = HCZZ_WF_SIG = HCZZ_WF_HB = hplusc_mva_4class_ctag2d_jkin` (signal and H+b are found by sample name in the one
  directory), `HCZZ_WF_CR = hplusc_mva_4class_CR_merged_final`. The EOS production of the final result has the same content split into
  `hplusc_mva_4class_ctag2d_tagrank_{bkg,fschad,hb}`: set the three variables to those names to rebuild its cards.
- `HCZZ_MODEL=kf_dd_jkin_h128l3_trpt`, `HCZZ_KAPPA=0.40,0.15,0.45`, signal σ (4FS 97.62 / 3FS 55.0 / total 73.30 fb), `HCZZ_HB_MODE=stitched`,
  `HCZZ_SIGNAL_2024=stitched`.
- Builder switches of the result (exported): `HCZZ_ELE_SHIFTS`, `HCZZ_JES_REGROUPED`, `HCZZ_ZZ_KFACTOR_WEIGHTS` (must match the production),
  `HCZZ_NJET=ge1` (≥ 1 jet on Z+X too), `HCZZ_DROP_BBH`, `HCZZ_PDF_EIG` (Hessian PDF per bin), `HCZZ_CTAG2D_SF=202610` +
  `HCZZ_CTAG_RENORM` / `_DROP_L0` / `_L0_PROP`, `HCZZ_LUMI_RUN3`, `HCZZ_QQZZ_SCALE_ASYM`, `HCZZ_HIGGS_HF=ggh` (per-event ±50% `higgs_HF` shape on
  ggH events with a c or b GEN jet, needs the `higgs_HF` weight; `=1` also on VBF, `=ggh_lnN` one 50% lnN on all ggH as HIG-23-010 / HIG-24-009), `HCZZ_PDF_NORM=1` (YR4 PDF+αs lnN,
  shape-only `lhe_pdf`/`lhe_alphaS`), `HCZZ_ALPHAS_SCALE=0.75`, `HCZZ_GGZZ_KFAC_NORM=pdf`.
- Other `HCZZ_*` variables read in the code (e.g. `HCZZ_NO_SHIFTS`, `HCZZ_HB_TRANSFER`, `HCZZ_RUN3_KFACTORS`, `HCZZ_DISCO_LAMBDA`) are
  cross-check or study options, off unless set; the defaults above are the nominal.
- `HCZZ_ERECO_RMS=1` (side test, off by default, `combine/scripts/eos_io.py`): 2022 electron reco SF below 20 GeV from the HZZ RMS-method file used by CJLST instead of the EGM cvmfs RecoBelow20 SF; expected r 391.5 / 313.0 / 240.75 vs 394.5 / 313.0 / 241.0 (cards in [`datacards/`](datacards/README.md)).
- Defaults point to the existing EOS production, fake rates, conda env and combine area of the analysis (readable for the group);
  override any of them by exporting the variable before sourcing.

## MVA model and out-of-fold scoring
`$HCZZ_MODEL` is a name in `models/registry.yaml` (md5-checked at every use; the registry also sets `HCZZ_JET_ORDER=ptsort`). The 5 models
`kf<k>` are each trained without fold k. Fold of an event = `int(md5(parquet chunk file name)) % 5`; the chunk name (input-file UUID +
entry range) is the same in the nominal and every variation directory, so an event has one fold everywhere. The training rows and the
scorer use the same function (`analysis/postprocess/kfold.py`); the scorer refuses a model list whose k-th path lacks `kf<k>`. Z+X
events are not chunk-named: fold = row index % 5 (Z+X is not in the training). See [`../models/README.md`](../models/README.md).

## Retraining the model (only if needed)
```bash
# rows come from the nominal base/ files of the jkin production (no separate production; a nominal-only one = object_shifts: false in the workflow yaml) + extra training gg->ZZ (2023 eras)
for e in 2023preBPix 2023postBPix; do for d in GluGlutoContinto2Zto4E_mcfm701 GluGlutoContinto2Zto4Mu_mcfm701; do
  python3 submit_condor.py -w hplusc_mva_4class_ctag2d_jkin_trainonly -y $e -d $d --nfiles 15 --output_format parquet --jobflavor workday --submit; done; done
for e in 2022preEE 2022postEE 2023preBPix 2023postBPix 2024; do hczz_chain/training/kfold_jkin_rows.sh extract $e; done   # rows (condor, tomorrow)
hczz_chain/training/kfold_jkin_rows.sh compose                                                                       # b-hive datasets hcZZ_kf<k>_trjkin[_test]
for k in 0 1 2 3 4; do hczz_chain/training/train_kfold_jkin.sh $k jkin; done                                          # GPU jobs
python3 hczz_chain/training/register_model.py jkin <new name>                                                          # models/<name>/ + registry entry
```
Then `export HCZZ_MODEL=<new name>` (or set `default:` in the registry) and commit `models/<name>/`.

## Recovery
- **Scoring node rc 4/5** (e.g. EOS quota `Errno 122`): free space, rescore only the listed datasets,
  `HCZZ_SCORE_DATASETS='ZZto4L_13$' hczz_chain/run.sh score 2022postEE bkg` (`name$` = exact dataset dir), then Σw and the cards.
- **DAG node failed**: fix, then resubmit the rescue in the same dir with `condor_submit_dag -update_submit chain.dag` (not `-f`,
  which restarts from scratch). Done nodes are skipped.
- **`missing shift dir`** / **`no table sumw for (CMS_scale_j_...)`** at the card stage: the builder switches were not exported; source
  `config.sh` again and rerun `sumw` and the card.

## Inputs (`inputs/`)
The signal is the flavour-scheme stitch 4FS (0 GEN c-jets) + 3FS (≥ 1 GEN c-jet). The 3FS samples carry everything the stitch needs (pre-veto Σw per GEN-c class in their sidecars, per-event LHE scale weights); these files are the 4FS-side inputs only.
- `preveto_genc_4fs.json`: pre-jet-veto Σw of the 4FS signal split by GEN-c class (0c / 1c / ≥ 2c) per sidecar, which normalises the 0c piece; the 2022/23 4FS productions predate the sidecar keys, 2024 is copied from its sidecars (`tools/make_preveto_genc_4fs.py`)
- `gg_scale_new4fs/gg_<era>.json`: μR/μF ratios σ_var/σ_nom of the 0c class (c hadrons > 10 GeV) from the rebuilt 4FS H→ZZ gridpack (md5 4419998d, μR-floor events fixed), applied flat to the 0c piece; the ≥ 1c piece uses the 3FS per-event scale weights (`scalevar_muR_cH` / `scalevar_muF_cH`)
- `new4fs_pooled.json`: the same for the 4FS-alone signal (`card2024 <kind> 4fs`, before the 2024 3FS samples), not used by the nominal
External (paths in `config.sh`): fake rates, the combine CMSSW area, the production outputs.

## Side cross-check: m4ℓ sidebands
`sb.sh` + `tools/sb_*.py` fit separate m4ℓ sideband channels (70–105, 160–180 GeV) with the signal region (backup only; the nominal has no
sideband, ZZ from theory). Known issue: the sideband data histograms are empty (data step reads 0 events).
