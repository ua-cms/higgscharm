# HcZZ datacards (2D D_kappa x m4l, unrolled)

Combine cards of the current result and of the RMS electron-reco side test, as produced by `run.sh card2223`, `run.sh card2024 kappa` and `run.sh combo kappa` (model `kf_dd_jkin_h128l3_trpt`, kappa 0.40 / 0.15 / 0.45, stitched signal and H+b, binned 40-bin layout).

| Set | Run directory (EOS) | Code | Expected r, median (2022/23 / 2024 / combined) |
|---|---|---|---|
| `nominal_2026_12_10/` | `/eos/user/s/snandaku/Analysis/hczz_chain_run_ccHshape_nom_2026_12_10` | HcZZ_full_c26 489767e, `config.sh` defaults | 394.5 / 313.0 / 241.0 |
| `erecorms_2026_12_15/` | `/eos/user/s/snandaku/Analysis/hczz_chain_run_erecorms_2026_12_15` | same + `HCZZ_ERECO_RMS=1`, 2D layout of the nominal run | 391.5 / 313.0 / 240.75 |

The 2024 card is the same in both sets (`erecorms_2026_12_15/y2024` links to the nominal one): the RMS file changes only the 2022 electron reco SF below 20 GeV.

## Content of a set
- `y2223/`, `y2024/`: `datacard_mva_with_zx.txt` + `histograms_mva_with_zx.root` (one channel each). `y2024` is the 2024 card after `tools/decorrelate_2024.py` (2024 lepton, pileup and c-tag residual nuisances renamed `*_2024`), as used in the combination; it also gives the 2024 limit alone.
- `comb.txt`: `combineCards.py y2223=y2223/datacard_mva_with_zx.txt y2024=y2024/datacard_mva_with_zx.txt`.
- `layout_2223.json`, `layout_2024.json`: the 40-bin layout from `tools/optimise_2d.py` (8 D_kappa categories, each with its own m4l edges in 105-160 GeV).
- `limit_{y2223,y2024,comb}.txt`: expected limits re-run from these files.

## Observable
Each event is put in one of the 40 (D_kappa category j, m4l bin) boxes through u = (j + (m4l - 105) / 55) / 8 (`tools/create_datacards_unroll_2d.py`), so the histograms are 1D in u with the layout's 40 edges; combine sees 40 bins per card. D_kappa = P(S) / (P(S) + 0.40 P(qqZZ) + 0.15 P(ggZZ) + 0.45 P(other Higgs)). Signal = stitched 4FS + 3FS H+c (r = 1 is the SM). `observation -1`: blind (Asimov).

## Limits
In the combine area of `$HCZZ_COMBINE_SRC` (CMSSW_14_1_0_pre4, CombinedLimit v10.5.0):

    text2workspace.py comb.txt -o ws_comb.root
    combine -M AsymptoticLimits -m 120 --run blind --rAbsAcc 0.00001 --rRelAcc 0.00001 ws_comb.root
