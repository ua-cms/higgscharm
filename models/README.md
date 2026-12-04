# HcZZ MVA model

`registry.yaml` lists the usable models with their files and md5 sums; `analysis/postprocess/mva_registry.py` resolves a name and checks
the md5s at every use. One model is registered: **`kf_dd_jkin_h128l3_trpt`** (nominal, registry `default`).

| | |
|---|---|
| classes | qqZZ, gg→ZZ, Signal (H+c), Other Higgs; card discriminant D_κ = P(S) / (P(S) + 0.40 P(qqZZ) + 0.15 P(ggZZ) + 0.45 P(OH)) |
| inputs (66) | 15 globals (H_T, η_4ℓ, ΔR(Z1,Z2), the 5 decay angles, \|Δφ\| and \|Δη\| of jets 1–3 to the 4ℓ system, `is_2024`); per jet for the first 3 jets in exact pT order (`jet_order: ptsort`): pT + 11 2D c-tag category one-hots; per lepton (4): pT, relative isolation, SIP3D; pT of both Z candidates; pT_4ℓ. Computed by the scorer from the production columns |
| network | MLP 128 × 3 (b-hive `MLP_HcZZ_MW_Deep_4class`), DisCo λ 1.42 against m4ℓ for qqZZ + gg→ZZ in 105–160 GeV |
| training | 5-fold cross-application on the nominal-only production `hplusc_mva_4class_ctag2d_tagranknom` of 2022–2024 (same events as the nominal `base/` files of the jkin workflow) (90 < m4ℓ < 160 GeV); signal with the card's 4FS/3FS mix, stitched H+b, Other Higgs mix ggH all / WH 25% / H+b 10%; 40 epochs, lr 5e-4 (`hczz_chain/training/`) |
| performance | held-out D_κ AUC signal vs all 0.782 (2022/23) / 0.788 (2024); m4ℓ sculpting of ZZ R(115–135) 1.01–1.02 |
| files | `kf_dd_jkin_h128l3_trpt/<config>.yml`, `kf<k>/best_model.pt` (model k trained without fold k), `kf<k>/heldout_auc.txt` |

## Scoring
```bash
source $HCZZ_CONDA; conda activate b_hive_new
python3 analysis/postprocess/run_mva_postprocess.py --input-dir <outputs>/hplusc_mva_4class_ctag2d_jkin \
  --output-dir <outputs>/hplusc_mva_4class_ctag2d_jkin_scored_kf_dd_jkin_h128l3_trpt --model-name kf_dd_jkin_h128l3_trpt \
  --era <era> --no-mass-window --no-histograms --workers 8
```
(in the chain: `hczz_chain/run.sh score <era> bkg`). The era selects the tagger (PNet 2022/23, UParTAK4 2024+) and the 2D category
boundaries. Each parquet chunk is scored by the fold model that did not train on it: fold = `int(md5(chunk file name)) % 5`
(`analysis/postprocess/kfold.py`), identical in every variation directory; Z+X rows use row index % 5. Do not pass `--kfold-models`
together with `--model-name`.

## A new model
Train with `hczz_chain/training/` (see [`../hczz_chain/README.md`](../hczz_chain/README.md#retraining-the-model-only-if-needed)), register
it with `register_model.py` (copies the 5 models + config here and writes the registry entry with md5s), commit `models/<name>/`.
