# H+c → ZZ* → 4ℓ (HcZZ)

Search for Higgs boson production in association with a charm quark, H → ZZ* → 4ℓ, with CMS Run-3 data (2022–2024; 2025/2026 wired).
This branch (`HcZZ_full_c26`) is the HcZZ analysis on the ua-cms `coffea-2026` framework. The framework files outside the paths below
are upstream and unchanged in meaning.

## Result (2026-12-01)
Expected 95% CL upper limit on r = σ/σ_SM (blind, Asimov): **r < 411.5 (2022+2023), 327.5 (2024), 253.5 (2022–2024)**
(68% band 170.8–389.9 combined). Cards: `/eos/user/s/snandaku/Analysis/hczz_chain_run_final_jkin`. These cards have the earlier
Higgs+HF (±50% on ggH/VBF events with a GEN c jet) and the per-event PDF/αs; the `config.sh` defaults are the 2026-12-04 settings
(Higgs+HF on ggH events with a c or b GEN jet, YR4 PDF+αs normalisation, αs × 0.75, gg→ZZ k-factor PDF shapes normalised), whose
cards are being rebuilt (2022+2023 with these settings and the inclusive-ggH lnN variant: 518, i.e. 408 without that lnN).

## Analysis in one paragraph
Four leptons (HZZ selection, FSR, ZZ candidate, 105 < m4ℓ < 160 GeV) and **≥ 1 jet** (pT > 20 GeV, |η| < 2.5); no c-tag working point,
the jets enter through their 2D c-tag category (PNet 2022/23, UParTAK4 2024+). A 4-class MLP (qqZZ, gg→ZZ, signal, other Higgs;
5-fold cross-application, DisCo-decorrelated from m4ℓ) gives D_κ = P(S) / (P(S) + 0.40 P(qqZZ) + 0.15 P(ggZZ) + 0.45 P(OH)); the fit is
binned in (D_κ, m4ℓ) with 40 optimised bins. Signal: flavour-scheme stitching (LHCHWG-2026-007) of 4FS (0 GEN c-jets) and 3FS (≥ 1),
σ = 73.30 fb; H+b stitched the same way (5FS + 4FS, 574.8 fb). Z+X from the opposite-sign fake-rate method (fake rates of P. Katris),
ZZ from theory (no sideband). Systematics: JES (11 regrouped sources) / JER per era, lepton scale/resolution and SFs, 2D c-tag SFs,
pileup, luminosity (LUM POG Run-3 correlations), μR/μF per process, Hessian PDF, αs, ZZ k-factors, Higgs+HF (±50% on ggH events with a
GEN c or b jet), FS envelope of the signal, Z+X 30%.

## Where things are
| what | where |
|---|---|
| production workflows | `analysis/workflows/hplusc_mva_4class_ctag2d_jkin.yaml` (backgrounds, data, H+c, H+b, every era; `object_shifts: true` = all shift passes, `false` = nominal only; its nominal `base/` files are also the MVA training rows), `..._jkin_trainonly.yaml` (extra gg→ZZ, training only, `object_shifts: false`); `hplusc_mva_4class_CR_merged_final.yaml` (Z+X control regions) |
| HcZZ corrections | `analysis/corrections/`: `hczz_legacy/` (JEC/JER, lepton scale/smearing), `hzz_lepton.py`, `ctag2d.py`, `zz_kfactor.py`, `higgs_hf.py`, `lhepdf.py`, `hb_syst_transfer.py` |
| MVA scoring | `analysis/postprocess/run_mva_postprocess.py`, `mva_inference.py`, `kfold.py`, `mva_registry.py` |
| model | `models/registry.yaml`, `models/kf_dd_jkin_h128l3_trpt/` (5 fold models + config), [`models/README.md`](models/README.md) |
| Z+X | `scripts/merge_cr_parquets.py`, `estimate_zx_background.py`, `run_zx_inference.py` ([`scripts/README.md`](scripts/README.md)) |
| cards | `combine/scripts/` (builder) and `hczz_chain/tools/` (event dump, 2D bin optimiser, unrolled cards, 2024 decorrelation, impacts) |
| plots and yield tables | `analysis/postprocess/bookkeeping.py` (optional, not in the DAG): cutflows, yields, m4ℓ / D_κ plots; `--stitched-signal` for the card's 4FS+3FS signal ([`hczz_chain/README.md`](hczz_chain/README.md#plots-and-yield-tables-optional)) |
| the whole chain | [`hczz_chain/README.md`](hczz_chain/README.md): `config.sh` (every location and setting), `run.sh <stage>`, `make_dag.sh` |
| MVA training | rows + jobs in `hczz_chain/training/`; network code in b-hive, `gitlab.cern.ch/snandaku/b-hive`, branch `HcZZ-mva-2026-10` |

## Running it
Everything from a fresh checkout to the limits: [`hczz_chain/README.md`](hczz_chain/README.md). In short:
```bash
source hczz_chain/config.sh                                                  # defaults = the settings of the result
for e in 2022preEE 2022postEE 2023preBPix 2023postBPix 2024; do hczz_chain/run.sh produce $e all --submit; done
HCZZ_IMPACTS=1 hczz_chain/make_dag.sh all && cd ~/condor_hczz_chain/$(basename $HCZZ_RUN) && condor_submit_dag chain.dag
```

## Not yet in the result
- MET filters (in the workflows since 2026-12-04, as upstream/JME; not in the productions of the result: ~0.1-0.3% of data, ~0 MC; enter with the next data/CR production).
- Plots: the H+c signal is stitched as in the cards (`--stitched-signal`), H+b not yet (the cards stitch it with `combine/scripts/hb_stitch.py`).
- Signal-region data with the final workflow (needed before unblinding); per-channel Z+X uncertainty; private H+c PDF weights are
  unusable (flat `pdf_cH` 6.5% instead).
