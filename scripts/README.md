# Z+X (reducible background) scripts

The chain runs them as `hczz_chain/run.sh zx <2223|2024>`:
1. `merge_cr_parquets.py --workflow hplusc_mva_4class_CR_merged_final --year <all|2024>`: merge the CR parquets (3P1F, 2P2F, SS) per era.
2. `estimate_zx_background.py`: opposite-sign method (HIG-24-013), N(Z+X) = 3P1F − ZZ-in-3P1F − 2P2F contributions weighted by f/(1−f),
   in 105 < m4ℓ < 160 GeV, with the fake rates of `$HCZZ_FR_DIR/<era>/fake_rates.pkl` (P. Katris, 2 |η| bins: e 1.479, μ 1.2).
3. `run_zx_inference.py --model-name <model>`: rename the CR columns to the MVA inputs (per-jet arrays rebuilt from the `_0/_1/_2`
   columns, |Δφ| wrapped to [0, π]) and score the Z+X events (k-fold: fold = row index % 5).

Other scripts: `compute_fake_rates.py`, `plot_fake_rates_1d.py`, `print_fake_rate_table.py` (fake rates from the Z+ℓ workflows; the
cards use the pkatris fake rates, not these), `print_zx_summary_table.py` (yield table), `zx_fs_uncertainty.py` (Z+X normalisation
uncertainty per final state from CR statistics, fake-rate ±1σ and fake composition; the cards use a single 30%),
`make_hzz_lepton_sf_json.py` (CJLST HZZ lepton SF ROOT maps → correctionlib JSON in `analysis/data/lepton_hzz/`).
