# Z+X background: how to run

Z+X events are events where one or two of the four leptons are fake. This guide estimates
how many there are, for 2022preEE, 2022postEE and 2024, with two methods:

- **OS**: the extra lepton pair has opposite charge.
- **SS**: the extra lepton pair has the same charge.

Each method is run in three categories: `inclusive`, `1jet` (at least 1 jet) and `cjet` (at least 1 c-jet).

## The four workflows

| Workflow | What it selects | Job format | Used by |
|---|---|---|---|
| `zplusl_os_full_debug` | Z + 1 lepton (OS fake rates) | coffea | OS |
| `zplusll_os_jet` | Z + 2 OS leptons (3P1F and 2P2F) | parquet | OS and SS |
| `zplusl_ss_jet_pq` | Z + 1 lepton (SS fake rates) | parquet | SS |
| `zplusll_ss_jet` | Z + 2 SS leptons | parquet | SS |

3P1F means 3 leptons pass and 1 fails. 2P2F means 2 pass and 2 fail.

## 1. Set up (in every new shell)

Run everything from the top folder of the repository, on lxplus.

```bash
git clone -b Z+X_association git@github.com:ua-cms/higgscharm.git   # first time only
cd higgscharm
voms-proxy-init --voms cms
source setup.sh
export PYTHONPATH=$PWD:$PYTHONPATH
export HC_OUT=/eos/user/${USER:0:1}/$USER/higgscharm_outputs
```

All job outputs go to `$HC_OUT/<workflow>/<era>/`.

## 2. Submit the jobs

```bash
for era in 2022preEE 2022postEE 2024; do
  python3 runner.py -w zplusl_os_full_debug -y $era --submit
  python3 runner.py -w zplusll_os_jet       -y $era --output_format parquet --submit
  python3 runner.py -w zplusl_ss_jet_pq     -y $era --output_format parquet --submit
  python3 runner.py -w zplusll_ss_jet       -y $era --output_format parquet --submit
done
```

## 3. Check the jobs

```bash
condor_q
python3 jobs_status.py -w zplusl_os_full_debug -y 2022preEE
python3 jobs_status.py -w zplusll_os_jet       -y 2022preEE --output_format parquet
```

Do this for all four workflows and all eras. The script can resubmit missing jobs.
**Wait until no jobs are missing:** steps 4 and 5 skip unfinished jobs, so the yields would be wrong.

## 4. OS method

First make the OS fake rates:

```bash
for era in 2022preEE 2022postEE 2024; do
  python3 run_postprocess.py -w zplusl_os_full_debug -y $era --postprocess --plot
done
```

Then compute the yields:

```bash
for cat in inclusive 1jet cjet; do
  python3 scripts_OS/estimate_zx_background.py -y 2022preEE 2022postEE 2024 --region $cat \
      --base $HC_OUT --output $HC_OUT/zx_background
done
```

## 5. SS method

This needs no postprocessing step: the script makes the fake rates itself.

```bash
for cat in inclusive 1jet cjet; do
  python3 scripts_SS/estimate_zx_ss.py -y 2022preEE 2022postEE 2024 --region $cat \
      --base $HC_OUT --output $HC_OUT/zx_background_ss
done

# 2022 c-jet only: too few electrons for a stable c-jet fit, so the result to use borrows the inclusive fit
python3 scripts_SS/estimate_zx_ss.py -y 2022preEE 2022postEE --region cjet --mh-fit-variant inclusive \
    --base $HC_OUT --output $HC_OUT/zx_background_ss
```

Every category uses its own fake rates, OS/SS ratio and electron fit, except c-jet in 2022, where the
fit is inclusive. For 2022 c-jet, the first command is only needed for the plot of the c-jet fit:
take the yields from the second one. In 2024 there are enough c-jet electrons, so the first command is the result.

Always pass `--base` and `--output`: without them the scripts use another user's folder.

## 6. Make the plots

This makes all the plots of the presentations, after steps 4 and 5:

```bash
python3 scripts_plots/plot_zx.py -y 2022preEE 2022postEE 2024 --base $HC_OUT --output figures
```

| File in `figures/` | Plot |
|---|---|
| `FR_<flavour>_<era>.pdf` | OS fake rate |
| `pt_<flavour>_<era>.pdf` | pT of the OS fake-rate leptons |
| `FRcomp_{electron,muon}_<era>.pdf` | OS fake rate, the three categories compared |
| `FRSS_{electron,muon}_<cat>_<era>.png` | SS fake rate of one category, before and after the corrections |
| `FRSS_{electron,muon}_<era>.pdf` | SS fake rate, the three categories compared |
| `MHfit_<cat>_<era>.png` | Electron fake rate against missing hits, with the fit |
| `OSvsSS_<era>.pdf` | OS and SS yields compared |
| `FRera_{electron,muon}.pdf` | OS fake rate, the eras compared (needs at least 2 eras) |
| `ZXperlumi_eras.pdf` | Yield per fb⁻¹, the eras compared (needs at least 2 eras) |

You can give any set of eras. Plots whose inputs do not exist yet are skipped, with a `missing, skipped` message.
For SS c-jet, the script uses the c-jet fit in 2024 and the inclusive fit in the other eras
(change this with `--cjet-fit own` or `--cjet-fit inclusive`).

## 7. Where the results are

| Result | Path under `$HC_OUT` |
|---|---|
| OS fake rates | `zplusl_os_full_debug/<era>/<flavour>/fake_rate_<flavour>_<era>.json` |
| OS yields | `zx_background/<era>/<cat>_fr-<cat>/zx_summary.json` |
| SS yields and fake rates | `zx_background_ss/<era>/<cat>_fr-<cat>_ratio-<cat>/zx_ss_summary.json` |
| SS c-jet yields and fake rates, 2022 | `zx_background_ss/<era>/cjet_fr-cjet_ratio-cjet_mhfit-inclusive/zx_ss_summary.json` |
| SS plots | `plots/` inside each SS folder |
| All plots | `figures/` (step 6) |

`<flavour>` is `electron` or `muon`, followed by `_1jet` or `_cjet` for those categories.

In the summary files, yields are in `table`, per final state (`4mu`, `4e`, `2e2mu`, `2mu2e`, `4l`):

- `zx`: the yield
- `stat`: statistical error
- `syst` (OS), `syst_up` / `syst_dn` (SS): error from the fake rates
- `comb` (OS), `comb_up` / `comb_dn` (SS): total error = sqrt(stat² + syst² + (0.30 × yield)²).
  The 30% covers the different mix of fake sources in the two regions.

## 8. How the yields are computed

- **Fake rate:** `f = pass / (pass + fail)`, measured in Z + 1 lepton events.
- **OS:** 3P1F events are weighted by `f/(1-f)`. The ZZ part and twice the 2P2F part are subtracted,
  and negative bins are set to 0. Then the 2P2F part is added. 2P2F events are weighted by
  `f3/(1-f3) × f4/(1-f4)`.
- **SS:** `N = R × sum(f3 × f4)` over SS events with m4l > 70 GeV, where
  `R = (N_3P1F + N_2P2F - N_qqZZ) / N_SS`.
- **SS corrections:** muon fake rates have WZ subtracted. Electron fake rates are corrected for photon
  conversions, using a straight-line fit of fake rate against the average number of missing hits.

## Common problems

| Problem | Fix |
|---|---|
| `fake_rate_..._.json not found` | Run the postprocessing command in step 4 |
| `missing, skipped: ...` (plots) | Run the step that makes that file (4 or 5), and check `--base` |
| `no finished jobs found` | Check `--base`, and that the jobs finished (step 3) |
| `No module named ...` | Run from the top folder and repeat step 1 |
| `WARNING electron FR ...` (SS) | The fit was missing or gave a negative rate. The uncorrected rate is kept, or 0 is used; the warning says which |
