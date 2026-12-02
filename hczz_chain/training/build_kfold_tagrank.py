#!/usr/bin/env python3
"""2026-11-25 (user: "train both, c tag-order 3 and pT order 3, see which is better"; c-jet ranking as H+c -> gamma gamma): copy of build_kfold_3fs24.py on the tagranknom production (hplusc_mva_4class_ctag2d_tagranknom_*: no BTV Loose cut, >= 1 jet, cjets = b+c-ordered jets, nominal only). HCZZ_JET_ORDER = pt | tag (required) selects the first 3 jets of the MVA: pt = pT order (as now), tag = descending b+c (mva_inference.reorder_jets_by_tag); the c-jet inputs (cjets_h_dphi_inclusive, kin_deta_cj_4l) use the b+c candidate in both. OUT = Analysis/tagrank_2026_11_25/kfold_<order>, datasets hcZZ_kf<k>_tr<order>[_test], same k-fold config/recipe (dd_cjdphi, 62 inputs), same folds (md5 of the chunk name), Other Higgs mix, training-only ggZZ.
2026-11-16 (user: "retrain the models with the 2024 3FS samples included"): copy of Analysis/kfold_2026_11_13/build_kfold.py with
(1) 2024 signal = card stitching as 2022/23: 4FS HPlusCharm* n_genc10 == 0 + 3FS Stitch3FS_cH_*_2024 n_genc10 >= 1 (both in final_bkg),
(2) OUT = Analysis/kfold_2026_11_16_3fs24 (2022/23 rows = symlinks to the 11-13 rows, unchanged; 2024 re-extracted),
(3) datasets hcZZ_kf<k>_3fs24[_test], the existing training config is not rewritten. Everything else identical.

2026-11-13 (user): 5-fold cross-application training of the final MVA recipe (n2_noid_dd_both) on the FINAL production events.

  extract <era> [--limit N]   nominal base parquets of the final production -> rows in the b-hive LZ4 layout of the dd_both
                              config, per (fold, era), into <OUT>/rows/<era>/fold<k>.npz. Window 90 < m4l < 160.
  compose                     for k = 0..4: training set = folds != k (Other Higgs resampled to the user's mix), test set =
                              fold k (all events), written as DatasetConstructorTask/<CFG_KF>/hcZZ_kf<k>[_test]
                              (file_*.lz4, processed_files.txt, histogram.npy, weights.json) + the config copy.

Row (width 70) = the 63 model inputs as analysis/postprocess/mva_inference.py prepare_features() builds them, but WITHOUT the
m4l scaling (b-hive's LZ4Dataset divides mass_scaled_features by the m4l column at load time; check_format.py) | m4l (DisCo mass) | process code | truth 4 |
w = 1. Fold = int(md5(parquet chunk name)) % 5: the chunk name (input file UUID + entry range) is the same in every
variation directory, so an event has one fold everywhere; the scorer uses the same function (mva_registry.chunk_fold).
Samples: 2022/23 signal = card stitching (4FS n_genc10 == 0 + 3FS n_genc10 >= 1, final_fschad), 2024 signal = all
HPlusCharm* (final_bkg); qqZZ = ZZto4L (powheg), ggZZ = gg->ZZ continuum, Other Higgs = ggH, VBF, WH, ZH, ttH, H+b.
Other Higgs mix in training (user 2026-11-14): ALL ggH, WH 25%, H+b 10%, VBF/ZH/ttH relative to WH by sqrt(card yield)
(2022/23 + 2024 card), each capped at what is available; no minimum class size (was: >= 600k, WH filled the rest ~48%). qqZZ, ggZZ and signal: all events. TRAINING-ONLY extra MC (workflow hplusc_mva_4class_ctag2d_final_trainonly:
CJLST's 2023 mcfm701 gg->ZZ 4e/4mu) is added to every training set, never to a test set (it is not scored for a card).
"""
import glob, hashlib, json, os, re, sys
import numpy as np

REPO = "/eos/user/s/snandaku/Higgscharm2026/HcZZ_eossync"
sys.path.insert(0, REPO)
O = "/eos/user/s/snandaku/higgscharm/outputs"
BH = "/eos/user/s/snandaku/b-hive_ttcc"
CFG = "hc_zzto4l_mw_training_4class_fsextv2_comb2224_noid_nomult_dd_both"   # row layout of the extracted rows (63 inputs)
# 2026-11-14 (user: "change the model to dd_cjdphi into the 5 trainings"): training recipe = n2_noid_dd_cjdphi = dd_both without
# kin_dphi_j_4l (global feature 9; configs otherwise identical) -> compose drops that column from the dd_both rows (no re-extraction)
TRAIN_CFG = "hc_zzto4l_mw_training_4class_fsextv2_comb2224_noid_nomult_dd_cjdphi"
DROP_COLS = [9]   # kin_dphi_j_4l in the dd_both row
# 2026-11-27 (user: no b+c order, pT-ordered first 3 jets, no cjets inputs, jet features instead): HCZZ_KF_RECIPE=jkin = dd_jkin config (cjets_h_dphi_inclusive -> kin_dphi_j_4l, kin_deta_cj_4l -> kin_deta_j_4l, 62 inputs), rows extracted directly in the training layout (no dropped column); default cjdphi = unchanged
RECIPE = os.environ.get("HCZZ_KF_RECIPE", "cjdphi")
assert RECIPE in ("cjdphi", "jkin", "jprod", "jkin1", "jcat", "jlite", "jlite2", "jlite3", "jkm4l"), RECIPE   # 2026-11-27: jcat = dd_jkin + c-jet dphi/deta of the 2D-category-ranked candidate (68, config key cjet_candidate: category); jprod = dd_jkin + 8 production-side inputs (70); jkin1 = dd_jkin with jet 1 only (38)
if RECIPE != "cjdphi":
    CFG = TRAIN_CFG = f"hc_zzto4l_mw_training_4class_fsextv2_comb2224_noid_nomult_dd_{RECIPE}"
    DROP_COLS = []
# 2026-11-28 (user: drop the unimportant jprod inputs, importance_jprod/importance_jprod.txt): jlite (50) / jlite2 (45) = column selections of the dd_jprod rows (no re-extraction), rows read from kfold_jprod (ROWS), compose only; kin_pt_j3 = dd_jprod's jet-3 jet_pt; jlite3 (61) = jlite with the jet-3 2D c-tag block back (user 11-28)
# 2026-12-01 (user: side test jkin + m4l input): jkm4l = the jkin rows + their stored m4l bookkeeping column as input "m4l" (dd_jkm4l config, 67 inputs, no DisCo), compose only
ROW_RECIPE = {"jlite": "jprod", "jlite2": "jprod", "jlite3": "jprod", "jkm4l": "jkin"}.get(RECIPE)
if ROW_RECIPE:
    CFG = f"hc_zzto4l_mw_training_4class_fsextv2_comb2224_noid_nomult_dd_{ROW_RECIPE}"


def _n_inputs(cfg_name):
    import yaml
    c = yaml.safe_load(open(f"/eos/user/s/snandaku/b-hive_ttcc/config/{cfg_name}.yml"))
    return len(c["global_features"]) + sum(len(c[g]) * c[n] for g, n in (("cpf_candidates", "n_cpf_candidates"), ("npf_candidates", "n_npf_candidates"), ("vtx_features", "n_vtx_candidates"), ("lt_candidates", "n_lt_candidates")))


NIN = _n_inputs(CFG)   # inputs per extracted row (cjdphi: dd_both 63, jkin 62, jprod 70)
NTR = _n_inputs(TRAIN_CFG) if ROW_RECIPE else NIN - len(DROP_COLS)   # model inputs after compose (2026-11-28: jlite* = training config size)
# 2026-12-02: nominal-only training production = hplusc_mva_4class_ctag2d_jkinnom_* (the nominal model was built from the same workflows under their earlier name ..._tagranknom_*: HCZZ_WF_TRAIN=hplusc_mva_4class_ctag2d_tagranknom)
WF_TRAIN = os.environ.get("HCZZ_WF_TRAIN", "hplusc_mva_4class_ctag2d_jkinnom")
# merged workflow (default): backgrounds, H+c signal and H+b in one dir, extra gg->ZZ in hplusc_mva_4class_ctag2d_jkinnom_trainonly; the split production
# of the nominal model (..._tagranknom) has them in <WF_TRAIN>_{bkg,fschad,hb,trainonly}
SPLIT = WF_TRAIN.endswith("tagranknom")
WF_BKG, WF_SIG = (f"{WF_TRAIN}_bkg", f"{WF_TRAIN}_fschad") if SPLIT else (WF_TRAIN, WF_TRAIN)
CFG_KF = TRAIN_CFG + "_kfold"
ORDER = os.environ.get("HCZZ_JET_ORDER")
assert ORDER in ("pt", "tag", "ptsort"), "set HCZZ_JET_ORDER=pt|tag|ptsort"   # 2026-11-27: ptsort = exact pT re-sort (mva_inference.reorder_jets_by_pt), jkin recipe
NAME = os.environ.get("HCZZ_KF_NAME", ORDER)   # 2026-11-26: final model = HCZZ_KF_NAME=ptfin (pT order, card signal mix), own rows/datasets; default = the jet order (unchanged)
OUT = f"/eos/user/s/snandaku/Analysis/tagrank_2026_11_25/kfold_{NAME}"
ROWS = f"/eos/user/s/snandaku/Analysis/tagrank_2026_11_25/kfold_{ROW_RECIPE}" if ROW_RECIPE else OUT   # 2026-11-28: row source (jlite*: the jprod rows)


def _flat_names(c):
    """flat model-input names in the b-hive order global | cpf (candidate-major) | npf | vtx | lt"""
    out = list(c["global_features"])
    for g, n in (("cpf_candidates", "n_cpf_candidates"), ("npf_candidates", "n_npf_candidates"), ("vtx_features", "n_vtx_candidates"), ("lt_candidates", "n_lt_candidates")):
        out += [f"{g}{j}:{f}" for j in range(c[n]) for f in c[g]]
    return out


ALIAS = {"kin_pt_j3": "cpf_candidates2:jet_pt"}   # 2026-11-28: jet-3 pT as a global = the row's jet-3 jet_pt (mva_inference computes it with the same _get_col call)
DS_SFX = f"_tr{NAME}"   # dataset versions hcZZ_kf<k>_tr<name>[_test]
NFOLD, LO, HI, CHUNK = 5, 90.0, 160.0, 100000
ERAS_2223 = ("2022preEE", "2022postEE", "2023preBPix", "2023postBPix")
CLASS = {"qqZZ": 0, "ggZZ": 1, "Signal": 2, "Other_Higgs": 3}
# 2026-11-26 (user): the signal class enters training with the PHYSICAL 4FS(0c)/3FS(>=1c) mix of the stitched card signal, per era
# group (2022/23, 2024), instead of the MC event-count mix (3FS 87-91% of the 2022/23 signal training events vs ~80% in the card).
# b-hive with --loss-weighting True ignores per-event weights (loss = class-weighted CE + DisCo), so the mix is set by event counts:
# in each training set the 4FS rows are replicated (random extra copy for the fractional part) or subsampled until
# N4/(N4+N3) = Y4/(Y4+Y3), Y_p = sum_eras sigma_p * L_era / sumw_preveto_p(era) * sum(weight_nominal of the selected training-window
# events of piece p) (signed weights, as the card). Test folds untouched. HCZZ_SIG_MIX=count restores the old event-count mix.
SIG_MIX = os.environ.get("HCZZ_SIG_MIX", "card")
SIGMA_FB = {"Signal4FS": 97.62, "Signal3FS": 55.0}   # hczz_chain/config.sh HCZZ_SIGMA_4FS_FB / _3FS_FB (ratio matters only)
LUMI_PB = {"2022preEE": 7980.45, "2022postEE": 26671.6, "2023preBPix": 18062.7, "2023postBPix": 9693.1, "2024": 109856.3}
# clean process codes (the b-hive substring matching labelled ggH as ZZto4L); era group 2024 = code + 100
PROC = {"ZZto4L": 0, "ggZZ": 1, "Signal4FS": 2, "Signal3FS": 3, "ggH": 4, "VBF": 5, "WH": 6, "ZH": 7, "ttH": 8, "HB": 9, "HB4": 10}   # 2026-11-27: HB4 = 4FS H+b piece of the stitching (HCZZ_HB_TRAIN=stitched)
# 2026-11-27 (user: "use stitched H+b in training"): HCZZ_HB_TRAIN=stitched (default for the jkin/jprod recipes) = the card stitching of combine/scripts/hb_stitch.py:
# 2022/23 from the tagranknom_hb production, 5FS FxFx (HPlusBottom_*, HPlusBottom_new_*, <era>HB) with n_genb10 == 0 (code HB) + 4FS (HPlusBottom4FS_*) with
# n_genb10 >= 1 (code HB4), the old-production H+b of tagranknom_bkg skipped; 2024 (no 4FS sample) = 5FS over its whole phase space, as the card. The H+b share
# of Other Higgs stays F_HB; inside it the 4FS rows are F_HB * f4, f4 = card 4FS share of the total H+b yield (2022/23 + 2024), Y = sigma_after_S * L / sumw_all *
# sum(weight_nominal of the selected window events), sigma_after_S / sumw_all from the stitched cards' hb_stitch_summary.json (HB_SUMMARY). pooled = old behaviour.
HB_TRAIN = os.environ.get("HCZZ_HB_TRAIN", "stitched" if RECIPE != "cjdphi" else "pooled")
assert HB_TRAIN in ("pooled", "stitched"), HB_TRAIN
HB_WF = f"{WF_TRAIN}_hb" if SPLIT else WF_TRAIN
_HBS = "/eos/user/s/snandaku/Analysis/hczz_chain_run_tagrank_pt/cards/kf_dd_cjdphi_h128l3_trpt_k040_015_045"
HB_SUMMARY = {"2223": f"{_HBS}/2223_hbst/card_b0p1r0p5cat40/hb_stitch_summary.json", "2024": f"{_HBS}/2024_kappa_hbst/card_b0p1r0p5cat40/hb_stitch_summary.json"}


def hb_piece(sample):
    """'4FS' / '5FS' / None as hb_stitch.piece_of (create_datacards_ctag2d_100150.is_old_hplusbottom)."""
    base = re.sub(r"_\d+$", "", sample)
    if base.startswith("HPlusBottom4FS_"):
        return "4FS"
    return "5FS" if (re.match(r"^HPlusBottom(_new)?_\d{4}", base) or re.match(r"^\d{4}\w*HB$", base)) else None


SAMPLES = [  # (process, class, prefixes)
    ("ZZto4L", "qqZZ", ("ZZto4L",)),
    ("ggZZ", "ggZZ", ("GluGlu2Zto", "GluGlutoContin", "GluGluToContin")),
    ("ggH", "Other_Higgs", ("GluGluHtoZZto4L",)),
    ("VBF", "Other_Higgs", ("VBFHto",)),
    ("WH", "Other_Higgs", ("WminusH", "WplusH")),
    ("ZH", "Other_Higgs", ("ZHto",)),
    ("ttH", "Other_Higgs", ("TTH",)),
    ("HB", "Other_Higgs", ("HPlusBottom", "2022preEEHB", "2022postEEHB", "2023preBPixHB", "2023postBPixHB")),
]
# card yields of the n2 2022/23 and 2024 binned cat40 cards (Other Higgs processes), for the sqrt mix
CARD = {"VBF": 4.6665 + 7.7321, "WH": 0.6629 + 0.9106 + 1.1017 + 1.5053, "ZH": 1.3972 + 2.3493, "ttH": 0.9960 + 1.5095}  # 2022/23 + 2024
F_WH, F_HB = 0.25, 0.10   # 2026-11-14 (user): WH 25% of Other Higgs, no 600k minimum (was OH_MIN 600000, ggH >= 50%)
TRAINONLY_WF = f"{WF_TRAIN}_trainonly"   # jkinnom_trainonly (merged) or tagranknom_trainonly (split)


def chunk_fold(name):
    """Fold of a parquet chunk (file name without directory); identical in all variation directories."""
    return int(hashlib.md5(os.path.basename(name).encode()).hexdigest(), 16) % NFOLD


def sample_base(d):
    b = os.path.basename(d)
    return b.rsplit("_", 1)[0] if b.rsplit("_", 1)[-1].isdigit() else b


def inputs(era):
    """[(parquet, process, class, n_genc10 selector or None)] of an era."""
    out = []
    for d in sorted(glob.glob(f"{O}/{WF_BKG}/{era}/*")):
        s = sample_base(d)
        for proc, cls, pre in SAMPLES:
            if s.startswith(pre):
                if proc == "HB" and HB_TRAIN == "stitched" and era in ERAS_2223:
                    break   # 2022/23 stitched H+b comes from HB_WF below
                out += [(f, proc, cls, None) for f in sorted(glob.glob(f"{d}/base/*.parquet"))]
                break
        else:
            if (era not in ERAS_2223 or not SPLIT) and s.startswith("HPlusCharm"):   # 2024+: 4FS piece of the stitching (2026-11-16, was all events)
                out += [(f, "Signal4FS", "Signal", "eq0") for f in sorted(glob.glob(f"{d}/base/*.parquet"))]
            elif (era not in ERAS_2223 or not SPLIT) and s.startswith("Stitch3FS_cH_"):   # 2024+: 3FS piece (Stitch3FS_cH_2024, _ext1_2024)
                out += [(f, "Signal3FS", "Signal", "ge1") for f in sorted(glob.glob(f"{d}/base/*.parquet"))]
    for d in sorted(glob.glob(f"{O}/{TRAINONLY_WF}/{era}/*")):   # training-only extra MC (fold = -1)
        s = sample_base(d)
        for proc, cls, pre in SAMPLES:
            if s.startswith(pre):
                out += [(f, proc, cls, "trainonly") for f in sorted(glob.glob(f"{d}/base/*.parquet"))]
                break
    if era in ERAS_2223 and HB_TRAIN == "stitched":   # 2026-11-27: stitched H+b (5FS n_genb10 == 0 + 4FS >= 1)
        for d in sorted(glob.glob(f"{O}/{HB_WF}/{era}/*")):
            pc = hb_piece(os.path.basename(d))
            if pc == "5FS":
                out += [(f, "HB", "Other_Higgs", "b0") for f in sorted(glob.glob(f"{d}/base/*.parquet"))]
            elif pc == "4FS":
                out += [(f, "HB4", "Other_Higgs", "b1") for f in sorted(glob.glob(f"{d}/base/*.parquet"))]
    if era in ERAS_2223 and SPLIT:  # card stitching from the separate signal production (merged workflow: read above, as 2024)
        for d in sorted(glob.glob(f"{O}/{WF_SIG}/{era}/*")):
            s = sample_base(d)
            if s.startswith("Stitch3FS"):
                out += [(f, "Signal3FS", "Signal", "ge1") for f in sorted(glob.glob(f"{d}/base/*.parquet"))]
            elif s.startswith("HPlusCharm"):
                out += [(f, "Signal4FS", "Signal", "eq0") for f in sorted(glob.glob(f"{d}/base/*.parquet"))]
    return out


def extract(era, limit=None):
    assert not ROW_RECIPE, f"{RECIPE} reuses the {ROW_RECIPE} rows: run compose only"
    import pandas as pd
    from analysis.postprocess.mva_registry import resolve_model
    from analysis.postprocess.mva_inference import MVAPostProcessor
    reg = resolve_model("n2_noid_dd_both", era=era)
    p = MVAPostProcessor(bhive_config_path=reg["config"], bhive_model_path=reg["model"], apply_mass_window=False, era=era)
    # the LZ4 rows store UNSCALED inputs: b-hive's LZ4Dataset (aux_m4l) divides the mass_scaled_features by the stored m4l
    # column at load time, so the scorer's own m4l scaling is switched off here (it would be applied twice)
    base = p.config
    if RECIPE != "cjdphi":   # 2026-11-27: features of the dd_jkin / dd_jprod config (prepare_features only reads self.config; the loaded dd_both model is not used here)
        import yaml
        base = yaml.safe_load(open(f"{BH}/config/{TRAIN_CFG}.yml"))
    p.config = dict(base, mass_scaled_features=[])
    items = inputs(era)
    if limit:
        items = items[::max(1, len(items) // limit)][:limit]
    off = 0 if era in ERAS_2223 else 100
    rows = {k: [] for k in list(range(NFOLD)) + ["trainonly"]}
    nfail = 0
    sig = {p: {"sw_sel": 0.0, "n_sel": 0, "dirs": set()} for p in SIGMA_FB}
    hbsw = {"HB": 0.0, "HB4": 0.0}   # 2026-11-27: selected-window sum weight_nominal of the H+b pieces (stitched mix)
    for i, (f, proc, cls, sel) in enumerate(items):
        try:
            df = pd.read_parquet(f)
        except Exception as e:
            nfail += 1; print("READ FAIL", f, e, flush=True); continue
        m = df["zz_mass_inclusive"].to_numpy(dtype=float)
        keep = (m > LO) & (m < HI)
        if sel == "eq0":
            keep &= df["n_genc10"].to_numpy() == 0
        elif sel == "ge1":
            keep &= df["n_genc10"].to_numpy() >= 1
        elif sel == "b0":
            keep &= df["n_genb10"].to_numpy() == 0
        elif sel == "b1":
            keep &= df["n_genb10"].to_numpy() >= 1
        if not keep.any():
            continue
        df = df[keep].reset_index(drop=True)
        if proc in hbsw and sel != "trainonly":
            hbsw[proc] += float(df["weight_nominal"].sum())
        if proc in sig and sel != "trainonly":
            sig[proc]["sw_sel"] += float(df["weight_nominal"].sum()); sig[proc]["n_sel"] += len(df)
            sig[proc]["dirs"].add(os.path.dirname(os.path.dirname(f)))
        X = p.prepare_features(df).astype(np.float32)
        assert X.shape[1] == NIN, X.shape
        n = len(X)
        truth = np.zeros((n, 4), np.float32); truth[:, CLASS[cls]] = 1
        r = np.concatenate([X, df["zz_mass_inclusive"].to_numpy(np.float32)[:, None],
                            np.full((n, 1), PROC[proc] + off, np.float32), truth, np.ones((n, 1), np.float32)], axis=1)
        rows["trainonly" if sel == "trainonly" else chunk_fold(f)].append(r)
        if i % 500 == 0:
            print(f"{era} {i}/{len(items)} {proc}", flush=True)
    os.makedirs(f"{OUT}/rows/{era}", exist_ok=True)
    for k, rs in rows.items():
        a = np.concatenate(rs) if rs else np.zeros((0, NIN + 7), np.float32)
        np.savez(f"{OUT}/rows/{era}/{'fold' if k != 'trainonly' else ''}{k}{'_test' if limit else ''}.npz", rows=a)
        print(f"{era} fold {k}: {len(a)} rows", flush=True)
    yields = {}
    for p, v in sig.items():
        sw = 0.0
        for dd in sorted(v["dirs"]):
            for j in glob.glob(f"{dd}/sumw/*.json"):
                sw += float(json.load(open(j)).get("sumw_preveto", 0.0))
        yields[p] = {"sw_sel": v["sw_sel"], "n_sel": v["n_sel"], "sumw_preveto": sw, "n_dirs": len(v["dirs"]),
                     "yield_rel": (SIGMA_FB[p] * LUMI_PB.get(era, 0.0) / sw * v["sw_sel"]) if sw > 0 else 0.0}
    json.dump(yields, open(f"{OUT}/rows/{era}/sigyield{'_test' if limit else ''}.json", "w"), indent=1)
    if HB_TRAIN == "stitched":   # 2026-11-27: card-normalised H+b piece yields (5FS = HB, 4FS = HB4; 2024 5FS whole phase space)
        hs = json.load(open(HB_SUMMARY["2223" if era in ERAS_2223 else "2024"]))[era]
        hy = {}
        for proc, pc in (("HB", "5FS"), ("HB4", "4FS")):
            # piece_xs_fb_after_S = sigma K S f already contains the region fraction f, so normalise by the piece's IN-REGION pre-veto sumw
            # (= hb_stitch w = sigma K S L / sumw_all); 2026-11-27 fix, was sumw_all (f counted twice)
            sr = hs["sumw"][pc]["region"]
            hy[proc] = hs["piece_xs_fb_after_S"][pc] * LUMI_PB.get(era, 0.0) / sr * hbsw[proc] if sr > 1 and hs["piece_xs_fb_after_S"][pc] > 0 else 0.0
        hy["basis"] = "region"
        json.dump(hy, open(f"{OUT}/rows/{era}/hbyield{'_test' if limit else ''}.json", "w"), indent=1)
        print(f"{era}: H+b yields {json.dumps({k: round(v, 4) if isinstance(v, float) else v for k, v in hy.items()})}", flush=True)   # 2026-11-27: skip the "basis" string (round() crashed every extraction after the hbregion fix)
    print(f"{era}: signal yields {json.dumps({p: round(y['yield_rel'], 4) for p, y in yields.items()})}", flush=True)
    print(f"{era}: {len(items)} parquets, {nfail} read failures", flush=True)
    if nfail:
        sys.exit(3)


def load_fold(k, eras):
    return np.concatenate([np.load(f"{ROWS}/rows/{e}/fold{k}.npz")["rows"] for e in eras])


def oh_mix(a, rng):
    """Other Higgs of one training set (user 2026-11-14): ALL ggH, WH = F_WH (25%) of the class, H+b = F_HB (10%) of the class,
    VBF/ZH/ttH = WH x sqrt(card yield) / sqrt(WH card yield); a process with too few events keeps all of them. No minimum class
    size: the class total T follows from the fixed parts, T = (ggH + capped) / (1 - sum of the uncapped fractions)."""
    keep = np.ones(len(a), bool); proc = a[:, -6].astype(int) % 100
    idx = {p: np.where(proc == PROC[p])[0] for p in ("ggH", "HB", "HB4", "VBF", "WH", "ZH", "ttH")}
    frac = {"WH": F_WH, "HB": F_HB, **{p: F_WH * np.sqrt(CARD[p] / CARD["WH"]) for p in ("VBF", "ZH", "ttH")}}
    if HB_TRAIN == "stitched":   # 2026-11-27: H+b share F_HB split 5FS / 4FS by the card yields (hbyield.json of all eras)
        Y = {"HB": 0.0, "HB4": 0.0}
        for fn in glob.glob(f"{ROWS}/rows/*/hbyield.json"):
            hy, era = json.load(open(fn)), os.path.basename(os.path.dirname(fn))
            hs = None if hy.get("basis") == "region" else json.load(open(HB_SUMMARY["2223" if era in ERAS_2223 else "2024"]))[era]
            for k, pc in (("HB", "5FS"), ("HB4", "4FS")):   # files written before the fix (no basis key) used sumw_all: rescale by all / region
                Y[k] += hy.get(k, 0.0) * (1.0 if hs is None or hs["sumw"][pc]["region"] <= 1 else hs["sumw"][pc]["all"] / hs["sumw"][pc]["region"])
        f4 = Y["HB4"] / (Y["HB"] + Y["HB4"])
        frac["HB"], frac["HB4"] = F_HB * (1 - f4), F_HB * f4
    avail = {p: len(idx[p]) for p in frac}
    lo, hi = float(len(idx["ggH"])), float(len(idx["ggH"]) + sum(avail.values()))
    for _ in range(100):   # T = ggH + sum_p min(frac_p T, avail_p): unique solution in [lo, hi], bisection
        T = 0.5 * (lo + hi)
        lo, hi = (T, hi) if len(idx["ggH"]) + sum(min(frac[p] * T, avail[p]) for p in frac) > T else (lo, T)
    target = {p: min(frac[p] * T, avail[p]) for p in frac}
    report = {"ggH": f"{len(idx['ggH'])}/{len(idx['ggH'])}"}
    for p, t in target.items():
        n = min(len(idx[p]), int(round(t)))
        if n < len(idx[p]):
            keep[rng.choice(idx[p], len(idx[p]) - n, replace=False)] = False
        report[p] = f"{n}/{len(idx[p])}"
    report["total"] = int(sum(int(v.split("/")[0]) for v in report.values()))
    return keep, report


def sig_mix(a, eras, rng):
    """Set the 4FS/3FS row ratio of the signal class to the card's physical ratio, per era group (2022/23: code % 100,
    2024+: code >= 100), by replicating/subsampling the 4FS rows (see SIG_MIX)."""
    code = a[:, -6].astype(int)
    out, report = [a[(code % 100 != PROC["Signal4FS"])]], {}
    for grp, gmask, geras in (("2223", code < 100, [e for e in eras if e in ERAS_2223]), ("2024", code >= 100, [e for e in eras if e not in ERAS_2223])):
        if not geras:
            continue
        Y = {p: 0.0 for p in SIGMA_FB}
        for e in geras:
            fn = f"{ROWS}/rows/{e}/sigyield.json"
            if not os.path.exists(fn):
                raise SystemExit(f"HCZZ_SIG_MIX=card needs {fn} (rerun extract) or set HCZZ_SIG_MIX=count")
            for p, v in json.load(open(fn)).items():
                Y[p] += v["yield_rel"]
        f4 = Y["Signal4FS"] / (Y["Signal4FS"] + Y["Signal3FS"])
        i4 = np.where(gmask & (code % 100 == PROC["Signal4FS"]))[0]
        n3 = int((gmask & (code % 100 == PROC["Signal3FS"])).sum())
        target = f4 * n3 / (1 - f4)
        fac = target / max(len(i4), 1)
        reps = np.floor(fac).astype(int); extra = rng.random(len(i4)) < (fac - reps)
        idx = np.concatenate([np.repeat(i4, reps), i4[extra]])
        out.append(a[idx])
        report[grp] = {"card_4fs_share": round(f4, 4), "n4_before": int(len(i4)), "n4_after": int(len(idx)), "n3": n3,
                       "train_4fs_share_before": round(len(i4) / max(len(i4) + n3, 1), 4), "train_4fs_share_after": round(len(idx) / max(len(idx) + n3, 1), 4)}
    return np.concatenate(out), report


def write_dataset(a, ver, cfg):
    d = f"{BH}/output/DatasetConstructorTask/{CFG_KF}/{ver}"
    os.makedirs(d, exist_ok=True)
    import lz4.frame
    files, sizes = [], []
    for j, i0 in enumerate(range(0, len(a), CHUNK)):
        b = np.ascontiguousarray(a[i0:i0 + CHUNK], dtype=np.float32); fn = f"{d}/file_{j}.lz4"
        with lz4.frame.open(fn, mode="wb") as fp:
            fp.write(np.concatenate((np.array(b.shape, dtype=np.float32), b.ravel())).tobytes())
        files.append(fn); sizes.append(len(b))
    open(f"{d}/processed_files.txt", "w").write("\n".join(files))
    g = cfg["global_features"]
    h = np.zeros((4, len(cfg["bins_pt"]) - 1, len(cfg["bins_eta"]) - 1))
    t = a[:, -5:-1].argmax(1)
    for c in range(4):
        sel = t == c
        h[c] = np.histogram2d(np.clip(a[sel, g.index(cfg["pt_key"])], cfg["bins_pt"][0], cfg["bins_pt"][-1] - 1e-3),
                              np.clip(a[sel, g.index(cfg["eta_key"])], cfg["bins_eta"][0], cfg["bins_eta"][-1] + 1e-3),
                              bins=[cfg["bins_pt"], cfg["bins_eta"]])[0]
    np.save(f"{d}/histogram.npy", h)
    json.dump({"chunk_size": sizes, "sum_weight": [float(s) for s in sizes]}, open(f"{d}/weights.json", "w"), indent=2)
    return np.bincount(t, minlength=4)


def compose(eras):
    import yaml
    cfg = yaml.safe_load(open(f"{BH}/config/{TRAIN_CFG}.yml"))
    rowcfg = yaml.safe_load(open(f"{BH}/config/{CFG}.yml"))
    if ROW_RECIPE:   # 2026-11-28: select the training-config inputs by name from the row layout (+ the 7 bookkeeping columns)
        rn, tn = _flat_names(rowcfg), _flat_names(cfg)
        sel = [len(rn) if f == "m4l" and "m4l" not in rn else rn.index(ALIAS.get(f, f)) for f in tn] + list(range(len(rn), len(rn) + 7))   # 2026-12-01: m4l input = the row's m4l bookkeeping column (zz_mass_inclusive)
        assert len(tn) == NTR, (len(tn), NTR)
        print("column selection", len(rn), "->", len(tn), "dropped", [f for f in rn if f not in [ALIAS.get(x, x) for x in tn]], flush=True)
    else:
        assert [f for i, f in enumerate(rowcfg["global_features"]) if i not in DROP_COLS] == cfg["global_features"], "row layout vs training config"
    src = open(f"{BH}/config/{TRAIN_CFG}.yml").read()
    if not os.path.exists(f"{BH}/config/{CFG_KF}.yml"):   # 2026-11-16: keep the existing config (same layout, asserted above)
         open(f"{BH}/config/{CFG_KF}.yml", "w").write(
        "# 2026-11-14: k-fold (5) cross-application datasets hcZZ_kf<k>[_test] of the dd_cjdphi recipe, built from the final\n"
        "# production by Analysis/kfold_2026_11_13/build_kfold.py (dd_both rows minus kin_dphi_j_4l); features identical to " + TRAIN_CFG + "\n" + src)
    drop = (lambda a: a[:, sel]) if ROW_RECIPE else (lambda a: np.delete(a, DROP_COLS, axis=1))
    folds = {k: drop(load_fold(k, eras)) for k in range(NFOLD)}
    trainonly = drop(np.concatenate([np.load(f) ["rows"] for f in sorted(glob.glob(f"{ROWS}/rows/*/trainonly.npz"))] or [np.zeros((0, NIN + 7), np.float32)]))
    assert folds[0].shape[1] == NTR + 7 and trainonly.shape[1] == NTR + 7, (folds[0].shape, trainonly.shape)
    old = np.array([229437, 50625, 394458, 1107928], float)   # dd_both histogram class totals
    mw_old = 4 * old.min() / old.sum()
    summary = {}
    for k in range(NFOLD):
        rng = np.random.default_rng(20261113 + k)
        tr = np.concatenate([folds[j] for j in range(NFOLD) if j != k] + [trainonly])
        keep, rep = oh_mix(tr, rng)
        tr = tr[keep]
        if SIG_MIX == "card":
            tr, rep["sig_mix"] = sig_mix(tr, eras, rng)
        tr = tr[rng.permutation(len(tr))]
        n_tr = write_dataset(tr, f"hcZZ_kf{k}{DS_SFX}", cfg)
        n_te = write_dataset(folds[k], f"hcZZ_kf{k}{DS_SFX}_test", cfg)
        mw = 4 * n_tr.min() / n_tr.sum()
        summary[k] = {"train_class_counts": n_tr.tolist(), "test_class_counts": n_te.tolist(), "oh_mix": rep,
                      "mean_class_weight": round(float(mw), 4), "disco_lambda": round(1.42 * mw / mw_old, 3)}
        print(k, json.dumps(summary[k]), flush=True)
    os.makedirs(OUT, exist_ok=True)   # 2026-11-28: jlite* have no extract step creating OUT
    json.dump(summary, open(f"{OUT}/compose_summary.json", "w"), indent=1)


if __name__ == "__main__":
    if sys.argv[1] == "extract":
        lim = int(sys.argv[sys.argv.index("--limit") + 1]) if "--limit" in sys.argv else None
        extract(sys.argv[2], lim)
    elif sys.argv[1] == "compose":
        compose(list(ERAS_2223) + ["2024"])
