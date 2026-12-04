#!/usr/bin/env python3
"""k-fold (5) training rows of the nominal HcZZ MVA kf_dd_jkin_h128l3_trpt (dd_jkin recipe, 66 inputs, first 3 jets in exact pT order).

  extract <era> [--limit N]   nominal base parquets of the nominal-only production -> rows in the b-hive LZ4 layout of the dd_jkin
                              config, per (fold, era), into <OUT>/rows/<era>/fold<k>.npz. Window 90 < m4l < 160.
  compose                     for k = 0..4: training set = folds != k (+ training-only gg->ZZ), test set = fold k (all events), written as
                              <b-hive>/output/DatasetConstructorTask/<TRAIN_CFG>_kfold/hcZZ_kf<k>_tr<name>[_test] (file_*.lz4,
                              processed_files.txt, histogram.npy, weights.json).
Run through hczz_chain/training/kfold_jkin_rows.sh (environment, output dir); training: train_kfold_jkin.sh; registry entry: register_model.py.

Row = the model inputs as analysis/postprocess/mva_inference.py prepare_features() builds them, but WITHOUT the m4l scaling (b-hive's
LZ4Dataset divides mass_scaled_features by the m4l column at load time) | m4l (DisCo mass) | process code | truth (4) | w = 1.
Fold = int(md5(parquet chunk name)) % 5: the chunk name (input file UUID + entry range) is the same in every variation directory, so an
event has one fold everywhere; the scorer uses the same function (analysis/postprocess/kfold.py chunk_fold).
Samples: signal = card stitching (4FS HPlusCharm* n_genc10 == 0 + 3FS Stitch3FS_cH_* n_genc10 >= 1) with the card's physical 4FS/3FS mix;
qqZZ = ZZto4L (powheg), ggZZ = gg->ZZ continuum (+ CJLST 2023 mcfm701 4e/4mu, training only), Other Higgs = ggH, VBF, WH, ZH, ttH, H+b
(2022/23 stitched: 5FS n_genb10 == 0 + 4FS >= 1; 2024 5FS only). Other Higgs mix: ALL ggH, WH 25%, H+b 10%, VBF/ZH/ttH relative to WH by
sqrt(card yield), each capped at what is available. Production: HCZZ_WF_TRAIN (default hplusc_mva_4class_ctag2d_jkin, everything in
one dir; only the nominal base/*.parquet files are read, shift subdirs are ignored) + <wf>_trainonly; the nominal model was built from the same content split by sample type: HCZZ_WF_TRAIN=hplusc_mva_4class_ctag2d_tagranknom
(<wf>_{bkg,fschad,hb,trainonly}).
"""
import glob, hashlib, json, os, re, sys
import numpy as np

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, REPO)
O = os.environ.get("HCZZ_OUTPUTS", "/eos/user/s/snandaku/higgscharm/outputs")
BH = os.environ.get("HCZZ_BHIVE", "/eos/user/s/snandaku/b-hive_ttcc")
MODEL = "kf_dd_jkin_h128l3_trpt"   # registry entry whose jet order the rows follow (its network is not used here)
CFG = TRAIN_CFG = "hc_zzto4l_mw_training_4class_fsextv2_comb2224_noid_nomult_dd_jkin"


def _n_inputs(cfg_name):
    import yaml
    c = yaml.safe_load(open(f"/eos/user/s/snandaku/b-hive_ttcc/config/{cfg_name}.yml"))
    return len(c["global_features"]) + sum(len(c[g]) * c[n] for g, n in (("cpf_candidates", "n_cpf_candidates"), ("npf_candidates", "n_npf_candidates"), ("vtx_features", "n_vtx_candidates"), ("lt_candidates", "n_lt_candidates")))


NIN = _n_inputs(CFG)
WF_TRAIN = os.environ.get("HCZZ_WF_TRAIN", "hplusc_mva_4class_ctag2d_jkin")
SPLIT = WF_TRAIN.endswith("tagranknom")   # split production of the nominal model: <wf>_{bkg,fschad,hb,trainonly}
WF_BKG, WF_SIG = (f"{WF_TRAIN}_bkg", f"{WF_TRAIN}_fschad") if SPLIT else (WF_TRAIN, WF_TRAIN)
CFG_KF = TRAIN_CFG + "_kfold"
os.environ.setdefault("HCZZ_JET_ORDER", "ptsort")
assert os.environ["HCZZ_JET_ORDER"] == "ptsort", "the jkin model takes the first 3 jets in exact pT order: HCZZ_JET_ORDER=ptsort"
NAME = os.environ.get("HCZZ_KF_NAME", "jkin")
OUT = os.environ.get("HCZZ_KF_OUT", "/eos/user/s/snandaku/Analysis/tagrank_2026_11_25") + f"/kfold_{NAME}"


DS_SFX = f"_tr{NAME}"   # dataset versions hcZZ_kf<k>_tr<name>[_test]
NFOLD, LO, HI, CHUNK = 5, 90.0, 160.0, 100000
ERAS_2223 = ("2022preEE", "2022postEE", "2023preBPix", "2023postBPix")
CLASS = {"qqZZ": 0, "ggZZ": 1, "Signal": 2, "Other_Higgs": 3}
# the signal class enters training with the PHYSICAL 4FS(0c)/3FS(>=1c) mix of the stitched card signal, per era group (2022/23, 2024):
# b-hive with --loss-weighting True ignores per-event weights, so the 4FS rows are replicated or subsampled until N4/(N4+N3) = Y4/(Y4+Y3),
# Y_p = sum_eras sigma_p * L_era / sumw_preveto_p(era) * sum(weight_nominal of the selected events of piece p). Test folds untouched.
SIGMA_FB = {"Signal4FS": 97.62, "Signal3FS": 55.0}   # hczz_chain/config.sh HCZZ_SIGMA_4FS_FB / _3FS_FB (ratio matters only)
LUMI_PB = {"2022preEE": 7980.45, "2022postEE": 26671.6, "2023preBPix": 18062.7, "2023postBPix": 9693.1, "2024": 109856.3}
# clean process codes (the b-hive substring matching labelled ggH as ZZto4L); era group 2024 = code + 100
PROC = {"ZZto4L": 0, "ggZZ": 1, "Signal4FS": 2, "Signal3FS": 3, "ggH": 4, "VBF": 5, "WH": 6, "ZH": 7, "ttH": 8, "HB": 9, "HB4": 10}   # HB4 = 4FS H+b piece of the stitching
# H+b = the card stitching of combine/scripts/hb_stitch.py: 2022/23 5FS FxFx (HPlusBottom_*, HPlusBottom_new_*, <era>HB) with n_genb10 == 0 (code HB)
# + 4FS (HPlusBottom4FS_*) with n_genb10 >= 1 (code HB4); 2024 (no 4FS sample) = 5FS over its whole phase space. The H+b share of Other
# Higgs stays F_HB; inside it the 4FS rows are F_HB * f4, f4 = card 4FS share of the H+b yield, from the stitched cards' hb_stitch_summary.json.
HB_WF = f"{WF_TRAIN}_hb" if SPLIT else WF_TRAIN
_HBS = os.environ.get("HCZZ_HB_SUMMARY_DIR", "/eos/user/s/snandaku/Analysis/hczz_chain_run_tagrank_pt/cards/kf_dd_cjdphi_h128l3_trpt_k040_015_045")   # cards whose H+b stitching the mix follows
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
TRAINONLY_WF = f"{WF_TRAIN}_trainonly"   # jkin_trainonly (merged) or tagranknom_trainonly (split)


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
                if proc == "HB" and era in ERAS_2223:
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
    if era in ERAS_2223:   # stitched H+b (5FS n_genb10 == 0 + 4FS >= 1)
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
    import pandas as pd
    from analysis.postprocess.mva_registry import resolve_model
    from analysis.postprocess.mva_inference import MVAPostProcessor
    reg = resolve_model(MODEL, era=era)
    p = MVAPostProcessor(bhive_config_path=reg["config"], bhive_model_path=reg["model"], apply_mass_window=False, era=era)
    # the LZ4 rows store UNSCALED inputs: b-hive's LZ4Dataset (aux_m4l) divides the mass_scaled_features by the stored m4l
    # column at load time, so the scorer's own m4l scaling is switched off here (it would be applied twice)
    import yaml
    p.config = dict(yaml.safe_load(open(f"{BH}/config/{TRAIN_CFG}.yml")), mass_scaled_features=[])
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
    # card-normalised H+b piece yields (5FS = HB, 4FS = HB4; 2024 5FS whole phase space)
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
    return np.concatenate([np.load(f"{OUT}/rows/{e}/fold{k}.npz")["rows"] for e in eras])


def oh_mix(a, rng):
    """Other Higgs of one training set (user 2026-11-14): ALL ggH, WH = F_WH (25%) of the class, H+b = F_HB (10%) of the class,
    VBF/ZH/ttH = WH x sqrt(card yield) / sqrt(WH card yield); a process with too few events keeps all of them. No minimum class
    size: the class total T follows from the fixed parts, T = (ggH + capped) / (1 - sum of the uncapped fractions)."""
    keep = np.ones(len(a), bool); proc = a[:, -6].astype(int) % 100
    idx = {p: np.where(proc == PROC[p])[0] for p in ("ggH", "HB", "HB4", "VBF", "WH", "ZH", "ttH")}
    frac = {"WH": F_WH, "HB": F_HB, **{p: F_WH * np.sqrt(CARD[p] / CARD["WH"]) for p in ("VBF", "ZH", "ttH")}}
    # H+b share F_HB split 5FS / 4FS by the card yields (hbyield.json of all eras)
    Y = {"HB": 0.0, "HB4": 0.0}
    for fn in glob.glob(f"{OUT}/rows/*/hbyield.json"):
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
    2024+: code >= 100), by replicating/subsampling the 4FS rows."""
    code = a[:, -6].astype(int)
    out, report = [a[(code % 100 != PROC["Signal4FS"])]], {}
    for grp, gmask, geras in (("2223", code < 100, [e for e in eras if e in ERAS_2223]), ("2024", code >= 100, [e for e in eras if e not in ERAS_2223])):
        if not geras:
            continue
        Y = {p: 0.0 for p in SIGMA_FB}
        for e in geras:
            fn = f"{OUT}/rows/{e}/sigyield.json"
            if not os.path.exists(fn):
                raise SystemExit(f"the signal mix needs {fn} (rerun extract)")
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
    src = open(f"{BH}/config/{TRAIN_CFG}.yml").read()
    if not os.path.exists(f"{BH}/config/{CFG_KF}.yml"):   # k-fold copy of the training config (same features)
        open(f"{BH}/config/{CFG_KF}.yml", "w").write("# k-fold (5) cross-application datasets hcZZ_kf<k>_tr<name>[_test] built by hczz_chain/training/build_kfold.py; features identical to " + TRAIN_CFG + "\n" + src)
    folds = {k: load_fold(k, eras) for k in range(NFOLD)}
    trainonly = np.concatenate([np.load(f)["rows"] for f in sorted(glob.glob(f"{OUT}/rows/*/trainonly.npz"))] or [np.zeros((0, NIN + 7), np.float32)])
    assert folds[0].shape[1] == NIN + 7 and trainonly.shape[1] == NIN + 7, (folds[0].shape, trainonly.shape)
    old = np.array([229437, 50625, 394458, 1107928], float)   # dd_both histogram class totals
    mw_old = 4 * old.min() / old.sum()
    summary = {}
    for k in range(NFOLD):
        rng = np.random.default_rng(20261113 + k)
        tr = np.concatenate([folds[j] for j in range(NFOLD) if j != k] + [trainonly])
        keep, rep = oh_mix(tr, rng)
        tr = tr[keep]
        tr, rep["sig_mix"] = sig_mix(tr, eras, rng)
        tr = tr[rng.permutation(len(tr))]
        n_tr = write_dataset(tr, f"hcZZ_kf{k}{DS_SFX}", cfg)
        n_te = write_dataset(folds[k], f"hcZZ_kf{k}{DS_SFX}_test", cfg)
        mw = 4 * n_tr.min() / n_tr.sum()
        summary[k] = {"train_class_counts": n_tr.tolist(), "test_class_counts": n_te.tolist(), "oh_mix": rep,
                      "mean_class_weight": round(float(mw), 4), "disco_lambda": round(1.42 * mw / mw_old, 3)}
        print(k, json.dumps(summary[k]), flush=True)
    json.dump(summary, open(f"{OUT}/compose_summary.json", "w"), indent=1)


if __name__ == "__main__":
    if sys.argv[1] == "extract":
        lim = int(sys.argv[sys.argv.index("--limit") + 1]) if "--limit" in sys.argv else None
        extract(sys.argv[2], lim)
    elif sys.argv[1] == "compose":
        compose(list(ERAS_2223) + ["2024"])
