"""
EOS access that does not trust the FUSE mount's directory listings (2026-09-25).

On lxplus929 and lxplus971 the eosxd FUSE mount served stale, EMPTY listings
for directories whose files `eos ls` / xrootd showed fine, and could not open
those files by name either. glob/os.listdir raise nothing, so the datacard
builders silently read a subset (the 09-24 decorr card lost 21% of
Other_Higgs CMS_res_m Up; the 09-25 decorr build lost whole sumw dirs).

Listings here come from the xrootd server (authoritative); reads try FUSE
first and fall back to xrootd. Every function raises on failure.
"""
import io
import os
import re
import json

XRD_URL = "root://eosuser.cern.ch"
_fs = None
N_FALLBACK = {"listdir": 0, "read": 0}


def _filesystem():
    global _fs
    if _fs is None:
        from XRootD import client
        _fs = client.FileSystem(XRD_URL)
    return _fs


def listdir(path):
    """Entry names of an EOS directory from the server (no dot entries such as
    the .sys.v#.* version dirs). Returns [] if the directory does not exist."""
    from XRootD.client.flags import DirListFlags
    st, lst = _filesystem().dirlist(path, DirListFlags.STAT)
    if not st.ok:
        if st.errno == 3011 or "No such file" in st.message or "not found" in st.message.lower():
            return []
        raise OSError(f"xrootd dirlist failed for {path}: {st.message}")
    names = sorted(e.name for e in lst if not e.name.startswith("."))
    try:
        fuse = set(os.listdir(path))
    except OSError:
        fuse = set()
    if fuse != set(names):
        N_FALLBACK["listdir"] += 1
        if N_FALLBACK["listdir"] <= 20:
            print(f"  NOTE eos_io: FUSE listing of {path} differs from server "
                  f"({len(fuse)} vs {len(names)} entries); using server listing", flush=True)
    return names


def isdir(path):
    st, info = _filesystem().stat(path)
    if not st.ok:
        return False
    from XRootD.client.flags import StatInfoFlags
    return bool(info.flags & StatInfoFlags.IS_DIR)


def files(dirpath, suffix):
    """Full paths of the files in dirpath ending with suffix (server listing)."""
    return [os.path.join(dirpath, n) for n in listdir(dirpath) if n.endswith(suffix)]


def mtime(path):
    try:
        return os.path.getmtime(path)
    except OSError:
        st, info = _filesystem().stat(path)
        if not st.ok:
            raise OSError(f"xrootd stat failed for {path}: {st.message}")
        return float(info.modtime)


def read_bytes(path):
    try:
        with open(path, "rb") as fh:
            return fh.read()
    except OSError:
        from XRootD import client
        N_FALLBACK["read"] += 1
        with client.File() as f:
            st, _ = f.open(f"{XRD_URL}/{path}")
            if not st.ok:
                raise OSError(f"xrootd open failed for {path}: {st.message}")
            st, data = f.read()
            if not st.ok:
                raise OSError(f"xrootd read failed for {path}: {st.message}")
        return data


def read_json(path):
    return json.loads(read_bytes(path))


def _parquet_source(path):
    if os.path.exists(path):
        return path
    return io.BytesIO(read_bytes(path))


_KAPPA_CLASSES = ("mva_score_qqZZ", "mva_score_ggZZ", "mva_score_Other_Higgs")


def _kappa():
    """2026-10-30: HCZZ_KAPPA="k_qqZZ,k_ggZZ,k_OH" -> mva_score_Signal is replaced on read by the kappa discriminant
    D = p_S / (p_S + k_qq p_qq + k_gg p_gg + k_OH p_OH) (kappa*.ipynb). Unset: unchanged."""
    v = os.environ.get("HCZZ_KAPPA")
    return tuple(float(x) for x in v.split(",")) if v else None


def read_parquet(path, columns=None):
    """pyarrow Table; columns missing from the file are silently dropped from
    the request (same as the builders' previous 'available columns' fallback)."""
    import pyarrow.parquet as pq
    src = _parquet_source(path)
    pf = pq.ParquetFile(src)
    avail = set(pf.schema_arrow.names)
    req = columns
    if columns is not None:
        columns = [c for c in columns if c in avail]
    pdf_fix = os.environ.get("HCZZ_PDF_HESSIAN_FIX") == "1" and any(c in avail for c in _PDF_COLS)
    if pdf_fix and columns is not None and any(c in columns for c in _PDF_COLS) and "weight_nominal" not in columns:
        return _drop(read_parquet(path, columns + ["weight_nominal"]), ["weight_nominal"])
    k = _kappa()
    if k is None or (columns is not None and "mva_score_Signal" not in columns) or "mva_score_Signal" not in avail:
        return _pdf_hessian(pf.read(columns=columns)) if pdf_fix else pf.read(columns=columns)
    if not all(c in avail for c in _KAPPA_CLASSES):
        raise KeyError(f"HCZZ_KAPPA set but {path} lacks one of {_KAPPA_CLASSES}")
    extra = [c for c in _KAPPA_CLASSES if columns is not None and c not in columns]
    tab = pf.read(columns=None if columns is None else columns + extra)
    import numpy as np
    import pyarrow as pa
    col = lambda c: np.asarray(tab.column(c).to_numpy(zero_copy_only=False), dtype=float)
    ps = col("mva_score_Signal")
    den = ps + sum(kk * col(c) for kk, c in zip(k, _KAPPA_CLASSES))
    d = np.where(ps >= 0, ps / np.where(den > 0, den, 1.0), ps)   # keep the builders' invalid-score (< 0) convention
    tab = tab.set_column(tab.column_names.index("mva_score_Signal"), "mva_score_Signal", pa.array(d))
    for c in extra:
        tab = tab.drop([c])
    return _pdf_hessian(tab) if pdf_fix else tab


# 2026-11-04: lhe_pdf Hessian fix. analysis/corrections/lhepdf.py (until 11-04) computed
# delta_pdf = sqrt(sum_k (w_k - w_0)^2 / 99), the MC-replica RMS, but every sample's LHEPdfWeight is an MC-Hessian
# set (LHA 325300-325402 official, 325500-325600 private H+c) whose uncertainty is the plain quadrature sum
# (PDF4LHC15, arXiv:1510.03865 eq. 20), i.e. the stored weight_lhe_pdf{Up,Down} = nom * (1 +- delta/sqrt(99)) are
# sqrt(99) too small (ZZto4L [105,160) rate +-0.41% stored vs +-4.07% Hessian; HIG-24-013 +3.1/-3.4%).
# With HCZZ_PDF_HESSIAN_FIX=1 (productions made before the source fix) Up/Down -> nom +- sqrt(99) |Up/Down - nom|,
# exact because delta >= 0. The combined weight_lhe_pdf_alphaS* columns are not used by the builders, left as is.
_PDF_COLS = ("weight_lhe_pdfUp", "weight_lhe_pdfDown")


def _drop(tab, cols):
    return tab.drop([c for c in cols if c in tab.column_names])


def _pdf_hessian(tab):
    import numpy as np
    import pyarrow as pa
    names = tab.column_names
    if "weight_nominal" not in names:
        return tab
    col = lambda c: np.asarray(tab.column(c).combine_chunks().to_numpy(zero_copy_only=False), dtype=float)
    nom = col("weight_nominal")
    for c, sign in (("weight_lhe_pdfUp", 1.0), ("weight_lhe_pdfDown", -1.0)):
        if c in names:
            w = col(c)
            tab = tab.set_column(names.index(c), c, pa.array(nom + sign * np.sqrt(99.0) * np.abs(w - nom)))
    return tab


def parquet_columns(path):
    import pyarrow.parquet as pq
    return pq.ParquetFile(_parquet_source(path)).schema_arrow.names

# HCZZ_NJET=ge1 (final chain): >= 1 selected jet on every table, Z+X included (njet_filter.py), installed innermost so the dump/optimiser and unroll wrappers see the filtered events
if os.environ.get("HCZZ_NJET"):
    import atexit as _atexit
    import sys as _sys
    _sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import njet_filter as _njet
    _njet.install(_sys.modules[__name__])
    _atexit.register(_njet.report)


# 2026-11-26: HCZZ_PDF_EIG=1 (create_datacards_ctag2d_100150.py): requested weight_lhe_pdf_eig<k>{Up,Down} columns are
# synthesised from the stored eigenvector ratios lhepdf_eig<k> (productions after 2026-11-26): Up = weight_nominal * r_k,
# Down = weight_nominal * (2 - r_k) (symmetric Hessian). Files without them: if weight_lhe_pdfUp equals weight_nominal
# (sample without PDF weights, e.g. bbH) or the sample is an old-gridpack H+b (its PDF weights are transferred / broken),
# the eigenvector columns are nominal copies; any other file with real lhe_pdf weights but no eigenvector columns is an
# older production and stops the builder. Installed outermost (after the row filters above).
if os.environ.get("HCZZ_PDF_EIG") == "1":
    import re as _re
    _read_before_pdfeig = read_parquet
    _EIG_PFX = "weight_lhe_pdf_eig"
    _OLD_HB = _re.compile(r"/(HPlusBottom(?!4FS)[^/]*|20\d\d(pre|post)(EE|BPix)HB[^/]*)/")

    def read_parquet(path, columns=None):
        if columns is None or not any(c.startswith(_EIG_PFX) for c in columns):
            return _read_before_pdfeig(path, columns)
        import numpy as np
        import pyarrow as pa
        want = [c for c in columns if c.startswith(_EIG_PFX)]
        rest = [c for c in columns if not c.startswith(_EIG_PFX)]
        avail = set(parquet_columns(path))
        raw = {c: "lhepdf_eig" + c[len(_EIG_PFX):len(_EIG_PFX) + 3] for c in want}
        have_eig = all(r in avail for r in raw.values())
        if not have_eig:
            if "weight_lhe_pdfUp" not in avail:
                return _read_before_pdfeig(path, rest)   # no PDF weights at all: builder's missing-column fallback
            chk = _read_before_pdfeig(path, ["weight_nominal", "weight_lhe_pdfUp"])
            nom_ = np.asarray(chk.column("weight_nominal").to_numpy(zero_copy_only=False), dtype=float)
            up_ = np.asarray(chk.column("weight_lhe_pdfUp").to_numpy(zero_copy_only=False), dtype=float)
            if not (np.allclose(up_, nom_, rtol=1e-6, atol=0) or _OLD_HB.search(path.replace("\\", "/"))):
                raise SystemExit(f"HCZZ_PDF_EIG=1: {path} has real lhe_pdf weights but no lhepdf_eig columns "
                                 f"(production before 2026-11-26); reprocess or unset HCZZ_PDF_EIG")
        extra = [c for c in (sorted(set(raw.values())) if have_eig else []) + ["weight_nominal"] if c not in rest]
        tab = _read_before_pdfeig(path, rest + extra)
        w = np.asarray(tab.column("weight_nominal").to_numpy(zero_copy_only=False), dtype=float)
        for c in want:
            if have_eig:
                r = np.asarray(tab.column(raw[c]).to_numpy(zero_copy_only=False), dtype=float)
                v = w * r if c.endswith("Up") else w * (2.0 - r)
            else:
                v = w
            tab = tab.append_column(c, pa.array(v))
        for c in extra:
            tab = tab.drop([c])
        return tab


# 2026-11-26: HCZZ_CTAG_RENORM=1 removes the normalisation effect of the 2D c-tag SF (Livio Redard-Jacot: the SFs change
# the inclusive yield, 2024 +4-5%, 2022 0-2%; ours, tagranknom >= 1 jet: 2024 qqZZ +2.0, ggZZ +3.9, ggH +2.9, H+c 4FS +7.9 %).
# Per (era, sample) R = sum(w) / sum(w / SF_ctag2d) over ALL nominal events of the sample's base/ directory (the >= 1 jet
# preselection, no mass window, before any row filter), SF_ctag2d = the stored partial weight weight_CMS_ctag2d_<year>;
# on read, weight_nominal and every weight_*Up / weight_*Down column of that sample (nominal and shift directories) is divided
# by R, so the SF only reshapes. One factor from the nominal SF; the c-tag variations keep their effect relative to it.
# Only meaningful for productions WITHOUT a c-tag requirement (tagrank*, not the BTV-Loose final_*). Not combined with the
# post-hoc HCZZ_CTAG2D_SF update: R uses the new SF (2026-11-26, below). Installed outermost.
if os.environ.get("HCZZ_CTAG_RENORM") == "1":
    import re as _re2
    # 2026-11-26 (user: use the new SF files): with HCZZ_CTAG2D_SF the applied SF is SF_new (ctag2d_sfnew reweights w by SF_new/SF_old per event),
    # so R = sum(w SF_new/SF_old) / sum(w / SF_old) over the dataset (same old/new event SFs as ctag2d_sfnew); old file paths captured here, before
    # ctag2d_sfnew.install repoints correction_files. Eras without a new file (2023) keep R from the stored SF.
    _SFNEW = None
    if os.environ.get("HCZZ_CTAG2D_SF"):
        import sys as _sys; _sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))  # repo root for analysis.corrections (make_sumw_table imports eos_io first)
        import ctag2d_sfnew as _sfn
        from analysis.corrections.utils import correction_files as _cf
        _SFNEW = (_sfn, dict(_cf["ctagging_2d"]), _sfn.VERSIONS[os.environ["HCZZ_CTAG2D_SF"]])
    _read_before_ctagrenorm = read_parquet
    _CTAG_R = {}
    _SAMPLE_RE = _re2.compile(r"^(.*/(20\d\d[A-Za-z]*)/[^/]+)/base/")

    # 2026-11-26: signal and H+b samples get one factor per GEN-jet region (n_genc10 / n_genb10 == 0 and >= 1), so each stitching
    # piece keeps its own yield (whole-sample R differed from the region R by up to 0.5%: 2024 4FS all +3.96% vs 0c +4.48%,
    # 3FS all +3.83% vs >=1c +4.19%); per-region factors also preserve the whole-sample total, so pooled modes stay correct.
    def _region_col(sample):
        if sample.startswith(("HPlusCharm", "Stitch3FS_cH")):
            return "n_genc10"
        if sample.startswith("HPlusBottom") or re.search(r"\d{4}\w*HB(_\d+)?$", sample):
            return "n_genb10"
        return None

    def _dataset_base(sample):
        """Output directories of one dataset are <key> and <key>_<n> (chunk groups); strip a chunk index (< 2000, so year
        suffixes such as _2024 stay). R per directory fluctuated by -6..+13% (2024 H+c, ~1100 events per directory), so R
        is computed over the whole dataset (all its directories in the era)."""
        m = re.match(r"^(.*)_(\d{1,4})$", sample)
        return m.group(1) if m and int(m.group(2)) < 2000 else sample

    def _ctag_r(root, era):
        """{None: R} or {0: R_0, 1: R_>=1} for the DATASET of the sample directory at root."""
        era_dir, sample0 = root.rsplit("/", 1)
        base = _dataset_base(sample0)
        key = f"{era_dir}/{base}"
        if key in _CTAG_R:
            _CTAG_R[root] = _CTAG_R[key]
            return _CTAG_R[key]
        dirs = [f"{era_dir}/{d}" for d in listdir(era_dir) if _dataset_base(d) == base]
        import numpy as np
        import pyarrow.parquet as pq
        yr = "2024" if era.startswith("2024") else ("2025" if era.startswith("2025") else ("2026" if era.startswith("2026") else era[:4]))
        col = f"weight_CMS_ctag2d_{yr}"
        sample = base
        rc = _region_col(sample)
        acc = {}
        for f in [g for d in dirs for g in files(f"{d}/base", ".parquet")]:
            pf = pq.ParquetFile(_parquet_source(f))
            names = pf.schema_arrow.names
            if col not in names or "weight_nominal" not in names or (rc and rc not in names):
                continue
            upd = _SFNEW is not None and era in _SFNEW[2] and set(_SFNEW[0].jet_cols(era)) <= set(names)
            t = pf.read(columns=["weight_nominal", col] + ([rc] if rc else []) + (_SFNEW[0].jet_cols(era) if upd else []))
            w = np.asarray(t.column("weight_nominal").to_numpy(zero_copy_only=False), dtype=float)
            sf = np.asarray(t.column(col).to_numpy(zero_copy_only=False), dtype=float)
            if upd:   # applied weight = w SF_new / SF_old (as ctag2d_sfnew); the no-SF weight w / SF stays the same
                s_old, s_new = _SFNEW[0].event_sf(t, era, _SFNEW[1][era]), _SFNEW[0].event_sf(t, era, _SFNEW[2][era])
                rr = np.where(s_old > 0, s_new / np.where(s_old > 0, s_old, 1.0), 1.0)
                sf, w = sf * rr, w * rr
            reg = (np.asarray(t.column(rc).to_numpy(zero_copy_only=False)) >= 1).astype(int) if rc else np.zeros(len(w), int)
            ok = np.isfinite(w) & np.isfinite(sf) & (sf > 0)
            for g in (0, 1):
                m = ok & (reg == g)
                a = acc.setdefault(g, [0.0, 0.0]); a[0] += w[m].sum(); a[1] += (w[m] / sf[m]).sum()
        r = {g: (a[0] / a[1] if a[1] != 0 and a[0] != 0 else 1.0) for g, a in acc.items()}
        out = r if rc else {None: r.get(0, 1.0)}
        _CTAG_R[key] = _CTAG_R[root] = (rc, out)
        print(f"  [ctag renorm] {era} {sample} ({len(dirs)} dirs): " + ", ".join(f"R{'' if g is None else ('(' + rc + '=0)' if g == 0 else '(' + rc + '>=1)')} = {v:.4f}"
                                                         for g, v in out.items()), flush=True)
        return _CTAG_R[key]

    def read_parquet(path, columns=None):
        m = _SAMPLE_RE.match(path.replace("\\", "/"))
        if m is None:
            return _read_before_ctagrenorm(path, columns)
        rc, rs = _ctag_r(m.group(1), m.group(2))
        extra = [rc] if (rc and columns is not None and rc not in columns and rc in set(parquet_columns(path))) else []
        tab = _read_before_ctagrenorm(path, None if columns is None else list(columns) + extra)
        wc = [c for c in tab.column_names if c == "weight_nominal" or (c.startswith("weight_") and c.endswith(("Up", "Down")))]
        import numpy as np
        import pyarrow as pa
        if wc and any(v != 1.0 for v in rs.values()):
            if rc and rc in tab.column_names:
                reg = (np.asarray(tab.column(rc).to_numpy(zero_copy_only=False)) >= 1).astype(int)
                f = np.where(reg == 1, rs.get(1, 1.0), rs.get(0, 1.0))
            else:
                f = rs.get(None, rs.get(0, 1.0))
            for c in wc:
                i = tab.column_names.index(c)
                tab = tab.set_column(i, c, pa.array(np.asarray(tab.column(c).to_numpy(zero_copy_only=False), dtype=float) / f))
        for c in extra:
            tab = tab.drop([c])
        return tab


# 2026-12-15 side test (user: "try the RMS file used by CJLST"): HCZZ_ERECO_RMS=1 replaces, for the 2022 eras only, the EGM cvmfs
# RecoBelow20 electron reco SF (Run3-22*Sep23 2025-10-22 = TWiki New_SF_19122023, signed SC eta, barrel 0.835 +-18.8 %, gap 0.793
# +-100 %) by the HZZ RMS-method low-pT reco SF used by CJLST since 2025-12-11 (ZZAnalysis 8d6f554, LeptonSFHelper.cc l.62/69):
# /eos/cms/store/group/phys_egamma/validation/web/Run3_egm_reco_SF/SF_2022_rerecoBCD_rerecoE_PromptFG_RMS_30052022/lowpT/
# Run3_2022{BCD,EFG}_New_lowpT_mergeEta/passingRECO/egammaEffi.txt_EGM2D.root (md5 BCD 0cb911389118c79491eb3d686db56231, EFG
# 7958f249a7d4644607635c7b8e2bf428; EGamma_SF2D, |SC eta| edges 0 / 1.444 / 1.566 / 2.5, one pT bin 10-20, bin error = total).
# Per candidate electron with pT < 20 (7-10 GeV included, as CJLST and hzz_lepton.py): factor SF_rms(|eta|) / SF_cvmfs(eta, pT clipped
# to [10, 19.999]); weight_nominal and every weight_*Up / weight_*Down column are multiplied by the event product R, then
# weight_CMS_eff_e_reco_below20_2022Up/Down = new nominal * prod(1 +- u_rms). SC eta is not stored, so lepton eta is used for BOTH
# maps (also for the old one, although the nominal files store the exact old factor: the JES/lepton-shift files do not, and nominal
# and shifted templates must be treated identically). Electrons = candidate leptons with |mass| < 0.01. Installed outermost.
if os.environ.get("HCZZ_ERECO_RMS") == "1":
    _read_before_erecorms = read_parquet
    _ERMS_EDGES = (0.0, 1.444, 1.566, 2.5)
    _ERMS = {"2022preEE": ((0.8843053579330444, 0.7225073575973511, 0.9372206330299377),
                           (0.04491265332442423, 0.1252956137388217, 0.039922690853103765)),
             "2022postEE": ((0.9584507346153259, 0.9214293360710144, 0.9423805475234985),
                            (0.05846006995036551, 0.07712810556965541, 0.034349950698558215))}
    _ERMS_OLD = {"2022preEE": ("/cvmfs/cms-griddata.cern.ch/cat/metadata/EGM/Run3-22CDSep23-Summer22-NanoAODv12/2025-10-22/electron.json.gz", "2022Re-recoBCD"),
                 "2022postEE": ("/cvmfs/cms-griddata.cern.ch/cat/metadata/EGM/Run3-22EFGSep23-Summer22EE-NanoAODv12/2025-10-22/electron.json.gz", "2022Re-recoE+PromptFG")}
    _ERMS_EVAL = {}
    _ERMS_ERA_RE = re.compile(r"/(2022preEE|2022postEE)/")
    _ERMS_LEP = ["lepton_pt", "lepton_eta", "lepton_mass"]
    _ERMS_STATS = {}

    def _erms_factors(tab, era):
        """(R, up, down) per event: R = prod_e SF_rms / SF_old, up/down = prod_e (1 +- u_rms), over electrons with pT < 20."""
        import numpy as np
        import pyarrow.compute as pc
        if era not in _ERMS_EVAL:
            import correctionlib
            f, yr = _ERMS_OLD[era]
            _ERMS_EVAL[era] = (correctionlib.CorrectionSet.from_file(f)["Electron-ID-SF"], yr)
        ev, yr = _ERMS_EVAL[era]
        n = tab.num_rows
        par = np.asarray(pc.list_parent_indices(tab.column("lepton_pt")).to_numpy(zero_copy_only=False))
        pt = np.asarray(pc.list_flatten(tab.column("lepton_pt")).to_numpy(zero_copy_only=False), dtype=float)
        eta = np.asarray(pc.list_flatten(tab.column("lepton_eta")).to_numpy(zero_copy_only=False), dtype=float)
        mass = np.asarray(pc.list_flatten(tab.column("lepton_mass")).to_numpy(zero_copy_only=False), dtype=float)
        sel = (np.abs(mass) < 0.01) & (pt < 20.0)
        if not sel.any():
            one = np.ones(n)
            return one, one, one
        b = np.clip(np.digitize(np.abs(eta[sel]), _ERMS_EDGES) - 1, 0, 2)
        sf, unc = (np.asarray(x) for x in _ERMS[era])
        old = np.asarray(ev.evaluate(yr, "sf", "RecoBelow20", eta[sel], np.clip(pt[sel], 10.0, 19.999)), dtype=float)
        p = par[sel]

        def prod(x):
            return np.exp(np.bincount(p, weights=np.log(x), minlength=n))
        return prod(sf[b] / old), prod(1.0 + unc[b] / sf[b]), prod(1.0 - unc[b] / sf[b])

    def read_parquet(path, columns=None):
        m = _ERMS_ERA_RE.search(path.replace("\\", "/"))
        if m is None:
            return _read_before_erecorms(path, columns)
        era = m.group(1)
        avail = set(parquet_columns(path))
        if not (set(_ERMS_LEP) <= avail and "weight_nominal" in avail):
            return _read_before_erecorms(path, columns)
        extra = [c for c in _ERMS_LEP if columns is not None and c not in columns]
        tab = _read_before_erecorms(path, None if columns is None else list(columns) + extra)
        wc = [c for c in tab.column_names if c == "weight_nominal" or (c.startswith("weight_") and c.endswith(("Up", "Down")))]
        if wc:
            import numpy as np
            import pyarrow as pa
            r, up, dn = _erms_factors(tab, era)
            for c in wc:
                i = tab.column_names.index(c)
                tab = tab.set_column(i, c, pa.array(np.asarray(tab.column(c).to_numpy(zero_copy_only=False), dtype=float) * r))
            w = np.asarray(tab.column("weight_nominal").to_numpy(zero_copy_only=False), dtype=float)
            for c, fac in (("weight_CMS_eff_e_reco_below20_2022Up", up), ("weight_CMS_eff_e_reco_below20_2022Down", dn)):
                if c in tab.column_names:
                    tab = tab.set_column(tab.column_names.index(c), c, pa.array(w * fac))
            s = _ERMS_STATS.setdefault(era, [0, 0.0, 0.0])
            s[0] += 1; s[1] += float((w / r).sum()); s[2] += float(w.sum())
            if s[0] % 500 == 1:
                print(f"  [ereco rms] {era}: {s[0]} files, sum w old {s[1]:.4g} -> new {s[2]:.4g} ({100 * (s[2] / s[1] - 1):+.2f} %)", flush=True)
        if extra:
            tab = tab.drop(extra)
        return tab
