#!/usr/bin/env python3
"""
2024 (NanoAOD v15, UParTAK4) datacards (2026-10-25): create_datacards_ctag2d_100150_stitched_decorr.py
with the era list opened to 2024. The 2022/2023 builders are untouched by this file; the shared modules
only gained era-aware switches whose defaults reproduce the 2022/2023 cards:
  - create_datacards_ctag2d_100150.py: FILESET_YAML (2024 -> 2024_nanov15.yaml), "GluGlu2Zto" -> ggZZ
    (2024 sample names), era_year("2024") = "2024", SUMW_KEY (sidecar key of load_sumw);
  - _rawsf / _decorr: correction_name(era) (UParTAK4_pseudocontinuous for 2024) and per-era jet columns
    rs.jet_score_cols(era) (jet_btagUParTAK4CvL/CvB for 2024);
  - _stitched: per-era jet columns, dc.SUMW_KEY in the single-sample signal sumw, and --signal-mode 4fs
    allowed without a 3FS sample.

Set here, for 2024:
  - LUMINOSITY_PB["2024"] = 109856.3 (analysis/postprocess/luminosity.yaml; 2026-11-25 brilcalc normtag_PHYSICS, Run2024C-I, was 108960.0);
  - sumw = the sidecars' PRE-jet-veto "sumw_preveto" (the 2022/23 cards get the same quantity from
    --sumw-table; the 2024 sidecar coverage was checked against the input files, final_check.py);
  - muon ID SF: inside weight_nominal in the 2024 production (workflow has the muon block), so the flat
    signal MUON_ID_SF is 1.0 and --recompute-muon-id-sf is not used.

2026-11-16: 2024 3FS samples (Stitch3FS_cH_2024 + Stitch3FS_cH_ext1_2024) -> --signal-mode stitched as 2022/23 (4FS n_genc10 == 0 +
3FS n_genc10 >= 1, pre-veto GEN-c sumw of both pieces from the sidecars, --fs-prescribed full); --signal-mode 4fs still works.

Scope decisions (user, 2026-10-23): plain 4FS signal (--signal-mode 4fs), no Z+X (--skip-zx) until
pkatris has 2024 fake rates (2026-11-10: he has, Z+X allowed via --zx-dir). Only --eras 2024 is accepted (combination with 2022/23: later, by card).

Usage: as create_datacards_ctag2d_100150_stitched_decorr.py, with --eras 2024, without --sumw-table and --recompute-muon-id-sf;
--preveto-genc-4fs and --fs-prescribed only with --signal-mode stitched.
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))  # this combine/scripts (was the EOS Higgscharmnew checkout)
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))  # repository root (was the EOS Higgscharmnew checkout)

ERAS_2024 = ["2024"]
LUMI_2024_PB = 109856.3

_a = sys.argv
if "--eras" not in _a:
    raise SystemExit("create_datacards_2024.py: pass --eras 2024")
_i = _a.index("--eras") + 1
_eras = []
while _i < len(_a) and not _a[_i].startswith("--"):
    _eras.append(_a[_i])
    _i += 1
if _eras != ERAS_2024:
    raise SystemExit(f"create_datacards_2024.py: only --eras 2024 is supported, got {_eras}")
# 2026-11-16 (user: 2024 3FS samples exist -> stitch as 2022/23): --signal-mode stitched allowed with --preveto-genc-4fs (2024
# section from the 4FS sidecars, hczz_chain/tools/make_preveto_genc_4fs.py) and --fs-prescribed; the 4FS-only modes keep the old rules.
_stitched = "--signal-mode" in _a and _a[_a.index("--signal-mode") + 1] == "stitched"
_banned = ("--sumw-table", "--recompute-muon-id-sf") + (() if _stitched else ("--preveto-genc-4fs", "--fs-prescribed"))
for _bad in _banned:
    if _bad in _a:
        raise SystemExit(f"create_datacards_2024.py: {_bad} is not supported for 2024 (see docstring)")
if _stitched and "--preveto-genc-4fs" not in _a:
    raise SystemExit("create_datacards_2024.py: --signal-mode stitched needs --preveto-genc-4fs (pre-veto sumw for both pieces, "
                     "as the pre-veto sumw_preveto normalisation; otherwise the region split would be post-veto)")
# 2026-11-10: the --skip-zx requirement is lifted: pkatris OS 2024 FR (fake_rates/OS/2024, 10-29) -> Z+X 2024 via
# full_chain zx_final.sh 2024; pass --zx-dir <dir with 2024/zx_{3p1f,2p2f}_2024_mva.parquet> or --skip-zx.

# Open the era list BEFORE the other modules import: decorr builds its per-era stat sources at import.
import create_datacards_ctag2d_100150 as dc
dc.ERAS[:] = ERAS_2024
dc.LUMINOSITY_PB["2024"] = LUMI_2024_PB
dc.TOTAL_LUMI_PB = LUMI_2024_PB
dc.SUMW_KEY = "sumw_preveto"
# 2026-11-19: HCZZ_JES_REGROUPED=1 (hczz_chain/config.sh default since a5833d5) with the 2022/23-only JES_ERA_SUFFIX made shift_dir() raise KeyError '2024'; the final 2024 production has only regrouped dirs (6 shared CMS_scale_j_<src>, 5 CMS_scale_j_<src>_2024, CMS_res_j_2024), so the era-specific JES/JER nuisances are rebuilt for 2024 alone (shared sources keep the 2022/23 names -> correlated in the combination)
if dc.JES_REGROUPED:
    dc.JES_ERA_SUFFIX = {"2024": "2024"}
    dc.JECSHIFTS_SYSTEMATICS = ([f"CMS_scale_j_{s}" for s in dc.JES_CORR_SOURCES] + [f"CMS_scale_j_{s}_2024" for s in dc.JES_ERA_SOURCES] + ["CMS_res_j_2024"]
                                + [s for s in dc.JECSHIFTS_SYSTEMATICS if not s.startswith(("CMS_scale_j", "CMS_res_j"))])
if os.environ.get("HCZZ_NO_SHIFTS") == "1":   # 2026-11-25: no shift-dir nuisances (see create_datacards_ctag2d_100150.py)
    dc.JECSHIFTS_SYSTEMATICS = []

import create_datacards_ctag2d_100150_rawsf as rs
import create_datacards_ctag2d_100150_decorr as dec
import create_datacards_ctag2d_100150_stitched as st
import create_datacards_ctag2d_100150_stitched_decorr  # noqa: F401  (installs the decorr signal/background loaders)

if st.CFG.signal_mode not in ("4fs", "stitched"):
    raise SystemExit("create_datacards_2024.py: --signal-mode 4fs (4FS alone) or stitched (4FS 0c + 3FS >=1c, Stitch3FS_cH_*_2024)")
st.MUON_ID_SF["2024"] = 1.0   # already in weight_nominal

if __name__ == "__main__":
    print("=" * 70)
    print(f"2024 BUILD: eras {dc.ERAS}, lumi {dc.TOTAL_LUMI_PB:.1f} pb^-1, sumw key {dc.SUMW_KEY}, "
          f"signal {st.CFG.signal_mode}, c-tag {rs.correction_name('2024')} "
          f"({len(dec.STAT_GROUPS['2024'])} stat sources), jet columns {rs.jet_score_cols('2024')[:2]}")
    print("=" * 70)
    dc.main()
