# HcZZ datacard builder

`hczz_chain/run.sh card2223 | card2024` drive these (see [`../hczz_chain/README.md`](../hczz_chain/README.md)); the modules patch each other
in this order:
- `create_datacards_ctag2d_100150.py`: base builder (processes, normalisation from the Σw table, every systematic template, Z+X, ROOT/datacard output)
- `create_datacards_ctag2d_100150_rawsf.py`: official 2D c-tag SF Up/Down (`up_Total`/`down_Total`) as they are; `ctag2d_sfnew.py`: the 202610 SF files without reprocessing (`HCZZ_CTAG2D_SF`)
- `create_datacards_ctag2d_100150_decorr.py`: `CMS_ctag2d` split into its per-flavour/WP statistical sources (BTV recommendation)
- `create_datacards_ctag2d_100150_stitched.py`: FS-stitched signal (4FS + 3FS), stitched H+b (`hb_stitch.py`), PDF/αs normalisation switches
- `create_datacards_ctag2d_100150_stitched_decorr.py`: stitched signal + split `CMS_ctag2d`, the 2022/23 builder the chain runs; `create_datacards_2024.py`: 2024 patches on top
- `eos_io.py`: EOS reads (xrootd fallback), Hessian PDF columns (`HCZZ_PDF_EIG`), `njet_filter.py` (`HCZZ_NJET=ge1`), 2022 low-pT electron reco SF from the HZZ RMS file (`HCZZ_ERECO_RMS=1`, side test)
- `musf_recompute.py`: per-event muon ID SF for parquets that lack it

`setup_cmssw.sh` builds the combine area (CMSSW_14_1_0_pre4 + HiggsAnalysis/CombinedLimit v10.5.0) that `$HCZZ_COMBINE_SRC` points to.
