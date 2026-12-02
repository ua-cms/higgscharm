import numpy as np
import correctionlib
import awkward as ak
from analysis.filesets.utils import get_nano_version
from analysis.corrections.correctionlib_files import correction_files


def get_ctag_mask(jets: ak.Array, year: str, wp: str):
    """
    Parameters:
    -----------
      jets: Jet collection
      year: {2016preVFP, 2016postVFP, 2017, 2018, 2022preEE, 2022postEE, 2023preBPix, 2023postBPix, 2024}
      wp: {loose, medium, tight}
    """
    nano_version = get_nano_version(year)
    if nano_version == "9":
        tagger = "deepjet"
    elif nano_version == "12":
        tagger = "pnet"
    elif nano_version == "15":
        tagger = "upart"

    wp_map = {"loose": "L", "medium": "M", "tight": "T"}
    tagger_map = {
        "deepjet": "deepJet_wp_values",
        "pnet": "particleNet_wp_values",
        "upart": "UParTAK4_wp_values",
    }

    cset = correctionlib.CorrectionSet.from_file(correction_files["ctagging"][year])
    ctag_wps_evaluator = cset[tagger_map[tagger]]
    cvsb_wp = ctag_wps_evaluator.evaluate(wp_map[wp], "CvB")
    cvsl_wp = ctag_wps_evaluator.evaluate(wp_map[wp], "CvL")

    if tagger == "deepjet":
        pass_ctag_wp = (jets.btagDeepFlavCvB > cvsb_wp) & (
            jets.btagDeepFlavCvL > cvsl_wp
        )
    elif tagger == "pnet":
        pass_ctag_wp = (jets.btagPNetCvB > cvsb_wp) & (jets.btagPNetCvL > cvsl_wp)
    elif tagger == "upart":
        pass_ctag_wp = (jets.btagUParTAK4CvB > cvsb_wp) & (
            jets.btagUParTAK4CvL > cvsl_wp
        )

    return pass_ctag_wp


def _ctag_2d_scores(jets: ak.Array, year: str):
    """(CvL, CvB) flat numpy arrays from the era's 2D tagger (PNet, or UParTAK4 for 2024/2025)."""
    from analysis.corrections.ctag2d import UPART_ERAS

    tagger = "UParTAK4" if year in UPART_ERAS else "PNet"
    cvsl = ak.to_numpy(
        ak.fill_none(ak.flatten(jets[f"btag{tagger}CvL"]), np.nan)
    ).astype(np.float64)
    cvsb = ak.to_numpy(
        ak.fill_none(ak.flatten(jets[f"btag{tagger}CvB"]), np.nan)
    ).astype(np.float64)
    return cvsl, cvsb


def get_ctag_wp_2d(jets: ak.Array, year: str):
    """
    Per-jet 2D pseudo-continuous c-tag category as the BTV WP code used by the
    ctagging_2d SF: 0 = L0, 40-44 = C0-C4, 50-54 = B0-B4, -1 = unresolved.
    Same era-specific boundaries as CTag2DCorrector (BOUNDARIES_BY_ERA).
    """
    from analysis.corrections.ctag2d import _category_np, CAT_TO_WP, BOUNDARIES_BY_ERA

    if year not in BOUNDARIES_BY_ERA:
        raise ValueError(
            f"get_ctag_wp_2d has no 2D category boundaries for year "
            f"'{year}' (only {list(BOUNDARIES_BY_ERA)} are wired)."
        )
    n = ak.num(jets)
    cvsl, cvsb = _ctag_2d_scores(jets, year)
    cat = _category_np(cvsl, cvsb, year)
    wp = np.where(cat >= 0, CAT_TO_WP[np.clip(cat, 0, len(CAT_TO_WP) - 1)], -1)
    return ak.unflatten(wp.astype(np.int64), n)


def get_ctag_mask_2d(jets: ak.Array, year: str, wp: str = "loose"):
    """
    2D pseudo-continuous c-tag SELECTION mask: a jet passes if its (CvL, CvB)
    2D category is NOT L0 ("fails the tag" bin). Uses the same era-specific
    category boundaries (BOUNDARIES_BY_ERA) as CTag2DCorrector, so the object
    selection and the ctagging_2d SF are on a consistent 2D scheme.

    Ported from nominal_Hc/higgscharm, extended to UParTAK4 (2024/2025) using
    the same tagger switch as CTag2DCorrector.

    Parameters:
    -----------
      jets: Jet collection (jagged)
      year: any era in ctag2d.BOUNDARIES_BY_ERA
      wp: only "loose" (= not L0) is implemented
    """
    if wp != "loose":
        raise ValueError(
            f"get_ctag_mask_2d only supports wp='loose' (= not L0), got '{wp}'"
        )
    code = get_ctag_wp_2d(jets, year)
    # NOT L0; unresolved category (-1) also fails
    return code > 0
