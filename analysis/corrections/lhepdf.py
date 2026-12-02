import numpy as np
import awkward as ak


def add_lhepdf_weight(events, weights_container, shift):
    """
    Add PDF, αs, and combined (PDF⊕αs) systematic weight variations to the Weights container.

    Handles both standard (103 weights) and reduced (101 weights, no αs) PDF sets.

    This function follows the CMS MC Contact Report (Antonis Agapitos et al., B2G Meeting, 14 July 2020):

        δ_pdf   = sqrt( Σ_{k=1}^{100} (σ^(k) - σ^(0))² )
        δ_αs    = |σ^(102) - σ^(101)| / 2   [if αs weights exist]
        δ_total = sqrt( δ_pdf² + δ_αs² )

    where:
      • mem = 0       → central PDF (αs = 0.118)
      • mem = 1–100   → PDF eigenvector members
      • mem = 101–102 → αs variations (αs = 0.116, 0.120)

    The LHEPdfWeight branch contains ratios (w_var / w_nominal) for LHA IDs 306000–306102.
    Some samples (e.g. ST_s-channel_4f_leptonDecays) were produced with only 101 members
    and therefore lack the αs variations.

    The function computes and registers:
      • "PDFweight"       → PDF uncertainty only
      • "AlphaSweight"    → αs uncertainty only (if available)
      • "PDFAlphaSweight" → combined PDF⊕αs uncertainty (if available)

    References:
      - CMS MC Contact Report v3, slides 4–5 & 25–28:
        https://indico.cern.ch/event/938672/contributions/3943718/attachments/2073936/3482265/MC_ContactReport_v3.pdf
      - PDF4LHC recommendations, arXiv:1510.03865
    """
    if shift is None:
        if "LHEPdfWeight" in events.fields:
            pdfweights = events.LHEPdfWeight
            n_members = ak.num(pdfweights)

            # Case 2: 103 members → PDF + αs
            if ak.all(n_members == 103):
                # PDF
                w0 = pdfweights[:, 0]  # central (mem=0)
                w_all = pdfweights[:, 1:101]  # mem=1..100
                diffs = (w_all - w0[:, None]) ** 2
                delta_pdf = np.sqrt(ak.sum(diffs, axis=1))

                w_up_pdf = 1 + delta_pdf
                w_down_pdf = 1 - delta_pdf

                # αs
                w_as_low = pdfweights[:, 101]
                w_as_high = pdfweights[:, 102]
                # signed shift: Up follows alpha_S up (mem 102) in every event; np.abs() forced Up >= 1 and
                # Down <= 1 everywhere and lost the per-event direction of the alpha_S variation
                delta_alpha = 0.5 * (w_as_high - w_as_low)
                w_up_alpha = 1 + delta_alpha
                w_down_alpha = 1 - delta_alpha

                # PDF + αs
                delta_total = np.sqrt(delta_pdf**2 + delta_alpha**2)
                w_up_total = 1 + delta_total
                w_down_total = 1 - delta_total

            # Case 3: 101 members → PDF only, αs = 1
            elif ak.all(n_members == 101):
                w0 = pdfweights[:, 0]
                w_all = pdfweights[:, 1:101]
                diffs = (w_all - w0[:, None]) ** 2
                delta_pdf = np.sqrt(ak.sum(diffs, axis=1))

                w_up_pdf = 1 + delta_pdf
                w_down_pdf = 1 - delta_pdf

                print("skiping AlphaS systematic Weight")
                w_up_alpha = ak.ones_like(delta_pdf)
                w_down_alpha = ak.ones_like(delta_pdf)
                w_up_total = ak.ones_like(delta_pdf)
                w_down_total = ak.ones_like(delta_pdf)
            else:
                print("skiping PDF/AlphaS systematic Weight")
                delta_pdf = np.ones(len(events))
                w_up_pdf = np.ones(len(events))
                w_down_pdf = np.ones(len(events))
                w_up_alpha = np.ones(len(events))
                w_down_alpha = np.ones(len(events))
                w_up_total = np.ones(len(events))
                w_down_total = np.ones(len(events))

        else:
            print("No LHEPdf Weights in dataset, skiping PDF/AlphaS systematic Weight")
            delta_pdf = np.ones(len(events))
            w_up_pdf = np.ones(len(events))
            w_down_pdf = np.ones(len(events))
            w_up_alpha = np.ones(len(events))
            w_down_alpha = np.ones(len(events))
            w_up_total = np.ones(len(events))
            w_down_total = np.ones(len(events))

        weights_container.add(
            "lhe_pdf",
            weight=ak.ones_like(delta_pdf),
            weightUp=w_up_pdf,
            weightDown=w_down_pdf,
        )
        weights_container.add(
            "lhe_alphaS",
            weight=ak.ones_like(delta_pdf),
            weightUp=w_up_alpha,
            weightDown=w_down_alpha,
        )
        weights_container.add(
            "lhe_pdf_alphaS",
            weight=ak.ones_like(delta_pdf),
            weightUp=w_up_total,
            weightDown=w_down_total,
        )


def lhepdf_eigen_ratios(events):
    """2026-11-26: per-event ratios r_k = w_k / w_0 of the 100 Hessian eigenvector members (mem 1-100 of
    NNPDF31_nnlo_as_0118_mc_hessian_pdfas, LHA 325300-325402), float32 array (n_events, 100), or None if the
    sample has no 101/103-member LHEPdfWeight. Stored as parquet columns lhepdf_eig001..100 (base.py) so the
    datacard builder can do the Hessian prescription on the YIELD of every bin, delta_b = sqrt(sum_k (H_k,b -
    H_0,b)^2) (sum over events first, then quadrature over eigenvectors). The per-event lhe_pdf weight above takes
    the quadrature per event and then sums over events, which is >= the Hessian value (no cancellation between
    events): 2022postEE NanoAOD, >= 1 jet & >= 4 leptons: VBF 7.05% vs 0.84%, ZH 5.22 vs 1.15, qqZZ 4.22 vs 0.71,
    ggH 1.77 vs 1.23 (Notes/hczz-2026-11-25-session.md section 14). lhe_pdf is kept for older-production
    compatibility; HCZZ_PDF_EIG=1 in the builder uses these columns instead."""
    if "LHEPdfWeight" not in events.fields:
        return None
    w = events.LHEPdfWeight
    n = ak.num(w)
    if not (ak.all(n == 103) or ak.all(n == 101)):
        return None
    w = ak.to_numpy(ak.pad_none(w, 101, clip=True)[:, :101]).astype(np.float64)
    w0 = w[:, :1]
    return np.divide(w[:, 1:101], w0, out=np.ones_like(w[:, 1:101]), where=w0 != 0).astype(np.float32)
