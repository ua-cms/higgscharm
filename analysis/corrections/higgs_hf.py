# Higgs + heavy-flavour composition uncertainty, ported 2026-08-18.
#
# SOURCE: HiggsDNA higgs_dna/systematics/event_weight_systematics.py ::
#   Higgs_plus_HF_syst (https://gitlab.cern.ch/cms-analysis/general/HiggsDNA);
#   scope per AN-23-102 section 7.1 / Table 16: "a conservative uncertainty of
#   heavy flavor modeling of ggH is assigned, 50% uncertainty on the
#   normalisation of the yield". HiggsDNA's own docstring warns "make sure you
#   apply it only on ggH or VBF samples".
#
# WHY THIS EXISTS: replaces a flat lnN on the whole pooled Other_Higgs group
# (ggH+VBF+WH+ZH+ttH+bbH) with a per-event weight that only touches events
# that actually contain a heavy-flavour gen jet. A flat lnN on the pooled
# group either over-penalises the non-ggH/VBF majority or has to be diluted
# to an average that doesn't reflect any single component correctly, and
# can't produce a real shape effect either way.
#
# SCOPE, deliberately narrow, matching the source exactly: ggH and VBF only.
# Does NOT cover WH/ZH/ttH/bbH (no heavy-flavour-modeling uncertainty
# documented for those in AN-23-102) or HPlusBottom (a different, private
# signal-adjacent process this analysis added on top of the pooled
# Other_Higgs group -- not something AN-23-102 covers, and not extended here
# without a separate physics justification).
import awkward as ak
import numpy as np

_HIGGS_PREFIXES = ("GluGluHtoZZ", "VBFHto")


def add_higgs_hf_weight(
    events,
    weights_container,
    dataset,
    shift,
    flav="c",
    pt_min=25.0,
    eta_max=2.5,
    rel_unc=0.5,
):
    """Flat +-rel_unc on ggH/VBF events containing >=1 heavy-flavour GEN jet.

    Events with no such jet get exactly 1.0, so the nuisance is automatically
    confined to the phase space it is meant to cover.

    flav: "c" -> hadronFlavour == 4, "b" -> hadronFlavour == 5. This analysis's
    signal is H+c, so "c" is the relevant variant (matching the
    ggH+heavy-flavor-jets composition this search is most sensitive to).
    """
    if not dataset.startswith(_HIGGS_PREFIXES):
        return
    if "GenJet" not in events.fields:
        print("No GenJet in dataset, skip systematic: Higgs+HF composition")
        return

    flav_id = {"c": 4, "b": 5}.get(flav)
    if flav_id is None:
        raise ValueError("flav must be either 'b' or 'c'")

    try:
        gj = events.GenJet
        gj = gj[(gj.pt > pt_min) & (abs(gj.eta) < eta_max)]
        n_hf = ak.sum(gj.hadronFlavour == flav_id, axis=-1)

        has_hf = ak.to_numpy(n_hf > 0)
        up = np.where(has_hf, 1.0 + rel_unc, 1.0)
        down = np.where(has_hf, 1.0 - rel_unc, 1.0)

        if shift is None:
            weights_container.add(
                name=f"higgs_plus_{flav}",
                weight=np.ones(len(events)),
                weightUp=up,
                weightDown=down,
            )
        else:
            weights_container.add(
                name=f"higgs_plus_{flav}",
                weight=np.ones(len(events)),
            )
    except Exception as exc:  # noqa: BLE001
        print(f"Failed to build Higgs+HF weight, skipping systematic: {exc}")


def add_higgs_hf_combined_weight(events, weights_container, dataset, shift, pt_min=25.0, eta_max=2.5, rel_unc=0.5, lep_dr=0.4):
    """2026-12-02 (user): higgs_HF = +-rel_unc on ggH/VBF events with >= 1 GEN jet of flavour c OR b (hadronFlavour 4 or 5), pT > pt_min,
    |eta| < eta_max, after removing GEN jets within dR < lep_dr of prompt GEN leptons (electrons pT > 15 GeV |eta| < 2.5, muons pT > 10 GeV
    |eta| < 2.4), as HiggsDNA get_genJets / Higgs_plus_HF_syst (there: photons and leptons). Without the cleaning a quarter of the ggH events
    with a "c GEN jet" have it only because the jet overlaps a Z-decay lepton (2022postEE ggH: c 4.39% -> 3.14%, c or b 5.58% -> 4.29% of
    events). Leptons: GenDressedLepton (prompt, dressed) if present, else status-1 GenPart e/mu. Nominal pass only, as higgs_plus_c."""
    if not dataset.startswith(_HIGGS_PREFIXES):
        return
    if "GenJet" not in events.fields:
        print("No GenJet in dataset, skip systematic: Higgs+HF (c or b)")
        return
    gj = events.GenJet
    gj = gj[(gj.pt > pt_min) & (abs(gj.eta) < eta_max) & ((gj.hadronFlavour == 4) | (gj.hadronFlavour == 5))]
    if "GenDressedLepton" in events.fields:
        lep = events.GenDressedLepton
    else:
        gp = events.GenPart
        lep = gp[(gp.status == 1) & ((abs(gp.pdgId) == 11) | (abs(gp.pdgId) == 13))]
    alep = abs(lep.pdgId)
    lep = lep[((alep == 11) & (lep.pt > 15.0) & (abs(lep.eta) < 2.5)) | ((alep == 13) & (lep.pt > 10.0) & (abs(lep.eta) < 2.4))]
    pairs = ak.cartesian([gj, lep], nested=True)
    deta = pairs["0"].eta - pairs["1"].eta
    dphi = (pairs["0"].phi - pairs["1"].phi + np.pi) % (2 * np.pi) - np.pi
    keep = ak.fill_none(ak.all(np.sqrt(deta ** 2 + dphi ** 2) > lep_dr, axis=-1), True)
    has_hf = ak.to_numpy(ak.num(gj[keep], axis=1) > 0)
    up = np.where(has_hf, 1.0 + rel_unc, 1.0)
    down = np.where(has_hf, 1.0 - rel_unc, 1.0)
    if shift is None:
        weights_container.add(name="higgs_HF", weight=np.ones(len(events)), weightUp=up, weightDown=down)
    else:
        weights_container.add(name="higgs_HF", weight=np.ones(len(events)))
