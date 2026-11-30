"""
Higher-order QCD and EW k-factors for the ZZ -> 4l continuum backgrounds.

Based on CJLST ZZAnalysis/NanoAnalysis/python/weightFiller.py.

Corrections:
    ggZZ:
        NNLO/LO or NNLO/NLO QCD k-factors as a function of generator m4l.
        Systematic uncertainties:
            - PDF
            - alpha_S
            - QCD scale

    qqZZ:
        NNLO QCD x NLO EW / NLO k-factors as a function of
        generator m4l and |cos(theta*)|.
        Systematic uncertainties:
            - QCD
            - EW
            - smoothing
            - alpha_S

Generator-level kinematics:
    Outgoing LHE electrons, muons and taus are used whenever LHEPart
    is available. Otherwise, hard-process GenPart leptons can be used
    as a fallback.

    For qqZZ, the four leptons must form two opposite-sign same-flavour
    (OSSF) pairs. Z1 is defined as the pair closest to the nominal Z mass.

    For ggZZ, only m4l is computed, avoiding unnecessary Z reconstruction
    and Lorentz transformations.

Interpolation:
    Piecewise-linear interpolation with linear extrapolation outside
    the tabulated mass range, reproducing the behaviour of
    scipy.interpolate.make_interp_spline(k=1).

Input tables:
    analysis/data/kfactors/gluonFusion/{Run2,Run3}_K-NNLO.h5
    analysis/data/kfactors/gluonFusion/{Run2,Run3}_K-NLO-NNLO.h5
    analysis/data/kfactors/qqBarToZZ/{Run2,Run3}/kfac_m4l__cos{0,1,2,3}.h5
"""

import logging
from pathlib import Path
from functools import lru_cache

import awkward as ak
import numpy as np

# ---------------------------------------------------------------------------
# Constants and configuration
# ---------------------------------------------------------------------------

logger = logging.getLogger(__name__)

KFACTOR_DIR = Path(__file__).resolve().parent.parent / "data" / "kfactors"

MZ = 91.1876

GGZZ_COLUMNS = (
    "nominal",
    "PDF",
    "PDF_aS",
    "QCD_mu",
)

QQZZ_COLUMNS = (
    "nominal",
    "QCD_up",
    "QCD_dn",
    "EW_factor",
    "smoothing_factor",
    "alpha_S_factor",
)

# |cos(theta*)| bins:
#   [0.00, 0.25) -> cos3
#   [0.25, 0.50) -> cos2
#   [0.50, 0.75) -> cos1
#   [0.75, 1.00] -> cos0
COS_EDGES = np.array([0.25, 0.50, 0.75])

# All possible complete pairings of four leptons.
PAIRINGS = (
    (0, 1, 2, 3),
    (0, 2, 1, 3),
    (0, 3, 1, 2),
)

# Case-insensitive dataset-name prefixes.
DEFAULT_GGZZ_DATASETS = (
    "GluGluToContinto",
    "GluGlu2Zto",
)

DEFAULT_QQZZ_DATASETS = ("ZZto4L",)


# ---------------------------------------------------------------------------
# Input tables
# ---------------------------------------------------------------------------


def _run_tag(year):
    """
    Return the Run 2 or Run 3 tag associated with the data-taking period.
    """
    year = str(year)

    if year.startswith(("2016", "2017", "2018")):
        return "Run2"

    if year.startswith(("2022", "2023", "2024", "2025", "2026")):
        return "Run3"

    raise ValueError(f"Unsupported year for ZZ k-factors: {year}")


def _read_table(path, xkey, ykeys):
    """
    Read and validate an HDF5 k-factor table.

    The mass points are sorted in ascending order, together with all
    associated correction and uncertainty values.
    """
    import h5py

    path = Path(path)

    if not path.is_file():
        raise FileNotFoundError(f"ZZ k-factor table not found: {path}")

    with h5py.File(path, "r") as f:

        # Check that all required columns are available.
        required_keys = (xkey, *ykeys)

        missing_keys = [key for key in required_keys if key not in f]

        if missing_keys:
            raise KeyError(f"Missing columns in {path}: {missing_keys}")

        x = np.asarray(f[xkey], dtype=np.float64).ravel()

        ys = {key: np.asarray(f[key], dtype=np.float64).ravel() for key in ykeys}

    # At least two points are needed for linear extrapolation.
    if len(x) < 2:
        raise ValueError(f"At least two mass points are required in {path}")

    if not np.all(np.isfinite(x)):
        raise ValueError(f"Non-finite mass points found in {path}")

    # Validate correction and uncertainty columns.
    for key, values in ys.items():

        if len(values) != len(x):
            raise ValueError(f"Inconsistent column size for '{key}' in {path}")

        if not np.all(np.isfinite(values)):
            raise ValueError(f"Non-finite values in column '{key}' of {path}")

    # Sort the mass points and all corresponding columns.
    order = np.argsort(x)

    x = x[order]

    ys = {key: values[order] for key, values in ys.items()}

    # Interpolation requires strictly increasing mass points.
    if np.any(np.diff(x) <= 0):
        raise ValueError(f"Duplicated mass points found in {path}")

    return x, ys


@lru_cache(maxsize=None)
def _ggzz_table(run, order):
    """
    Load the ggZZ k-factor table once per worker process.

    order = 1: NNLO / LO
    order = 2: NNLO / NLO
    """
    if order not in (1, 2):
        raise ValueError(f"Unsupported ggZZ k-factor order: {order}")

    filename = {
        1: "NNLO",
        2: "NLO-NNLO",
    }[order]

    path = KFACTOR_DIR / "gluonFusion" / f"{run}_K-{filename}.h5"

    return _read_table(
        path,
        "hmass",
        GGZZ_COLUMNS,
    )


@lru_cache(maxsize=None)
def _qqzz_tables(run):
    """
    Load the four qqZZ angular-dependent k-factor tables.

    The original tables are indexed on the negative cos(theta*) side:

        cos0: [-1.00, -0.75]
        cos1: [-0.75, -0.50]
        cos2: [-0.50, -0.25]
        cos3: [-0.25,  0.00]

    Since the correction depends on |cos(theta*)|, the table index
    associated with angular bin i is 3 - i.
    """
    return tuple(
        _read_table(
            KFACTOR_DIR / "qqBarToZZ" / run / f"kfac_m4l__cos{3 - i}.h5",
            "zzmass",
            QQZZ_COLUMNS,
        )
        for i in range(4)
    )


# ---------------------------------------------------------------------------
# Interpolation
# ---------------------------------------------------------------------------


def _interp(x, xs, ys, fill):
    """
    Piecewise-linear interpolation with linear extrapolation.

    Non-finite input values are assigned the specified fill value.

    This reproduces the interpolation/extrapolation behaviour of
    scipy.interpolate.make_interp_spline(k=1) for finite inputs.
    """
    x = np.asarray(x, dtype=np.float64)

    out = np.full(
        x.shape,
        fill,
        dtype=np.float64,
    )

    valid = np.isfinite(x)

    if not np.any(valid):
        return out

    xv = x[valid]

    # Linear interpolation inside the tabulated range.
    values = np.interp(xv, xs, ys)

    # Linear extrapolation below the first mass point.
    lo = xv < xs[0]

    if np.any(lo):
        slope = (ys[1] - ys[0]) / (xs[1] - xs[0])

        values[lo] = ys[0] + (xv[lo] - xs[0]) * slope

    # Linear extrapolation above the last mass point.
    hi = xv > xs[-1]

    if np.any(hi):
        slope = (ys[-1] - ys[-2]) / (xs[-1] - xs[-2])

        values[hi] = ys[-1] + (xv[hi] - xs[-1]) * slope

    out[valid] = values

    return out


# ---------------------------------------------------------------------------
# Generator-level lepton selection
# ---------------------------------------------------------------------------


def _hard_leptons(events, allow_genpart_fallback=True):
    """
    Select generator-level electrons, muons and taus.

    LHEPart is preferred because it provides the outgoing leptons
    at the matrix-element level, before parton-shower FSR.

    If LHEPart is unavailable, GenPart leptons with the isHardProcess
    flag can optionally be used as a fallback.

    The GenPart fallback is not guaranteed to reproduce exactly the
    LHE-level kinematics and should be validated for each sample.
    """
    if "LHEPart" in events.fields:

        parts = events.LHEPart
        sel = parts.status == 1

    elif allow_genpart_fallback and "GenPart" in events.fields:

        logger.warning(
            "LHEPart is unavailable. Using hard-process GenPart "
            "leptons for ZZ k-factor evaluation."
        )

        parts = events.GenPart
        sel = parts.hasFlags(["isHardProcess"])

    else:

        raise KeyError(
            "Cannot compute generator-level ZZ kinematics: "
            "LHEPart is unavailable and no GenPart fallback "
            "is enabled or available."
        )

    # Select charged leptons.
    apdg = abs(parts.pdgId)

    sel = sel & ((apdg == 11) | (apdg == 13) | (apdg == 15))

    return parts[sel]


# ---------------------------------------------------------------------------
# Four-vector utilities
# ---------------------------------------------------------------------------


def _to_numpy(x):
    """
    Convert an Awkward Array containing exactly four entries per event
    into a NumPy array with shape (n_events, 4).
    """
    return ak.to_numpy(ak.flatten(x)).reshape(-1, 4).astype(np.float64)


def _lepton_p4(leptons):
    """
    Build Cartesian four-vectors from lepton pt, eta, phi and mass.

    Returns an array with shape:

        (n_events, 4 leptons, 4 components)

    using the convention:

        [E, px, py, pz]
    """
    pt = _to_numpy(leptons.pt)
    eta = _to_numpy(leptons.eta)
    phi = _to_numpy(leptons.phi)
    mass = _to_numpy(leptons.mass)

    px = pt * np.cos(phi)
    py = pt * np.sin(phi)
    pz = pt * np.sinh(eta)

    energy = np.sqrt(px**2 + py**2 + pz**2 + mass**2)

    return np.stack(
        [energy, px, py, pz],
        axis=-1,
    )


def _invariant_mass(p4):
    """
    Compute the invariant mass of Cartesian four-vectors.

    Four-vector convention: [E, px, py, pz].

    Small negative mass-squared values caused by floating-point
    precision are set to zero.
    """
    mass2 = p4[..., 0] ** 2 - np.sum(p4[..., 1:] ** 2, axis=-1)

    return np.sqrt(np.maximum(mass2, 0.0))


# ---------------------------------------------------------------------------
# Z boson reconstruction
# ---------------------------------------------------------------------------


def _best_z1(p4, pdg):
    """
    Reconstruct Z1 from four generator-level leptons.

    All three possible complete pairings are considered. A pairing
    is valid only when both dilepton pairs are OSSF.

    Among valid pairings, Z1 is defined as the dilepton pair whose
    invariant mass is closest to the nominal Z boson mass.

    Returns:
        z1:
            Array of Z1 four-vectors.

        valid:
            Boolean array indicating whether a valid complete
            OSSF pairing was found.
    """
    n = len(p4)

    best_dist = np.full(
        n,
        np.inf,
        dtype=np.float64,
    )

    z1 = np.zeros(
        (n, 4),
        dtype=np.float64,
    )

    for a, b, c, d in PAIRINGS:

        # Both dilepton pairs must be OSSF.
        ossf = (pdg[:, a] == -pdg[:, b]) & (pdg[:, c] == -pdg[:, d])

        # Build the two Z candidates.
        za = p4[:, a] + p4[:, b]
        zb = p4[:, c] + p4[:, d]

        # Distance of each candidate from the nominal Z mass.
        da = np.abs(_invariant_mass(za) - MZ)

        db = np.abs(_invariant_mass(zb) - MZ)

        dmin = np.minimum(da, db)

        # Update the best candidate only for valid pairings
        # that improve the current best mass distance.
        take = ossf & np.isfinite(dmin) & (dmin < best_dist)

        best_dist[take] = dmin[take]

        # Within each pairing, select the candidate closest to mZ.
        candidate = np.where(
            (da <= db)[:, None],
            za,
            zb,
        )

        z1[take] = candidate[take]

    valid = np.isfinite(best_dist)

    return z1, valid


# ---------------------------------------------------------------------------
# Generator-level angular observable
# ---------------------------------------------------------------------------


def _abs_costheta_star(zz, z1, valid_pairing):
    """
    Compute |cos(theta*)| by boosting Z1 into the ZZ rest frame.

    The polar angle is evaluated relative to the Cartesian z-axis.

    Events with invalid OSSF pairings, non-physical boosts or
    undefined angles are assigned NaN.

    The equivalence of this angular convention to MELA should be
    validated for ZZ systems with nonzero transverse momentum.
    """
    n = len(zz)

    abscos = np.full(
        n,
        np.nan,
        dtype=np.float64,
    )

    # Require finite four-vectors and positive ZZ energy.
    valid = (
        valid_pairing
        & np.all(np.isfinite(zz), axis=1)
        & np.all(np.isfinite(z1), axis=1)
        & (zz[:, 0] > 0)
    )

    if not np.any(valid):
        return abscos

    indices = np.flatnonzero(valid)

    zz_valid = zz[indices]
    z1_valid = z1[indices]

    # Velocity of the ZZ system.
    beta = zz_valid[:, 1:] / zz_valid[:, [0]]

    beta2 = np.sum(
        beta**2,
        axis=1,
    )

    # Require a physically valid Lorentz boost.
    valid_boost = np.isfinite(beta2) & (beta2 >= 0.0) & (beta2 < 1.0)

    if not np.any(valid_boost):
        return abscos

    indices = indices[valid_boost]

    beta = beta[valid_boost]
    beta2 = beta2[valid_boost]
    z1_valid = z1_valid[valid_boost]

    gamma = 1.0 / np.sqrt(1.0 - beta2)

    bp = np.sum(
        beta * z1_valid[:, 1:],
        axis=1,
    )

    # Numerically stable equivalent of:
    #
    #     (gamma - 1) / beta2
    #
    # This expression also has a well-defined limit at beta2 = 0.
    gamma2 = gamma**2 / (gamma + 1.0)

    # Boost Z1 into the ZZ rest frame.
    p_star = z1_valid[:, 1:] + (gamma2 * bp - gamma * z1_valid[:, 0])[:, None] * beta

    p_abs = np.linalg.norm(
        p_star,
        axis=1,
    )

    # The angle is undefined when the Z momentum vanishes.
    valid_angle = (
        np.isfinite(p_abs) & (p_abs > 0.0) & np.all(np.isfinite(p_star), axis=1)
    )

    cos = np.full(
        len(p_abs),
        np.nan,
        dtype=np.float64,
    )

    np.divide(
        np.abs(p_star[:, 2]),
        p_abs,
        out=cos,
        where=valid_angle,
    )

    # Protect against small floating-point excursions above one.
    cos[valid_angle] = np.clip(
        cos[valid_angle],
        0.0,
        1.0,
    )

    abscos[indices] = cos

    return abscos


# ---------------------------------------------------------------------------
# Generator-level ZZ kinematics
# ---------------------------------------------------------------------------


def gen_zz_kinematics(
    events,
    compute_costheta=True,
    allow_genpart_fallback=True,
):
    """
    Compute generator-level ZZ kinematics.

    Parameters
    ----------
    events:
        NanoEvents array.

    compute_costheta:
        Whether to reconstruct Z1 and calculate |cos(theta*)|.
        This is required for qqZZ but not for ggZZ.

    allow_genpart_fallback:
        Allow hard-process GenPart leptons when LHEPart is absent.

    Returns
    -------
    m4l:
        Generator-level four-lepton invariant mass.

    abscos:
        Absolute cosine of the Z1 polar angle in the ZZ rest frame.
        NaN when not requested or when the angle is undefined.

    Events without exactly four generator-level leptons receive NaN.
    """
    n = len(events)

    m4l = np.full(
        n,
        np.nan,
        dtype=np.float64,
    )

    abscos = np.full(
        n,
        np.nan,
        dtype=np.float64,
    )

    leptons = _hard_leptons(
        events,
        allow_genpart_fallback=allow_genpart_fallback,
    )

    # Require exactly four generator-level charged leptons.
    has4 = ak.to_numpy(ak.num(leptons) == 4)

    if not np.any(has4):
        return m4l, abscos

    leptons = leptons[has4]

    # Build the lepton and ZZ four-vectors.
    p4 = _lepton_p4(leptons)

    zz = p4.sum(axis=1)

    mass = _invariant_mass(zz)

    valid_mass = (
        np.all(np.isfinite(zz), axis=1)
        & np.isfinite(mass)
        & (mass > 0.0)
        & (zz[:, 0] > 0.0)
    )

    m4l[has4] = np.where(
        valid_mass,
        mass,
        np.nan,
    )

    # ggZZ only depends on m4l.
    # Avoid reconstructing Z1 and computing the Lorentz boost.
    if not compute_costheta:
        return m4l, abscos

    # Reconstruct the best Z1 candidate from complete OSSF pairings.
    pdg = ak.to_numpy(ak.flatten(leptons.pdgId)).reshape(-1, 4)

    z1, valid_pairing = _best_z1(
        p4,
        pdg,
    )

    # Compute the angular observable required by qqZZ.
    abscos[has4] = _abs_costheta_star(
        zz,
        z1,
        valid_pairing & valid_mass,
    )

    return m4l, abscos


# ---------------------------------------------------------------------------
# Validation utilities
# ---------------------------------------------------------------------------


def _validate_events(valid, process, strict):
    """
    Handle events for which the k-factor cannot be evaluated.

    strict=True:
        Raise an exception if any invalid event is found.

    strict=False:
        Report the number of invalid events and allow the caller
        to assign a neutral correction (unit weight).
    """
    n_invalid = int(np.count_nonzero(~valid))

    if n_invalid == 0:
        return

    n_total = len(valid)

    fraction = n_invalid / n_total

    message = (
        f"{process} k-factor: invalid generator-level kinematics "
        f"for {n_invalid}/{n_total} events "
        f"({100.0 * fraction:.4f}%)."
    )

    if strict:
        raise ValueError(message)

    logger.warning(
        "%s Assigning unit k-factors to these events.",
        message,
    )


def _validate_weights(weight, variations, process):
    """
    Validate the nominal and systematically varied k-factors.

    Negative or non-finite k-factors are not silently accepted.
    This is particularly relevant when extrapolating beyond the
    tabulated mass range.
    """
    if np.any(~np.isfinite(weight) | (weight <= 0.0)):
        raise ValueError(f"{process}: non-finite or non-positive nominal k-factor.")

    for name, values in variations.items():

        if np.any(~np.isfinite(values) | (values < 0.0)):
            raise ValueError(f"{process}: invalid k-factor variation '{name}'.")


# ---------------------------------------------------------------------------
# ggZZ k-factors
# ---------------------------------------------------------------------------


def add_ggzz_kfactor(
    events,
    weights_container,
    year,
    shift,
    order=1,
    strict=True,
    allow_genpart_fallback=True,
):
    """
    Add the ggZZ higher-order QCD k-factor.

    order = 1:
        NNLO / LO

    order = 2:
        NNLO / NLO

    Nominal weight:
        kfactor_ggzz

    Systematic variations:
        kfactor_ggzz_pdfUp/Down
        kfactor_ggzz_asUp/Down
        kfactor_ggzz_qcdUp/Down

    All systematic uncertainties are relative to the nominal
    correction:

        k_up   = k_nominal * (1 + uncertainty)
        k_down = k_nominal * (1 - uncertainty)
    """
    if order not in (1, 2):
        raise ValueError(
            "ggZZ k-factor order must be 1 (NNLO/LO) " f"or 2 (NNLO/NLO), got {order}"
        )

    # Load the appropriate Run 2 or Run 3 correction table.
    xs, ys = _ggzz_table(
        _run_tag(year),
        order,
    )

    # Only the four-lepton invariant mass is needed for ggZZ.
    m4l, _ = gen_zz_kinematics(
        events,
        compute_costheta=False,
        allow_genpart_fallback=allow_genpart_fallback,
    )

    valid = np.isfinite(m4l) & (m4l > 0.0)

    _validate_events(
        valid,
        "ggZZ",
        strict,
    )

    # Ensure invalid events receive the neutral correction.
    m4l = np.where(
        valid,
        m4l,
        np.nan,
    )

    # Nominal higher-order correction.
    k = _interp(
        m4l,
        xs,
        ys["nominal"],
        fill=1.0,
    )

    # Systematic variations are evaluated only for the nominal
    # object collection.
    if shift is None:

        rel = {
            "pdf": _interp(m4l, xs, ys["PDF"], fill=0.0),
            "as": _interp(m4l, xs, ys["PDF_aS"], fill=0.0),
            "qcd": _interp(m4l, xs, ys["QCD_mu"], fill=0.0),
        }

        weights_up = {name: k * (1.0 + factor) for name, factor in rel.items()}

        weights_down = {name: k * (1.0 - factor) for name, factor in rel.items()}

        _validate_weights(
            k,
            {
                **{f"{name}Up": value for name, value in weights_up.items()},
                **{f"{name}Down": value for name, value in weights_down.items()},
            },
            "ggZZ",
        )

        # Register the nominal correction and all its uncertainties
        # as a single physical weight.
        weights_container.add_multivariation(
            name="kfactor_ggzz",
            weight=k,
            modifierNames=list(rel),
            weightsUp=list(weights_up.values()),
            weightsDown=list(weights_down.values()),
        )

    else:

        # For object-level systematic shifts, only the nominal
        # k-factor is included.
        _validate_weights(
            k,
            {},
            "ggZZ",
        )

        weights_container.add(
            name="kfactor_ggzz",
            weight=k,
        )


# ---------------------------------------------------------------------------
# qqZZ k-factors
# ---------------------------------------------------------------------------


def add_qqzz_kfactor(
    events,
    weights_container,
    year,
    shift,
    strict=True,
    allow_genpart_fallback=True,
):
    """
    Add the qqZZ higher-order QCD and EW k-factor.

    The correction depends on generator m4l and |cos(theta*)|.

    Nominal weight:
        kfactor_qqzz

    Systematic variations:
        kfactor_qqzz_qcdUp/Down
        kfactor_qqzz_ewUp/Down
        kfactor_qqzz_smoothingUp/Down
        kfactor_qqzz_asUp/Down

    The QCD_up and QCD_dn columns are interpreted as multiplicative
    factors on top of the nominal k-factor.

    EW, smoothing and alpha_S are relative uncertainties.
    """
    # Load the four angular-dependent correction tables.
    tables = _qqzz_tables(_run_tag(year))

    # Both m4l and |cos(theta*)| are needed for qqZZ.
    m4l, abscos = gen_zz_kinematics(
        events,
        compute_costheta=True,
        allow_genpart_fallback=allow_genpart_fallback,
    )

    valid = (
        np.isfinite(m4l)
        & (m4l > 0.0)
        & np.isfinite(abscos)
        & (abscos >= 0.0)
        & (abscos <= 1.0)
    )

    _validate_events(
        valid,
        "qqZZ",
        strict,
    )

    # Determine the angular bin associated with each event.
    #
    # Invalid events retain bin index -1 and are never interpolated.
    ibin = np.full(
        len(events),
        -1,
        dtype=np.int64,
    )

    ibin[valid] = np.digitize(
        abscos[valid],
        COS_EDGES,
    )

    # Only evaluate uncertainty columns for the nominal object
    # collection.
    columns = QQZZ_COLUMNS if shift is None else ("nominal",)

    # Default values correspond to a neutral correction:
    #
    # nominal, QCD_up, QCD_dn = 1
    # relative uncertainties = 0
    vals = {
        col: np.full(
            len(events),
            (
                1.0
                if col
                in (
                    "nominal",
                    "QCD_up",
                    "QCD_dn",
                )
                else 0.0
            ),
            dtype=np.float64,
        )
        for col in columns
    }

    # Interpolate the correction within each angular bin.
    for i, (xs, ys) in enumerate(tables):

        sel = valid & (ibin == i)

        if not np.any(sel):
            continue

        for col in columns:

            vals[col][sel] = _interp(
                m4l[sel],
                xs,
                ys[col],
                fill=(
                    1.0
                    if col
                    in (
                        "nominal",
                        "QCD_up",
                        "QCD_dn",
                    )
                    else 0.0
                ),
            )

    # Nominal NNLO QCD x NLO EW correction.
    k = vals["nominal"]

    if shift is None:

        # QCD_up and QCD_dn are multiplicative factors.
        # All other columns contain relative uncertainties.
        weights_up = {
            "qcd": k * vals["QCD_up"],
            "ew": k * (1.0 + vals["EW_factor"]),
            "smoothing": k * (1.0 + vals["smoothing_factor"]),
            "as": k * (1.0 + vals["alpha_S_factor"]),
        }

        weights_down = {
            "qcd": k * vals["QCD_dn"],
            "ew": k * (1.0 - vals["EW_factor"]),
            "smoothing": k * (1.0 - vals["smoothing_factor"]),
            "as": k * (1.0 - vals["alpha_S_factor"]),
        }

        _validate_weights(
            k,
            {
                **{f"{name}Up": value for name, value in weights_up.items()},
                **{f"{name}Down": value for name, value in weights_down.items()},
            },
            "qqZZ",
        )

        weights_container.add_multivariation(
            name="kfactor_qqzz",
            weight=k,
            modifierNames=list(weights_up),
            weightsUp=list(weights_up.values()),
            weightsDown=list(weights_down.values()),
        )

    else:

        _validate_weights(
            k,
            {},
            "qqZZ",
        )

        weights_container.add(
            name="kfactor_qqzz",
            weight=k,
        )


# ---------------------------------------------------------------------------
# Configuration utilities
# ---------------------------------------------------------------------------


def _normalize_config(config):
    """
    Normalize the YAML configuration.

    Supported formats:

        kFactorWeight: true

        kFactorWeight:
            ggzz: 1
            qqzz: true

        kFactorWeight:
            - ggzz: 1
            - qqzz: true
    """
    if config is True:
        return {
            "ggzz": 1,
            "qqzz": True,
        }

    if not config:
        return {}

    if isinstance(config, list):

        merged = {}

        for item in config:
            merged.update(item)

        return merged

    return dict(config)


def _matches(dataset, prefixes):
    """
    Case-insensitive matching of dataset-name prefixes.
    """
    if isinstance(prefixes, str):
        prefixes = (prefixes,)

    dataset = dataset.lower()

    return any(dataset.startswith(prefix.lower()) for prefix in prefixes)


# ---------------------------------------------------------------------------
# Main dispatcher
# ---------------------------------------------------------------------------


def add_kfactor_weights(
    events,
    weights_container,
    year,
    dataset,
    config,
    shift,
):
    """
    Dispatcher used by the analysis weight manager.

    Example YAML configuration:

        kFactorWeight:
            ggzz: 1
            qqzz: true
            strict: true
            allow_genpart_fallback: false

            ggzz_datasets:
                - GluGluToContin
                - GluGlu2Zto

            qqzz_datasets:
                - ZZto4L

    ggzz:
        0 = disabled
        1 = NNLO / LO
        2 = NNLO / NLO

    qqzz:
        Enable or disable the qqZZ correction.

    strict:
        Raise an exception for invalid generator-level kinematics.
        If false, assign unit weights and issue a warning.

    allow_genpart_fallback:
        Allow GenPart hard-process leptons when LHEPart is unavailable.
    """
    config = _normalize_config(config)

    ggzz_order = int(config.get("ggzz", 0) or 0)

    apply_qqzz = bool(config.get("qqzz", False))

    strict = bool(config.get("strict", True))

    allow_genpart_fallback = bool(config.get("allow_genpart_fallback", True))

    ggzz_datasets = config.get(
        "ggzz_datasets",
        DEFAULT_GGZZ_DATASETS,
    )

    qqzz_datasets = config.get(
        "qqzz_datasets",
        DEFAULT_QQZZ_DATASETS,
    )

    if ggzz_order not in (0, 1, 2):
        raise ValueError(f"Invalid ggZZ k-factor configuration: {ggzz_order}")

    # Identify the corresponding continuum background.
    is_ggzz = _matches(
        dataset,
        ggzz_datasets,
    )

    is_qqzz = _matches(
        dataset,
        qqzz_datasets,
    )

    # Prevent ambiguous custom dataset configurations.
    if is_ggzz and is_qqzz:
        raise ValueError(
            f"Dataset '{dataset}' matches both ggZZ and qqZZ "
            "k-factor dataset configurations."
        )

    # Apply mutually exclusive corrections.
    if is_ggzz and ggzz_order:

        add_ggzz_kfactor(
            events,
            weights_container,
            year,
            shift,
            order=ggzz_order,
            strict=strict,
            allow_genpart_fallback=allow_genpart_fallback,
        )

    elif is_qqzz and apply_qqzz:

        add_qqzz_kfactor(
            events,
            weights_container,
            year,
            shift,
            strict=strict,
            allow_genpart_fallback=allow_genpart_fallback,
        )
