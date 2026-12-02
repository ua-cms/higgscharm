import os
import shutil
import tempfile
import pathlib
import awkward as ak
import pyarrow as pa
import pyarrow.parquet as pq
from typing import List, Optional
from analysis.filesets.utils import get_dataset_config


def _local_tmp_file(fname: str) -> str:
    """
    Local scratch path for writing the parquet file before copying it to its
    destination: node-local temp dir (TMPDIR if set, else /tmp) instead of the
    working directory (avoids AFS quota / slow shared-fs writes). The PID prefix
    keeps names unique when several jobs on the same node write the same chunk name.
    """
    return os.path.join(tempfile.gettempdir(), f"{os.getpid()}_{fname}")


def _fix_null(typ):
    # Replace any bare Arrow `null` type with a concrete, nullable type.
    # Covers both flat null columns and the `list<item: null>` case that
    # arises when a jagged variable is all-empty-lists (no inner values for
    # awkward to infer a type from). Parquet refuses to write a null-typed
    # field unless it is nullable, hence "NullType Arrow field must be
    # nullable".
    if pa.types.is_null(typ):
        return pa.float64()
    if pa.types.is_list(typ):
        return pa.list_(pa.field("item", _fix_null(typ.value_type), nullable=True))
    if pa.types.is_large_list(typ):
        return pa.large_list(pa.field("item", _fix_null(typ.value_type), nullable=True))
    return typ


def dump_pa_table(
    arrays: dict,
    fname: str,
    location: str,
    subdirs: Optional[List[str]] = None,
    extra_metadata: Optional[dict] = None,
):
    subdirs = subdirs or []
    xrootd = False

    if location.startswith("root://"):
        try:
            import XRootD
            import XRootD.client

            xrootd = True
        except ImportError as err:
            raise ImportError(
                "Install XRootD python bindings with: conda install -c conda-forge xroot"
            ) from err

    local_file = _local_tmp_file(fname)

    merged_subdirs = "/".join(subdirs) if xrootd else os.path.sep.join(subdirs)

    destination = (
        location + merged_subdirs + f"/{fname}"
        if xrootd
        else os.path.join(location, os.path.join(merged_subdirs, fname))
    )

    out = {}

    for variable, array in arrays.items():
        # Convert two-dimensional arrays to their first element per event.
        if hasattr(array, "ndim") and array.ndim == 2:
            out[variable] = ak.firsts(array)
        else:
            out[variable] = array

    table = pa.Table.from_pydict(out)

    # Skip empty tables before creating or transferring any files.
    if len(table) == 0:
        return

    if extra_metadata:
        existing = dict(table.schema.metadata or {})

        for k, v in extra_metadata.items():
            kk = k.encode() if isinstance(k, str) else k
            vv = v.encode() if isinstance(v, str) else v
            existing[kk] = vv

        table = table.replace_schema_metadata(existing)

    # Replace null types with concrete nullable types before writing.
    # (keep the schema metadata: cast() to a schema without it drops sumw/xsec/era)
    new_schema = pa.schema(
        [pa.field(f.name, _fix_null(f.type), nullable=True) for f in table.schema],
        metadata=table.schema.metadata,
    )
    table = table.cast(new_schema)

    try:
        pq.write_table(table, local_file)

        if xrootd:
            copyproc = XRootD.client.CopyProcess()
            copyproc.add_job(local_file, destination, force=True)
            copyproc.prepare()

            status, response = copyproc.run()

            if status.status != 0:
                raise Exception(status.message)

            del copyproc

        else:
            dirname = os.path.dirname(destination)
            pathlib.Path(dirname).mkdir(parents=True, exist_ok=True)

            shutil.copy(local_file, destination)

            assert os.path.isfile(destination)
    finally:
        # always remove the temporary file, also if the write or copy failed
        pathlib.Path(local_file).unlink(missing_ok=True)


# Function taken from HiggsDNA
# https://gitlab.cern.ch/HiggsDNA-project/HiggsDNA/-/blob/master/higgs_dna/utils/dumping_utils.py
def dump_ak_array(
    akarr: ak.Array,
    fname: str,
    location: str,
    subdirs: Optional[List[str]] = None,
) -> None:
    """
    Dump an ak array to disk at location/'/'.join(subdirs)/fname.
    """
    subdirs = subdirs or []
    xrd_prefix = "root://"
    pfx_len = len(xrd_prefix)
    xrootd = False
    if xrd_prefix in location:
        try:
            import XRootD  # type: ignore
            import XRootD.client  # type: ignore

            xrootd = True
        except ImportError as err:
            raise ImportError(
                "Install XRootD python bindings with: conda install -c conda-forge xroot"
            ) from err
    local_file = _local_tmp_file(fname)
    merged_subdirs = "/".join(subdirs) if xrootd else os.path.sep.join(subdirs)
    destination = (
        location + merged_subdirs + f"/{fname}"
        if xrootd
        else os.path.join(location, os.path.join(merged_subdirs, fname))
    )
    try:
        ak.to_parquet(ak.fill_none(akarr, [], axis=0), local_file)
        if xrootd:
            copyproc = XRootD.client.CopyProcess()
            copyproc.add_job(local_file, destination, force=True)
            copyproc.prepare()
            status, response = copyproc.run()
            if status.status != 0:
                raise Exception(status.message)
            del copyproc
        else:
            dirname = os.path.dirname(destination)
            pathlib.Path(dirname).mkdir(parents=True, exist_ok=True)
            shutil.copy(local_file, destination)
            assert os.path.isfile(destination)
    finally:
        # always remove the temporary file, also if the write or copy failed
        pathlib.Path(local_file).unlink(missing_ok=True)


def dump_parquet(
    events,
    weights_container,
    variables_map,
    workflow,
    year,
    category,
    output_location,
    shift,
):
    is_mc = hasattr(events, "genWeight")
    dataset = events.metadata["dataset"]

    if shift is None:
        # nominal: full weight set (nominal + per-syst Up/Down columns)
        if is_mc:
            variations = ["nominal", *weights_container.variations]
            for variation in variations:
                if variation == "nominal":
                    variables_map[f"weight_nominal"] = weights_container.weight()
                    for partial_weight in weights_container.weightStatistics:
                        variables_map[f"weight_{partial_weight}"] = (
                            weights_container.partial_weight(include=[partial_weight])
                        )
                else:
                    variables_map[f"weight_{variation}"] = weights_container.weight(
                        modifier=variation
                    )
        subdirs = [workflow, year, dataset, category]
    else:
        # object shift: kinematics already reflect the shift; only the nominal
        # weight is needed (weight-systematics are not crossed with object shifts).
        # Output goes to its own <shift> subdir so the MVA/combine path can read
        # each variation independently.
        if is_mc:
            variables_map["weight_nominal"] = weights_container.weight()
        subdirs = [workflow, year, dataset, category, shift]

    # Self-normalising metadata: per-shard sumw (genWeight unchanged by object
    # shifts) + xsec/era from the dataset config. merge_parquets aggregates sumw
    # across shards. Lets downstream compute lumi*xsec/sumw without a sidecar.
    extra_metadata = None
    if is_mc:
        dataset_info = get_dataset_config(year).get(dataset, {})
        extra_metadata = {
            "sumw": str(float(ak.sum(events.genWeight))),
            "xsec": str(dataset_info.get("xsec", "")),
            "era": str(dataset_info.get("era", "")),
        }
    fname = (
        events.attrs["@events_factory"]._partition_key.replace("/", "_") + ".parquet"
    )
    dump_pa_table(
        variables_map, fname, output_location, subdirs, extra_metadata=extra_metadata
    )
