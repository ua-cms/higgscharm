import numpy as np
import awkward as ak


def _flat(array: ak.Array):
    """object-level (jagged) arrays are flattened, event-level arrays are kept"""
    return ak.flatten(array) if array.ndim == 2 else array


def get_valid_mask(variables_map, variables):
    """
    Boolean mask over the flattened entries that are not None in ANY of 'variables'.
    Missing values appear e.g. for a region's candidate in events of another region
    (best candidate is an option-type) and must be dropped from the variables AND the
    weights consistently, instead of being turned into NaN/True/garbage ints.
    """
    mask = None
    for variable in variables:
        valid = ak.to_numpy(~ak.is_none(_flat(variables_map[variable]), axis=0))
        mask = valid if mask is None else (mask & valid)
    return mask


def normalize(array: ak.Array, mask=None):
    array = _flat(array)
    if mask is not None:
        array = array[mask]
    return ak.fill_none(array, np.nan)


def get_flow_array(histogram, variable, variables_map, mask=None):
    histogram_edges = histogram.axes[variable].edges
    epsilon = (histogram_edges[-1] - histogram_edges[-2]) / 2
    hist_max_bin_edge = histogram_edges[-1] - epsilon
    hist_min_bin_edge = histogram_edges[0]

    return np.maximum(
        np.minimum(normalize(variables_map[variable], mask), hist_max_bin_edge),
        hist_min_bin_edge,
    )


def get_weight_array(variable, variables_map, weights, mask=None):
    variable_array = variables_map[variable]

    if variable_array.ndim == 2:
        weight_array = ak.broadcast_arrays(
            ak.Array(weights)[:, np.newaxis],
            variable_array,
        )[0]
        weight_array = ak.flatten(weight_array)
    else:
        weight_array = ak.Array(weights)

    if mask is not None:
        weight_array = weight_array[mask]
    return ak.to_numpy(ak.fill_none(weight_array, 0.0))


def get_variable_array(
    histogram,
    histogram_config,
    variable,
    variables_map,
    flow,
    mask=None,
):
    axis_type = histogram_config.axes[variable].type

    if axis_type in ["IntCategory", "Integer"]:
        variable_array = normalize(variables_map[variable], mask)
        variable_array = ak.to_numpy(variable_array).astype(int)

    elif axis_type == "Boolean":
        variable_array = normalize(variables_map[variable], mask)
        variable_array = ak.to_numpy(variable_array).astype(bool)

    elif flow:
        # Add underflow and overflow to the first and last bins.
        variable_array = get_flow_array(
            histogram=histogram,
            variable=variable,
            variables_map=variables_map,
            mask=mask,
        )

    else:
        variable_array = normalize(variables_map[variable], mask)

    return variable_array


def fill_histogram(
    histograms,
    histogram_config,
    variables_map,
    category,
    weights,
    variation,
    flow=True,
):
    if histogram_config.layout == "individual":
        for variable in histograms:
            mask = get_valid_mask(variables_map, [variable])
            variable_array = get_variable_array(
                histogram=histograms[variable],
                histogram_config=histogram_config,
                variable=variable,
                variables_map=variables_map,
                flow=flow,
                mask=mask,
            )

            fill_args = {variable: variable_array}

            if len(histogram_config.categories) > 1:
                fill_args["category"] = category

            if histogram_config.add_syst_axis:
                fill_args["variation"] = variation

            if histogram_config.add_weight:
                fill_args["weight"] = get_weight_array(
                    variable=variable,
                    variables_map=variables_map,
                    weights=weights,
                    mask=mask,
                )

            histograms[variable].fill(**fill_args)

    else:
        for key, variables in histogram_config.layout.items():
            # All variables in a histogram must have compatible
            # event/object-level structures.
            mask = get_valid_mask(variables_map, variables)
            fill_args = {}
            for variable in variables:
                fill_args[variable] = get_variable_array(
                    histogram=histograms[key],
                    histogram_config=histogram_config,
                    variable=variable,
                    variables_map=variables_map,
                    flow=flow,
                    mask=mask,
                )
            if len(histogram_config.categories) > 1:
                fill_args["category"] = category
            if histogram_config.add_syst_axis:
                fill_args["variation"] = variation
            if histogram_config.add_weight:
                fill_args["weight"] = get_weight_array(
                    variable=variables[0],
                    variables_map=variables_map,
                    weights=weights,
                    mask=mask,
                )
            histograms[key].fill(**fill_args)


def fill_histograms(
    histograms,
    histogram_config,
    variables_map,
    category,
    flow,
    is_mc,
    weights_container,
    shift,
):
    if shift is None:
        variations = ["nominal"]

        if is_mc:
            variations += list(weights_container.variations)

        for variation in variations:
            if variation == "nominal":
                region_weight = weights_container.weight()
            else:
                region_weight = weights_container.weight(modifier=variation)

            fill_histogram(
                histograms=histograms,
                histogram_config=histogram_config,
                variables_map=variables_map,
                weights=region_weight,
                variation=variation,
                category=category,
                flow=flow,
            )

    else:
        region_weight = weights_container.weight()
        fill_histogram(
            histograms=histograms,
            histogram_config=histogram_config,
            variables_map=variables_map,
            weights=region_weight,
            variation=shift,
            category=category,
            flow=flow,
        )
