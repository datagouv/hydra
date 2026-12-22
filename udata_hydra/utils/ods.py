from pandas.io.excel._odfreader import ODFReader

_get_cell_value = ODFReader._get_cell_value


def _get_cell_value_with_booleans(self, cell):
    """pandas tells a true boolean by its displayed text being "TRUE", so it reads the ones of a
    file written in another language ("VRAI" in French) as false. Use the stored value instead."""
    from odf.namespaces import OFFICENS

    if cell.attributes.get((OFFICENS, "value-type")) == "boolean":
        return cell.attributes.get((OFFICENS, "boolean-value")) == "true"
    return _get_cell_value(self, cell)


# patched in pandas itself, for csv-detective to detect and profile the right values too
ODFReader._get_cell_value = _get_cell_value_with_booleans  # ty: ignore[invalid-assignment]
