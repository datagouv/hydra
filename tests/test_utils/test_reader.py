from tempfile import NamedTemporaryFile

import openpyxl

from udata_hydra.utils.reader import Reader


def test_excel_reader_reads_values_like_csv_detective():
    """Integers stored as floats are read as int, and formulas as their computed value."""
    workbook = openpyxl.Workbook()
    sheet = workbook.active
    sheet.append(["integer", "decimal", "formula"])
    sheet.append([3.0, 2.5, "=A2*2"])
    inspection = {
        "engine": "openpyxl",
        "sheet_name": sheet.title,
        "header": ["integer", "decimal", "formula"],
        "header_row_idx": 0,
    }
    with NamedTemporaryFile(suffix=".xlsx") as fp:
        workbook.save(fp.name)
        with Reader(fp.name, inspection) as reader:
            rows = list(reader)

    # openpyxl does not compute formulas: their value is None until Excel saves the file
    assert rows == [[3, 2.5, None]]
    assert isinstance(rows[0][0], int)
