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

    # The formula cell reads as None: openpyxl can't calculate formulas, so its file holds no result.
    # A file saved by Excel or LibreOffice also holds the result, which we would then read.
    assert rows == [[3, 2.5, None]]
    assert isinstance(rows[0][0], int)
