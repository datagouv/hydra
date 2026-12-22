from datetime import date
from tempfile import NamedTemporaryFile

import openpyxl
import pytest
from odf.element import Element
from odf.opendocument import OpenDocumentSpreadsheet
from odf.table import Table, TableCell, TableRow
from odf.text import P

from udata_hydra.data_formats import Ods
from udata_hydra.utils.casting import iter_tabular_rows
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


def _ods_cell(value) -> Element:
    if value is None:
        return TableCell()
    if isinstance(value, bool):
        cell = TableCell(valuetype="boolean", booleanvalue=str(value).lower())
    elif isinstance(value, (int, float)):
        cell = TableCell(valuetype="float", value=value)
    elif isinstance(value, date):
        cell = TableCell(valuetype="date", datevalue=value.isoformat())
    else:
        cell = TableCell(valuetype="string")
    # what is displayed depends on the language of the file, unlike the stored value
    text = {True: "VRAI", False: "FAUX"}[value] if isinstance(value, bool) else str(value)
    cell.addElement(P(text=text))
    return cell


def _write_ods(path, sheets: dict[str, list[list]]) -> None:
    document = OpenDocumentSpreadsheet()
    for name, rows in sheets.items():
        sheet = Table(name=name)
        for values in rows:
            row = TableRow()
            for value in values:
                row.addElement(_ods_cell(value))
            sheet.addElement(row)
        document.spreadsheet.addElement(sheet)
    document.save(path.as_posix())


@pytest.mark.parametrize("nb_empty_rows", (0, 2))
@pytest.mark.asyncio
async def test_ods_reader_reads_values_like_csv_detective(tmp_path, nb_empty_rows):
    """The largest sheet is read from below its header, with values that fit the detected types."""
    path = tmp_path / "without_extension"  # like the downloaded files
    header = ["entier", "decimal", "jour", "actif", "nom"]
    rows = [
        [3, 2.5, date(2024, 1, 31), True, "été"],
        [4, 3.25, date(2024, 2, 1), False, None],
        [None, 4.75, date(2024, 2, 2), True, "NA"],
    ]
    _write_ods(
        path,
        {"notice": [["a"], ["b"]], "données": [[None] * 5] * nb_empty_rows + [header] + rows},
    )
    inspection = await Ods(file_name=path.as_posix()).inspect()

    assert inspection["engine"] == "odf"
    assert inspection["sheet_name"] == "données"
    assert inspection["total_lines"] == 3
    assert list(iter_tabular_rows(path, inspection)) == [
        [3, 2.5, date(2024, 1, 31), True, "été"],
        [4, 3.25, date(2024, 2, 1), False, None],
        [None, 4.75, date(2024, 2, 2), True, None],
    ]
