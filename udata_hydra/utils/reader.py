import csv as stdcsv
from io import BytesIO
from pathlib import Path
from typing import Generator

import openpyxl
import xlrd
from csv_detective.parsing.excel import parse_excel


def generate_dialect(inspection: dict) -> stdcsv.Dialect:
    class CustomDialect(stdcsv.unix_dialect):
        # TODO: it would be nice to have more info from csvdetective to feed the dialect
        # in the meantime we might want to sniff the file a bit
        delimiter = inspection["separator"]

    return CustomDialect()


def _excel_value(value):
    # Excel stores every number as a float: give integers back as int, like pandas does in
    # csv-detective, otherwise a column it detected as int could not be cast
    if isinstance(value, float) and value.is_integer():
        return int(value)
    return value


class Reader:
    def __init__(self, file_path: Path | str, inspection: dict):
        self.file_path = file_path if isinstance(file_path, str) else file_path.as_posix()
        self.inspection = inspection
        self.nb_skip = self.inspection["header_row_idx"]
        self.mapping = {
            "openpyxl": "iter_rows",
            "xlrd": "get_rows",
        }
        self.nb_columns = len(self.inspection["header"])
        self.reader = None

    def __enter__(self):
        if self.inspection.get("engine") == "openpyxl":
            with open(self.file_path, "rb") as f:
                content = BytesIO(f.read())
            # read the values computed by the formulas, like pandas in csv-detective
            self.file = openpyxl.load_workbook(content, data_only=True)
            self.sheet = self.file[self.inspection["sheet_name"]]
            self.reader = self._excel_reader()

        elif self.inspection.get("engine") == "xlrd":
            self.file = xlrd.open_workbook(self.file_path)
            self.sheet = self.file[self.inspection["sheet_name"]]
            self.reader = self._excel_reader()

        elif self.inspection.get("engine") == "odf":
            # there is no row iterator for ods files: the whole sheet is loaded, by the function
            # csv-detective inspects it with, so that the values are the ones it typed
            self.file = None
            table, *_ = parse_excel(
                self.file_path, engine="odf", sheet_name=self.inspection["sheet_name"]
            )
            self.reader = self._dataframe_reader(table)

        else:
            self.file = open(self.file_path, encoding=self.inspection["encoding"])
            self.reader = stdcsv.reader(
                self._skip_rows(), dialect=generate_dialect(self.inspection)
            )
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        if self.file is not None and hasattr(self.file, "close"):
            self.file.close()

    def _skip_rows(self):
        # skipping header
        for _ in range(self.nb_skip + 1):
            next(self.file)
        return self.file

    def _excel_reader(self) -> Generator:
        _method = getattr(self.sheet, self.mapping[self.inspection["engine"]])
        for idx, row in enumerate(_method()):
            # skipping header
            if idx <= self.nb_skip:
                continue
            yield [_excel_value(c.value) for c in row]

    @staticmethod
    def _dataframe_reader(table) -> Generator:
        for row in table.itertuples(index=False, name=None):
            # everything is read as str, except for the empty cells which are NaN
            yield [value if isinstance(value, str) else None for value in row]

    def __iter__(self):
        return self.reader
