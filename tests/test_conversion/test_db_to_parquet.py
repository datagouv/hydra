import json
from datetime import datetime, timezone
from io import BytesIO
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from udata_hydra.analysis.helpers import get_python_type
from udata_hydra.conversion.schema import PYTHON_TYPE_TO_PA
from udata_hydra.data_formats import CsvLike, Parquet
from udata_hydra.data_formats.table.to_parquet import DEFAULT_PARQUET_FILENAME
from udata_hydra.db import quote_ident
from udata_hydra.utils.casting import iter_tabular_rows

pytestmark = pytest.mark.asyncio


def _reference_table_from_csv(file_path: Path, inspection: dict) -> pa.Table:
    """Build an Arrow table from a tabular file for assertions against ``db_to_parquet`` output.

    Uses ``iter_tabular_rows`` (``cast_json=False``) and ``PYTHON_TYPE_TO_PA`` for schema alignment.
    """
    rows = list(iter_tabular_rows(file_path, inspection, cast_json=False))
    columns = inspection["columns"]
    return pa.Table.from_pylist(
        [{c: v for c, v in zip(columns, values)} for values in rows],
        schema=pa.schema(
            [pa.field(c, PYTHON_TYPE_TO_PA[get_python_type(columns[c])]) for c in columns]
        ),
    )


@pytest.mark.parametrize(
    "file_and_count",
    (
        ("catalog.csv", 2),
        ("catalog.xls", 2),
        ("catalog.xlsx", 2),
    ),
)
async def test_reference_table_from_csv(file_and_count):
    """Catalog fixtures: typed Arrow table row count and Parquet serialization for CSV / XLS / XLSX."""
    filename, expected_count = file_and_count
    file = CsvLike(file_name=f"tests/data/{filename}")
    inspection = await file.inspect()

    table = _reference_table_from_csv(file.path, inspection)
    assert table.num_rows == expected_count

    fake_file = BytesIO()
    pq.write_table(table, fake_file)


async def test_db_to_parquet(clean_db, fake_check, mocker):
    mocker.patch("udata_hydra.config.DB_TO_PARQUET", True)
    check = await fake_check()
    file = CsvLike(file_name="tests/data/catalog.csv")
    inspection = await file.inspect()

    table = await file.to_db(check=check)
    parquet = await table.to_parquet()
    assert parquet is not None
    table_from_db = pq.ParquetFile(parquet.path).read()

    table_from_csv = _reference_table_from_csv(file.path, inspection)

    assert table_from_db.num_rows == table_from_csv.num_rows
    assert table_from_db.to_pydict() == table_from_csv.to_pydict()
    assert table_from_db.schema == table_from_csv.schema
    parquet.path.unlink()


async def test_db_to_parquet_with_renamed_columns(clean_db, fake_check, mocker, tmp_path):
    """The exported Parquet keeps the source column names, even when PG renamed them."""
    mocker.patch("udata_hydra.config.DB_TO_PARQUET", True)
    long_col = "Nombre de logements sociaux conventionnés livrés au cours de l'année 2023"
    csv = tmp_path / "renamed.csv"
    csv.write_text(f"xmin,{long_col}\n1,test", encoding="utf-8")
    check = await fake_check()
    file = CsvLike(file_name=str(csv))
    await file.inspect()
    table = await file.to_db(check=check)
    parquet = await table.to_parquet()

    assert parquet is not None
    exported = pq.ParquetFile(parquet.path).read()
    assert exported.column_names == ["xmin", long_col]
    assert exported.to_pydict()[long_col] == ["test"]
    parquet.path.unlink()


async def test_db_to_parquet_keeps_the_time_of_datetimes(clean_db, fake_check, mocker, tmp_path):
    """Readers of the parquet (api-tabular on DuckDB) serve the same values as the table, aware
    datetimes in UTC like timestamptz."""
    csv = tmp_path / "datetimes.csv"
    csv.write_text(
        "naive,aware\n"
        "2024-03-05 14:30:00,2024-03-05T14:30:00+01:00\n"
        "2024-03-06 08:00:00,2024-03-06T08:00:00+01:00\n"
    )
    mocker.patch("udata_hydra.config.DB_TO_PARQUET", True)
    check = await fake_check()
    file = CsvLike(file_name=str(csv))
    inspection = await file.inspect()
    assert {name: get_python_type(column) for name, column in inspection["columns"].items()} == {
        "naive": "datetime",
        "aware": "datetime_aware",
    }
    table = await file.to_db(check=check)
    parquet = await table.to_parquet()
    assert parquet is not None

    exported = pq.read_table(parquet.path)
    # the values alone don't pin the type: aware datetimes compare by instant whatever their zone
    assert exported.schema == pa.schema(
        [("naive", pa.timestamp("us")), ("aware", pa.timestamp("us", tz="UTC"))]
    )
    assert exported.column("naive").to_pylist() == [
        datetime(2024, 3, 5, 14, 30),
        datetime(2024, 3, 6, 8, 0),
    ]
    assert exported.column("aware").to_pylist() == [
        datetime(2024, 3, 5, 13, 30, tzinfo=timezone.utc),
        datetime(2024, 3, 6, 7, 0, tzinfo=timezone.utc),
    ]
    parquet.path.unlink()


async def test_db_to_parquet_keeps_the_rows_in_the_order_of_the_file(
    clean_db, fake_check, db, mocker, tmp_path
):
    """Readers of the parquet (api-tabular on DuckDB) number the rows by their position in the
    file, which must give back the __id of the table: the rank of the row in the source file."""
    csv = tmp_path / "rows.csv"
    csv.write_text("val\n" + "".join(f"row{i}\n" for i in range(1, 6)))
    mocker.patch("udata_hydra.config.DB_TO_PARQUET", True)
    check = await fake_check()
    file = CsvLike(file_name=str(csv))
    await file.inspect()
    table = await file.to_db(check=check)
    # an updated row is written anew at the end of the table, where a scan without ORDER BY
    # reads it last
    await db.execute(f'UPDATE {quote_ident(table.table_name)} SET val = val WHERE "__id" = 1')

    parquet = await table.to_parquet()
    assert parquet is not None

    assert pq.read_table(parquet.path).column("val").to_pylist() == [f"row{i}" for i in range(1, 6)]
    parquet.path.unlink()


async def test_db_to_parquet_embeds_latest_tables_index_entry(clean_db, fake_check, db, mocker):
    """The parquet carries the csv-detective inspection and ingestion date of the latest
    `tables_index` entry of its table, so that a reader of the file alone (api-tabular on DuckDB)
    can serve the same profile. A previous ingestion of the same url leaves a stale entry."""
    mocker.patch("udata_hydra.config.DB_TO_PARQUET", True)
    check = await fake_check()
    file = CsvLike(file_name="tests/data/catalog.csv")
    await file.inspect()
    await file.to_db(check=check)
    table = await file.to_db(check=check)

    parquet = await table.to_parquet()
    assert parquet is not None

    metadata = pq.read_schema(parquet.path).metadata
    entries = await db.fetch(
        "SELECT csv_detective, created_at FROM tables_index "
        "WHERE parsing_table = $1 ORDER BY created_at DESC",
        table.table_name,
    )
    assert len(entries) == 2
    latest = entries[0]
    embedded = json.loads(metadata[b"csv_detective"])
    assert embedded == json.loads(latest["csv_detective"])
    assert embedded["profile"].keys() == file.inspection["columns"].keys()
    assert datetime.fromisoformat(metadata[b"created_at"].decode()) == latest["created_at"]
    assert metadata[b"created_at"].decode().endswith("Z")
    parquet.path.unlink()


@pytest.mark.parametrize("db_to_parquet_flag", (False, True))
async def test_export_db_to_parquet(fake_check, mocker, db_to_parquet_flag, clean_db):
    csv_file = CsvLike(file_name="tests/data/catalog.csv")
    check = await fake_check()
    mocker.patch("udata_hydra.config.DB_TO_PARQUET", db_to_parquet_flag)

    async def run_export() -> Parquet | None:
        await csv_file.inspect()
        table = await csv_file.to_db(check=check)
        return await table.to_parquet()

    if not db_to_parquet_flag:
        with patch("udata_hydra.data_formats.table.to_parquet.db_to_parquet") as conversion:
            assert await run_export() is None
            conversion.assert_not_called()
            assert not Path(DEFAULT_PARQUET_FILENAME).exists()
    else:
        parquet = await run_export()
        assert isinstance(parquet, Parquet)
        parquet.path.unlink()


async def test_quote_ident_escapes_double_quotes():
    """quote_ident must double embedded double quotes so a hostile column name
    cannot break out of the identifier position in a generated SELECT."""
    assert quote_ident('foo"bar') == '"foo""bar"'
    assert quote_ident('odd"name()') == '"odd""name()"'
    assert quote_ident("plain") == '"plain"'


async def test_db_to_parquet_escapes_quoted_column_name(clean_db, fake_check, mocker, tmp_path):
    """A column name containing a double quote must be exported safely, i.e. the
    quoting must hold so the name is treated as a literal identifier, not SQL."""
    csv = tmp_path / "hostile.csv"
    csv.write_text('"a""odd""name()",val\n1,row1\n2,row2\n')
    mocker.patch("udata_hydra.config.DB_TO_PARQUET", True)
    check = await fake_check()
    file = CsvLike(file_name=str(csv))
    await file.inspect()
    table = await file.to_db(check=check)
    parquet = await table.to_parquet()
    assert parquet is not None
    assert parquet.path.exists()
    parquet.path.unlink()
