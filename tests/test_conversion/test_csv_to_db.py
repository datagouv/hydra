import hashlib
import json
import os
from datetime import date, datetime, timedelta, timezone
from tempfile import NamedTemporaryFile

import pytest

from tests.conftest import RESOURCE_ID
from udata_hydra import config
from udata_hydra.data_formats import Csv
from udata_hydra.db import parsing_table_name
from udata_hydra.utils import ParseException, storage_path

pytestmark = pytest.mark.asyncio


@pytest.mark.parametrize(
    "line_expected",
    (
        # (int, float, string, bool), (__id, int, float, string, bool)
        ("1,1020.20,test,true", (1, 1, 1020.2, "test", True), ","),
        ('2,"1020,20",test,false', (1, 2, 1020.2, "test", False), ","),
        ("1;1020.20;test;true", (1, 1, 1020.2, "test", True), ";"),
        ("2;1020,20;test;false", (1, 2, 1020.2, "test", False), ";"),
        ("2.0;1020,20;test;false", (1, 2, 1020.2, "test", False), ";"),
        ("2.0|1020,20|test|false", (1, 2, 1020.2, "test", False), "|"),
    ),
)
async def test_csv_to_db_simple_type_casting(
    db, line_expected, clean_db, fake_check, insert_fake_resource
):
    await insert_fake_resource()
    check = await fake_check()
    line, expected, separator = line_expected
    header = separator.join(["int", "float", "string", "bool"])
    with NamedTemporaryFile(dir=storage_path("")) as fp:
        fp.write(f"{header}\n{line}".encode("utf-8"))
        fp.seek(0)
        file = Csv(file_name=os.path.basename(fp.name), resource_id=RESOURCE_ID)
        inspection = await file.inspect()
        assert inspection["separator"] == separator
        table = await file.to_db(check=check)
    res = list(await db.fetch(f'SELECT * FROM "{table.table_name}"'))
    assert len(res) == 1
    cols = ["__id", "int", "float", "string", "bool"]
    assert dict(res[0]) == {k: v for k, v in zip(cols, expected)}


@pytest.mark.parametrize(
    "line_expected",
    (
        # (json, date, datetime, aware_datetime), (__id, json, date, datetime, aware_datetime)
        (
            '{"a": 1};31 décembre 2022;2022-31-12 12:00:00.92;2030-06-22 00:00:00.0028+02:00',
            (
                1,
                json.dumps({"a": 1}),
                date(2022, 12, 31),
                datetime(2022, 12, 31, 12, 0, 0, 920000),
                datetime(2030, 6, 22, 0, 0, 0, 2800, tzinfo=timezone(timedelta(seconds=7200))),
            ),
        ),
        (
            '[{"a": 1, "b": 2}];31st december 2022;12/31/2022 12:00:00;1996/06/22 10:20:10 GMT',
            (
                1,
                json.dumps([{"a": 1, "b": 2}]),
                date(2022, 12, 31),
                datetime(2022, 12, 31, 12, 0, 0),
                datetime(1996, 6, 22, 10, 20, 10, tzinfo=timezone.utc),
            ),
        ),
    ),
)
async def test_csv_to_db_complex_type_casting(
    db, line_expected, clean_db, fake_check, insert_fake_resource
):
    await insert_fake_resource()
    check = await fake_check()
    line, expected = line_expected
    with NamedTemporaryFile(dir=storage_path("")) as fp:
        fp.write(f"json;date;datetime;aware_datetime\n{line}".encode("utf-8"))
        fp.seek(0)
        file = Csv(file_name=os.path.basename(fp.name), resource_id=RESOURCE_ID)
        await file.inspect()
        table = await file.to_db(check=check)
    res = list(await db.fetch(f'SELECT * FROM "{table.table_name}"'))
    assert len(res) == 1
    cols = ["__id", "json", "date", "datetime", "aware_datetime"]
    assert dict(res[0]) == {k: v for k, v in zip(cols, expected)}


@pytest.mark.parametrize(
    "values_expected",
    (
        # a value no other value of the column disambiguates is read day-first
        (["05/03/2022"], [date(2022, 3, 5)]),
        # a single day-only value settles the format of the whole column...
        (["03/04/2022", "25/04/2022"], [date(2022, 4, 3), date(2022, 4, 25)]),
        # ...and the same value is read the other way around in a month-first column
        (["03/04/2022", "04/25/2022"], [date(2022, 3, 4), date(2022, 4, 25)]),
        # the same disambiguation happens in a year-first column, where the ambiguous
        # value would otherwise be read as year-month-day
        (["2022/03/05", "2022/25/04"], [date(2022, 5, 3), date(2022, 4, 25)]),
    ),
)
async def test_csv_to_db_ambiguous_date_column(
    db, values_expected, clean_db, fake_check, insert_fake_resource
):
    await insert_fake_resource()
    check = await fake_check()
    values, expected = values_expected
    rows = "\n".join(f"{index};{value}" for index, value in enumerate(values, start=1))
    with NamedTemporaryFile() as fp:
        fp.write(f"int;date\n{rows}".encode("utf-8"))
        fp.seek(0)
        file = Csv(file_name=os.path.basename(fp.name), resource_id=RESOURCE_ID)
        await file.inspect()
        table = await file.to_db(check=check)
    res = await db.fetch(f'SELECT date FROM "{table.table_name}" ORDER BY __id')
    assert [row["date"] for row in res] == expected


async def test_basic_sql_injection(db, clean_db, fake_check, insert_fake_resource):
    await insert_fake_resource()
    check = await fake_check()
    # tries to execute
    # CREATE TABLE table_name("int" integer, "col_name" text);DROP TABLE toto;--)
    injection = 'col_name" text);DROP TABLE toto;--'
    with NamedTemporaryFile(dir=storage_path("")) as fp:
        # we enough columns so that the ";" is not considered as separator by csv-detective
        fp.write(f"int,{injection},col1,col2\n1,test,2,3".encode("utf-8"))
        fp.seek(0)
        file = Csv(file_name=os.path.basename(fp.name), resource_id=RESOURCE_ID)
        await file.inspect()
        table = await file.to_db(check=check)
    res = await db.fetchrow(f'SELECT * FROM "{table.table_name}"')
    assert res[injection] == "test"


async def test_percentage_column(db, clean_db, fake_check, insert_fake_resource):
    await insert_fake_resource()
    check = await fake_check()
    with NamedTemporaryFile(dir=storage_path("")) as fp:
        fp.write("int,% mon pourcent\n1,test".encode("utf-8"))
        fp.seek(0)
        file = Csv(file_name=os.path.basename(fp.name), resource_id=RESOURCE_ID)
        await file.inspect()
        table = await file.to_db(check=check)
    res = await db.fetchrow(f'SELECT * FROM "{table.table_name}"')
    assert res["% mon pourcent"] == "test"


async def test_reserved_column_name(db, clean_db, fake_check, insert_fake_resource):
    await insert_fake_resource()
    check = await fake_check()
    with NamedTemporaryFile(dir=storage_path("")) as fp:
        fp.write("int,xmin\n1,test".encode("utf-8"))
        fp.seek(0)
        file = Csv(file_name=os.path.basename(fp.name), resource_id=RESOURCE_ID)
        await file.inspect()
        table = await file.to_db(check=check)
    res = await db.fetchrow(f'SELECT * FROM "{table.table_name}"')
    assert res["xmin__hydra_renamed"] == "test"


@pytest.mark.parametrize("debug_insert", [False, True])
async def test_csv_to_db_indexes_renamed(
    db, clean_db, fake_check, insert_fake_resource, debug_insert
):
    """Indexes created with shadow table names are renamed to the real table name."""
    await insert_fake_resource()
    check = await fake_check()
    table_name = parsing_table_name(check["url"])

    with NamedTemporaryFile(dir=storage_path("")) as fp:
        fp.write(b"name,score,category\nAlice,100,Science\nBob,90,Arts\n")
        fp.seek(0)
        file = Csv(file_name=os.path.basename(fp.name), resource_id=RESOURCE_ID)
        await file.inspect()
        table_indexes = {"name": "index", "category": "index"}
        table = await file.to_db(
            check=check, table_indexes=table_indexes, debug_insert=debug_insert
        )

    assert table.table_name == table_name

    rows = await db.fetch(
        "SELECT indexname FROM pg_indexes WHERE tablename = $1 AND schemaname = $2",
        table_name,
        config.DATABASE_SCHEMA,
    )
    index_names = [r["indexname"] for r in rows]

    assert not any(name.startswith(f"{table_name}_s") for name in index_names), (
        f"Index names still contain shadow suffix: {index_names}"
    )

    for col in ("name", "category"):
        expected = f"{table_name}_{hashlib.md5(col.encode('utf-8')).hexdigest()[:8]}_idx"
        assert expected in index_names, f"Expected index {expected} not found in {index_names}"

    res = list(await db.fetch(f'SELECT * FROM "{table_name}" ORDER BY name'))
    assert len(res) == 2
    assert res[0]["name"] == "Alice"
    assert res[1]["name"] == "Bob"


async def test_csv_to_db_transaction_rollback_on_create_failure(
    db, clean_db, fake_check, mocker, insert_fake_resource
):
    """When CREATE TABLE fails on the shadow table, the real table is untouched."""
    await insert_fake_resource()
    check = await fake_check()
    table_name = parsing_table_name(check["url"])

    # Simulate a previous successful import
    await db.execute(f'CREATE TABLE "{table_name}" (__id SERIAL PRIMARY KEY, val text)')
    await db.execute(f"INSERT INTO \"{table_name}\" (val) VALUES ('original-data')")

    # Make CREATE fail so the real table is never touched
    mocker.patch(
        "udata_hydra.data_formats.csv_like.to_db.compute_create_table_query",
        return_value="NOT A VALID SQL STATEMENT",
    )

    with NamedTemporaryFile(dir=storage_path("")) as fp:
        fp.write(b"val\nnew-data")
        fp.seek(0)
        file = Csv(file_name=os.path.basename(fp.name), resource_id=RESOURCE_ID)
        await file.inspect()
        with pytest.raises(ParseException) as exc:
            await file.to_db(check=check)

        assert exc.value.step == "create_table_query"

    # Old table and data must survive
    res = await db.fetch(f'SELECT * FROM "{table_name}"')
    assert len(res) == 1
    assert res[0]["val"] == "original-data"

    await db.execute(f'DROP TABLE IF EXISTS "{table_name}"')


async def test_csv_to_db_transaction_rollback_on_copy_failure(
    db, clean_db, fake_check, mocker, insert_fake_resource
):
    """When copy_records_to_table fails, the shadow table is dropped and the real table is untouched."""
    await insert_fake_resource()
    check = await fake_check()
    table_name = parsing_table_name(check["url"])

    # Simulate a previous successful import
    await db.execute(f'CREATE TABLE "{table_name}" (__id SERIAL PRIMARY KEY, val text)')
    await db.execute(f"INSERT INTO \"{table_name}\" (val) VALUES ('original-data')")

    # Make iter_tabular_rows return a generator that raises on iteration
    def make_failing_iter(*args, **kwargs):
        def _gen():
            raise RuntimeError("simulated copy failure")
            yield  # never reached

        return _gen()

    mocker.patch(
        "udata_hydra.data_formats.csv_like.to_db.iter_tabular_rows",
        make_failing_iter,
    )

    with NamedTemporaryFile(dir=storage_path("")) as fp:
        fp.write(b"val\nnew-data")
        fp.seek(0)
        file = Csv(file_name=os.path.basename(fp.name), resource_id=RESOURCE_ID)
        await file.inspect()
        with pytest.raises(ParseException) as exc:
            await file.to_db(check=check)

        assert exc.value.step == "copy_records_to_table"

    # Old table and data must survive
    res = await db.fetch(f'SELECT * FROM "{table_name}"')
    assert len(res) == 1
    assert res[0]["val"] == "original-data"

    await db.execute(f'DROP TABLE IF EXISTS "{table_name}"')


async def test_csv_to_db_transaction_rollback_on_swap_failure(
    db, clean_db, fake_check, insert_fake_resource
):
    """When the swap fails, the real table is untouched and the shadow table is dropped."""
    await insert_fake_resource()
    check = await fake_check()
    table_name = parsing_table_name(check["url"])

    # Simulate a previous successful import
    await db.execute(f'CREATE TABLE "{table_name}" (__id SERIAL PRIMARY KEY, val text)')
    await db.execute(f"INSERT INTO \"{table_name}\" (val) VALUES ('original-data')")
    # A view depending on the real table makes its DROP (without CASCADE) fail during the swap
    await db.execute(f'CREATE VIEW "{table_name}_view" AS SELECT * FROM "{table_name}"')

    with NamedTemporaryFile(dir=storage_path("")) as fp:
        fp.write(b"val\nnew-data")
        fp.seek(0)
        file = Csv(file_name=os.path.basename(fp.name), resource_id=RESOURCE_ID)
        await file.inspect()
        with pytest.raises(ParseException) as exc:
            await file.to_db(check=check)

        assert exc.value.step == "swap_tables"

    # Old table and data must survive
    res = await db.fetch(f'SELECT * FROM "{table_name}"')
    assert len(res) == 1
    assert res[0]["val"] == "original-data"

    # The shadow table must have been dropped
    shadow_tables = await db.fetch(
        "SELECT tablename FROM pg_tables WHERE schemaname = $1 AND tablename LIKE $2",
        config.DATABASE_SCHEMA,
        f"{table_name}_s%",
    )
    assert shadow_tables == []

    await db.execute(f'DROP VIEW IF EXISTS "{table_name}_view"')
    await db.execute(f'DROP TABLE IF EXISTS "{table_name}"')
