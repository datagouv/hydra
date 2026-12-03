import json
import logging

import pytest
from asyncpg import Record

from tests.conftest import RESOURCE_EXCEPTION_ID, RESOURCE_TABLE_INDEXES
from udata_hydra.analysis.helpers import download_from_check
from udata_hydra.data_formats import Csv
from udata_hydra.db import parsing_table_name
from udata_hydra.db.resource_index import ResourceIndex
from udata_hydra.db.resource_job_status import ResourceJobStatus
from udata_hydra.utils.db import get_columns_with_indexes

pytestmark = pytest.mark.asyncio


log = logging.getLogger("udata-hydra")


async def test_exception_analysis(
    setup_catalog_with_resource_exception, rmock, db, fake_check, produce_mock, mocker
):
    """
    Tests that exception resources (files that are too large to be normally processed) are indeed processed,
    with the indexes declared on them.
    """
    # Change config to accept large files
    mocker.patch("udata_hydra.config.MAX_FILESIZE_ALLOWED", 5000)
    await ResourceIndex.replace(RESOURCE_EXCEPTION_ID, RESOURCE_TABLE_INDEXES)

    # Create a previous fake check for the resource
    check = await fake_check(resource_id=RESOURCE_EXCEPTION_ID)
    filename, expected_count = ("20190618-annuaire-diagnostiqueurs.csv", 45522)
    url = check["url"]
    table_name = parsing_table_name(url)
    with open(f"tests/data/{filename}", "rb") as f:
        data = f.read()
    rmock.get(url, status=200, body=data)

    # Check resource status before analysis
    assert await ResourceJobStatus.for_resource(RESOURCE_EXCEPTION_ID) == {}

    # Analyse the CSV
    file = await download_from_check(check, Csv)
    await file.analyse(check=check)

    # Check resource status after analysis
    assert await ResourceJobStatus.for_resource(RESOURCE_EXCEPTION_ID) == {}

    # Check the table has been created in CSV DB, with the expected number of rows, and get the columns
    row: Record = await db.fetchrow(f'SELECT *, count(*) over () AS count FROM "{table_name}"')
    assert row["count"] == expected_count

    # Check the declared indexes have been created for the table, next to the primary key
    indexes: list[Record] = await get_columns_with_indexes(table_name)
    assert {idx["table_name"] for idx in indexes} == {table_name}
    assert {idx["column_name"] for idx in indexes} == {"__id", *RESOURCE_TABLE_INDEXES}

    # Check the profile has been saved in the tables_index
    profile = await db.fetchrow(
        "SELECT csv_detective FROM tables_index WHERE resource_id = $1", check["resource_id"]
    )
    profile = json.loads(profile["csv_detective"])
    for attr in ("header", "columns", "formats", "profile"):
        assert profile[attr]
    assert profile["total_lines"] == expected_count
    # every column name of that file fits in Postgres, so nothing was renamed
    assert profile["columns_mapping"] == {}
