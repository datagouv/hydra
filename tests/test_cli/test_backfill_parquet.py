import csv
import json
import uuid
from unittest.mock import AsyncMock, MagicMock

import nest_asyncio2 as nest_asyncio
import pytest

from tests.conftest import DATASET_ID
from udata_hydra import config
from udata_hydra.analysis.exports import export_parquet
from udata_hydra.cli.analysis import backfill_parquet_cli
from udata_hydra.db.resource import Resource
from udata_hydra.db.resource_exception import ResourceException
from udata_hydra.db.resource_job_status import ResourceJobStatus
from udata_hydra.utils import queue
from udata_hydra.utils.queue import enqueue as real_enqueue

pytestmark = pytest.mark.asyncio
nest_asyncio.apply()

BACKFILL_STATUS = "TO_BACKFILL_PARQUET"
PARQUET_URL = "https://example.org/file.parquet"


@pytest.fixture(autouse=True)
def db_to_parquet(mocker):
    mocker.patch("udata_hydra.config.DB_TO_PARQUET", True)


async def _backfill(**kwargs) -> dict:
    """Call the command with every option, typer defaults are not usable outside the CLI"""
    options = {"catalog_url": None, "catalog_file": None, "dry_run": False, "limit": None}
    return await backfill_parquet_cli(**{**options, **kwargs})


def _write_catalog(path, rows: list[dict]) -> str:
    """Write a minimal resources catalog, as exported by data.gouv.fr"""
    with open(path, "w", newline="") as fd:
        writer = csv.DictWriter(
            fd,
            fieldnames=["dataset.id", "dataset.archived", "id", "format", "extras"],
            delimiter=";",
            quoting=csv.QUOTE_ALL,
        )
        writer.writeheader()
        for row in rows:
            writer.writerow(
                {
                    "dataset.id": DATASET_ID,
                    "dataset.archived": row.get("archived", "False"),
                    "id": row["resource_id"],
                    "format": row.get("format", "csv"),
                    "extras": json.dumps(row["extras"]),
                }
            )
    return str(path)


def _extras(parsing_table: str | None, parquet_url: str | None = None, error: str | None = None):
    return {
        "analysis:parsing:parsing_table": parsing_table,
        "analysis:parsing:parquet_url": parquet_url,
        "analysis:parsing:error": error,
    }


async def _seed_parsed_resource(db, fake_check, url: str) -> dict:
    """A resource in catalog, its parsing check, its tables_index entry and its table"""
    resource_id = str(uuid.uuid4())
    await Resource.insert(
        dataset_id=DATASET_ID,
        resource_id=resource_id,
        url=url,
        type="main",
        format="csv",
        title="Backfill resource",
    )
    check = await fake_check(resource_id=resource_id, url=url, parsing_table=True)
    parsing_table = check["parsing_table"]
    await db.execute(
        "INSERT INTO tables_index(parsing_table, csv_detective, resource_id, dataset_id, url) "
        "VALUES($1, $2, $3, $4, $5)",
        parsing_table,
        json.dumps(
            {
                "total_lines": 4,
                "header": ["b", "a"],
                "columns": {
                    "a": {"python_type": "string", "format": "string"},
                    "b": {"python_type": "string", "format": "string"},
                },
            }
        ),
        resource_id,
        DATASET_ID,
        url,
    )
    # JSONB does not keep the key order of columns; the header array does.
    await db.execute(f'CREATE TABLE "{parsing_table}" (__id serial PRIMARY KEY, b text, a text)')
    await db.execute(f'INSERT INTO "{parsing_table}" (b, a) VALUES ($1, $2)', "x", "1")
    return check


async def _status(db, resource_id: str, job: str = "parquet") -> str | None:
    return await db.fetchval(
        "SELECT state FROM resource_job_status WHERE resource_id = $1 AND job = $2",
        resource_id,
        job,
    )


def _mock_export_outputs(mocker) -> AsyncMock:
    """Let the real export job run, without uploading to S3 nor notifying udata"""
    s3_client = MagicMock()
    s3_client.send_file.return_value = PARQUET_URL
    mocker.patch("udata_hydra.analysis.exports.context.s3_client", return_value=s3_client)
    return mocker.patch("udata_hydra.analysis.exports.helpers.notify_udata", new=AsyncMock())


async def _parquet_url(db, check_id: int) -> str | None:
    return await db.fetchval("SELECT parquet_url FROM checks WHERE id = $1", check_id)


async def test_backfill_parquet_enqueues_from_udata_extras(
    clean_db, db, fake_check, mocker, tmp_path
):
    """The parsing check is used even when a later crawl without parsing is the last check"""
    # the autouse patch_enqueue runs the job right away
    mock_enqueue = mocker.spy(queue, "enqueue")
    mock_notify = _mock_export_outputs(mocker)
    url = "https://example.com/eligible.csv"
    check = await _seed_parsed_resource(db, fake_check, url)
    resource_id = check["resource_id"]
    # a later crawl, content unchanged: no parsing_table on the last check
    await fake_check(resource_id=resource_id, url=url)
    catalog = _write_catalog(
        tmp_path / "catalog.csv",
        [{"resource_id": resource_id, "extras": _extras(check["parsing_table"])}],
    )

    summary = await _backfill(catalog_file=catalog, dry_run=True)
    assert summary["enqueued"] == 1
    assert summary["total_lines"] == 4
    mock_enqueue.assert_not_called()
    assert await _status(db, resource_id) is None

    summary = await _backfill(catalog_file=catalog, dry_run=False)
    assert summary["enqueued"] == 1
    assert summary["skipped"] == {}
    mock_enqueue.assert_called_once()
    assert mock_enqueue.call_args.args[0] is export_parquet
    assert mock_enqueue.call_args.kwargs["_priority"] == "low"
    assert mock_enqueue.call_args.kwargs["_exception"] is False
    assert mock_enqueue.call_args.kwargs["check"]["id"] == check["id"]
    table = mock_enqueue.call_args.kwargs["table"]
    assert table.table_name == check["parsing_table"]
    assert table.dataset_id == DATASET_ID
    assert list(table.inspection["columns"]) == ["b", "a"]
    # the export ran on the parsing check, notified udata and released the lock
    assert await _parquet_url(db, check["id"]) == PARQUET_URL
    mock_notify.assert_called_once()
    assert await _status(db, resource_id) is None

    # the next run has nothing left to export
    summary = await _backfill(catalog_file=catalog)
    assert summary["enqueued"] == 0
    mock_enqueue.assert_called_once()


async def test_backfill_parquet_gives_resource_exceptions_a_longer_timeout(
    clean_db, db, fake_check, mocker, tmp_path
):
    """Goes through the real queue.enqueue, which sets job_timeout from _exception"""
    # undo the autouse patch_enqueue, which runs the job instead of queueing it
    mocker.patch("udata_hydra.utils.queue.enqueue", real_enqueue)
    rq_queue = MagicMock()
    mocker.patch("udata_hydra.utils.queue.context.queue", return_value=rq_queue)
    check = await _seed_parsed_resource(db, fake_check, "https://example.com/large.csv")
    resource_id = check["resource_id"]
    await ResourceException.insert(resource_id=resource_id)
    catalog = _write_catalog(
        tmp_path / "catalog.csv",
        [{"resource_id": resource_id, "extras": _extras(check["parsing_table"])}],
    )

    await _backfill(catalog_file=catalog)

    rq_queue.enqueue.assert_called_once()
    assert rq_queue.enqueue.call_args.kwargs["job_timeout"] == (
        config.RQ_DEFAULT_TIMEOUT * config.EXCEPTION_TIMEOUT_MULTIPLIER
    )


async def test_backfill_parquet_enqueues_resource_in_backoff(
    clean_db, db, fake_check, mocker, tmp_path
):
    """BACKOFF only means the crawler waits for the domain, the export reads our own DB"""
    mock_enqueue = mocker.patch("udata_hydra.utils.queue.enqueue")
    check = await _seed_parsed_resource(db, fake_check, "https://example.com/backoff.csv")
    resource_id = check["resource_id"]
    await ResourceJobStatus.set(resource_id, "crawler", "BACKOFF")
    catalog = _write_catalog(
        tmp_path / "catalog.csv",
        [{"resource_id": resource_id, "extras": _extras(check["parsing_table"])}],
    )

    summary = await _backfill(catalog_file=catalog)

    assert summary["enqueued"] == 1
    mock_enqueue.assert_called_once()
    assert await _status(db, resource_id) == BACKFILL_STATUS
    # the crawler keeps waiting for the domain
    assert await _status(db, resource_id, job="crawler") == "BACKOFF"


@pytest.mark.parametrize(
    "row",
    [
        {"extras": _extras("table", parquet_url="https://example.org/file.parquet")},
        {"extras": _extras("table", error="Parsing failed")},
        {"extras": _extras(None)},
        {"extras": {}},
        {"extras": _extras("table"), "archived": "True"},
    ],
)
async def test_backfill_parquet_filters_on_catalog(clean_db, mocker, tmp_path, row):
    mock_enqueue = mocker.patch("udata_hydra.utils.queue.enqueue")
    catalog = _write_catalog(tmp_path / "catalog.csv", [{"resource_id": str(uuid.uuid4()), **row}])

    summary = await _backfill(catalog_file=catalog)

    assert summary["candidates"] == 0
    mock_enqueue.assert_not_called()


@pytest.mark.parametrize(
    "case",
    ["not_in_catalog", "busy", "table_mismatch", "no_matching_check"],
)
async def test_backfill_parquet_skips_on_local_state(
    clean_db, db, fake_check, mocker, tmp_path, case
):
    mock_enqueue = mocker.patch("udata_hydra.utils.queue.enqueue")
    check = await _seed_parsed_resource(db, fake_check, "https://example.com/skipped.csv")
    resource_id = check["resource_id"]
    parsing_table = check["parsing_table"]
    if case == "not_in_catalog":
        await db.execute("UPDATE catalog SET deleted = TRUE WHERE resource_id = $1", resource_id)
    elif case == "busy":
        await ResourceJobStatus.set(resource_id, "csv", "ANALYSING_CSV")
    elif case == "table_mismatch":
        parsing_table = "an_older_table"
    elif case == "no_matching_check":
        await db.execute("UPDATE checks SET parsing_table = NULL WHERE id = $1", check["id"])
    catalog = _write_catalog(
        tmp_path / "catalog.csv",
        [{"resource_id": resource_id, "extras": _extras(parsing_table)}],
    )

    summary = await _backfill(catalog_file=catalog)

    assert summary["enqueued"] == 0
    assert summary["skipped"] == {case: 1}
    mock_enqueue.assert_not_called()


async def test_backfill_parquet_renotifies_udata_when_exported_locally(
    clean_db, db, fake_check, mocker, tmp_path
):
    """Exported locally but udata has no parquet_url: notify udata again, no new export"""
    mock_enqueue = mocker.patch("udata_hydra.utils.queue.enqueue")
    mock_notify = mocker.patch("udata_hydra.cli.analysis.helpers.notify_udata", new=AsyncMock())
    check = await _seed_parsed_resource(db, fake_check, "https://example.com/exported.csv")
    await db.execute(
        "UPDATE checks SET parquet_url = 'https://example.org/file.parquet' WHERE id = $1",
        check["id"],
    )
    catalog = _write_catalog(
        tmp_path / "catalog.csv",
        [{"resource_id": check["resource_id"], "extras": _extras(check["parsing_table"])}],
    )

    summary = await _backfill(catalog_file=catalog, dry_run=True)
    assert summary["renotified"] == 1
    mock_notify.assert_not_called()

    summary = await _backfill(catalog_file=catalog)
    assert summary["renotified"] == 1
    assert summary["enqueued"] == 0
    assert summary["skipped"] == {}
    mock_notify.assert_called_once()
    assert mock_notify.call_args.args[1]["parquet_url"] == "https://example.org/file.parquet"
    mock_enqueue.assert_not_called()


async def test_backfill_parquet_limit_follows_resource_id_order(
    clean_db, db, fake_check, mocker, tmp_path
):
    _mock_export_outputs(mocker)
    checks = [
        await _seed_parsed_resource(db, fake_check, f"https://example.com/{i}.csv")
        for i in range(2)
    ]
    first, second = sorted(checks, key=lambda c: c["resource_id"])
    catalog = _write_catalog(
        tmp_path / "catalog.csv",
        [
            {"resource_id": c["resource_id"], "extras": _extras(c["parsing_table"])}
            for c in reversed(sorted(checks, key=lambda c: c["resource_id"]))
        ],
    )

    summary = await _backfill(catalog_file=catalog, limit=1)

    assert summary["enqueued"] == 1
    assert await _parquet_url(db, first["id"]) == PARQUET_URL
    assert await _parquet_url(db, second["id"]) is None


async def test_backfill_parquet_releases_lock_when_enqueue_fails(
    clean_db, db, fake_check, mocker, tmp_path
):
    mocker.patch("udata_hydra.utils.queue.enqueue", side_effect=ConnectionError("redis down"))
    check = await _seed_parsed_resource(db, fake_check, "https://example.com/redis-down.csv")
    catalog = _write_catalog(
        tmp_path / "catalog.csv",
        [{"resource_id": check["resource_id"], "extras": _extras(check["parsing_table"])}],
    )

    with pytest.raises(ConnectionError):
        await _backfill(catalog_file=catalog)

    assert await _status(db, check["resource_id"]) is None


async def test_backfill_parquet_downloads_catalog(
    clean_db, db, fake_check, mocker, rmock, tmp_path
):
    mock_enqueue = mocker.patch("udata_hydra.utils.queue.enqueue")
    check = await _seed_parsed_resource(db, fake_check, "https://example.com/downloaded.csv")
    catalog = _write_catalog(
        tmp_path / "catalog.csv",
        [{"resource_id": check["resource_id"], "extras": _extras(check["parsing_table"])}],
    )
    catalog_url = "https://example.com/catalog"
    with open(catalog, "rb") as fd:
        rmock.get(catalog_url, status=200, body=fd.read())

    summary = await _backfill(catalog_url=catalog_url)

    assert summary["enqueued"] == 1
    mock_enqueue.assert_called_once()
