import csv
import logging
import os
from datetime import datetime, timezone
from tempfile import NamedTemporaryFile

import aiohttp
import asyncpg
import sentry_sdk
import typer
from progressist import ProgressBar

from udata_hydra import config
from udata_hydra.cli.common import _make_async_wrapper, cli, connection, log
from udata_hydra.cli.db import _drop_dbs, _migrate
from udata_hydra.db.resource import Resource
from udata_hydra.logger import quiet_logs
from udata_hydra.utils import download_file, storage_path


async def _download_catalog(url: str) -> str:
    """Download the resources catalog CSV to a temporary file and return its path.
    The caller is responsible for deleting the file."""
    log.info(f"Downloading resources catalog from {url}...")
    with NamedTemporaryFile(dir=storage_path(""), delete=False) as fd:
        try:
            await download_file(url, fd)
        except Exception:
            os.unlink(fd.name)
            raise
    return fd.name


async def _load_catalog(
    url: str | None = None,
    drop_meta: bool = False,
    drop_all: bool = False,
    quiet: bool = False,
):
    """Load the catalog into DB from CSV file"""
    with quiet_logs(enabled=quiet):
        if not url:
            url = config.CATALOG_URL

        if drop_meta or drop_all:
            dbs = ["main"] if drop_meta else ["main", "csv"]
            await _drop_dbs(dbs=dbs)
            await _migrate()

        def iter_with_progressbar_or_quiet(rows, quiet):
            if quiet:
                for row in rows:
                    yield row
            else:
                bar = ProgressBar(total=len(rows))
                for row in bar.iter(rows):
                    yield row

        catalog_path = None
        try:
            catalog_path = await _download_catalog(url)
            log.info("Upserting resources catalog in database...")
            conn = await connection()
            # Upsert first, then flag the resources missing from the catalog as deleted:
            # a failure midway leaves the existing catalog untouched instead of all deleted.
            seen_ids: list[str] = []
            with open(catalog_path) as fd:
                reader = csv.DictReader(fd, delimiter=";")
                rows = list(reader)
                for row in iter_with_progressbar_or_quiet(rows, quiet):
                    if row.get("dataset.archived") != "False":
                        continue

                    await conn.execute(
                        """
                        INSERT INTO catalog (
                            dataset_id, resource_id, url, type, format,
                            harvest_modified_at, title, deleted, priority
                        )
                        VALUES ($1, $2, $3, $4, $5, $6, $7, FALSE, FALSE)
                        ON CONFLICT (resource_id) DO UPDATE SET
                            dataset_id = $1,
                            url = $3,
                            deleted = FALSE,
                            type = $4,
                            format = $5,
                            harvest_modified_at = $6,
                            title = $7;
                    """,
                        row["dataset.id"],
                        row["id"],
                        row["url"],
                        row["type"],
                        row["format"],
                        # force timezone info to UTC (catalog data should be in UTC)
                        datetime.fromisoformat(row["harvest.modified_at"]).replace(
                            tzinfo=timezone.utc
                        )
                        if row["harvest.modified_at"]
                        else None,
                        row["title"],
                    )
                    seen_ids.append(row["id"])
            await conn.execute(
                """
                UPDATE catalog c SET deleted = TRUE
                WHERE c.deleted = FALSE
                  AND NOT EXISTS (
                    SELECT 1 FROM unnest($1::uuid[]) AS seen(resource_id)
                    WHERE seen.resource_id = c.resource_id
                  )
                """,
                seen_ids,
            )
            log.info("Resources catalog successfully upserted into DB.")
            cleaned_count: int = await Resource.clean_up_statuses()
            log.info(f" {cleaned_count} stuck statuses successfully reset to idle.")
        except Exception as e:
            sentry_sdk.capture_exception(e)
            raise
        finally:
            if catalog_path:
                os.unlink(catalog_path)


@cli.command()
def load_catalog(
    url: str | None = typer.Option(
        None, help="URL of the catalog to fetch, by default defined in config"
    ),
    drop_meta: bool = typer.Option(False, help="Drop the metadata tables (catalog, checks...)"),
    drop_all: bool = typer.Option(False, help="Drop metadata tables and parsed csv content"),
    quiet: bool = typer.Option(False, help="Ignore logs except for errors"),
):
    """Load the catalog into DB from CSV file"""
    return _make_async_wrapper(_load_catalog)(
        url=url, drop_meta=drop_meta, drop_all=drop_all, quiet=quiet
    )


async def _insert_resource_into_catalog(resource_id: str):
    """Insert a resource into the catalog
    Useful for local tests, instead of having to resync the whole catalog for one new resource

    :resource_id: id of the resource to insert
    """
    existing_resource: asyncpg.Record | None = await Resource.get(resource_id)
    action = "insert"
    if existing_resource:
        logging.warning("Resource already exists in catalog, updating...")
        action = "updat"
    url = f"https://www.data.gouv.fr/api/2/datasets/resources/{resource_id}/"
    async with aiohttp.ClientSession() as session:
        async with session.get(url) as resp:
            resp.raise_for_status()
            resource = await resp.json()
    try:
        conn = await connection()
        await conn.execute(
            """
            INSERT INTO catalog (
                dataset_id, resource_id, url, title, harvest_modified_at,
                deleted, priority
            )
            VALUES ($1, $2, $3, $4, $5, FALSE, FALSE)
            ON CONFLICT (resource_id) DO UPDATE SET
                dataset_id = $1,
                url = $3,
                title = $4,
                deleted = FALSE;
            """,
            resource["dataset_id"],
            resource["resource"]["id"],
            resource["resource"]["url"],
            resource["resource"].get("title"),
            # force timezone info to UTC (catalog data should be in UTC)
            datetime.fromisoformat(resource["resource"]["harvest"]["modified_at"]).replace(
                tzinfo=timezone.utc
            )
            if (
                resource["resource"].get("harvest") is not None
                and resource["resource"]["harvest"].get("modified_at")
            )
            else None,
        )
        log.info(f"Resource {resource_id} successfully {action}ed into DB.")
    except Exception as e:
        raise e


@cli.command()
def insert_resource_into_catalog(resource_id: str):
    """Insert a resource into the catalog
    Useful for local tests, instead of having to resync the whole catalog for one new resource

    :resource_id: id of the resource to insert
    """
    return _make_async_wrapper(_insert_resource_into_catalog)(resource_id=resource_id)


async def _insert_url_into_catalog(url: str, resource_id: str):
    """Insert a URL into the catalog
    Useful for local tests, instead of having to resync the whole catalog for one new URL

    :url: URL of the resource to insert
    :resource_id: resource ID (mandatory)
    """
    # Check if resource already exists
    existing_resource: asyncpg.Record | None = await Resource.get(resource_id)
    action = "insert"
    if existing_resource:
        logging.warning("Resource already exists in catalog, updating...")
        action = "updat"
    try:
        conn = await connection()
        await conn.execute(
            """
            INSERT INTO catalog (
                dataset_id, resource_id, url, type, format,
                harvest_modified_at, deleted, priority
            )
            VALUES ($1, $2, $3, $4, $5, $6, FALSE, FALSE)
            ON CONFLICT (resource_id) DO UPDATE SET
                dataset_id = $1,
                url = $3,
                deleted = FALSE,
                type = $4,
                format = $5,
                harvest_modified_at = $6;
            """,
            "temp_external",  # fixed dataset_id for external analysis
            resource_id,
            url,
            "main",  # default type
            "csv",  # default format, can be overridden later
            datetime.now(timezone.utc),  # current timestamp as harvest_modified_at
        )
        log.info(f"URL {url} successfully {action}ed into DB with resource_id {resource_id}.")
    except Exception as e:
        raise e


@cli.command()
def insert_url_into_catalog(url: str, resource_id: str):
    """Insert a URL into the catalog
    Useful for local tests, instead of having to resync the whole catalog for one new URL

    :url: URL of the resource to insert
    :resource_id: resource ID (mandatory)
    """
    return _make_async_wrapper(_insert_url_into_catalog)(url=url, resource_id=resource_id)
