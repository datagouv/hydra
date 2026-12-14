"""
NB: we can't use pytest-aiohttp helpers because
it will interfere with the rest of our async code
"""

import platform
from datetime import datetime, timedelta, timezone

import pytest

from tests.conftest import RESOURCE_ID
from udata_hydra import config
from udata_hydra.db.resource import Resource
from udata_hydra.db.resource_job_status import ResourceJobStatus

pytestmark = pytest.mark.asyncio


async def test_get_crawler_status(setup_catalog, client, fake_check):
    expected_data = {
        "checks": {
            "in_progress_count": 0,
            "in_progress_percentage": 0.0,
            "needs_check_count": 1,
            "needs_check_percentage": 100.0,
            "up_to_date_check_count": 0,
            "up_to_date_check_percentage": 0.0,
        },
        "resources": {
            "total_eligible_count": 1,
        },
    }

    resp = await client.get("/api/status/crawler")
    assert resp.status == 200
    data: dict = await resp.json()
    assert data == expected_data

    expected_data = {
        "checks": {
            "in_progress_count": 0,
            "in_progress_percentage": 0.0,
            "needs_check_count": 0,
            "needs_check_percentage": 0.0,
            "up_to_date_check_count": 1,
            "up_to_date_check_percentage": 100.0,
        },
        "resources": {
            "total_eligible_count": 1,
        },
    }

    await fake_check()
    resp = await client.get("/api/status/crawler")
    assert resp.status == 200
    data = await resp.json()
    assert data == expected_data

    # Outdated check (next_check_at in the past) → needs_check, not up_to_date
    await fake_check(next_check_at=datetime.now(timezone.utc) - timedelta(hours=1))
    resp = await client.get("/api/status/crawler")
    assert resp.status == 200
    data = await resp.json()
    assert data["checks"]["needs_check_count"] == 1
    assert data["checks"]["up_to_date_check_count"] == 0


async def test_get_crawler_status_in_progress(setup_catalog, client):
    async def get_in_progress_count() -> int:
        resp = await client.get("/api/status/crawler")
        assert resp.status == 200
        data = await resp.json()
        return data["checks"]["in_progress_count"]

    # Only crawler=BACKOFF: still crawlable, not in progress
    await ResourceJobStatus.set(RESOURCE_ID, "crawler", "BACKOFF")
    assert await get_in_progress_count() == 0

    # Several active jobs on the same resource are counted once
    await ResourceJobStatus.set(RESOURCE_ID, "csv", "ANALYSING_CSV")
    await ResourceJobStatus.set(RESOURCE_ID, "parquet", "CONVERTING_TO_PARQUET")
    assert await get_in_progress_count() == 1

    # Deleted resources are not counted
    await Resource.update(RESOURCE_ID, {"deleted": True})
    assert await get_in_progress_count() == 0


async def test_get_stats(setup_catalog, client, fake_check):
    resp = await client.get("/api/checks/stats")
    assert resp.status == 200
    data: dict = await resp.json()
    assert data == {
        "status": [
            {"label": "error", "count": 0, "percentage": 0},
            {"label": "timeout", "count": 0, "percentage": 0},
            {"label": "ok", "count": 0, "percentage": 0},
        ],
        "status_codes": [],
    }

    # only the last one should count
    await fake_check()
    await fake_check(timeout=True, status=None)
    await fake_check(status=500, error="error")
    resp = await client.get("/api/checks/stats")
    assert resp.status == 200
    data = await resp.json()
    assert data == {
        "status": [
            {"label": "error", "count": 1, "percentage": 100.0},
            {"label": "timeout", "count": 0, "percentage": 0},
            {"label": "ok", "count": 0, "percentage": 0},
        ],
        "status_codes": [{"code": 500, "count": 1, "percentage": 100.0}],
    }


async def test_get_health(client) -> None:
    resp = await client.get("/api/health")
    assert resp.status == 200
    data = await resp.json()

    uptime_since = data.pop("uptime_since")
    datetime.fromisoformat(uptime_since)
    assert uptime_since.endswith("Z")
    assert data == {
        "version": config.APP_VERSION,
        "python_version": platform.python_version(),
        "environment": config.ENVIRONMENT or "unknown",
        "csv_analysis": config.CSV_ANALYSIS,
        "csv_to_db": config.CSV_TO_DB,
        "db_to_parquet": config.DB_TO_PARQUET,
        "db_to_geojson": config.DB_TO_GEOJSON,
        "geojson_to_pmtiles": config.GEOJSON_TO_PMTILES,
        "parquet_to_db": config.PARQUET_TO_DB,
    }
