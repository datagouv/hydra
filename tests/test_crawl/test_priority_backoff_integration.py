from urllib.parse import urlparse

import pytest
from aiohttp import ClientSession

from udata_hydra.crawl.check_resources import (
    RESOURCE_RESPONSE_STATUSES,
    check_resource,
)
from udata_hydra.db.resource import Resource

pytestmark = pytest.mark.asyncio


async def test_backoff_path_preserves_resource_priority(
    setup_catalog, mocker, fake_check, db
):
    row = await db.fetchrow("SELECT * FROM catalog LIMIT 1")
    resource_id = str(row["resource_id"])
    url = row["url"]

    # Make the priority precondition explicit and trigger the real domain
    # backoff path through the checks table.
    await db.execute(
        "UPDATE catalog SET priority = TRUE WHERE resource_id = $1",
        resource_id,
    )
    await fake_check(
        resource=2,
        resource_id=resource_id,
        domain=urlparse(url).netloc,
    )
    mocker.patch("udata_hydra.config.BACKOFF_NB_REQ", 1)

    row = await db.fetchrow(
        "SELECT * FROM catalog WHERE resource_id = $1", resource_id
    )
    async with ClientSession() as session:
        result = await check_resource(url=url, resource=row, session=session)

    assert result == RESOURCE_RESPONSE_STATUSES["BACKOFF"]
    resource = await Resource.get(resource_id)
    assert resource["priority"] is True
