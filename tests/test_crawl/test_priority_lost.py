from udata_hydra.crawl.select_batch import select_batch_resources_to_check
from udata_hydra.db.resource import Resource
from udata_hydra.db.resource_job_status import ResourceJobStatus

DATASET_ID = "601ddcfc85a59c3a45c2435a"
RESOURCE_ID = "d4e3a9fb-4415-488e-ba57-d05269b27adf"
RESOURCE_URL = "https://example.com/priority-resource"


async def test_recent_backoff_does_not_consume_priority_batch(
    setup_catalog, db, mocker
):
    await db.execute("UPDATE catalog SET priority = FALSE")
    await Resource.insert(
        dataset_id=DATASET_ID,
        resource_id=RESOURCE_ID,
        url=RESOURCE_URL,
        type="main",
        format="csv",
        title="Priority resource",
        priority=True,
    )
    await ResourceJobStatus.set(RESOURCE_ID, "crawler", "BACKOFF")
    mocker.patch("udata_hydra.config.BATCH_SIZE", 1)

    selected = await select_batch_resources_to_check()

    assert RESOURCE_ID not in {str(row["resource_id"]) for row in selected}
    resource = await Resource.get(RESOURCE_ID)
    assert resource["priority"] is True


async def test_stale_check_does_not_reset_priority_for_updated_url(
    setup_catalog,
):
    old_url = "https://example.com/old-resource"
    new_url = "https://example.com/new-resource"
    await Resource.insert(
        dataset_id=DATASET_ID,
        resource_id=RESOURCE_ID,
        url=old_url,
        type="main",
        format="csv",
        title="Updated resource",
        priority=True,
    )
    await Resource.update(RESOURCE_ID, data={"url": new_url})

    await Resource.reset_priority(RESOURCE_ID, url=old_url)

    resource = await Resource.get(RESOURCE_ID)
    assert resource["url"] == new_url
    assert resource["priority"] is True
