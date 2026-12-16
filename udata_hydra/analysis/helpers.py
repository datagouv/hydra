import json
from pathlib import Path
from typing import IO, TypeVar

from asyncpg import Record
from csv_detective import routine as csv_detective_routine
from csv_detective import validate_then_detect

from udata_hydra import config
from udata_hydra.data_formats.data_format import DataFormat
from udata_hydra.data_formats.gz import Gz
from udata_hydra.utils import (
    IOException,
    UdataPayload,
    download_resource,
    queue,
    send,
    storage_path,
)
from udata_hydra.utils.http import format_utc_datetime

# the concrete format asked for is the one returned, so callers keep its specific methods
DataFormatT = TypeVar("DataFormatT", bound=DataFormat)


def get_python_type(column: dict) -> str:
    """Outsourcing the distinction of aware datetimes"""
    return (
        "datetime_aware"
        if column["format"] in {"datetime_aware", "datetime_rfc822"}
        else column["python_type"]
    )


def run_csv_detective(file: DataFormat, previous_inspection: dict | None) -> dict:
    """Analyse the whole file with csv-detective, profile included. A previous inspection of the
    resource is validated against the file first, which is cheaper than detecting it again."""
    if previous_inspection:
        return validate_then_detect(  # ty: ignore[invalid-return-type]
            file_path=file.path.as_posix(),
            previous_analysis=previous_inspection,
            output_profile=True,
            num_rows=-1,
            save_results=False,
        )
    return csv_detective_routine(  # ty: ignore[invalid-return-type]
        file_path=file.path.as_posix(),
        output_profile=True,
        num_rows=-1,
        save_results=False,
    )


async def read_or_download_file(
    check: Record | dict,
    filename: str | None,
    data_format: "type[DataFormat]|None",
    exception: Record | None = None,
) -> IO[bytes]:
    if filename:
        full_path = storage_path("") / filename
        try:
            return open(full_path, "rb")
        except FileNotFoundError:
            raise IOException(
                f"Temporary file not found: {full_path}",
                resource_id=check["resource_id"],
                url=check["url"],
            )
    else:
        tmp_file, _ = await download_resource(
            url=check["url"],
            headers=json.loads(check.get("headers") or "{}"),
            max_size_allowed=None
            if exception
            else (
                data_format.max_filesize_allowed
                if data_format is not None
                else config.DEFAULT_MAX_FILESIZE_ALLOWED
            ),
        )
        return tmp_file


async def download_from_check(check: dict, data_format: type[DataFormatT]) -> DataFormatT:
    tmp_file = await read_or_download_file(
        check=check,
        filename=None,
        data_format=data_format,
    )
    file = data_format(
        file_name=Path(tmp_file.name).name,
        resource_id=check.get("resource_id"),
        dataset_id=check.get("dataset_id"),
    )
    if isinstance(file, Gz):
        file.unwrap(max_size_allowed=Gz.max_decompressed_filesize_allowed)
    return file


async def notify_udata(resource: Record | None, check: Record | dict | None) -> None:
    """Notify udata of the result of a parsing"""
    if check is None or resource is None:
        raise ValueError("Tried to notify udata without resource nor URL")
    payload = {
        "resource_id": check["resource_id"],
        "dataset_id": resource["dataset_id"],
        "document": {
            "analysis:parsing:error": check.get("parsing_error"),
            "analysis:parsing:started_at": format_utc_datetime(check["parsing_started_at"])
            if check.get("parsing_started_at")
            else None,
            "analysis:parsing:finished_at": format_utc_datetime(check["parsing_finished_at"])
            if check.get("parsing_finished_at")
            else None,
        },
    }
    if config.CSV_TO_DB and check.get("parsing_table"):
        payload["document"]["analysis:parsing:parsing_table"] = check.get("parsing_table")
    if config.DB_TO_PARQUET and check.get("parquet_url"):
        payload["document"]["analysis:parsing:parquet_url"] = check.get("parquet_url")
        payload["document"]["analysis:parsing:parquet_size"] = check.get("parquet_size")
    if config.GEOJSON_TO_PMTILES and check.get("pmtiles_url"):
        payload["document"]["analysis:parsing:pmtiles_url"] = check.get("pmtiles_url")
        payload["document"]["analysis:parsing:pmtiles_size"] = check.get("pmtiles_size")
    if config.DB_TO_GEOJSON and check.get("geojson_url"):
        payload["document"]["analysis:parsing:geojson_url"] = check.get("geojson_url")
        payload["document"]["analysis:parsing:geojson_size"] = check.get("geojson_size")
    if config.OGC_ANALYSIS_ENABLED and check.get("ogc_metadata"):
        ogc_metadata = check.get("ogc_metadata")
        if isinstance(ogc_metadata, str):
            ogc_metadata = json.loads(ogc_metadata)
        payload["document"]["analysis:parsing:ogc_metadata"] = ogc_metadata
    payload["document"] = UdataPayload(payload["document"])
    queue.enqueue(send, _priority="high", **payload)
