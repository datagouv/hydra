import logging
import os
import subprocess
from typing import TYPE_CHECKING

import tippecanoe

from udata_hydra.data_formats.geojson import Geojson
from udata_hydra.utils import storage_path

if TYPE_CHECKING:
    from udata_hydra.data_formats import PMTiles

DEFAULT_PMTILES_FILENAME = "converted_from_db.pmtiles"
# tippecanoe can write one warning per feature: only log the first ones
MAX_LOGGED_STDERR_LINES = 20
log = logging.getLogger("udata-hydra")


def geojson_to_pmtiles(file: Geojson) -> "PMTiles":
    """
    Convert a GeoJSON file to PMTiles file and optionally upload to S3-compatible storage.

    Args:
        file: a Geojson instance.

    Returns:
        pmtiles_file: a PMTiles instance.
    """
    from udata_hydra.data_formats import PMTiles

    pmtiles_name = (
        f"{file.resource_id}.pmtiles" if file.resource_id is not None else DEFAULT_PMTILES_FILENAME
    )
    log.debug(f"Converting GeoJSON file '{file.file_name}' to PMTiles file '{pmtiles_name}'")

    command = [
        os.path.join(tippecanoe.BIN_DIR, "tippecanoe"),
        "--maximum-zoom=g",  # guess
        "-o",
        storage_path(pmtiles_name),
        "--force",  # don't crash if output file already exists, override it
        "--coalesce-densest-as-needed",
        "--extend-zooms-if-still-dropping",
        "--no-progress-indicator",
        file.path.as_posix(),
    ]
    # stream stderr instead of buffering it: it can be huge (one line per feature)
    process = subprocess.Popen(command, stderr=subprocess.PIPE, text=True, errors="replace")
    # parsing errors start with "<input path>:<line>:", e.g. "/tmp/x:1: Found unexpected character"
    input_prefix = f"{file.path.as_posix()}:"
    first_parsing_error = last_line = ""
    for i, line in enumerate(process.stderr or []):
        if i < MAX_LOGGED_STDERR_LINES:
            log.info(f"tippecanoe: {line.rstrip()}")
        if not first_parsing_error and line.startswith(input_prefix):
            first_parsing_error = line.strip()
        last_line = line.strip() or last_line
    returncode = process.wait()
    if returncode:
        if returncode < 0:  # e.g. killed by the OOM killer
            reason = f"tippecanoe killed by signal {-returncode}"
        else:
            # the first parsing error is the root cause, later lines are its consequences
            reason = first_parsing_error or last_line or "GeoJSON to PMTiles conversion failed"
        # don't expose the server path
        reason = reason.replace(input_prefix, "line ")
        raise ValueError(f"{reason} (tippecanoe exit code {returncode})")
    log.debug(f"Successfully converted {file.file_name} to {pmtiles_name}")

    return PMTiles(file_name=pmtiles_name, resource_id=file.resource_id, dataset_id=file.dataset_id)
