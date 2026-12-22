from unittest.mock import MagicMock, patch

import pytest

from udata_hydra.data_formats import Geojson
from udata_hydra.data_formats.geojson.to_pmtiles import DEFAULT_PMTILES_FILENAME
from udata_hydra.utils import storage_path

pytestmark = pytest.mark.asyncio


async def test_geojson_to_pmtiles_invalid_geometry():
    """Test handling of invalid geometry"""
    with pytest.raises(ValueError) as exc_info:
        await Geojson(file_name="tests/data/invalid.geojson").to_pmtiles()
    message = str(exc_info.value)
    assert message.startswith("line 14: malformed point: ")
    assert message.endswith("(tippecanoe exit code 107)")
    assert "tests/data" not in message


@pytest.mark.parametrize(
    "file_name,expected",
    [
        # the last line would be "Can't guess maxzoom (-zg) without at least two distinct..."
        ("truncated.geojson", r"line \d+: Reached EOF without all containers being closed"),
        # the last line would be "Did not read any valid geometries"
        ("html_page.geojson", "line 1: Found unexpected character"),
    ],
)
async def test_geojson_to_pmtiles_reports_first_parsing_error(file_name, expected):
    with pytest.raises(ValueError, match=expected):
        await Geojson(file_name=f"tests/data/{file_name}").to_pmtiles()


async def test_geojson_to_pmtiles_killed():
    process = MagicMock(stderr=["Choosing a maxzoom of -z12\n"])
    process.wait.return_value = -9
    with patch("subprocess.Popen", return_value=process):
        with pytest.raises(
            ValueError, match=r"tippecanoe killed by signal 9 \(tippecanoe exit code -9\)"
        ):
            await Geojson(file_name="tests/data/valid.geojson").to_pmtiles()


async def test_geojson_to_pmtiles_valid_geometry():
    """Test handling of valid geometry"""
    # Make sure that we don't crash even if output pmtiles already exists
    storage_path(DEFAULT_PMTILES_FILENAME).touch()
    with patch("udata_hydra.config.REMOVE_GENERATED_FILES", False):
        pmtiles_file = await Geojson(file_name="tests/data/valid.geojson").to_pmtiles()
    # very (too?) simple test, we could install a specific library to read the file
    with pmtiles_file.path.open("rb") as f:
        header = f.read(7)
    assert header == b"PMTiles"
    # size slightly differs depending on the env
    assert 820 <= pmtiles_file.filesize <= 900
    pmtiles_file.path.unlink()
