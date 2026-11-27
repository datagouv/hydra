import json
import logging
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from aiohttp import ClientResponseError
from owslib.crs import Crs
from owslib.util import ServiceException
from requests.exceptions import ConnectionError as RequestsConnectionError

from tests.aiohttp_mock import aiohttp_mock
from tests.conftest import RESOURCE_ID, job_states
from udata_hydra import config
from udata_hydra.data_formats import (
    Csv,
    Ogc,
    Wfs,
    Wms,
)
from udata_hydra.data_formats.detect import detect_data_format_from_check_or_catalog
from udata_hydra.data_formats.ogc import SERVICE_MAPPING
from udata_hydra.db.check import Check
from udata_hydra.db.resource_job_status import ResourceJobStatus
from udata_hydra.utils import FileTooLargeException

pytestmark = pytest.mark.asyncio

log = logging.getLogger("udata-hydra")


class TestOgcDetection:
    """Tests for OGC service detection"""

    @pytest.mark.parametrize(
        "url,expected",
        [
            ("https://example.com/geoserver?SERVICE=WFS&REQUEST=GetCapabilities", Wfs),
            ("https://example.com/geoserver?service=wfs&request=GetCapabilities", Wfs),
            ("https://example.com/geoserver?Service=Wfs&Request=GetCapabilities", Wfs),
            ("https://example.com/geoserver/wfs", Wfs),
            ("https://example.com/geoserver/WFS", Wfs),
            ("https://example.com/geoserver/wfs?request=GetCapabilities", Wfs),
            ("https://example.com/geoserver?SERVICE=WMS&REQUEST=GetCapabilities", Wms),
            ("https://example.com/geoserver?service=wms&request=GetCapabilities", Wms),
            ("https://example.com/geoserver?Service=Wms&Request=GetCapabilities", Wms),
            ("https://example.com/geoserver/wms", Wms),
            ("https://example.com/geoserver/WMS", Wms),
            ("https://example.com/geoserver/wms?request=GetCapabilities", Wms),
            ("https://example.com/data/wfsx", None),
            ("https://example.com/data/file.csv", None),
            ("", None),
        ],
    )
    async def test_detect_wfs_from_url(self, db, clean_db, mocker, url, expected):
        mocker.patch("udata_hydra.config.OGC_ANALYSIS_ENABLED", True)
        check = {"url": url, "resource_id": RESOURCE_ID}
        assert await detect_data_format_from_check_or_catalog(check) == expected

    async def test_detect_missing_url(self, mocker, db, clean_db):
        mocker.patch("udata_hydra.config.OGC_ANALYSIS_ENABLED", True)
        check = {"resource_id": RESOURCE_ID}
        assert await detect_data_format_from_check_or_catalog(check) is None

    @pytest.mark.parametrize(
        "resource_format,expected",
        [
            ("wfs", Wfs),
            ("WFS", Wfs),
            ("ogc:wfs", Wfs),
            ("OGC:WFS", Wfs),
            ("wms", Wms),
            ("WMS", Wms),
            ("ogc:wms", Wms),
            ("OGC:WMS", Wms),
            ("csv", Csv),
            (None, None),
        ],
    )
    async def test_detect_wfs_from_format(
        self, mocker, clean_db, insert_fake_resource, resource_format, expected
    ):
        mocker.patch("udata_hydra.config.OGC_ANALYSIS_ENABLED", True)
        check = {"url": "https://example.com/data", "resource_id": RESOURCE_ID}
        await insert_fake_resource(format=resource_format)
        assert await detect_data_format_from_check_or_catalog(check) == expected


@pytest.mark.asyncio
class TestOgcAnalysis:
    """Tests for OGC analysis"""

    @pytest.fixture(autouse=True)
    def fetch_capabilities(self, mocker):
        """The services are mocked in SERVICE_MAPPING, the document they get doesn't matter"""
        return mocker.patch.object(
            Ogc, "fetch_capabilities", new=AsyncMock(return_value=b"<Capabilities/>")
        )

    async def test_analyse_ogc_disabled(self, setup_catalog, fake_check):
        with patch("udata_hydra.data_formats.ogc.config") as mock_config:
            mock_config.OGC_ANALYSIS_ENABLED = False
            check = await fake_check()
            data_format = await detect_data_format_from_check_or_catalog(check)
            assert data_format is None

    async def test_analyse_wfs_success(self, setup_catalog, db, fake_check, job_status_snapshots):
        check = await fake_check(url="https://example.com/geoserver/wfs?SERVICE=WFS")

        mock_crs_4326 = MagicMock(spec=Crs)
        mock_crs_4326.getcode.return_value = "EPSG:4326"
        mock_layer = MagicMock()
        mock_layer.crsOptions = [mock_crs_4326]

        mock_get_feature = MagicMock()
        mock_get_feature.parameters = {"outputFormat": {"values": ["application/json", "text/xml"]}}

        mock_wfs = MagicMock()
        mock_wfs.contents = {"test:layer": mock_layer}
        mock_wfs.getOperationByName.return_value = mock_get_feature

        with patch("udata_hydra.data_formats.ogc.config") as mock_config:
            mock_config.OGC_ANALYSIS_ENABLED = True
            mock_config.OGC_FORMATS = ["wfs", "wms"]
            data_format = await detect_data_format_from_check_or_catalog(check)
            assert data_format is not None and issubclass(data_format, (Wfs, Wms))
            with (
                patch.dict(
                    "udata_hydra.data_formats.ogc.SERVICE_MAPPING",
                    {"wfs": {"service": lambda *a, **kw: mock_wfs, "versions": ["2.0.0"]}},
                ),
                patch(
                    "udata_hydra.data_formats.ogc.helpers.notify_udata", new_callable=AsyncMock
                ) as mock_notify,
            ):
                result = await data_format.analyse(check=check)

        expected_metadata = {
            "format": "wfs",
            # first version tested
            "version": "2.0.0",
            "output_formats": ["application/json", "text/xml"],
            "detected_layer": None,
        }
        assert result == expected_metadata

        # Verify metadata was stored in the database
        res = await db.fetchrow(f"SELECT * FROM checks WHERE resource_id='{RESOURCE_ID}'")
        assert json.loads(res["ogc_metadata"]) == expected_metadata
        assert res["parsing_started_at"] is not None
        assert res["parsing_finished_at"] is not None

        # Verify notify_udata was called
        mock_notify.assert_called_once()
        assert job_states(job_status_snapshots, "ogc") == ["ANALYSING_OGC"]
        assert await ResourceJobStatus.for_resource(RESOURCE_ID) == {}

    async def test_analyse_wfs_connection_error(self, setup_catalog, db, fake_check):
        check = await fake_check(url="https://example.com/geoserver/wfs?SERVICE=WFS")
        with patch("udata_hydra.data_formats.ogc.config") as mock_config:
            mock_config.OGC_ANALYSIS_ENABLED = True
            mock_config.OGC_FORMATS = ["wfs", "wms"]
            data_format = await detect_data_format_from_check_or_catalog(check)
            assert data_format is not None and issubclass(data_format, (Wfs, Wms))

            with (
                patch.dict(
                    "udata_hydra.data_formats.ogc.SERVICE_MAPPING",
                    {
                        "wfs": {
                            "service": lambda *a, **kw: (_ for _ in ()).throw(
                                RequestsConnectionError("Connection failed")
                            ),
                            "versions": ["2.0.0"],
                        }
                    },
                    clear=False,
                ),
                patch(
                    "udata_hydra.data_formats.ogc.helpers.notify_udata", new_callable=AsyncMock
                ) as mock_notify,
            ):
                result = await data_format.analyse(check=check)

        assert result is None

        # Verify error was stored in the database via handle_parse_exception
        res = await db.fetchrow(f"SELECT * FROM checks WHERE resource_id='{RESOURCE_ID}'")
        assert res["parsing_error"] is not None
        assert "ogc_service_connection" in res["parsing_error"]
        assert res["parsing_started_at"] is not None
        assert res["parsing_finished_at"] is not None

        # Verify notify_udata was called
        mock_notify.assert_called_once()

    async def test_analyse_wfs_fallback_version(self, setup_catalog, db, fake_check):
        check = await fake_check(url="https://example.com/geoserver/wfs?SERVICE=WFS")

        mock_crs_4326 = MagicMock(spec=Crs)
        mock_crs_4326.getcode.return_value = "EPSG:4326"

        mock_layer = MagicMock()
        mock_layer.crsOptions = [mock_crs_4326]

        mock_wfs = MagicMock()
        mock_wfs.contents = {"layer1": mock_layer}
        mock_wfs.getOperationByName.return_value = None

        call_count = 0

        def wfs_side_effect(*args, **kwargs):
            """First call will raise exception, second one passes"""
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                raise ServiceException("Version not supported")
            return mock_wfs

        with patch("udata_hydra.data_formats.ogc.config") as mock_config:
            mock_config.OGC_ANALYSIS_ENABLED = True
            mock_config.OGC_FORMATS = ["wfs", "wms"]
            data_format = await detect_data_format_from_check_or_catalog(check)
            assert data_format is not None and issubclass(data_format, (Wfs, Wms))

            with (
                patch.dict(
                    "udata_hydra.data_formats.ogc.SERVICE_MAPPING",
                    {
                        "wfs": {
                            "service": lambda *a, **kw: wfs_side_effect(*a, **kw),
                            "versions": ["2.0.0", "1.1.0", "1.0.0"],
                        }
                    },
                    clear=False,
                ),
                patch("udata_hydra.data_formats.ogc.helpers.notify_udata", new_callable=AsyncMock),
            ):
                result = await data_format.analyse(check=check)

        assert result is not None
        # second version tested
        assert result["version"] == "1.1.0"

    async def test_analyse_wfs_empty_contents(self, setup_catalog, db, fake_check):
        check = await fake_check(url="https://example.com/geoserver/wfs?SERVICE=WFS")

        mock_wfs = MagicMock()
        mock_wfs.contents = {}
        mock_wfs.getOperationByName.return_value = None

        with patch("udata_hydra.data_formats.ogc.config") as mock_config:
            mock_config.OGC_ANALYSIS_ENABLED = True
            mock_config.OGC_FORMATS = ["wfs", "wms"]
            data_format = await detect_data_format_from_check_or_catalog(check)
            assert data_format is not None and issubclass(data_format, (Wfs, Wms))

            with (
                patch.dict(
                    "udata_hydra.data_formats.ogc.SERVICE_MAPPING",
                    {"wfs": {"service": lambda *a, **kw: mock_wfs, "versions": ["2.0.0"]}},
                    clear=False,
                ),
                patch("udata_hydra.data_formats.ogc.helpers.notify_udata", new_callable=AsyncMock),
            ):
                result = await data_format.analyse(check=check)

        assert result == {
            "format": "wfs",
            "version": "2.0.0",
            "output_formats": [],
            "detected_layer": None,
        }

    async def test_analyse_wfs_detected_layer_name_from_url(self, setup_catalog, db, fake_check):
        """Layer name from typeName URL param should be detected when it matches a layer."""
        check = await fake_check(
            url="https://example.com/geoserver/wfs?SERVICE=WFS&typeName=ns:my_layer"
        )

        mock_layer = MagicMock()
        mock_layer.crsOptions = []

        mock_wfs = MagicMock()
        mock_wfs.contents = {"ns:my_layer": mock_layer}
        mock_wfs.getOperationByName.return_value = None

        with patch("udata_hydra.data_formats.ogc.config") as mock_config:
            mock_config.OGC_ANALYSIS_ENABLED = True
            mock_config.OGC_FORMATS = ["wfs", "wms"]
            data_format = await detect_data_format_from_check_or_catalog(check)
            assert data_format is not None and issubclass(data_format, (Wfs, Wms))

            with (
                patch.dict(
                    "udata_hydra.data_formats.ogc.SERVICE_MAPPING",
                    {"wfs": {"service": lambda *a, **kw: mock_wfs, "versions": ["2.0.0"]}},
                    clear=False,
                ),
                patch("udata_hydra.data_formats.ogc.helpers.notify_udata", new_callable=AsyncMock),
            ):
                result = await data_format.analyse(check=check)

        assert result is not None
        assert result["detected_layer"] == {"name": "ns:my_layer", "default_crs": None}

    async def test_analyse_wfs_detected_layer_name_not_in_layers(
        self, setup_catalog, db, fake_check
    ):
        """Layer name from URL should be discarded if it doesn't match any layer."""
        check = await fake_check(
            url="https://example.com/geoserver/wfs?SERVICE=WFS&typeName=ns:unknown"
        )

        mock_layer = MagicMock()
        mock_layer.crsOptions = []

        mock_wfs = MagicMock()
        mock_wfs.contents = {"ns:other_layer": mock_layer}
        mock_wfs.getOperationByName.return_value = None

        with patch("udata_hydra.data_formats.ogc.config") as mock_config:
            mock_config.OGC_ANALYSIS_ENABLED = True
            mock_config.OGC_FORMATS = ["wfs", "wms"]
            data_format = await detect_data_format_from_check_or_catalog(check)
            assert data_format is not None and issubclass(data_format, (Wfs, Wms))

            with (
                patch.dict(
                    "udata_hydra.data_formats.ogc.SERVICE_MAPPING",
                    {"wfs": {"service": lambda *a, **kw: mock_wfs, "versions": ["2.0.0"]}},
                    clear=False,
                ),
                patch("udata_hydra.data_formats.ogc.helpers.notify_udata", new_callable=AsyncMock),
            ):
                result = await data_format.analyse(check=check)

        assert result is not None
        assert result["detected_layer"] is None

    async def test_analyse_wfs_detected_layer_name_namespace_fallback(
        self, setup_catalog, db, fake_check
    ):
        """Layer name without namespace should match a namespaced layer if unambiguous."""
        check = await fake_check(
            url="https://example.com/geoserver/wfs?SERVICE=WFS&typeName=my_layer"
        )

        mock_layer = MagicMock()
        mock_layer.crsOptions = []

        mock_wfs = MagicMock()
        mock_wfs.contents = {"ns:my_layer": mock_layer}
        mock_wfs.getOperationByName.return_value = None

        with patch("udata_hydra.data_formats.ogc.config") as mock_config:
            mock_config.OGC_ANALYSIS_ENABLED = True
            mock_config.OGC_FORMATS = ["wfs", "wms"]
            data_format = await detect_data_format_from_check_or_catalog(check)
            assert data_format is not None and issubclass(data_format, (Wfs, Wms))

            with (
                patch.dict(
                    "udata_hydra.data_formats.ogc.SERVICE_MAPPING",
                    {"wfs": {"service": lambda *a, **kw: mock_wfs, "versions": ["2.0.0"]}},
                    clear=False,
                ),
                patch("udata_hydra.data_formats.ogc.helpers.notify_udata", new_callable=AsyncMock),
            ):
                result = await data_format.analyse(check=check)

        assert result is not None
        assert result["detected_layer"] == {"name": "ns:my_layer", "default_crs": None}

    async def test_analyse_wfs_detected_layer_name_namespace_ambiguous(
        self, setup_catalog, db, fake_check
    ):
        """Layer name without namespace should not match if multiple namespaced layers share the same local name."""
        check = await fake_check(
            url="https://example.com/geoserver/wfs?SERVICE=WFS&typeName=my_layer"
        )

        mock_layer = MagicMock()
        mock_layer.crsOptions = []

        mock_wfs = MagicMock()
        mock_wfs.contents = {"ns1:my_layer": mock_layer, "ns2:my_layer": mock_layer}
        mock_wfs.getOperationByName.return_value = None

        with patch("udata_hydra.data_formats.ogc.config") as mock_config:
            mock_config.OGC_ANALYSIS_ENABLED = True
            mock_config.OGC_FORMATS = ["wfs", "wms"]
            data_format = await detect_data_format_from_check_or_catalog(check)
            assert data_format is not None and issubclass(data_format, (Wfs, Wms))

            with (
                patch.dict(
                    "udata_hydra.data_formats.ogc.SERVICE_MAPPING",
                    {"wfs": {"service": lambda *a, **kw: mock_wfs, "versions": ["2.0.0"]}},
                    clear=False,
                ),
                patch("udata_hydra.data_formats.ogc.helpers.notify_udata", new_callable=AsyncMock),
            ):
                result = await data_format.analyse(check=check)

        assert result is not None
        assert result["detected_layer"] is None

    async def test_analyse_wms_disabled(self, setup_catalog, fake_check):
        with patch("udata_hydra.data_formats.ogc.config") as mock_config:
            mock_config.OGC_ANALYSIS_ENABLED = True
            mock_config.OGC_FORMATS = ["wfs"]
            check = await fake_check()
            result = await Wms.analyse(check=check)
            assert result is None

    async def test_analyse_wms_success(self, setup_catalog, db, fake_check):
        check = await fake_check(url="https://example.com/geoserver/wms?SERVICE=WMS")

        mock_crs_4326 = MagicMock(spec=Crs)
        mock_crs_4326.getcode.return_value = "EPSG:4326"
        mock_layer = MagicMock()
        mock_layer.crsOptions = [mock_crs_4326]

        mock_wms = MagicMock()
        mock_wms.contents = {"test:layer": mock_layer}

        with patch("udata_hydra.data_formats.ogc.config") as mock_config:
            mock_config.OGC_ANALYSIS_ENABLED = True
            mock_config.OGC_FORMATS = ["wfs", "wms"]
            data_format = await detect_data_format_from_check_or_catalog(check)
            assert data_format is not None and issubclass(data_format, (Wfs, Wms))

            with (
                patch.dict(
                    "udata_hydra.data_formats.ogc.SERVICE_MAPPING",
                    {"wms": {"service": lambda *a, **kw: mock_wms, "versions": ["1.3.0"]}},
                ),
                patch(
                    "udata_hydra.data_formats.ogc.helpers.notify_udata", new_callable=AsyncMock
                ) as mock_notify,
            ):
                result = await data_format.analyse(check=check)

        expected_metadata = {
            "format": "wms",
            # first version tested
            "version": "1.3.0",
            "output_formats": [],
            "detected_layer": None,
        }
        assert result == expected_metadata

        # Verify metadata was stored in the database
        res = await db.fetchrow(f"SELECT * FROM checks WHERE resource_id='{RESOURCE_ID}'")
        assert json.loads(res["ogc_metadata"]) == expected_metadata
        assert res["parsing_started_at"] is not None
        assert res["parsing_finished_at"] is not None

        # Verify notify_udata was called
        mock_notify.assert_called_once()

    async def test_analyse_wms_empty_contents(self, setup_catalog, db, fake_check):
        check = await fake_check(url="https://example.com/geoserver/wms?SERVICE=WMS")

        mock_wms = MagicMock()
        mock_wms.contents = {}

        with patch("udata_hydra.data_formats.ogc.config") as mock_config:
            mock_config.OGC_ANALYSIS_ENABLED = True
            mock_config.OGC_FORMATS = ["wfs", "wms"]
            data_format = await detect_data_format_from_check_or_catalog(check)
            assert data_format is not None and issubclass(data_format, (Wfs, Wms))

            with (
                patch.dict(
                    "udata_hydra.data_formats.ogc.SERVICE_MAPPING",
                    {"wms": {"service": lambda *a, **kw: mock_wms, "versions": ["1.3.0"]}},
                    clear=False,
                ),
                patch("udata_hydra.data_formats.ogc.helpers.notify_udata", new_callable=AsyncMock),
            ):
                result = await data_format.analyse(check=check)

        assert result == {
            "format": "wms",
            "version": "1.3.0",
            "output_formats": [],
            "detected_layer": None,
        }


class TestOgcFetchCapabilities:
    """Ogc.fetch_capabilities: the GetCapabilities document is fetched with a size limit"""

    WFS_CAPABILITIES_URL = (
        "https://example.com/geoserver/wfs?service=WFS&request=GetCapabilities&version=2.0.0"
    )

    async def test_fetch(self, rmock: aiohttp_mock):
        rmock.get(self.WFS_CAPABILITIES_URL, status=200, body=b"<WFS_Capabilities/>")
        content = await Wfs.fetch_capabilities("https://example.com/geoserver/wfs", "2.0.0")
        assert content == b"<WFS_Capabilities/>"

    async def test_keeps_url_params(self, rmock: aiohttp_mock):
        rmock.get(
            "https://example.com/wms?map=foo&service=WMS&request=GetCapabilities&version=1.3.0",
            status=200,
            body=b"<WMS_Capabilities/>",
        )
        content = await Wms.fetch_capabilities("https://example.com/wms?map=foo", "1.3.0")
        assert content == b"<WMS_Capabilities/>"

    async def test_too_large(self, rmock: aiohttp_mock):
        rmock.get(self.WFS_CAPABILITIES_URL, status=200, body=b"x" * (Wfs.max_filesize_allowed + 1))
        with pytest.raises(FileTooLargeException):
            await Wfs.fetch_capabilities("https://example.com/geoserver/wfs", "2.0.0")

    async def test_http_error(self, rmock: aiohttp_mock):
        """The download error itself is raised, not an IOException, nor with it as context"""
        rmock.get(self.WFS_CAPABILITIES_URL, status=500)
        with pytest.raises(ClientResponseError) as exc_info:
            await Wfs.fetch_capabilities("https://example.com/geoserver/wfs", "2.0.0")
        assert exc_info.value.__suppress_context__

    async def test_empty(self, rmock: aiohttp_mock):
        """owslib would fetch the document itself on an empty xml"""
        rmock.get(self.WFS_CAPABILITIES_URL, status=200, body=b"")
        with pytest.raises(ValueError):
            await Wfs.fetch_capabilities("https://example.com/geoserver/wfs", "2.0.0")

    async def test_analyse_too_large(self, setup_catalog, db, fake_check, rmock: aiohttp_mock):
        """Too large for every version: stored as a connection error on the check"""
        url = "https://example.com/geoserver/wfs"
        check = await fake_check(url=url)
        too_large = b"x" * (Wfs.max_filesize_allowed + 1)
        for version in SERVICE_MAPPING["wfs"]["versions"]:
            rmock.get(
                f"{url}?service=WFS&request=GetCapabilities&version={version}",
                status=200,
                body=too_large,
            )
        with (
            patch("udata_hydra.config.OGC_ANALYSIS_ENABLED", True),
            patch("udata_hydra.config.OGC_FORMATS", ["wfs", "wms"]),
            patch("udata_hydra.data_formats.ogc.helpers.notify_udata", new_callable=AsyncMock),
        ):
            assert await Wfs.analyse(check=check) is None

        res = await db.fetchrow("SELECT parsing_error FROM checks WHERE id = $1", check["id"])
        assert res["parsing_error"] == "ogc_service_connection:error"


class TestLayerNameDetection:
    """Tests for layer name detection utilities"""

    @pytest.mark.parametrize(
        "name,expected",
        [
            ("my_layer", True),
            ("ns:my_layer", True),
            ("Layer-1.0", True),
            ("a" * 100, True),
            ("a" * 101, False),
            ("", False),
            ("layer with spaces", False),
            ("layer/path", False),
            ("layer<script>", False),
        ],
    )
    def test_is_valid_layer_name(self, name, expected):
        assert Ogc.is_valid_layer_name(name) is expected

    @pytest.mark.parametrize(
        "url,title,expected",
        [
            # typeName param (various cases)
            ("https://example.com/wfs?typeName=ns:layer", None, "ns:layer"),
            ("https://example.com/wfs?TYPENAME=ns:layer", None, "ns:layer"),
            ("https://example.com/wfs?TypeName=ns:layer", None, "ns:layer"),
            # typeNames param
            ("https://example.com/wfs?typeNames=ns:layer", None, "ns:layer"),
            ("https://example.com/wfs?TYPENAMES=ns:layer", None, "ns:layer"),
            # WMS layer / layers params
            ("https://example.com/wms?LAYER=my_layer", None, "my_layer"),
            ("https://example.com/wms?layers=my_layer", None, "my_layer"),
            ("https://example.com/wms?LAYERS=ns:layer1,ns:layer2", None, "ns:layer1"),
            (
                "https://data.geopf.fr/wms-v?SERVICE=WMS&VERSION=1.3.0&REQUEST=GetCapabilities"
                "&layer=ADMINEXPRESS-COG.LATEST",
                "other_layer",
                "ADMINEXPRESS-COG.LATEST",
            ),
            # typeName takes precedence over layers
            ("https://example.com/ows?layers=wms_layer&typeName=ns:layer", None, "ns:layer"),
            # Invalid layer param, fallback to title
            ("https://example.com/wms?layers=invalid layer!", "my_layer", "my_layer"),
            # No param, fallback to title
            ("https://example.com/wfs", "my_layer", "my_layer"),
            # No param, invalid title
            ("https://example.com/wfs", "My Layer With Spaces", None),
            # No param, no title
            ("https://example.com/wfs", None, None),
            # Invalid param value
            ("https://example.com/wfs?typeName=invalid layer!", None, None),
            # Param takes precedence over title
            ("https://example.com/wfs?typeName=ns:layer", "other_layer", "ns:layer"),
        ],
    )
    def test_detect_layer_name(self, url, title, expected):
        assert Ogc.detect_layer_name(url, title) == expected


ANALYSED_URL = "https://example.com/geoserver/wfs?SERVICE=WFS"


class TestOgcIsAnalysisDue:
    """Ogc.is_analysis_due: OGC services are analysed on their own schedule"""

    @pytest.fixture
    def previous_check(self, fake_check):
        async def _previous_check(days_ago: int, url: str = ANALYSED_URL, **update) -> dict:
            check = await fake_check(
                url=url, created_at=datetime.now(timezone.utc) - timedelta(days=days_ago)
            )
            if update:
                await Check.update(check["id"], update)
            return check

        return _previous_check

    async def test_must_analyse(self, setup_catalog, fake_check, previous_check):
        await previous_check(1, ogc_metadata={"format": "wfs"})
        check = await fake_check(url=ANALYSED_URL)
        assert await Wfs.is_analysis_due(check, has_changed=False, must_analyse=True)

    async def test_never_analysed(self, setup_catalog, fake_check):
        check = await fake_check(url=ANALYSED_URL)
        assert await Wfs.is_analysis_due(check, has_changed=False, must_analyse=False)

    @pytest.mark.parametrize("has_changed", [False, True])
    async def test_recently_analysed(self, setup_catalog, fake_check, previous_check, has_changed):
        """A GetCapabilities change alone doesn't make the analysis due"""
        await previous_check(1, ogc_metadata={"format": "wfs"})
        check = await fake_check(url=ANALYSED_URL)
        assert not await Wfs.is_analysis_due(check, has_changed=has_changed, must_analyse=False)

    async def test_analysis_too_old(self, setup_catalog, fake_check, previous_check):
        await previous_check(config.OGC_ANALYSIS_MAX_AGE_DAYS + 1, ogc_metadata={"format": "wfs"})
        check = await fake_check(url=ANALYSED_URL)
        assert await Wfs.is_analysis_due(check, has_changed=False, must_analyse=False)

    async def test_only_failed_analyses(self, setup_catalog, fake_check, previous_check):
        await previous_check(
            1,
            parsing_started_at=datetime.now(timezone.utc),
            parsing_error="ogc_service_connection:error",
        )
        check = await fake_check(url=ANALYSED_URL)
        assert await Wfs.is_analysis_due(check, has_changed=False, must_analyse=False)

    async def test_analysed_on_another_url(self, setup_catalog, fake_check, previous_check):
        await previous_check(1, url="https://example.com/old/wfs", ogc_metadata={"format": "wfs"})
        check = await fake_check(url=ANALYSED_URL)
        assert await Wfs.is_analysis_due(check, has_changed=False, must_analyse=False)

    def test_analysis_job_needs_no_file(self):
        assert Wfs.analysis_job(file_name=None, resource_id="r", dataset_id="d") == Wfs.analyse
