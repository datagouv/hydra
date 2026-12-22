import json
import os
from abc import ABC, abstractmethod
from collections.abc import Callable
from pathlib import Path
from typing import Any

from udata_hydra.utils import storage_path


class DataFormat(ABC):
    file_name: str
    standard_mime_type: str
    valid_mime_types: set[str]
    filesize: int
    max_filesize_allowed: int
    further_analysis: bool = False
    check_url: str | None = None
    inspection: dict
    resource_id: str | None = None
    dataset_id: str | None = None

    def __init__(
        self,
        *,
        file_name: str | None = None,
        table_name: str | None = None,
        inspection: dict | None = None,
        resource_id: str | None = None,
        dataset_id: str | None = None,
    ) -> None:
        if file_name:
            self.file_name = file_name
            self.filesize = os.path.getsize(self.path)
        elif table_name:
            self.table_name = table_name
        else:
            raise ValueError("A DataFormat must have either a file_name or a table_name")
        if inspection:
            # passing it on
            self.inspection = inspection
        if resource_id:
            self.resource_id = resource_id
        if dataset_id:
            self.dataset_id = dataset_id

    @property
    def path(self) -> Path:
        return storage_path(self.file_name)

    def __call__(self, *args, **kwargs):
        return self.__class__(*args, **kwargs)

    @classmethod
    def detect_from_check(cls, check: dict, **kwargs) -> bool:
        # this method may require other arguments for specific formats
        headers: dict = json.loads(check.get("headers") or "{}")
        return any(
            headers.get("content-type", "").lower().startswith(ct) for ct in cls.valid_mime_types
        ) or (cls.check_url is not None and cls.check_url in check.get("url", ""))

    @classmethod
    def detect_from_catalog_format(cls, format: str | None) -> bool:
        # overridden in specific formats
        # the catalog sometimes holds the mime type without its prefix,
        # e.g. "vnd.apache.parquet" for "application/vnd.apache.parquet"
        return format in {
            cls.__name__.lower(),
            cls.standard_mime_type.split("/")[-1],
        }

    @classmethod
    async def is_analysis_due(cls, check: dict, has_changed: bool, must_analyse: bool) -> bool:
        """Whether the resource should be analysed: by default when it has changed,
        or must be analysed anyway (forced, first check, new URL)"""
        return has_changed or must_analyse

    @classmethod
    def analysis_job(
        cls, file_name: str | None, resource_id: str, dataset_id: str
    ) -> Callable[..., Any]:
        """The analysis to enqueue, which works on the downloaded file by default"""
        return cls(file_name=file_name, resource_id=resource_id, dataset_id=dataset_id).analyse

    @abstractmethod
    async def analyse(self, check: dict, debug_insert: bool = False, force_analysis: bool = False):
        """force_analysis: analyse from scratch, without relying on a previous analysis"""
