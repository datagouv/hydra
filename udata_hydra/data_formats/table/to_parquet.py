import logging
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq

from udata_hydra.analysis import helpers
from udata_hydra.conversion.schema import PYTHON_TYPE_TO_PA
from udata_hydra.data_formats.table import Table
from udata_hydra.db import db_col_name, quote_ident
from udata_hydra.utils import storage_path
from udata_hydra.utils.http import format_utc_datetime

if TYPE_CHECKING:
    from udata_hydra.data_formats import Parquet

DEFAULT_PARQUET_FILENAME = "converted_from_db.parquet"
BATCH_SIZE = 50_000
log = logging.getLogger("udata-hydra")


async def db_to_parquet(table: Table) -> "Parquet":
    """Build a Parquet file by reading directly from the PostgreSQL CSV table,
    avoiding a second read + cast pass over the original file."""
    from udata_hydra import context
    from udata_hydra.data_formats import Parquet

    log.debug(f"Converting db table to parquet for {table.resource_id}")

    pool = await context.pool("csv")

    original_cols = list(table.inspection["columns"].keys())
    mapping: dict[str, str] = table.inspection.get("columns_mapping", {})
    db_cols = [db_col_name(c, mapping) for c in original_cols]
    cols_sql = ", ".join(quote_ident(c) for c in db_cols)

    # a table name is the hash of the resource url, so each re-ingestion adds an entry:
    # the latest one describes the current table content
    index_entry = await pool.fetchrow(
        "SELECT csv_detective, created_at FROM tables_index "
        "WHERE parsing_table = $1 ORDER BY created_at DESC LIMIT 1",
        table.table_name,
    )
    schema = pa.schema(
        [
            # the type of the table column: aware datetimes are stored as timestamptz
            pa.field(c, PYTHON_TYPE_TO_PA[helpers.get_python_type(table.inspection["columns"][c])])
            for c in original_cols
        ],
        # the file must be self-sufficient for readers that don't have access to `tables_index`
        metadata={
            "csv_detective": index_entry["csv_detective"],
            "created_at": format_utc_datetime(index_entry["created_at"]),
        },
    )

    parquet_name = (
        f"{table.resource_id}.parquet"
        if table.resource_id is not None
        else DEFAULT_PARQUET_FILENAME
    )
    writer = pq.ParquetWriter(storage_path(parquet_name), schema, compression="zstd")

    try:
        async with pool.acquire() as conn:
            async with conn.transaction():
                # __id is the rank of the row in the source file, which readers of the parquet
                # (api-tabular on DuckDB) get back from the position of the row in this file
                stmt = await conn.prepare(
                    f'SELECT {cols_sql} FROM {quote_ident(table.table_name)} ORDER BY "__id"'
                )
                cursor = await stmt.cursor()
                while batch := await cursor.fetch(BATCH_SIZE):
                    pq_table = pa.table(
                        {
                            orig: [row[db_col] for row in batch]
                            for orig, db_col in zip(original_cols, db_cols)
                        },
                        schema=schema,
                    )
                    if writer:
                        writer.write_table(pq_table)
    finally:
        if writer:
            writer.close()

    return Parquet(
        file_name=parquet_name,
        inspection=table.inspection,
        resource_id=table.resource_id,
        dataset_id=table.dataset_id,
    )
