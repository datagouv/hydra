import hashlib
import json
import uuid

from asyncpg import Record

from udata_hydra import context

# PostgreSQL system columns and hydra's own __id that must be renamed when
# a user CSV happens to use them as headers.  Shared across csv, parquet and
# geojson modules.
RESERVED_COLS = ("__id", "cmin", "cmax", "collation", "ctid", "tableoid", "xmin", "xmax")


def db_col_name(col: str) -> str:
    """Map a CSV column name to its actual PostgreSQL column name."""
    return f"{col}__hydra_renamed" if col.lower() in RESERVED_COLS else col


def parsing_table_name(url: str) -> str:
    """Name of the table a resource is parsed into, from its URL."""
    # `_purge_csv_tables` computes the same name in SQL, with `md5(url)`
    return hashlib.md5(url.encode("utf-8")).hexdigest()


# Matches the names built by `new_shadow_table_name`, to purge leftover shadow tables
SHADOW_TABLE_NAME_PATTERN = r"^[0-9a-f]{32}_s[0-9a-f]{4}$"


def new_shadow_table_name(table_name: str) -> str:
    """Random temporary name to load a parsing table under, before swapping it with the real one."""
    return f"{table_name}_s{uuid.uuid4().hex[:4]}"


def quote_ident(name: str) -> str:
    """Escape a PostgreSQL identifier to prevent SQL injection."""
    return '"' + name.replace('"', '""') + '"'


def convert_dict_values_to_json(data: dict) -> dict:
    """
    Convert values in dict that are dict to json for DB serialization
    TODO: this is suboptimal from asyncpg, dig into this
    https://magicstack.github.io/asyncpg/current/usage.html#example-automatic-json-conversion
    """
    return {k: json.dumps(v) if type(v) is dict else v for k, v in data.items()}


def compute_insert_query(table_name: str, data: dict, returning: str = "id") -> str:
    columns = ",".join([quote_ident(k) for k in data.keys()])
    # $1, $2...
    placeholders = ",".join([f"${x + 1}" for x in range(len(data.values()))])
    return f"""
        INSERT INTO "{table_name}" ({columns})
        VALUES ({placeholders})
        RETURNING {returning};
    """


def compute_update_query(table_name: str, data: dict, returning: str = "*") -> str:
    columns = data.keys()
    # $1, $2...
    placeholders = [f"${x + 1}" for x in range(len(data.values()))]
    set_clause = ",".join([f"{quote_ident(c)} = {v}" for c, v in zip(columns, placeholders)])
    return f"""
        UPDATE "{table_name}"
        SET {set_clause}
        WHERE id = ${len(placeholders) + 1}
        RETURNING {returning};
    """


async def update_table_record(table_name: str, record_id: int, data: dict) -> Record | None:
    data = convert_dict_values_to_json(data)
    q = compute_update_query(table_name, data)
    pool = await context.pool()
    return await pool.fetchrow(q, *data.values(), record_id)
