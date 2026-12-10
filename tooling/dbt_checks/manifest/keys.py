import duckdb
from dbt_bouncer.check_framework.decorator import check, fail

KEY_TYPES = {
    "tinyint",
    "smallint",
    "integer",
    "bigint",
    "hugeint",
    "utinyint",
    "usmallint",
    "uinteger",
    "ubigint",
    "uhugeint",
    "bignum",
    "varchar",
}


@check
def check_model_primary_key(model):
    """Require one declared primary key and use it for Oracle merge."""
    keys = [column for column in model.columns or {} if column.endswith("_pk")]
    if len(keys) != 1 or keys[0] == "_pk":
        fail(f"{model.name} must declare exactly one <entity>_pk column, found {keys}")

    key = keys[0]
    data_type = model.columns[key].data_type
    try:
        type_id = duckdb.sqltype(data_type).id if data_type else None
    except duckdb.Error:
        type_id = None
    if type_id not in KEY_TYPES:
        fail(
            f"{model.name}.{key} must declare an integer or string type, "
            f"got {data_type!r}"
        )

    publish = (model.config.meta or {}).get("publish")
    if not (
        isinstance(publish, dict)
        and publish.get("enabled") is True
        and publish.get("strategy") == "merge"
    ):
        return

    if publish.get("unique_key") != keys:
        fail(
            f"{model.name} must use {keys} as meta.publish.unique_key for Oracle merge"
        )

    incremental_key = model.config.unique_key
    if (
        model.config.materialized == "incremental"
        and incremental_key is not None
        and incremental_key not in (keys[0], keys)
    ):
        fail(f"{model.name} must use {keys[0]} as its dbt incremental unique_key")
