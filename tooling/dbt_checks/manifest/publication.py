from dbt_bouncer.check_framework.decorator import check, fail


@check
def check_oracle_publication(model):
    """Check the metadata and column contract of models opted into Oracle."""
    meta = model.config.meta or {}
    if "publish" not in meta:
        return

    publish = meta["publish"]
    if not isinstance(publish, dict) or not isinstance(publish.get("enabled"), bool):
        fail("meta.publish must be a mapping with a boolean enabled setting")
    if not publish["enabled"]:
        return

    if publish.get("destination") != "oracle":
        fail("Enabled publication requires meta.publish.destination: oracle")
    strategy = publish.get("strategy")
    if strategy not in ("replace", "append", "merge"):
        fail("meta.publish.strategy must be replace, append, or merge")

    columns = model.columns
    if not columns or any(not column.data_type for column in columns.values()):
        fail("Oracle publication requires declared columns with data_type")
    if model.language == "sql" and (not model.contract or not model.contract.enforced):
        fail("SQL models published to Oracle require contract.enforced: true")

    if strategy == "merge":
        keys = publish.get("unique_key")
        if not isinstance(keys, list) or not keys:
            fail("Oracle merge requires meta.publish.unique_key as a non-empty list")
        if any(not isinstance(key, str) or key not in columns for key in keys):
            fail("Oracle merge keys must name declared model columns")
        if len(set(keys)) != len(keys):
            fail("Oracle merge keys must be distinct")
