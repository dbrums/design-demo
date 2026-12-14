from dbt_bouncer.check_framework.decorator import check, fail

LOAD_SELECTOR = "model.cyber_dbt.selected_loads"
LOAD_PREDICATE = "macro.cyber_dbt.selected_load_predicate"


@check
def check_staging_dependencies(model, ctx):
    """Allow one business source and its load controls in staging."""
    parents = set(model.depends_on.nodes or [])
    business_sources = {
        parent
        for parent in parents
        if parent.startswith("source.") and not parent.endswith("._dlt_loads")
    }
    load_controls = {
        f"{source.rsplit('.', 1)[0]}._dlt_loads" for source in business_sources
    }
    unexpected = parents - business_sources - load_controls - {LOAD_SELECTOR}
    if len(business_sources) != 1 or unexpected:
        fail(
            f"{model.name} must depend on exactly one business source and may also "
            f"use its _dlt_loads source and {LOAD_SELECTOR}. Found {sorted(parents)}"
        )

    source_id = next(iter(business_sources))
    load_control = f"{source_id.rsplit('.', 1)[0]}._dlt_loads"
    macros = model.depends_on.macros or []
    if load_control in ctx.manifest_obj.manifest.sources and (
        LOAD_SELECTOR not in parents or LOAD_PREDICATE not in macros
    ):
        fail(f"{model.name} must use cyber_dbt.selected_load_predicate for {source_id}")
