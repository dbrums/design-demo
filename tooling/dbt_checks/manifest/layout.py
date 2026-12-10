from pathlib import PurePosixPath

from dbt_bouncer.check_framework.decorator import check, fail


@check
def check_source_layout(source):
    """Match the source YAML's folder and filename stem to the declared source."""
    name = source.source_name
    path = PurePosixPath(source.original_file_path)
    # The built-in properties check validates the prefix and extension.
    stem = path.stem.removeprefix("_").removesuffix("__sources")
    if path.parent.parts != ("models", "staging", name) or stem != name:
        expected = f"models/staging/{name}/_{name}__sources.yml"
        fail(f"Source {name} must be declared in {expected}")
