import os
from pathlib import Path
from typing import Annotated

from dbt_bouncer.check_framework.decorator import check, fail
from pydantic import Field


@check
def check_seed_csv_size(seed, *, max_bytes: Annotated[int, Field(gt=0)]):
    """Limit the size of the seed CSV in the dbt project."""
    project_dir = Path(os.environ.get("DBT_PROJECT_DIR") or ".")
    csv_file = project_dir / seed.original_file_path
    try:
        size = csv_file.stat().st_size
    except OSError as error:
        fail(f"Could not measure seed CSV {csv_file}: {error.strerror}")

    if size > max_bytes:
        fail(
            f"Seed CSV {seed.original_file_path} is {size} bytes, limit is {max_bytes}"
        )
