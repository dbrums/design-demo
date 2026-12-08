import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CYBER_DBT = Path("airflow/dags/support/common/dbt")


@pytest.fixture
def installed_dbt_project(tmp_path):
    def install(project_path: Path, *, dbt_python: str | Path = sys.executable) -> Path:
        # Preserve the source layout so dbt resolves the real relative dependency.
        project = tmp_path / project_path
        ignore = shutil.ignore_patterns("target", "logs", "dbt_packages", ".user.yml")
        shutil.copytree(PROJECT_ROOT / project_path, project, ignore=ignore)
        shutil.copytree(PROJECT_ROOT / CYBER_DBT, tmp_path / CYBER_DBT, ignore=ignore)
        result = subprocess.run(
            [
                str(dbt_python),
                "-m",
                "dbt.cli.main",
                "deps",
                "--project-dir",
                str(project),
            ],
            env={**os.environ, "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"},
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
        assert result.returncode == 0, result.stdout + result.stderr
        return project

    return install
