from datetime import timedelta
from pathlib import Path
from shutil import copyfile, copytree, ignore_patterns, rmtree
from tempfile import TemporaryDirectory

import yaml

from tooling.activities_demo.fixtures import ANOMALY_DAY, timestamp

SCENES = Path(__file__).resolve().parent / "scenes"


def prepare_project(source: Path, target: Path, scene: str) -> None:
    """Deploy a rehearsal scene into a separate dbt project."""
    target.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=target.parent) as directory:
        project = Path(directory) / "project"
        copytree(
            source, project, ignore=ignore_patterns("dbt_packages", "target", "logs")
        )
        (project / "dbt_packages").symlink_to(
            source / "dbt_packages", target_is_directory=True
        )

        config_file = project / "dbt_project.yml"
        config = yaml.safe_load(config_file.read_text())
        models = config["models"]
        reporting = models["activities"]["reporting"]
        if scene in {"initial", "key_repair"}:
            copyfile(
                SCENES / "int_activities_current_winter.sql",
                project / "models/intermediate/int_activities_current.sql",
            )
        if scene == "initial":
            copyfile(
                SCENES / "rpt_activities_guid.sql",
                project / "models/reporting/rpt_activities.sql",
            )
            del reporting["rpt_activities"]

        if scene in {"initial", "key_repair", "fall"}:
            models["activities"]["intermediate"]["int_activity_score_summary"] = {
                "+enabled": False
            }
            reporting["rpt_activity_score_summary"] = {"+enabled": False}
            exposure_path = project / "models/reporting/_reporting__exposures.yml"
            exposures = yaml.safe_load(exposure_path.read_text())
            exposures["exposures"][0]["depends_on"] = ["ref('rpt_activities')"]
            exposure_path.write_text(yaml.safe_dump(exposures, sort_keys=False))

        if scene == "monitoring":
            config["vars"]["custom_run_started_at"] = timestamp(
                ANOMALY_DAY + timedelta(days=1)
            )
            reporting["rpt_activities"]["+alias"] = "rpt_activities_anomaly"
            reporting["rpt_activity_score_summary"] = {
                "+alias": "rpt_activity_score_anomaly"
            }
        else:
            models["elementary"]["+enabled"] = False
            properties = (
                project / "models/staging/activities/_stg_activities__models.yml"
            )
            staging = yaml.safe_load(properties.read_text())
            stg = staging["models"][0]
            for entry in (stg, *stg["columns"]):
                if "data_tests" in entry:
                    entry["data_tests"] = [
                        test
                        for test in entry["data_tests"]
                        if not isinstance(test, dict)
                        or not next(iter(test)).startswith("elementary.")
                    ]
            properties.write_text(yaml.safe_dump(staging, sort_keys=False))

        config_file.write_text(yaml.safe_dump(config, sort_keys=False))
        if target.exists():
            rmtree(target)
        project.replace(target)
