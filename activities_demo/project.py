from datetime import timedelta
from pathlib import Path
from shutil import copyfile

import yaml

from activities_demo.fixtures import ANOMALY_DAY, timestamp

SCENES = Path(__file__).resolve().parent / "scenes"
DBT_MODELS = SCENES.with_name("dbt_models")
STAGING = Path("models/staging/activities")
INTERMEDIATE = Path("models/intermediate")
REPORTING = Path("models/reporting")
PROPERTIES = (
    STAGING / "_stg_activities__models.yml",
    INTERMEDIATE / "_intermediate__models.yml",
    REPORTING / "_reporting__models.yml",
)
EXPOSURES = REPORTING / "_reporting__exposures.yml"
CONFIG = "dbt_project.yml"
AGGREGATES = ("int_activity_score_summary", "rpt_activity_score_summary")


def read_yaml(path: Path) -> dict:
    return yaml.safe_load(path.read_text())


def write_yaml(path: Path, content: dict) -> None:
    path.write_text(yaml.safe_dump(content, sort_keys=False))


def model_and_columns(model: dict) -> dict:
    return {None: model, **{column["name"]: column for column in model["columns"]}}


def is_elementary(test: str | dict) -> bool:
    return isinstance(test, dict) and next(iter(test)).startswith("elementary.")


def install_models(project: Path) -> None:
    """Replace Copier's example models and keep the generated project and macros."""
    profile = project / "profiles.yml"
    config = read_yaml(project / CONFIG)
    if config["name"] != "activities":
        raise ValueError("Create the activities project with Copier first.")
    # Use the same UTC settings in developer and Airflow builds.
    profile_contents = read_yaml(profile)
    output = profile_contents["activities"]["outputs"]["dev"]
    output["settings"] = {"TimeZone": "UTC"}
    write_yaml(profile, profile_contents)

    copyfile(
        DBT_MODELS / STAGING / "stg_activities.sql",
        project / STAGING / "stg_activities.sql",
    )
    copyfile(
        DBT_MODELS / STAGING / "_activities__sources.yml",
        project / STAGING / "_activities__sources.yml",
    )
    copyfile(
        SCENES / "int_activities_current_winter.sql",
        project / INTERMEDIATE / "int_activities_current.sql",
    )
    copyfile(
        SCENES / "rpt_activities_guid.sql", project / REPORTING / "rpt_activities.sql"
    )
    for path in PROPERTIES:
        properties = read_yaml(DBT_MODELS / path)
        properties["models"] = [
            model for model in properties["models"] if model["name"] not in AGGREGATES
        ]
        for model in properties["models"]:
            for node in model_and_columns(model).values():
                node.pop("data_tests", None)
        if path == PROPERTIES[-1]:
            model_and_columns(properties["models"][0])["activity_pk"]["description"] = (
                "GUID assigned by the source."
            )
        write_yaml(project / path, properties)

    exposures = read_yaml(DBT_MODELS / EXPOSURES)
    exposures["exposures"][0]["depends_on"] = ["ref('rpt_activities')"]
    write_yaml(project / EXPOSURES, exposures)
    (project / REPORTING / "rpt_example_events.sql").unlink(missing_ok=True)
    (project / STAGING / "stg_example_events.sql").unlink(missing_ok=True)


def add_package(project: Path, name: str) -> None:
    path = project / "packages.yml"
    packages = read_yaml(path)
    package = next(
        item
        for item in read_yaml(DBT_MODELS / "packages.yml")["packages"]
        if item.get("package") == name
    )
    if package not in packages["packages"]:
        packages["packages"].append(package)
        write_yaml(path, packages)


def add_tests(project: Path, *, elementary: bool = False) -> None:
    """Install tests for the models currently deployed in the walkthrough."""
    for path in PROPERTIES[:1] if elementary else PROPERTIES:
        properties = read_yaml(project / path)
        reference = {
            model["name"]: model for model in read_yaml(DBT_MODELS / path)["models"]
        }
        for model in properties["models"]:
            expected = model_and_columns(reference[model["name"]])
            for name, node in model_and_columns(model).items():
                for test in expected[name].get("data_tests", ()):
                    if is_elementary(test) == elementary:
                        tests = node.setdefault("data_tests", [])
                        if test not in tests:
                            tests.append(test)
        write_yaml(project / path, properties)


def repair_key(project: Path) -> None:
    config = read_yaml(project / CONFIG)
    config["models"]["activities"]["reporting"]["rpt_activities"] = {
        "+alias": "rpt_activities_by_zone"
    }
    write_yaml(project / CONFIG, config)
    copyfile(
        DBT_MODELS / REPORTING / "rpt_activities.sql",
        project / REPORTING / "rpt_activities.sql",
    )
    properties = read_yaml(project / PROPERTIES[-1])
    original = read_yaml(DBT_MODELS / PROPERTIES[-1])["models"][0]
    column = model_and_columns(properties["models"][0])["activity_pk"]
    column["description"] = model_and_columns(original)["activity_pk"]["description"]
    write_yaml(project / PROPERTIES[-1], properties)


def include_fall(project: Path) -> None:
    file = INTERMEDIATE / "int_activities_current.sql"
    copyfile(DBT_MODELS / file, project / file)


def add_aggregate(project: Path) -> None:
    for model, path, extension in zip(
        AGGREGATES, PROPERTIES[1:], (".py", ".sql"), strict=True
    ):
        file = path.parent / (model + extension)
        copyfile(DBT_MODELS / file, project / file)
        properties = read_yaml(project / path)
        if not any(item["name"] == model for item in properties["models"]):
            definition = next(
                item
                for item in read_yaml(DBT_MODELS / path)["models"]
                if item["name"] == model
            )
            properties["models"].append(definition)
            write_yaml(project / path, properties)
    copyfile(DBT_MODELS / EXPOSURES, project / EXPOSURES)


def add_elementary(project: Path) -> None:
    config = read_yaml(project / CONFIG)
    config["vars"]["custom_run_started_at"] = timestamp(ANOMALY_DAY + timedelta(days=1))
    config["models"]["elementary"] = {"+schema": "elementary"}
    write_yaml(project / CONFIG, config)
    copyfile(DBT_MODELS / "selectors.yml", project / "selectors.yml")
    add_tests(project, elementary=True)
    add_package(project, "elementary-data/elementary")
