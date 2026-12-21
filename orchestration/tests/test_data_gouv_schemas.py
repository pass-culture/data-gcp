"""The data.gouv.fr schemas list what is published: they must match the dbt models."""

import json
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).parents[2]
MODELS = ROOT / "orchestration/dags/data_gcp_dbt/models/export/data_gouv/_schema"
SCHEMAS = ROOT / "data_gouv/schemas"
PREFIX = "exp_data_gouv__"
TYPES = {
    "DATE": "date",
    "STRING": "string",
    "BOOL": "boolean",
    "INT64": "integer",
    "NUMERIC": "number",
}
# totals owned by INSEE and ADAGE, only used to compute rates
PRIVATE_COLUMNS = ("total_population", "total_eligible_students")


def latest_schema(resource):
    versions = (SCHEMAS / resource).iterdir()
    latest = max(versions, key=lambda p: [int(part) for part in p.name.split(".")])
    return json.loads((latest / "schema.json").read_text(encoding="utf-8"))


def model_columns(resource):
    content = yaml.safe_load((MODELS / f"{PREFIX}{resource}.yml").read_text())
    return content["models"][0]["columns"]


RESOURCES = sorted(p.stem.removeprefix(PREFIX) for p in MODELS.glob("*.yml"))


def test_every_model_has_a_schema():
    assert sorted(p.name for p in SCHEMAS.iterdir() if p.is_dir()) == RESOURCES


@pytest.mark.parametrize("resource", RESOURCES)
def test_schema_matches_the_model(resource):
    model = [(c["name"], TYPES[c["data_type"]]) for c in model_columns(resource)]
    schema = [(f["name"], f["type"]) for f in latest_schema(resource)["fields"]]
    assert schema == model


@pytest.mark.parametrize("resource", RESOURCES)
def test_private_totals_are_not_published(resource):
    names = [c["name"] for c in model_columns(resource)]
    names += [f["name"] for f in latest_schema(resource)["fields"]]
    assert not [name for name in names if name.startswith(PRIVATE_COLUMNS)]
