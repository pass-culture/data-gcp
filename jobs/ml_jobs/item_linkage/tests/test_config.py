import copy

import pytest
import yaml

from src.config import (
    WORKFLOWS_PATH,
    WorkflowConfig,
    load_workflow_config,
    workflow_names,
)

# Must match LINKAGE_WORKFLOWS in orchestration/dags/jobs/ml/link_items.py.
EXPECTED_STEPS = {
    "product": ["select", "retrieve", "match", "assign_ids", "evaluate"],
    "offer_cluster": [
        "select",
        "retrieve",
        "match",
        "cluster",
        "assign_ids",
        "evaluate",
    ],
}


def _raw(name: str) -> dict:
    return yaml.safe_load((WORKFLOWS_PATH / f"{name}.yaml").read_text())


def test_every_yaml_has_expected_steps():
    assert workflow_names() == sorted(EXPECTED_STEPS)
    for name, steps in EXPECTED_STEPS.items():
        config = load_workflow_config(name)
        assert config.steps == steps
        assert config.level == "item"


def test_unknown_workflow_fails():
    with pytest.raises(ValueError, match="Unknown workflow"):
        load_workflow_config("ean_group")


@pytest.mark.parametrize(
    "name, change, error",
    [
        ("product", lambda c: c["steps"].insert(1, "route"), "Unknown step"),
        ("product", lambda c: c["steps"].reverse(), "in this order"),
        ("product", lambda c: c["steps"].remove("match"), "Missing required step"),
        (
            "product",
            lambda c: c["steps"].remove("retrieve"),
            "retrieve step and its section",
        ),
        (
            "offer_cluster",
            lambda c: c.pop("clustering"),
            "cluster step and its section",
        ),
        ("product", lambda c: c["candidates"].update(type="items"), "type"),
        ("product", lambda c: c["targets"].update(type="existing_groups"), "type"),
        (
            "product",
            lambda c: c["matching"]["features"]["oeuvre"].update(method="soundex"),
            "method",
        ),
        ("product", lambda c: c["matching"].update(rank_by="title"), "rank_by"),
        ("product", lambda c: c.update(link_method="product"), "link_method"),
        (
            "product",
            lambda c: c["identity"].update(resolve_reference=["oldest_id"]),
            "resolve_reference",
        ),
        (
            "offer_cluster",
            lambda c: c["identity"].update(id_prefix="cluster-"),
            "id_prefix",
        ),
        (
            "product",
            lambda c: c["candidates"].update(exclude_subcategories_of="offer_cluster"),
            "exactly one",
        ),
        ("product", lambda c: c["retrieval"].update(distance=0.2), "distance"),
    ],
)
def test_invalid_config_fails(name, change, error):
    raw = copy.deepcopy(_raw(name))
    change(raw)
    with pytest.raises(ValueError, match=error):
        WorkflowConfig(**raw)
