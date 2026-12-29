"""Workflow configs: one YAML per workflow in configs/workflows/, validated before any data is read.

A workflow declares what it links (``candidates``), what it links them to (``targets``) and the steps it
runs. The DAG's ``LINKAGE_WORKFLOWS`` lists the same names and steps; ``check_constraints.py --step 3``
and ``tests/test_config.py`` keep the two in line.
"""

import pathlib
from typing import Literal, Optional

import yaml
from loguru import logger
from pydantic import BaseModel, ConfigDict, Field, model_validator

from src.constants import CLUSTER_ID_PREFIX

# configs/ lives at the job root, one level up from this file's src/ package.
WORKFLOWS_PATH = pathlib.Path(__file__).parent.parent / "configs" / "workflows"

# Every step a workflow can run, in the order the DAG runs them.
STEPS = ("select", "retrieve", "match", "cluster", "assign_ids", "evaluate")
REQUIRED_STEPS = ("select", "match", "assign_ids")

# String comparisons supported by recordlinkage.Compare.string, plus exact equality.
MATCHING_METHODS = Literal[
    "exact",
    "jaro",
    "jarowinkler",
    "levenshtein",
    "damerau_levenshtein",
    "qgram",
    "cosine",
    "smith_waterman",
    "lcs",
]


class _Section(BaseModel):
    # A misspelt key fails instead of being ignored.
    model_config = ConfigDict(extra="forbid")


class Candidates(_Section):
    """What the workflow links. Exactly one of subcategories / exclude_subcategories_of."""

    type: Literal["offers"]
    subcategories: Optional[list[str]] = None
    exclude_subcategories_of: Optional[str] = None
    from_unmatched_of: Optional[str] = None
    scope: Literal["all"] = "all"

    @model_validator(mode="after")
    def _one_subcategory_rule(self) -> "Candidates":
        if (self.subcategories is None) == (self.exclude_subcategories_of is None):
            raise ValueError(
                "candidates needs exactly one of subcategories / exclude_subcategories_of"
            )
        return self


class Targets(_Section):
    """What the candidates are linked to: backend products, or the candidates themselves."""

    type: Literal["products", "self"]
    subcategories: Optional[list[str]] = None

    @model_validator(mode="after")
    def _subcategories_only_for_products(self) -> "Targets":
        if (self.type == "products") != (self.subcategories is not None):
            raise ValueError("targets.subcategories is required for products only")
        return self


class Retrieval(_Section):
    method: Literal["ann"]
    filters: list[str] = Field(min_length=1)
    distance_upper_bound: float = Field(gt=0)


class MatchingFeature(_Section):
    method: MATCHING_METHODS
    threshold: float = Field(ge=0, le=1)
    missing_value: float = 0


class Matching(_Section):
    features: dict[str, MatchingFeature] = Field(min_length=1)
    matches_required: int = Field(ge=1)
    # Feature whose score keeps the best match of each candidate.
    rank_by: str

    @model_validator(mode="after")
    def _consistent(self) -> "Matching":
        if self.matches_required > len(self.features):
            raise ValueError("matching.matches_required exceeds the number of features")
        if self.rank_by not in self.features:
            raise ValueError(f"matching.rank_by '{self.rank_by}' is not a feature")
        return self


class Clustering(_Section):
    method: Literal["connected_components"]
    # A component is kept when it has at least this many matched pairs, self-pairs included.
    min_edges: int = Field(ge=1)


class Identity(_Section):
    """How a linked offer gets its item_id. The id formats are fixed (plan invariant 1)."""

    id_from: Literal["target", "anchor"]
    resolve_reference: Optional[list[Literal["previous_id", "oldest_id"]]] = None
    id_prefix: Optional[str] = None

    @model_validator(mode="after")
    def _known_rule(self) -> "Identity":
        if self.id_from == "target" and self.resolve_reference != [
            "previous_id",
            "oldest_id",
        ]:
            raise ValueError(
                "identity.resolve_reference must be [previous_id, oldest_id] "
                "(the tie-break implemented by resolve_product_ties)"
            )
        if self.id_from == "anchor" and self.id_prefix != CLUSTER_ID_PREFIX:
            raise ValueError(f"identity.id_prefix must be {CLUSTER_ID_PREFIX}")
        return self


class WorkflowConfig(_Section):
    name: str
    level: Literal["item"]
    # Stored in item_offer_mapping: the values never change (plan invariant 2).
    link_method: Literal["product_linkage", "offer_clustering"]
    steps: list[str]
    candidates: Candidates
    targets: Targets
    retrieval: Optional[Retrieval] = None
    matching: Matching
    clustering: Optional[Clustering] = None
    identity: Identity

    @model_validator(mode="after")
    def _steps_and_sections(self) -> "WorkflowConfig":
        unknown = [step for step in self.steps if step not in STEPS]
        if unknown:
            raise ValueError(f"Unknown step(s) {unknown}. Known: {list(STEPS)}")
        if self.steps != [step for step in STEPS if step in self.steps]:
            raise ValueError(
                f"steps must be in this order, without repeats: {list(STEPS)}"
            )
        missing = [step for step in REQUIRED_STEPS if step not in self.steps]
        if missing:
            raise ValueError(f"Missing required step(s): {missing}")
        for step, section in (
            ("retrieve", self.retrieval),
            ("cluster", self.clustering),
        ):
            if (step in self.steps) != (section is not None):
                raise ValueError(
                    f"The {step} step and its section go together: "
                    f"steps has {step} = {step in self.steps}, section present = {section is not None}"
                )
        if (self.identity.id_from == "anchor") != (self.clustering is not None):
            raise ValueError(
                "identity.id_from anchor needs a clustering section, and only then"
            )
        return self


def workflow_names() -> list[str]:
    """Names of the workflows that have a config file."""
    return sorted(path.stem for path in WORKFLOWS_PATH.glob("*.yaml"))


def load_workflow_config(name: str) -> WorkflowConfig:
    """Load and validate configs/workflows/<name>.yaml.

    Also checks that the workflows it refers to (exclude_subcategories_of, from_unmatched_of) have a
    config, so a wrong name fails before any data is read.

    Raises:
        ValueError: unknown workflow, empty file, invalid config or unknown referenced workflow.
    """
    known = workflow_names()
    if name not in known:
        raise ValueError(f"Unknown workflow '{name}'. Known: {known}")
    path = WORKFLOWS_PATH / f"{name}.yaml"
    logger.info(f"Loading workflow config from: {path}")
    with open(path, mode="r", encoding="utf-8") as config_file:
        raw = yaml.safe_load(config_file)
    if not isinstance(raw, dict):
        raise ValueError(f"{path.name} must be a mapping")
    config = WorkflowConfig(**raw)
    if config.name != name:
        raise ValueError(f"{path.name} has name '{config.name}': it must be '{name}'")
    for key in ("exclude_subcategories_of", "from_unmatched_of"):
        ref = getattr(config.candidates, key)
        if ref is not None and ref not in known:
            raise ValueError(
                f"candidates.{key}: unknown workflow '{ref}'. Known: {known}"
            )
    return config


def excluded_subcategories(config: WorkflowConfig) -> list[str]:
    """Subcategories the workflow leaves out: the candidates' subcategories of the workflow it names."""
    ref = config.candidates.exclude_subcategories_of
    if ref is None:
        return []
    other = load_workflow_config(ref)
    if other.candidates.subcategories is None:
        raise ValueError(f"{ref} has no candidates.subcategories to exclude")
    return other.candidates.subcategories
