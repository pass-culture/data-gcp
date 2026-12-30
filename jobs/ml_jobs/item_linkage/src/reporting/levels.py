"""What the report needs to know about a level and its workflows: the only place to touch for a new one.

A level is what members are grouped into, with its own output contract and mapping:
- `item`: offers grouped into items (item_offer_mapping), by the product, offer_cluster (and ean) workflows;
- `work` (plan step 6): items grouped into works (item_work_mapping), by the book_work workflow. Add its
  ReportLevel to LEVELS when its contract exists.

A workflow needs nothing here: its traits come from its config (WorkflowTraits.from_config).
"""

from dataclasses import dataclass

from src.config import WorkflowConfig
from src.constants import PRODUCT_ID_PREFIX
from src.workflows.paths import CANDIDATES_CLEAN, EXPORT_STATS


@dataclass(frozen=True)
class ReportLevel:
    """One level of the linkage, as the report reads it.

    Attributes:
        name: config `level` value, the singular noun of a group; also the report folder, report/<name>/.
        members: plural noun of what is linked (metric names, plot titles).
        groups: plural noun of what members are linked to.
        candidates_folder: run folder of the level's candidates, shared by its workflows.
        candidate_id_column: candidate id column; a candidate no workflow links is its own group.
        member_prefix: prefix of candidate ids that the contract's member column drops (offer-42 → 42).
        member_column: member column of the links contract.
        group_column: group column of the links contract.
        previous_group_column: the candidate's group in the previous mapping.
        previous_method_column: link_method of the candidate in the previous mapping.
        label_columns: candidate columns shown in the largest groups and ties tables (name first).
        export_stats_folder: run folder of the stats the DAG counts on what is not a candidate.
    """

    name: str
    members: str
    groups: str
    candidates_folder: str
    candidate_id_column: str
    member_prefix: str
    member_column: str
    group_column: str
    previous_group_column: str
    previous_method_column: str
    label_columns: tuple[str, ...]
    export_stats_folder: str


ITEM_LEVEL = ReportLevel(
    name="item",
    members="offers",
    groups="items",
    candidates_folder=CANDIDATES_CLEAN,
    candidate_id_column="item_id",
    member_prefix="offer-",
    member_column="offer_id",
    group_column="item_id",
    previous_group_column="previous_item_id",
    previous_method_column="previous_link_method",
    label_columns=("offer_name", "offer_subcategory_id"),
    export_stats_folder=EXPORT_STATS,
)
LEVELS = {level.name: level for level in [ITEM_LEVEL]}


@dataclass(frozen=True)
class WorkflowTraits:
    """What the report does for one workflow, derived from its config.

    Attributes:
        name: the workflow.
        link_method: its link_method in the mapping: how the report finds the workflow of a previous link.
        id_prefix: prefix of the ids it creates; only a fallback for exports without previous_link_method,
            since a workflow may create several kinds of id (EAN: product-* or ean-*).
        mergeable: its groups can merge, split or be renamed: their id follows a member (id_from anchor).
            A group whose id is a reference (a product, an EAN) can only grow, shrink, appear or die.
        retrieves: it has a retrieve step (retrieval stats).
        self_targets: its targets are its own candidates (share of candidates whose only neighbour is self).
        matches_targets: its matches pair candidates with targets that may tie (tie table from matches).
        score_column: matches column of the score that ranks the best match.
    """

    name: str
    link_method: str
    id_prefix: str
    mergeable: bool
    retrieves: bool
    self_targets: bool
    matches_targets: bool
    score_column: str

    @classmethod
    def from_config(cls, config: WorkflowConfig) -> "WorkflowTraits":
        """
        >>> from src.config import load_workflow_config
        >>> traits = WorkflowTraits.from_config(load_workflow_config("offer_cluster"))
        >>> traits.id_prefix, traits.mergeable, traits.self_targets, traits.matches_targets
        ('item_cluster_o', True, True, False)
        """
        by_target = config.identity.id_from == "target"
        return cls(
            name=config.name,
            link_method=config.link_method,
            id_prefix=PRODUCT_ID_PREFIX if by_target else config.identity.id_prefix,
            mergeable=config.identity.id_from == "anchor",
            retrieves="retrieve" in config.steps,
            self_targets=config.targets.type == "self",
            matches_targets=by_target,
            score_column=f"{config.matching.rank_by}_score",
        )


def levels_of(configs: list[WorkflowConfig]) -> dict[str, list[WorkflowConfig]]:
    """The run's workflows by level, in run order.

    Raises:
        ValueError: a level the report does not know (add its ReportLevel to LEVELS).

    >>> from src.config import load_workflow_config
    >>> {level: [c.name for c in configs] for level, configs in levels_of(
    ...     [load_workflow_config("product"), load_workflow_config("offer_cluster")]).items()}
    {'item': ['product', 'offer_cluster']}
    """
    by_level: dict[str, list[WorkflowConfig]] = {}
    for config in configs:
        if config.level not in LEVELS:
            raise ValueError(
                f"No report level '{config.level}' (workflow {config.name}): add it to src/reporting/levels.py"
            )
        by_level.setdefault(config.level, []).append(config)
    return by_level
