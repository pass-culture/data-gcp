"""GCS layout of one run: what each step reads and writes, per workflow.

The DAG passes only ``--run-path gs://<ml temp bucket>/linkage_item_<env>/linkage_<ts>`` and ``--workflow``.
Folders written by the DAG (BigQuery exports) and by ``preprocess`` are shared; the others sit under
``<run>/<workflow>/``. The DAG loads ``<run>/<workflow>/links/`` into ``sandbox.linked_<workflow>``.
"""

from dataclasses import dataclass

from src.config import WorkflowConfig

# Written by preprocess, read by every workflow's select step.
SOURCES_CLEAN = "sources_clean"
CANDIDATES_CLEAN = "candidates_clean"
# Written by the DAG (linkage_export_stats.sql, NDJSON) and read by the report step.
EXPORT_STATS = "export_stats"
# Written by the report step: the run's observability artifacts, also logged to MLflow.
REPORT = "report"


def run_folder(run_path: str, folder: str) -> str:
    """A run-level folder, shared by every workflow.

    >>> run_folder("gs://bucket/linkage_20261230T060000/", REPORT)
    'gs://bucket/linkage_20261230T060000/report'
    """
    return f"{run_path.rstrip('/')}/{folder}"


@dataclass(frozen=True)
class WorkflowPaths:
    run_path: str
    workflow: str

    def _shared(self, folder: str) -> str:
        return f"{self.run_path.rstrip('/')}/{folder}"

    def _own(self, folder: str, workflow: str | None = None) -> str:
        return f"{self.run_path.rstrip('/')}/{workflow or self.workflow}/{folder}"

    @property
    def sources_clean(self) -> str:
        return self._shared(SOURCES_CLEAN)

    @property
    def candidates_clean(self) -> str:
        return self._shared(CANDIDATES_CLEAN)

    @property
    def candidates(self) -> str:
        """Candidates of this workflow (select)."""
        return self._own("candidates")

    @property
    def products(self) -> str:
        """Product targets of this workflow (select, targets.type products)."""
        return self._own("targets")

    @property
    def retrieval(self) -> str:
        """Candidate → target pairs from the ANN search (retrieve)."""
        return self._own("retrieval")

    @property
    def matches(self) -> str:
        """Matched pairs, best score per candidate (match)."""
        return self._own("matches")

    @property
    def unmatched(self) -> str:
        """Candidates with no match (match), read by the workflows that name this one in from_unmatched_of."""
        return self._own("unmatched")

    @property
    def clusters(self) -> str:
        """Offers and the component they belong to (cluster)."""
        return self._own("clusters")

    @property
    def assigned(self) -> str:
        """Linked offers with their item_id and the match details (assign_ids), read by evaluate."""
        return self._own("assigned")

    @property
    def links(self) -> str:
        """Output contract (assign_ids): one row per linked offer, see src/common/contract.py."""
        return self._own("links")

    def unmatched_of(self, workflow: str) -> str:
        return self._own("unmatched", workflow)

    def targets(self, config: WorkflowConfig) -> str:
        """What the candidates are linked to: the product targets, or the candidates themselves."""
        return self.products if config.targets.type == "products" else self.candidates
