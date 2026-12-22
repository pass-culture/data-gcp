"""MLflow params describing one linkage run: DAG params and matching settings."""

import json
import subprocess

from src.common.constants import ENV_SHORT_NAME
from src.matching.constants import (
    MATCHES_REQUIRED,
    MATCHING_FEATURES,
    N_PROBES,
    NUM_PARTITIONS,
    NUM_SUB_VECTORS,
    REFINE_FACTOR,
    SEMANTIC_RETRIEVAL_UPPER_BOUND,
)


def build_run_params(dag_params: dict, dag_run_id: str) -> dict[str, str]:
    """
    MLflow params of one linkage run: the DAG params and the matching settings.

    Args:
        dag_params (dict): The DAG run params (`{{ params }}`).
        dag_run_id (str): The Airflow DAG run id (`{{ run_id }}`).

    Returns:
        dict[str, str]: Param name -> value. Lists and dicts are JSON-encoded, so
        `["product_linkage"]` stays readable and comparable across runs.
    """
    params = {
        f"dag_{name}": json.dumps(value) if isinstance(value, list | dict) else value
        for name, value in dag_params.items()
    }
    params.update(
        {
            "dag_run_id": dag_run_id,
            "env": ENV_SHORT_NAME,
            "retrieval_distance_upper_bound": SEMANTIC_RETRIEVAL_UPPER_BOUND,
            "retrieval_n_probes": N_PROBES,
            "retrieval_refine_factor": REFINE_FACTOR,
            "index_num_partitions": NUM_PARTITIONS,
            "index_num_sub_vectors": NUM_SUB_VECTORS,
            "matches_required": MATCHES_REQUIRED,
        }
    )
    for linkage_type, features in MATCHING_FEATURES.items():
        for feature, settings in features.items():
            params[f"{linkage_type}_{feature}_method"] = settings["method"]
            params[f"{linkage_type}_{feature}_threshold"] = settings["threshold"]
    return {name: str(value) for name, value in params.items()}


def build_run_name(dag_params: dict, dag_run_id: str) -> str:
    """
    MLflow run name: `<env>_<identifier_linkage>_<dag_run_id>`, unique per DAG run.

    >>> build_run_name({"identifier_linkage": "shadow"}, "manual__1")
    'dev_shadow_manual__1'
    """
    mode = dag_params.get("identifier_linkage", "unknown")
    return f"{ENV_SHORT_NAME}_{mode}_{dag_run_id}"


def get_git_sha() -> str:
    """Commit of the code running on the VM, or `unknown` outside a git checkout."""
    try:
        return subprocess.run(
            ["git", "rev-parse", "HEAD"],
            capture_output=True,
            text=True,
            check=True,
            timeout=10,
        ).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return "unknown"


def build_run_tags(dag_params: dict, dag_run_id: str, git_sha: str) -> dict[str, str]:
    """
    MLflow tags of one linkage run, to filter runs in the UI: mode, env, DAG run,
    branch and commit. Missing DAG params give `unknown`.
    """
    return {
        "identifier_linkage": str(dag_params.get("identifier_linkage", "unknown")),
        "env": ENV_SHORT_NAME,
        "dag_run_id": dag_run_id,
        "branch": str(dag_params.get("branch", "unknown")),
        "git_sha": git_sha,
    }
