"""Local JSON prediction adapter used to exercise the exported serving contract."""

from collections.abc import Mapping, Sequence
from typing import Any

from src.artifacts import PolicyArtifact


def predict_instances(
    artifact: PolicyArtifact, instances: Sequence[Mapping[str, Any]]
) -> list[dict[str, Any]]:
    """Return one masked action and its full probability map per JSON instance."""
    if not instances:
        raise ValueError("instances must contain at least one decision")
    predictions = []
    for index, instance in enumerate(instances):
        if not isinstance(instance, Mapping):
            raise ValueError(f"instance {index} must be a JSON object")
        if set(instance) != {"context_snapshot", "eligible_arms"}:
            raise ValueError(
                f"instance {index} must contain exactly context_snapshot and eligible_arms"
            )
        transformed = artifact.feature_transformer.transform(
            instance["context_snapshot"]
        )
        eligible_arms = instance["eligible_arms"]
        probabilities = artifact.policy.predict_proba(transformed, eligible_arms)
        selection = artifact.policy.select_arm(transformed, eligible_arms)
        predictions.append(
            {
                "arm_id": selection.arm_id,
                "propensity": selection.propensity,
                "selection_probabilities": probabilities,
                "model_version": artifact.model_version,
            }
        )
    return predictions


def predict_request(
    artifact: PolicyArtifact, request: Mapping[str, Any]
) -> dict[str, list[dict[str, Any]]]:
    """Implement the Vertex-style ``instances`` to ``predictions`` JSON envelope."""
    if not isinstance(request, Mapping) or set(request) != {"instances"}:
        raise ValueError("request must contain exactly an instances array")
    instances = request["instances"]
    if not isinstance(instances, Sequence) or isinstance(instances, (str, bytes)):
        raise ValueError("instances must be an array")
    return {"predictions": predict_instances(artifact, instances)}
