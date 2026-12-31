# Contextual MAB ML job

This job reuses `src/policies.py` and `src/evaluation.py` for contextual
policies and off-policy evaluation. **Contextual Thompson Sampling (CTS) is the
v1 policy**; LinUCB remains available in the shared policy library for
experiments, but is not an ADR-001 v1 deployment candidate.

The only v1 source-arm IDs are, in order:

1. `user_based`
2. `gemma_vector_search`
3. `graph_embedding`

For each slot, pass the row's exact `eligible_arms` to the policy. Probabilities
are normalized over that mask only. The local JSON predictor returns a chosen
arm, its scalar probability, and the complete distribution for the eligible
arms.

## Snapshot-to-scalar feature contract

`src/features.py` defines the versioned `snapshot_scalar_v1` transform. The
feature schema is included in every saved artifact, so offline training and
Vertex-compatible prediction execute the same transformation over the exact
logged `context_snapshot`. It supports:

- `numeric`: a finite JSON number at a dot-separated object path;
- `categorical`: one-hot encoding over an explicit, ordered category list;
- `vector`: a fixed-dimension numeric JSON array (for logged embeddings);
- `constant`: an explicit constant feature, if an intercept is needed.

Example `features.json`:

```json
{
  "version": "snapshot_scalar_v1",
  "features": [
    {"kind": "constant", "name": "bias", "value": 1.0},
    {"kind": "numeric", "name": "hour", "path": "request.hour"},
    {
      "kind": "categorical",
      "name": "device",
      "path": "request.device",
      "categories": ["ios", "android"]
    },
    {
      "kind": "vector",
      "name": "two_tower",
      "path": "two_tower_embedding",
      "dimension": 64
    }
  ]
}
```

Feature order, category vocabulary, and vector dimension are part of the
versioned artifact. Missing paths, null/non-numeric values, unknown categories,
and vector length mismatches fail closed. There is no inferred null policy,
current-feature re-fetch, normalization, or embedding truncation. Define the
schema from the actual logged snapshot contract before training; do not assume
feature names, dimensions, or freshness.

## Offline commands

All inputs and outputs are local files. CSV, JSONL, and Parquet inputs are
supported; this job does not read BigQuery/GCS or write to GCP or MLflow.

```bash
uv sync --all-extras
PYTHONPATH=. uv run python main.py train \
  --input /local/mab-reward.parquet \
  --feature-schema /local/features.json \
  --output /local/contextual-mab-policy.json \
  --model-version contextual-mab-cts-v1 \
  --w-click 1 \
  --w-div 1

PYTHONPATH=. uv run python main.py evaluate \
  --policy /local/contextual-mab-policy.json \
  --policy-training-data /local/mab-reward.parquet \
  --reward-model-data /local/reward-model-fit.parquet \
  --evaluation-data /local/held-out.parquet \
  --output /local/offline-metrics.json
```

Training accepts either the upstream-computed `reward` or the two upstream
components `ConsultOffer` and `diversity_gain`. When both components are
present, it applies the ADR-001 click gate exactly: unseen items produce NULL,
seen/no-click items produce 0, and seen/clicked items produce
`w_click + w_div * diversity_gain`. It does **not** calculate
`diversity_gain`, attribute or deduplicate clicks, or fetch history; those
components must already be validated upstream. `w_click=1` and `w_div=1` are
configurable defaults. If a precomputed `reward` is used instead, the weights
are recorded for provenance and cannot change that reward. During evaluation,
`--w-click`/`--w-div` can re-weight both the reward-model fit and held-out
evaluation only when both inputs carry `ConsultOffer` and `diversity_gain`.
Do not treat the ranking endpoint's consult/booking proxy as the item-level MAB
reward. Only rows with `ViewItem = 1` fit either model; unseen rows must carry a
NULL reward. Every input row must identify a non-fallback decision, and
incomplete/fallback rows are errors, not silently filtered.

The local training/evaluation exports must include `reco_call_id`,
`rank_position`, `context_snapshot`, `eligible_arms`, `arm_id`, `decision_type`,
`ViewItem`, and either `reward` or both reward-component columns.
Evaluation additionally requires:

- `propensity`: scalar probability of the logged arm;
- `selection_probabilities`: full arm-to-probability map from the logger.

The evaluator checks that the full map covers exactly `eligible_arms`, sums to
one, agrees with the scalar logged-arm propensity, and gives positive logging
support to every arm with positive target-policy probability. It explicitly
rejects zero-propensity target arms. A scalar propensity is sufficient for the
IPS/DR ratio, **but the full map is required to establish overlap**; scalar-only
records are not accepted for validated evaluation. Thus the intended data
contract contains both representations until `api-data` and the sink confirm
the final propensity representation. CTS probabilities are a finite Monte
Carlo approximation and can contain zeros; this implementation does not add
probability smoothing. Evaluation surfaces any such target-vs-logging support
failure instead of silently accepting it.

Evaluation needs three logically isolated inputs: the original policy-training
file (verified against its artifact fingerprint), independently fitted
reward-model data, and held-out evaluation data. Stable
`(reco_call_id, rank_position)` identities are checked to prevent held-out rows
from fitting either model. The DR reward model is a separate disjoint linear
regression fit; it predicts each eligible arm and is never fitted on evaluation
rows. IPS/DR results are only valid under correct logged propensities,
overlap, and the usual off-policy assumptions.

## JSON serving/export

The JSON artifact is a portable model package for a custom Vertex prediction
handler. This repository change adds no Vertex client, endpoint deployment,
traffic control, or image build. A proposed prediction payload is:

```json
{
  "instances": [
    {
      "context_snapshot": {"request": {"hour": 15, "device": "ios"}},
      "eligible_arms": ["user_based", "graph_embedding"]
    }
  ]
}
```

The local serving adapter returns:

```json
{
  "predictions": [
    {
      "arm_id": "user_based",
      "propensity": 0.62,
      "selection_probabilities": {
        "user_based": 0.62,
        "graph_embedding": 0.38
      },
      "model_version": "contextual-mab-cts-v1"
    }
  ]
}
```

This is a proposed ML artifact/JSON contract, **not an agreed api-data
integration**. In particular, the scalar-vs-full-map logging representation
still needs confirmation by the API and sink owners. Runtime policy/source
failures and empty source results remain the API's fallback responsibility and
must not be relabeled as bandit decisions.

## Upstream boundary and validation

The job consumes an already-built local export of the logged decision/reward
mart; it never reconstructs historical context from current Postgres features.
It also does not query `int_firebase__native_daily_item_viewed`. The current
dbt reward model remains disabled and is not a training source. Its evidence
inputs must be validated upstream before publishing a reward mart: the daily
viewed model unions v2 one-event-per-item tracking with legacy playlist events
expanded to item rows, and the legacy `item_displayed_timestamp` is always
NULL. Therefore, the legacy timestamp cannot establish a 24-hour attribution
window by itself. Validate event-key coverage, duplicate handling, and
timestamp semantics before trusting the mart's `ViewItem` gate or reward.

There is deliberately no production Airflow DAG wired to this job yet: the
reward mart is disabled and the attribution/snapshot contract is not approved.
The CLI currently consumes local exports only. Add GCS staging/orchestration
after the upstream reward dataset and its `ViewItem` gate are validated; do not
schedule this job against the evidence-only model.

Before any promotion, run the focused tests and check the synthetic CTS test
that confirms regret decreases over time:

```bash
PYTHONPATH=. uv run pytest tests
```
