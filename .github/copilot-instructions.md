# Repository Instructions: `data-gcp` (Contextual Multi-Armed Bandit)

This repository owns the **data engineering (dbt), Airflow orchestration, batch model training, offline evaluation, and Vertex AI export** for our Contextual Multi-Armed Bandit (MAB) system. The serving API lives in the separate repository `api-data`.

## Repository Map (verified against code, 2026-12-28)
- dbt project: `orchestration/dags/data_gcp_dbt/` (layers `raw/intermediate/mart/export/metrics/machine_learning`).
- Existing recommendation telemetry pipeline: `int_pcreco__past_offer_context_sink.sql` → `int_pcreco__displayed_offer_event.sql` → `mrt_native__daily_home_recommendation_offer.sql` / `ml_reco__ranking_endpoint_training.sql`. This is not the MAB decision-log and reward pipeline.
- **A Firebase `ViewItem` source exists**: `int_firebase__native_daily_item_viewed` unions `..._v2` and `..._legacy`. It is not proven unique on `(reco_call_id, viewed_item_id)`: v2 deduplicates at a wider grain, the union uses `UNION ALL`, and legacy rows have a NULL `item_displayed_timestamp`. Reuse this source for the observation gate only after validating key coverage, duplicates, and legacy timestamp handling; it is not yet joined to MAB reward logic.
- Candidate arm implementations today: `jobs/ml_jobs/algo_training` (Two-Tower), `jobs/ml_jobs/graph_recommendation` (graph embeddings), `jobs/ml_jobs/retrieval_vector` (LanceDB semantic retrieval). `jobs/ml_jobs/ranking_endpoint` is a Vertex AI prediction-serving reference (Flask `/predict`, `instances`/`predictions` contract), not a bandit.
- **MAB implementation is partial across repositories:** `api-data/apps/recommendation_v2/src/controllers/pipeline_slot_allocation.py` and `schemas/slot_allocation.py` contain a slot-policy path and decision contract. The active path currently builds `user_based` and `booking_trend_desc`; it does not yet integrate the selected `user_based`, `gemma_vector_search`, and `graph_embedding` endpoint-backed arm set. Endpoint settings/connectors for user, semantic, and graph retrieval exist, but verify their call paths before treating them as slot arms.
- The API policy prediction includes a probability map, but the decision row currently persists only the selected scalar propensity. The current policy-failure fallback is default/uniform; RRF is currently used in a similar-offer path, not as playlist slot fallback.
- `models/mart/recommendation/mrt_reco__mab_reward.sql` exists but is intentionally disabled. The `data-gcp` decision/reward dbt pipeline, bandit training, IPS/DR evaluator, and end-to-end Airflow orchestration are not complete.
- Sink coverage is a data-quality risk: `explo_tracking/findings.md` reports an `unknown`-origin gap in its 2026-12-12 sample; the adjacent `api-data` playlist pipeline skips sink logging for unauthenticated users. The v1 decision is to exclude unauthenticated users and incomplete decision logs from bandit training; still measure and document coverage before relying on it.
- Existing sink fields are legacy telemetry, not the MAB contract: `call_id`, `offer_item_id`, zero-based `offer_order`, and retrieval/ranking metadata do not supply the per-slot MAB decision fields.

## MAB v1 Contract and Work Handoff
- The accepted decisions and ordered implementation tasks live in [ADR-001-contextual-mab.md](../docs/ADR-001-contextual-mab.md); treat its implementation work package as the source of truth rather than reopening settled policy choices.
- V1 policy: Contextual Thompson Sampling; arms are `user_based`, `gemma_vector_search`, and `graph_embedding`. Use `w_click=1`, `w_div=1`, binary novelty over the prior 90 days averaged across available category/subcategory/venue-type/location dimensions, and last-5-interaction semantic history.
- Feature serving uses a dedicated MAB user-feature table/view in API Postgres, synced after a successful daily dbt build. Use the latest Two-Tower embedding without an age-based exclusion; record freshness and warn on old inputs. Mask an arm when its required inputs are absent/invalid.
- Keep both the selected-arm scalar propensity and the full eligible-arm probability distribution. On policy or selected-source failure/empty results, use RRF, then configured default/uniform. Mark fallback rows distinctly and exclude them from bandit training and IPS/DR.
- Use `.github/agents/mab-repo-aligner.agent.md` to refresh repository discovery and gap assessments before implementation; it is review-first/read-only by default. Implement against the ADR work package and its acceptance checks, one repository slice at a time, keeping API and dbt contracts synchronized.
- Initial deployment target is staging in `passculture-data-ehp` / `europe-west1`, with policy endpoint `contextual_mab_policy_stg`. Do not deploy to production or implement Cloud Run traffic splitting; rollout is user-managed.

## Tooling (verified)
- Python 3.12, `uv` (root project); each `jobs/ml_jobs/<job>` is its own uv project with its own Python version.
- Lint: `make ruff_check` / `make ruff_fix` (root). SQL: `make sqlfmt_check` / `make sqlfmt_fix` for `orchestration/dags`.
- dbt: `uv run dbt build -s <model>` from `orchestration/dags/data_gcp_dbt/`, target `local` only — never `dev`/`stg`/`prod`/`sandbox`/`elementary`.
- Orchestration tests: `uv run pytest tests` from `orchestration/` (env vars per `orchestration/AGENTS.md`).
- Per-job tests: `uv sync --all-extras && PYTHONPATH=. uv run pytest tests` from the job folder.

## Core Contract (Must Match `api-data`)
- **Primary Join Key:** `(reco_call_id, item_id)` — links each logged playlist item from `api-data` with Firebase events (`ViewItem`, `ConsultOffer`).
- **Arm Definition (`arm_id`):** Exclusively recommendation sources in v1: `user_based`, `gemma_vector_search`, `graph_embedding`. Fallback sources are not arms.
- **Selection Mechanism:** Source-first slot allocation; each bandit-decision row has `rank_position`, selected `arm_id`, `eligible_arms`, scalar `propensity`, full `selection_probabilities`, `model_version`, and exact `context_snapshot`. Mark fallback rows separately; fallback `arm_id` and propensity fields are null.
- **Observation Gate:** Filter strictly to **seen items (`ViewItem = 1`)**. Items with `ViewItem = 0` are excluded (`NULL`) from training so they do not inject false negatives.
- **Reward Policy (Global Company Policy):**
  - `ViewItem = 1` AND `ConsultOffer = 1` (within 24h): `1 + diversity_gain(user, item)`
  - `ViewItem = 1` AND `ConsultOffer = 0` (after 24h): `0`
  - `ViewItem = 0`: excluded (`NULL`)
  - `diversity_gain` is binary novelty per available dimension over the prior 90 days, averaged equally; deduplicate clicks per `(reco_call_id, item_id)`.
- **Attribution Window:** `24 hours` from the decision timestamp.
- **Update Cadence:** Daily batch updates orchestrated via **Apache Airflow**.
- **Population:** Exclude unauthenticated users, incomplete decision logs, and fallback rows from bandit training/evaluation; retain fallback rows separately for baseline metrics.

## Context Features
Train strictly on the logged `context_snapshot` from BigQuery (never retroactively re-fetch Postgres features):
- `user_id`, `device`, `country`, `hour`
- Two-Tower user embedding + mean semantic embedding of the last 5 interactions
- User diversity state features (category, subcategory, venue type, location)

## Architectural Rules
- **Modular Bandit Interface:** Implement Contextual Thompson Sampling for v1 behind a policy boundary supporting eligible-arm masking, probability output, and artifact save/load; additional algorithms are future work.
- **Offline Evaluation:** Always use logged `propensity` and `eligible_arms` for unbiased offline evaluation (**IPS** / **Doubly Robust**) before promoting a model to Vertex AI.
- **Schema Changes:** Flag changes to `reco_call_id`, `item_id`, `arm_id`, `eligible_arms`, `propensity`, `selection_probabilities`, fallback markers, or `context_snapshot`; mirror them in `api-data`.
