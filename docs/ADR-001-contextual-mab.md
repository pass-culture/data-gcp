# ADR-001: Contextual Multi-Armed Bandit Architecture & Tracking Contract

- **Status:** Accepted / Locked for v1
- **Date:** 2026-12-28
- **Repositories:** `data-gcp` (dbt, Airflow, training, Vertex AI export) · `api-data` (Cloud Run serving API)
- **Orchestration:** Apache Airflow
- **Implementation status:** Partial. The API has a slot-allocation path; `data-gcp` has an attribution-evidence model and a bandit library. They are not yet integrated into the agreed end-to-end feature, reward, training, evaluation, and serving pipeline.

---

## 1. Context & Objectives

We are building a **Contextual Multi-Armed Bandit (MAB)** system end-to-end—covering event tracking, ETL, model training, online serving, and deployment. The design must:

1. Optimize recommendation decisions while balancing **conversion** and **cultural/venue/location diversity** at the **item level**.
2. Launch v1 with **Contextual Thompson Sampling**, while keeping the policy boundary suitable for future offline/online algorithm comparisons.
3. Fit cleanly into our existing GCP stack (**Cloud Run → BigQuery → dbt → Postgres → Airflow / Vertex AI**).

---

## 2. Core Architectural Decisions

| Dimension | Decision | Notes / Rationale |
| :--- | :--- | :--- |
| **Bandit Type** | **Contextual Thompson Sampling** for v1 | Keep the policy boundary modular so other algorithms can be compared later; do not expand v1 to LinUCB without a new decision. |
| **Arm Definition (`arm_id`)** | **Recommendation sources** (exclusively in v1) | `recommendation_user_retrieval_stg` → `user_based`; `semantic_item_retrieval_stg` → `gemma_vector_search`; `recommendation_graph_retrieval_stg` → `graph_embedding`. |
| **Selection Mechanism** | **Source-first (slot allocation)** | For each slot $k$ in the playlist (`reco_call_id`), the bandit selects an `arm_id` from `eligible_arms`, and that source supplies the item. |
| **Eligibility Masking** | Log `eligible_arms` per slot | A source is eligible only when its required context is present and the source is configured for the request. Runtime policy/source failures or empty source results enter the fallback path. Probabilities are computed strictly over `eligible_arms`. |
| **Primary Join Key** | `(reco_call_id, item_id)` | `reco_call_id` identifies the full playlist call; `item_id` identifies the specific item displayed/interacted with. |
| **Observation Gate** | **Seen items only (`ViewItem = 1`)** | Unseen playlist items (`ViewItem = 0`) are excluded (`NULL`) from training to prevent false negatives. |
| **Reward Signal** | **Item-level, click-gated diversity reward** | v1 uses `w_click=1`, `w_div=1`; diversity gain is the mean binary novelty across available category, subcategory, venue-type, and location values. |
| **Attribution Window** | **24 hours** | Seen items with no qualifying `ConsultOffer` within 24h are imputed as `0`. |
| **Update Cadence** | **Daily / Batch updates** (orchestrated via Airflow) | Aligns with the 24h Firebase attribution delay. |
| **Feature Serving** | Dedicated MAB user-feature table/view in API Postgres | Synced after a successful daily dbt build. Use the latest available Two-Tower embedding; do not exclude it by age. Record and warn on source freshness. |
| **Algorithm Evaluation** | Offline evaluation before promotion | Use IPS / Doubly Robust with logged scalar propensity and full selection-probability distribution. Cloud Run load balancing owns online traffic splitting; no new API-side A/B routing is in scope. |
| **Fallback** | RRF, then configured default/uniform | Trigger on policy failure or selected-source failure/empty results. Fallback is outside the bandit arm set, logged distinctly, and excluded from bandit training and IPS/DR evaluation. |
| **Repository Split** | `data-gcp` (dbt, training, model export) / `api-data` (Cloud Run API) | Clear separation between data/ML pipelines and serving backend. |
| **Initial Environment** | Staging | GCP project `passculture-data-ehp`, region `europe-west1`; policy endpoint `contextual_mab_policy_stg`. User manages rollout. |

---

## 3. Item-Level Reward & Global Company Policy

Diversity belongs to the **item** the user interacted with—not hardcoded onto the arm. The v1 defaults `w_click=1` and `w_div=1` are global policy values (dbt vars / training config in `data-gcp`), allowing offline re-weighting without changing `api-data` or the arms.

$$r(\text{user}, \text{item}) = \begin{cases} w_{\text{click}} + w_{\text{div}} \cdot \text{diversity\_gain}(\text{user}, \text{item}) & \text{if } \text{ViewItem} = 1 \text{ and } \text{ConsultOffer} = 1 \text{ (within 24h)} \\ 0 & \text{if } \text{ViewItem} = 1 \text{ and } \text{ConsultOffer} = 0 \\ \text{excluded (NULL)} & \text{if } \text{ViewItem} = 0 \end{cases}$$

- **`diversity_gain(user, item)`**: For each of category, subcategory, venue type, and location, assign `1` when the item's non-null value is absent from the user's **preceding 90 days** of history, otherwise `0`. Average the available dimensions with equal weight. If no dimensions are available, use `0` (no diversity bonus).
- The semantic history feature is the mean semantic embedding of the user's last **5 interactions**. This is separate from the 90-day diversity history.
- **Click-gating**: `w_div` only applies when `ConsultOffer = 1`, preventing the bandit from favoring diverse items that users ignore.
- Deduplicate `ConsultOffer` events to one click per `(reco_call_id, item_id)` within the 24-hour attribution window.

---

## 4. Logging Schema (One Row per Displayed Item)

`api-data` logs one row per item in the returned playlist via the Cloud Run Sink to BigQuery:

| Field | Type | Purpose |
| :--- | :--- | :--- |
| `reco_call_id` | `STRING` | Playlist call identifier (UUID v4 generated server-side) |
| `user_id` | `STRING` | User identifier |
| `item_id` | `STRING` | Exact item displayed in the playlist |
| `rank_position` | `INT64` | Slot index in the playlist (1, 2, 3…) — needed to account for position bias |
| `arm_id` | `STRING` | Recommendation source that generated this item |
| `eligible_arms` | `ARRAY<STRING>` | Sources available for this slot/context after business/context filtering |
| `propensity` | `FLOAT64` | Probability of selecting `arm_id` over `eligible_arms` |
| `selection_probabilities` | `JSON` | Full map from each eligible `arm_id` to its probability; probabilities must cover exactly `eligible_arms` and sum to 1 |
| `model_version` | `STRING` | Identifier for the deployed bandit policy artifact |
| `timestamp` | `TIMESTAMP` | UTC decision timestamp |
| `context_snapshot` | `JSON` | Exact features sent to Vertex AI (`device`, `country`, `hour`, Two-Tower embedding, mean semantic embedding of last 5 interactions, user diversity state) |

Fallback rows are not bandit decisions: record a distinct `decision_type=fallback`, `fallback_source`, and `fallback_reason`; leave `arm_id`, `propensity`, and `selection_probabilities` null. Retain fallback rows for overall/baseline metrics, but exclude them from bandit training and IPS/DR. Mirror this contract in the API schema, sink, and dbt models.

---

## 5. End-to-End Data & ML Flow

```text
[data-gcp (Airflow + dbt)]
  ├── Build user features & embeddings in BigQuery
  └── sync_recommendation: BigQuery → GCS → API Postgres
                                      │
                                      ▼
Client Request
  │
  ▼
[api-data (Cloud Run)]
  ├── 1. Fetch user features & embeddings from Postgres
  ├── 2. Determine eligible_arms per slot → call Vertex AI policy endpoint (source-first)
  ├── 3. Source supplies top item for each slot → assemble ranked playlist
  ├── 4. Return playlist + reco_call_id to client
  └── 5. Async Cloud Run Sink logs bandit or distinctly marked fallback rows to BigQuery
                                                                    │
Firebase Events (ViewItem, ConsultOffer with reco_call_id, item_id) ┘
                                                                    │
                                                                    ▼
[data-gcp (Airflow + dbt)]
  ├── 1. dbt joins playlist items <-> Firebase events on (reco_call_id, item_id) within 24h
  ├── 2. Filter strictly to seen items (ViewItem = 1)
  ├── 3. Compute item-level reward using the v1 global policy (w_click=1, w_div=1)
  ├── 4. Train Contextual Thompson Sampling and evaluate offline (IPS / DR)
  └── 5. Export the candidate policy artifact to the staging Vertex AI policy endpoint
```

### 5.1 User Feature Building & Serving

- **Build (`data-gcp`):** Create a dbt model with one row per `user_id` for MAB user features, including the latest Two-Tower user embedding, mean semantic embedding of the last 5 interactions, and 90-day diversity state. Reuse existing dbt diversity feature models where appropriate. Candidate source inputs include `passculture-data-prod.ml_semantic_embedding_prod.all_items_metadata_128`, `passculture-data-prod.ml_feat_prod.two_tower_last_user_embedding`, and `passculture-data-prod.ml_feat_prod.two_tower_last_item_embedding`. Verify source access, actual columns/dimensions, nullability, and producer schedules rather than assuming them. Add key and feature-contract dbt tests. Request-time `device`, `country`, and `hour` come from the API.
- **Sync (`data-gcp`):** Create a dedicated MAB user-feature table/view in API Postgres. Extend the existing BigQuery-to-Cloud SQL / GCS sync pattern and Airflow DAG; schedule after the successful daily dbt build. Publish refreshed features only after import and view refresh succeed. Record source timestamps and alert on unusually old inputs, but do not impose an age-based exclusion on the latest Two-Tower embedding.
- **Serve (`api-data`):** Fetch the dedicated features by `user_id`, combine them with request-time features, and pass the exact context to the policy endpoint. Mask only arms whose required inputs are absent/invalid. Log the exact context snapshot; never reconstruct it later from the latest feature row.
- **Contract & operations:** Keep feature names, types, transformations, and versioning aligned across dbt, Postgres, API serving, and training. Exclude unauthenticated users and decisions with incomplete decision-log coverage from bandit training. Validate sink coverage, event-key coverage, duplicate handling, and legacy `ViewItem` timestamp behavior before enabling reward training.

---

## 6. Serving Endpoint Decision

- Use a dedicated **Vertex AI custom policy endpoint** behind a swappable client interface in `api-data`; the v1 staging endpoint is `contextual_mab_policy_stg`.
- This separates the `data-gcp` training/export lifecycle from API serving. Account for the extra network hop and endpoint cost; in-process serving can be considered later if latency or cost requires it.
- Cloud Run load balancing owns online traffic splitting and rollout. Do not add a second A/B traffic allocator to the API for v1.

---

## 7. Current Implementation and Remaining Gaps

The decisions above are the v1 target, not a description of a deployed system. The following status reflects the `chore/mab-agent-setup` branches at `api-data` commit `b1b2914` and `data-gcp` commit `58255ad8c`; recheck both branches before implementing.

- **API slot allocation:** `apps/recommendation_v2/src/controllers/pipeline_slot_allocation.py` selects sources per slot and logs the chosen scalar propensity and context through the existing sink. The active source payloads are `user_based` and `booking_trend_desc`; semantic and graph source arms are not yet wired into this path. The policy response includes a probability map, but the decision row does not persist it. The current policy fallback is configured default/uniform, not RRF.
- **Attribution evidence:** `orchestration/dags/data_gcp_dbt/models/intermediate/pcreco/int_pcreco__mab_item_observation.sql` joins existing sink records to Firebase view and consult evidence and retains counts, timestamps, and multiplicity for diagnostics. Coverage and mapping tests exist under `orchestration/dags/data_gcp_dbt/tests/mab_*.sql`. This is not a validated attribution-window join or a training reward table. The decision timestamp, event coverage and mappings still require validation; `mrt_reco__mab_reward` is disabled.
- **Bandit library:** `jobs/ml_jobs/contextual_bandit/` already provides a shared policy interface, Contextual Thompson Sampling and LinUCB, eligible-arm masking, incremental seen-item fitting, save/load, IPS/DR evaluation, and unit tests. Reuse and adapt it rather than implementing a second library. It does not read BigQuery or deploy models. Its policy currently accepts named numeric scalar features, so the logged snapshot's embeddings and other context need a documented, identical training/serving feature transformation. Its Monte Carlo probability approximation can yield zero probability for an eligible arm; a complete probability map helps detect overlap failures but does not itself guarantee valid IPS/DR estimates.
- **Integration remains:** the dedicated feature build/sync, agreed three-arm serving, RRF fallback, full decision-log contract, validated reward model, production-data training/evaluation pipeline, Airflow orchestration, and Vertex AI policy serving/export remain to be completed and verified end to end.

## 8. Implementation Work Package

Execute in dependency order. Keep staging-only; do not deploy to production or take over Cloud Run traffic allocation. Before editing, inspect both repositories and update this checklist if actual code paths differ.

1. **Validate inputs and telemetry (`data-gcp`, `api-data`)**
   - Reuse the evidence-only `int_pcreco__mab_item_observation` model and existing `mab_*.sql` coverage/mapping tests as diagnostics; they do not establish attribution correctness by themselves.
   - Verify access, columns, dimensions, and producer schedules for the named embedding sources and the existing diversity feature models.
   - Validate `(reco_call_id, item_id)` coverage, duplicate `ConsultOffer` handling, `ViewItem` uniqueness/coverage, legacy timestamp behavior, and sink completeness.
   - **Accept when:** findings and source freshness are documented; dbt tests can distinguish missing/duplicate event keys and incomplete decision logs.
2. **Build and publish user features (`data-gcp`, then `api-data`)**
   - Build the one-row-per-user MAB feature model with feature types, 5-interaction and 90-day windows, nullability, and source timestamps documented and tested.
   - Add a dedicated API Postgres feature table/view and a daily sync after successful dbt build; make the new snapshot visible only after a successful import/refresh.
   - **Accept when:** key/contract dbt tests pass; sync failure does not expose a partial refresh; freshness is observable without age-based exclusion.
3. **Wire source arms and policy serving (`api-data`)**
   - Integrate the three staging retrieval endpoints with the chosen IDs; implement per-request eligibility from required features and preserve exact `eligible_arms`.
   - Add the dedicated `contextual_mab_policy_stg` client integration for Contextual Thompson Sampling. Log the chosen scalar `propensity` and full probability map.
   - **Accept when:** probabilities cover exactly the eligible sources, sum to 1, match the selected source, and the logged context exactly matches the context sent to the policy.
4. **Implement resilience and fallback logging (`api-data`, `data-gcp`)**
   - On policy failure or selected-source failure/empty results, use RRF; if unavailable, use configured default/uniform fallback.
   - Mark fallback rows distinctly with source/reason and null bandit arm/probability fields; exclude them from bandit datasets and IPS/DR while retaining them for baseline metrics.
   - **Accept when:** tests cover policy timeout/invalid output, source timeout/empty output, RRF failure, and final default/uniform fallback without mislabeling fallback rows as bandit decisions.
5. **Create decision, event, and reward models (`data-gcp`)**
   - Extend or replace the existing evidence model as appropriate to build the item-level decision log and validated Firebase attribution join on `(reco_call_id, item_id)`; deduplicate clicks, apply the 24-hour window and strict seen-item gate, and implement the agreed v1 reward.
   - Keep fallback and incomplete/unauthenticated rows out of bandit training. Enable the currently disabled reward model only after tests pass.
   - **Accept when:** dbt tests cover seen/unseen, clicked/no-click-after-window, duplicate clicks, missing dimensions, fallback rows, and incomplete logs.
6. **Train, evaluate, orchestrate, and export (`data-gcp`)**
   - Integrate the existing `jobs/ml_jobs/contextual_bandit/` Contextual Thompson Sampling policy, persistence, and IPS/DR evaluators with the logged decision and reward datasets. Define and version the shared snapshot-to-scalar-feature transformation for training and serving.
   - Establish policy overlap using the logged distribution; handle zero-probability arms explicitly. Use an independently fitted or cross-fitted reward model for DR, and evaluate a policy on data not used to fit it.
   - Add Airflow dependencies so training waits for the attribution window and successful feature/decision/reward builds; export the candidate to the staging policy endpoint.
   - **Accept when:** focused unit/integration tests pass; invalid/missing propensity data and lack of required overlap are surfaced; training/serving transformations match; and a staging smoke test exercises the full daily artifact path without routing user traffic.

After these steps, remeasure logging coverage and review monitoring/guardrails with the user. The user owns Cloud Run load-balancer traffic splitting and rollout.
