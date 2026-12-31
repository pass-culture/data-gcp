# MAB attribution readiness (data-gcp)

The ADR-001 reward mart is not ready for training. The existing
`int_pcreco__mab_item_observation` remains evidence-only. The new
`int_pcreco__mab_decision` and `mrt_reco__mab_reward` candidate models are
disabled by default and do not establish end-to-end attribution correctness.

## What the evidence model does

- Starts from `int_pcreco__past_offer_context_sink` and joins Firebase evidence
  by `(reco_call_id, item_id)`.
- Carries the source `reco_origin_request_type` for training-population
  diagnostics without filtering diagnostic evidence.
- Reuses `int_firebase__native_daily_item_viewed` as the ViewItem source and
  preserves all event counts and all non-null display timestamps. It does not
  choose among duplicate rows or fill legacy NULL timestamps.
- Maps `ConsultOffer.offer_id` through `int_applicative__offer_item_id` and
  preserves matching event details and multiplicity.
- Deduplicates identical offer/item mapping pairs before the evidence join so
  duplicate reference rows cannot inflate event counts; separate tests surface
  duplicate pairs and one offer mapping to multiple items.
- Includes not-seen items only as attribution diagnostics. They are not reward
  rows and must not be interpreted as negative outcomes.
- Does not calculate `reward`, an attribution-window label, or `diversity_gain`.

The schema tests check `(reco_call_id, item_id)` grain (warning until actual
collisions are reviewed) and preservation of the evidence arrays. Singular
coverage tests expose unmapped ConsultOffer offers and mapped call/item pairs
without a matching sink row. Their results must be reviewed against the intended
training population; they are not proof of completeness.

## Staging input checks

On 2026-12-30, read-only aggregate queries in `passculture-data-ehp` examined
staging data. ViewItem results cover rows with `event_date >= CURRENT_DATE() - 7
days` (inclusive), not necessarily only MAB traffic:

- The v2 source contained 20,378,169 rows, of which 18,526,803 lacked a
  `reco_call_id`; none lacked a displayed timestamp. Legacy contained 6,947
  rows, of which 6,719 lacked a call ID and all lacked a display timestamp.
  Many rows may be unrelated to recommendations, so these counts do not measure
  MAB-specific coverage.
- Among 1,712,672 distinct non-null `(reco_call_id, viewed_item_id)` pairs
  across both versions, 74,663 had multiple source rows (213,585 rows in
  duplicate pairs). A unique-key assumption is therefore unsafe.
- Metadata showed the dev embedding history and semantic source tables empty,
  while their staging counterparts contained rows. A 1% BigQuery
  `TABLESAMPLE SYSTEM` of the staging Two-Tower user history found 64-element
  embeddings for train date 2026-12-23; a sample of the staging raw semantic
  source found 768-element embeddings dated 2026-12-30. These are samples, not
  feature-contract or freshness guarantees; the semantic dbt model truncates
  and normalizes to 128 dimensions.

These checks do not validate the decision timestamp, offer-to-item mapping,
full 90-day history, or end-to-end attribution. Repeat them for the actual
training population before enabling the reward pipeline.

## Feature-input decisions and status

The requested last-five semantic history includes `ViewItem`, `ConsultOffer`,
and `BookingConfirmation`; the 90-day diversity history includes `ConsultOffer`
and `BookingConfirmation`. Geographic location is temporarily omitted pending
selection of a geographic value; `venue_type_label` remains the separate
venue-type dimension and must not be counted twice. This temporary omission
must be reconciled with ADR-001's four-dimension policy before rollout.

The opt-in `int_pcreco__mab_user_interaction` view normalizes those event types.
Set the dbt var `mab_user_interaction_enabled: true` to compile or test it; it
is disabled by default and is not part of a daily build. It preserves missing and
ambiguous offer mappings rather than multiplying or inventing items, and
expands legacy ViewItem lists. Its timestamp is the raw Firebase event time,
not a validated per-item display time or decision timestamp. The view itself
does not define five-event tie-breaking, calculate features, or publish them.

With the same opt-in, `int_pcreco__mab_semantic_history_candidates`,
`int_pcreco__mab_semantic_history` and `ml_feat__mab_user_features` build a
candidate daily feature snapshot. It uses the latest Two-Tower embedding,
records status and freshness, averages valid embeddings for five selected
interactions, and builds category/subcategory/venue-type history keys.
The conservative implementation marks fewer than five interactions unavailable;
whether partial histories should be allowed needs a policy decision. Unknown
interaction timestamps may also make histories unavailable. These features use
current offer metadata and embeddings, not point-in-time reconstruction, and
their serialized serving contract requires API alignment.

The dedicated `mab_feature_sync.py` snapshots this table, checks the exported
schema and row count, and replaces the Postgres feature rows in one transaction.
Its separate, manually triggered `mab_candidate_pipeline` DAG waits for the
daily dbt DAG, builds and tests the candidates, then publishes features. It has
no schedule, runs only in EHP staging after explicit confirmation, and rejects
historical backfills. The reward branch leaves both validation gates false and
does not launch training. Confirm service-account permissions, reader grants,
GCS retention, and API contract alignment before any staging execution.
Staging-schema dry runs estimated approximately 87 GB scanned for the feature
query and 76 GB for reward; actual cost and performance need review before
scheduling.

## Candidate decision and reward models

Set `mab_candidate_models_enabled: true` to build the candidate models. The
decision model extracts the additive API slot payload without replacing its
timestamp or context, preserves fallback and incomplete rows, and flags
duplicate keys and invalid arm/probability contracts. Its default read window is
120 days (`mab_decision_lookback_days`); it is not an unlimited historical log.

The reward model considers timestamped individual ViewItem and mapped
ConsultOffer events for the same user and `(reco_call_id, item_id)` in the
24-hour window. Repeated clicks count once. Unseen, immature, and ambiguously
mapped outcomes have null reward. It computes the 90-day novelty candidate
from current offer attributes and approved ConsultOffer/BookingConfirmation
history, temporarily excluding geography. Current attributes are not proven
to describe past decisions or interactions.

`is_training_eligible` also requires a complete bandit decision, an explicit
`is_authenticated = true` from the API, and the opt-in validation vars
`mab_attribution_validated` and `mab_historical_metadata_validated`. Both
validation vars default to false; they are not approvals. The current API
branch does not log the authentication marker, so its rows cannot currently
qualify even if both flags are set. Coordinate this additive field with
`api-data`; never infer authentication merely from a nonempty user ID.

## Blockers before training output or its schedule

1. Re-run the 2026-12-12 `reco_origin="unknown"` sink-gap measurement from
   `explo_tracking/findings.md` against current data. The agreed training
   population excludes unknown-origin and unauthenticated records until the
   coverage is measured and approved. The evidence model retains these records
   for diagnostics; the staging checks above do not remeasure this sink gap.
2. Verify event-level coverage and join semantics in data: Firebase
   `reco_call_id` coverage, `offer_id` to `item_id` mapping cardinality,
   duplicate sink/view rows per key, and the decision timestamp. The agreed
   contract requires a verified API decision timestamp; sink
   `event_created_at` is not accepted as a substitute.
3. Legacy ViewItem rows whose `item_displayed_timestamp` is NULL remain
   diagnostic-only. No alternate timestamp is substituted.
4. Validate the candidate timestamped view and one-click-per-item rule against
   real decision logs and Firebase coverage. An absent matching click must not
   be treated as a negative when delivery, timestamps or mappings are incomplete.
5. ADR-001 fixes `diversity_gain(user, item)` as equal-weight mean binary novelty
   over available category, subcategory, venue-type, and location values in the
   prior 90 days, with `w_click=1` and `w_div=1`. The exact item dimensions and
   candidate history join uses current offer metadata, which must be validated
   or replaced with point-in-time metadata before training.
6. Align the serving record with api-data. The current sink exposes no
   these fields, whereas the API branch now emits the slot decision payload.
   The staging raw sink does not currently have the new fields. Verify sink
   delivery and schema evolution, and add an explicit authentication marker.
7. Build and validate the dedicated feature table and its source contracts.
   ADR-001 fixes the latest-embedding freshness policy (record and warn, without
   age-based exclusion) and requires masking arms with absent or invalid inputs;
   exact source nullability and feature transformations still need validation.

Do not enable candidate reward rows for training or schedule their downstream
consumption until the checks above pass. Do not retag the existing weekly
ranking endpoint training model to stand in for the MAB pipeline.
