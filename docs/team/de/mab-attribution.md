# MAB attribution readiness (data-gcp)

The ADR-001 reward mart is not ready to publish. The dbt
`int_pcreco__mab_item_observation` model is a recent-window evidence-only staging view;
`mrt_reco__mab_reward` is deliberately disabled. This avoids assigning labels
using unvalidated timestamps, unapproved repeated-event handling, or an invented
diversity formula.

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

## Blockers before training output or its schedule

1. Re-run the 2026-12-12 `reco_origin="unknown"` sink-gap measurement from
   `explo_tracking/findings.md` against current data. The agreed training
   population excludes unknown-origin and unauthenticated records until the
   coverage is measured and approved. The evidence model retains these records
   for diagnostics; this repository change did not query BigQuery.
2. Verify event-level coverage and join semantics in data: Firebase
   `reco_call_id` coverage, `offer_id` to `item_id` mapping cardinality,
   duplicate sink/view rows per key, and the decision timestamp. The agreed
   contract requires a verified API decision timestamp; sink
   `event_created_at` is not accepted as a substitute.
3. Legacy ViewItem rows whose `item_displayed_timestamp` is NULL remain
   diagnostic-only. No alternate timestamp is substituted.
4. The agreed click rule is one click reward per item when any ConsultOffer
   qualifies within 24 hours of the verified decision timestamp. Evidence keeps
   event multiplicity; applying the rule still depends on the missing timestamp.
5. Specify `diversity_gain(user, item)` and initial `w_click` / `w_div` values.
   The current model does not reuse an unrelated novelty/diversification metric.
6. Align the serving record with api-data. The current sink exposes no
   `arm_id`, `eligible_arms`, `propensity`, exact `context_snapshot`, or verified
   API `decision_timestamp`; its `context` and ranking version are not aliases
   for that contract. The propensity representation (scalar or probability map)
   also needs cross-repo agreement. Schema changes to these fields must be
   mirrored in `api-data`.
7. Finalize feature nullability, staleness and cold-start rules before a
   feature-table sync or MAB training path is built.

When these are settled, implement and validate the item-level reward mart, tests
for chosen-arm probability in `(0, 1]`, and a separate daily Airflow DAG that
runs after the Firebase ingestion delay. The existing general dbt DAG is daily,
but this blocked reward pipeline does not yet have a dedicated training-table
schedule. Do not retag or alter the existing weekly ranking endpoint training
model to stand in for it.
