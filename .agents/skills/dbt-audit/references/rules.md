# dbt modelling rules

The rules `scripts/rules.py` checks, with the reason for each. Layers live in
`orchestration/dags/data_gcp_dbt/models/<layer>/`.

## Naming (`naming`)

A model in `raw/`, `intermediate/`, `mart/`, `export/` or `machine_learning/` is named
`<prefix>_<domain>__<name>`, with the layer's prefix: `raw`, `int`, `mrt`, `exp`, `ml`.
`legacy/`, `metrics/` and `external_reporting/` are not checked for naming.

Why: the name says where a model sits and what it may read, before anyone opens it.

## Which layer reads which

Each layer reads only the layer above it. Seeds are reference data and may be read by every layer:
dbt seeds, the `seed` source dataset and `int_seed__*` models.

The first rule whose pattern matches the model applies:

| Code | Model | May read |
|---|---|---|
| `kpi_reads_only_int` | `int_kpi__*` | `int_*` |
| `metrics_reads_only_kpi` | `metrics_*` | `int_kpi__*`, the metrics layer (`metrics_*`, `statistical_secret__*`, `perturbation_*`) |
| `exp_base_reads_only_metrics` | `exp_base__*` | the metrics layer, `exp_base__*` |
| `output_reads_only_exp_base` | `exp_vidoc__*`, `exp_data_gouv__*`, `external_reporting*` | `exp_base__*`, their own family |
| `mart_reads_only_int` | `mrt_*` | `int_*` |

The KPI chain, from rules to publication:

```
int_*  →  int_kpi__*  →  metrics_*  →  exp_base__*  →  VIDOC · data.gouv.fr · site · external reporting
          business      internal      public base:
          rules, fine   relay, exact  statistical secret
          grain         counts        applied once
```

Why:

- **`int_kpi__*` reads `int_*` only.** A KPI rule built on a mart inherits the mart's choices
  (filters, grain, refresh) without saying so, and changes when the mart changes for its own readers.
- **The statistical secret is applied once, in `exp_base__*`.** An output that reads `metrics_*` or a
  mart re-derives or skips the secret; the same cell can then be published masked in one output
  and unmasked in another.
- **A mart reads `int_*` only.** It is a view for its readers; the logic lives in `int_*`, where
  other models can reuse it.

## Marts are leaves (`mart_is_leaf`)

No model reads a `mrt_*` model. Marts are for their readers: Metabase, Looker, Cassis, analysts.
A model that needs a mart's logic reads the `int_*` model the mart is built on, or that logic
moves into a new `int_*` model.

Why: a mart changes for its readers (a column added for a dashboard, a filter for a use case);
a model downstream changes with it, silently.

## Marts are documented (`mart_documented`)

A mart has a model description, and every column a description longer than 10 characters, in its
`_schema/` YAML (`yaml-doc-test` skill). These descriptions reach BigQuery and Cassis, which reads
them to answer questions.

## Applying the rules

- A change must not add a violation: `rules.py` with no argument checks the models changed on the
  branch.
- Existing violations are fixed by their owners, family by family: first the `int_*` models that
  are missing, then the readers switched to them.
