# Portraits de territoire: JSON export

Builds the files read by the institutional site (Observatoire, Portraits de
territoire) from the dbt tables `export_institutional_{env}` (models
`exp_institutional__*`, tag `portraits`).

```
<bucket>/observatoire/portraits/<period>/manifest.json         period, last month, key figures
<bucket>/observatoire/portraits/<period>/territoires.json       the 116 pages (code, slug, parent, children)
<bucket>/observatoire/portraits/<period>/territories/<code>.json  13 blocks of one page (FR, R84, D69, D2A, COM…)
```

`<period>` is `2026-S2` for the December cut-off, `2027-S1` for June, and the
month (`2026-11`) for any other run (dev and stg samples).

| File | Role |
| --- | --- |
| `blocks.py` | Assembles the rows of the tables into one document per page. Pure, no I/O. |
| `export.py` | Reads BigQuery, validates against the contract, writes to a folder or GCS. Nothing is written when a file is invalid. |
| `schema/portraits.schema.json` | The data contract shared with the front team (JSON Schema 2020-12, `x-unit` on every number). |

Every number is computed in dbt (sums of the perturbed department cells, shares,
ranks, « Autres »). A missing block is `secret_status: not_available`, a block
under the statistical secret `secret_status: secret`, a single masked field is
listed in `field_status`.

Contract versions: adding a field is a minor version (`1.1.0`), renaming or
removing one is a major version and must be agreed with the front team first.

## Local run (dev or stg data only)

From `orchestration/dags`:

```sh
uv run python -I -m dependencies.export_portraits.export \
    --project passculture-data-ehp --dataset export_institutional_stg \
    --last-month 2026-11 --out-dir /tmp/portraits --codes FR R84 D69
```

Add `--table-prefix exp_institutional__` to read a personal dbt dataset
(`tmp_<user>_dev`), where tables keep their model name.

Tests: `pytest tests/test_export_portraits.py` from `orchestration/`.
