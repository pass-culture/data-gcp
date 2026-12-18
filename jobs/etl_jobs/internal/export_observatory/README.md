# export_observatory

Exports the territory pages of the observatory site to JSON files. The job is
plain Python, with no Airflow code: the DAG `export_observatory` only starts it
in a pod.

```
export_observatory_<env> (BigQuery, dbt models exp_observatory__*)
   │  read: one table per block, the numbers are final
   ▼
build: manifest.json, territories.json (static), territories/<code>.json (116 pages)
   │
   ▼
check: schema/observatory.schema.json; an invalid file fails the run, nothing is written
   │
   ▼
gs://<bucket>/<prefix>/<period>/..., then <prefix>/latest.json
```

`<bucket>` and `<prefix>` are parameters of the DAG: by default the shared export
bucket `de-bigquery-data-export-<env>` and the folder `observatory`.

`<period>` is `2026-S2` for the December cut-off, `2027-S1` for June, and the
month itself (`2026-11`) for any other run (dev and stg samples).

`latest.json`, at the root of the prefix, is a copy of the manifest of the last run, written
after its folder: the site reads it to find the latest complete period.

Definitions, windows and data protection of each block:
[Observatory exports](https://pass-culture.github.io/data-gcp/dbt/observatory/).

## Code

| File | Role |
| --- | --- |
| `main.py` | CLI: read, build, check, write |
| `core/config.py` | Tables read, fields of each block, key figures |
| `core/blocks.py` | One function per block: rows of a page → block |
| `core/documents.py` | The three kinds of files of a period |
| `core/contract.py` | Check against the JSON Schema |
| `core/storage.py` | Read BigQuery, write to a folder or GCS |
| `static/territories.json` | The 116 pages: code, slug, labels, parent, children. Edit it by hand; the job fails if a table holds a code that is not listed |
| `schema/observatory.schema.json` | Data contract shared with the front team |

Every number is computed in dbt (sums of perturbed department cells, shares,
ranks, « Autres »). This job adds no computation, so the data can be audited in
BigQuery and the files compared with the tables row by row.

## Missing values

| Case | In the file |
| --- | --- |
| No row for France in a table | the run fails, nothing is written |
| No row for the page (e.g. no pupil data) | block `{"secret_status": "not_available"}` |
| Whole block under the statistical secret | `"secret_status": "secret"`, values null |
| One field missing or secret | value null, listed in `"field_status"` |
| Quarter without data in `diversity_amount` | point `["2025-Q2", null]`; the 9 quarters are always there |

## Run

```sh
make install
make test
make run-local            # stg tables → /tmp/export_observatory, no bucket
```

`--table-prefix exp_observatory__` reads a personal dbt dataset (`tmp_<user>_dev`),
where tables keep their model name. Local runs read dev or stg tables only.
