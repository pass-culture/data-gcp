---
name: dbt-audit
description: "Check dbt models against the project's modelling rules (naming, which layer may read which, marts as leaves, documented marts) with a script over target/manifest.json, then explain and fix what breaks. Use when writing or changing a dbt model, when reviewing a dbt pull request, when auditing a domain or the KPI chain (int_kpi, metrics, exp_base, outputs), or when an analytics agent (data-agent's contribute skill) proposes a data-gcp change."
---

# dbt audit: the modelling rules, checked

The rules are in `references/rules.md` (what each rule says and why) and in
`scripts/rules.py` (the same rules as code). This skill runs the script, reads its findings
against the rules, and fixes or explains each one.

## 1. Build the manifest

From `orchestration/dags/data_gcp_dbt/` (no warehouse access needed):

```bash
uv run dbt parse
```

## 2. Run the checks

From the repo root:

```bash
uv run --script .agents/skills/dbt-audit/scripts/rules.py                  # models changed vs origin/master
uv run --script .agents/skills/dbt-audit/scripts/rules.py --select <model> # one or more models
uv run --script .agents/skills/dbt-audit/scripts/rules.py --all --summary  # the whole project, per rule
```

`--json` gives `[{code, model, detail}]`. Exit code 1 when a selected model breaks a rule.

## 3. Act on each finding

- **On a change** (a new or edited model): the change must not add a violation. Fix it in the
  model: read from the right layer, move logic into an `int_*` model, rename, document. When a
  rule cannot hold for a good reason, say why in the PR description: the reviewer decides.
- **Existing violations** around the change are not this PR's to fix: list them in the PR
  description for the model's owner (`.github/CODEOWNERS`), do not refactor them uninvited.
- **An audit** (a domain, the KPI chain): group the findings per rule and per model family, give
  the target for each (the layer it should read), and the order to fix them in (`int_*` models to
  create first, then the readers to switch). Owners decide; propose, do not refactor.

## 4. With a model change, also

- Docs and tests of a mart: the `yaml-doc-test` skill.
- The PR: the `data-pr-workflow` skill.

## Rules

- This repository is public: findings name models and rules, never data values, row counts,
  ids or query results.
- A rule changes in `references/rules.md` and `scripts/rules.py` together, with its doctests.
