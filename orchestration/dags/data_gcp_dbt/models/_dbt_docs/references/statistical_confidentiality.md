---
title: Statistical confidentiality
description: How exported data is protected using the Cell Key Perturbation method.
---

## Statistical confidentiality

### Why perturbation?

When publishing aggregated statistics at fine geographic or demographic levels, some cells may contain very small counts (e.g. 1-5 individuals). Publishing exact values could allow re-identification of individuals. Rather than suppressing these cells (which breaks additivity and enables subtraction attacks), we apply a **perturbative method** that adds small random noise to all counts.

### Method: Cell Key Perturbation

We use the **Cell Key Method**, the current standard recommended by [INSEE](https://blog.insee.fr/qpv-nouvelle-methode-secret-statistique/) and [Eurostat](https://ec.europa.eu/eurostat/web/products-manuals-and-guidelines/w/ks-01-24-014) for census and demographic data dissemination.

The method works in three steps:

#### 1. Record key assignment

Each individual (beneficiary) is assigned a deterministic numeric key derived from their identifier using a **salted** hash function. This key is stable: the same individual always produces the same key, regardless of which table they appear in.

The salt is stored in Secret Manager (`dbt-record-key-salt-{env}`, e.g. `dbt-record-key-salt-prod`) and injected by Airflow as the `DBT_RECORD_KEY_SALT` environment variable. Since the code and the perturbation table are public, the salt is what prevents anyone knowing user identifiers from recomputing cell keys and removing the noise. **The salt must never be rotated**: a new salt re-draws every published perturbation, and comparing releases would allow averaging the noise away.

#### 2. Cell key computation

When individuals are aggregated into a cell (e.g. "Ile-de-France, age 18, QPV"), their record keys (one per individual, however many rows the individual has in the source) are summed modulo 256 to produce a **cell key** — a number between 0 and 255. The same set of individuals always produces the same cell key, ensuring consistency across all tables.

#### 3. Perturbation lookup

A fixed **perturbation table** maps each `(count range, cell key range)` pair to a perturbation value. The perturbation applied depends on the cell count:

| Count range | Perturbation behaviour | Published count |
|-------------|----------------------|-----------------|
| 0 | Never perturbed | Always 0 |
| 1-4 | **Always perturbed** — goes to 5 with probability count/5, to 0 otherwise | 0 or 5 |
| 5 | Often perturbed — 0 (10%), 5 (39%) or 6 (51%) | 0, 5 or 6 |
| 6-10 | Sometimes perturbed — +/- 1 (37.5%) | Near original |
| 11+ | Rarely perturbed — +/- 1 (25%) | Near original |

For every count, the expected perturbation over the 256 cell keys is zero (see Properties).

The perturbation table for individual (beneficiary) data is defined in the `perturbation_table__individual` dbt model. A separate `perturbation_table__business` model will be used for business data (with a threshold of 3 entities and 80% revenue dominance rule).

### Key rule: no published count between 1 and 4

Following the INSEE standard, **a published count is always either 0 or >= 5**. This means:

- A consumer can never know if a count of 0 means "truly zero" or "a very small number perturbed down to zero"
- A consumer seeing 5 or 6 cannot tell if the original was 1, 2, 5, 6, or 10
- It is **impossible** to know with certainty whether a cell contains fewer than 5 individuals

This is enforced by the perturbation table: for original counts of 1-4, the noise is large enough to always push the result to 0 or to 5.

### Properties

- **Small counts are always heavily modified**: original counts of 1-4 are pushed to 0 or >= 5.
- **Large counts are virtually exact**: counts above 10 are rarely changed, and at most by +/- 1.
- **Consistency across tables**: the same individuals in different tables always receive the same perturbation, because the cell key depends only on who is in the cell, not on which table is being built.
- **Zero preservation**: empty cells are never perturbed. A count of 0 means exactly 0.
- **No suppressed cells**: every cell is published, so consumers can aggregate freely without missing data.
- **Unbiased**: the perturbation has zero mean for every count — no systematic upward or downward bias across cells. This matters because published tables are mostly summed over many small cells: a table pushing small counts up on average (e.g. +2.3 for a count of 1) inflates aggregates of rare categories by tens of percent.

### Impact on aggregations

When summing perturbed cells to compute a regional or national total, the individual perturbations tend to cancel out. The expected error on an aggregate of N cells grows as the square root of N, not linearly — so national totals are virtually unaffected.

| Aggregation | Typical cells summed | Expected error |
|---|---|---|
| 1 department | 1 | +/- 1-5 |
| 1 region (~10 depts) | ~10 | +/- 3-5 |
| National (~100 depts) | ~100 | +/- 10-15 |

### Impact on ratios and nested counts

The cell-key method adds **one perturbation per published count**, based on that count's cell key. Two counts always have different cell keys unless they cover exactly the same set of individuals, so their perturbations are **statistically independent** — even when the underlying cohorts are nested (e.g. "users who booked 3+ categories" ⊂ "users whose credit expired"), or when one is a numerator and the other a denominator of the same rate.

Practical consequences:

- **Nested invariants can break on a single cell.** If cohort A ⊂ B, the raw counts satisfy `count(A) ≤ count(B)`, but after independent perturbation `count(A) + noise_A ≤ count(B) + noise_B` is not guaranteed on small cells.
- **Ratio noise does not cancel.** A rate `count(A)/count(B)` gets independent noise on both sides, so per-cell ratios can be noticeably off on small cells.
- **Aggregation is the fix.** Sum numerator and denominator each over many cells (national, regional, quarterly) before dividing — the `O(sqrt(N))` error on each sum becomes negligible relative to the sum.
- **Nested counts are capped on export.** Where a published table pairs a sub-cohort with its parent cohort (`exp_base__diversity`: N+ categories and spent share buckets ⊂ expired; `exp_base__diversity_by_category`: category bookers ⊂ expired; `exp_base__beneficiary`: active ⊂ ever credited), the perturbed sub-cohort count is capped at the perturbed parent count of the same cell, so shares never exceed 100% at any aggregation level. The cap only uses perturbed values, so it does not weaken confidentiality, but it adds a small downward bias on the capped counts (about -0.2% nationally, up to several % on small overseas departments).
- **Additive consistency is not guaranteed.** `perturb(total) ≠ Σ perturb(sub-totals)`. Don't expect published breakdowns to sum exactly to a published total.

### A single perturbed base for every export

Beneficiary counts are perturbed **once**, at their finest published grain, in the `exp_base__*` models (`models/export/export_base`): month x department x age x QPV x density for beneficiaries, month x department x milestone age for coverage, expiration month x department x QPV x density (x category) for diversity. Every tool then only **sums** these perturbed cells:

| Tool | Reads |
|---|---|
| vidoc (`exp_vidoc__*`) | the base cells (`select *`) |
| data.gouv.fr (`exp_data_gouv__*`) | the base cells for beneficiaries, coverage and diversity, their sums by department for the other indicators; closed months and, for schools, closed school years |
| observatory (`exp_observatory__*`) | sums of the base cells over the departments of each page, see [Observatory exports](../observatory/index.md) |
| external reporting (`external_reporting__beneficiary`, `__coverage`, `__diversity`) | NAT, REG and DEP figures = sums of the base cells |

A territory and month therefore show **exactly** the same counts in every tool, and a consumer summing the published cells gets the external reporting figures. This is also why national figures are perturbed (they are sums of perturbed cells): the error stays within a few tens on several millions.

Perturbing a total again (e.g. `perturb(department total)`) next to the sum of its perturbed cells would give two different values for the same figure, and comparing them helps to remove the noise. So a figure that can be computed from the base is never perturbed a second time. Only grains that the base does not hold are perturbed separately, with their own additive cell keys: EPCI and municipality levels of external reporting, and breakdowns of the active beneficiaries by gender or activity.

The base also applies two rules for every tool:

- **All-zero cells are left out.** Rows only exist for cells with at least one young person, so a published cell whose counts are all 0 would reveal a cell of 1 to 5 people perturbed to 0. Leaving it out makes a missing combination read as "0 or a very small count". Sums are unchanged. A diversity category is left out with its cell.
- **Impossible ages are unknown.** In `exp_base__beneficiary`, an age that no credit history allows (inconsistent declared birth date) is merged into the unknown age (`null`) **before** perturbation, with the [`plausible_beneficiary_age`](https://github.com/pass-culture/data-gcp/blob/master/orchestration/dags/data_gcp_dbt/macros/export_base/plausible_beneficiary_age.sql) rule: ages are measured on the first day of the month, so 14 is possible until the March 2025 reform, then the youngest age grows by one year per year; the oldest is 19 in February 2019 plus one year per year.

The base also holds figures that are **out of scope** of both rules, so that every tool still reads one source: partner counts (`exp_base__cultural_partner_activity`, `exp_base__cultural_partner_activity_by_type`, at municipality grain). The statistical secret of businesses (at least 3 businesses, none above 85% of the value) protects their economic values, such as revenue and amounts, not counts of establishments (INSEE publishes establishment counts by municipality), and partner lists are public. Venues are not people, so cell key perturbation does not apply. This holds in external reporting as in vidoc. The statistical secret applies to bookings and revenue measured on the venue geography.

Exception: coverage figures of external reporting exclude French Polynesia (987), which has no INSEE population estimate, so their REG and NAT sums are lower than the sums of the published cells by the beneficiaries of 987.

### Bookings and amounts by venue territory: statistical secret of businesses

Bookings and amounts measured on the venue (cultural partner) territory are economic data of businesses. They are not perturbed: they follow the statistical secret of businesses (INSEE rule), applied once in `exp_base__cultural_partner_booking_individual` and `exp_base__cultural_partner_booking_collective`. A territory is secret when, over the last 6 or 48 months, it has fewer than 3 partners with revenue or one partner above 85% of the revenue (primary secret), or when publishing it would give a masked territory by subtraction (secondary secret, `statistical_secret__cultural_partner_*`).

Masked cells cannot be summed, so the base publishes every level on its own rows, computed on unmasked data: departments, the 18 regions, the territory groups METRO / DROM / COM, and France (never secret). The secret model masks a second department when a region or group total would disclose a masked one, and flags the region and group totals that would still disclose it. Overseas collectivities are often secret one by one but not as a group, so they are read from the COM group.

### Parameters

| Parameter | Value | Description |
|-----------|-------|-------------|
| D (max noise) | 5 | Maximum absolute perturbation applied |
| js (threshold) | 5 | No published count between 1 and js-1 |
| Cell key range | 0-255 | Derived from `farm_fingerprint(salt \|\| user_id) mod 256` |

### References

- [INSEE — QPV, a new method for statistical confidentiality](https://blog.insee.fr/qpv-nouvelle-methode-secret-statistique/)
- [Eurostat — Guidelines for SDC methods for census data (2024)](https://ec.europa.eu/eurostat/web/products-manuals-and-guidelines/w/ks-01-24-014)
- [Eurostat — ptable R package for perturbation table generation](https://cran.r-project.org/web/packages/ptable/vignettes/introduction.html)
- [Scotland Census 2022 — Cell Key Perturbation](https://www.scotlandscensus.gov.uk/media/d1yn5gu3/pmp017-cell-key-perturbation-emap-5940.pdf)
- [SDC Handbook on Statistical Disclosure Control](https://sdctools.github.io/HandbookSDC/Handbook-on-Statistical-Disclosure-Control.pdf)
