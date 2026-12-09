"""Build the Portraits de territoire JSON files from the exp_institutional__* rows.

Pure functions, no I/O: `export.py` reads the BigQuery tables and passes their
rows here. The dbt models compute every number (sums, shares, ranks, « Autres »);
this module only assembles one document per page, following the contract of
`schema/portraits.schema.json`:

- `territories/<code>.json`: the blocks of one page (FR.json included);
- `territoires.json`: the 116 pages, their slug, parent and children;
- `manifest.json`: period, last month and key figures.

A block missing for a page gets `secret_status: not_available`; a block under the
statistical secret gets `secret_status: secret`; a single masked field is listed
in `field_status`.
"""

from __future__ import annotations

import datetime as dt
from collections import defaultdict
from typing import Any, Iterable

SCHEMA_VERSION = "1.0.0"

MONTHS_FR = [
    "janvier",
    "février",
    "mars",
    "avril",
    "mai",
    "juin",
    "juillet",
    "août",
    "septembre",
    "octobre",
    "novembre",
    "décembre",
]

Row = dict[str, Any]

# Tables of the dataset export_institutional_{env}, without their dbt prefix
# exp_institutional__ (see generate_alias_name).
TABLES = [
    "territory",
    "beneficiary",
    "beneficiary_coverage",
    "cultural_partner_activity",
    "cultural_partner_activity_by_type",
    "cultural_partner_booking",
    "beneficiary_booking",
    "diversity",
    "diversity_by_category",
    "diversity_amount",
    "institution_activity",
    "institution_activity_series",
    "student_coverage",
    "institution_booking_collective_by_domain",
    "institution_booking_collective_by_format",
]

# Plain fields copied from the single row of a page.
FIELDS = {
    "beneficiary": [
        "total_beneficiaries",
        "total_actual_beneficiaries",
        "share_in_qpv",
        "share_rural",
    ],
    "cultural_partner_activity": [
        "total_active_partners_global",
        "total_cumulative_activated_partners_global",
        "share_active_partners_collective",
    ],
    "diversity": [
        "total_expired_deposit_beneficiaries",
        "share_3plus_category_booked_beneficiaries",
    ],
    "institution_activity": [
        "scholar_year",
        "total_institutions",
        "total_engaged_institutions",
        "share_engaged_institutions",
        "total_collective_bookings",
        "total_collective_amount_spent",
        "share_deposit_spent",
    ],
    "student_coverage": [
        "scholar_year",
        "total_engaged_students",
        "share_engaged_students",
    ],
}

PARTNER_CHANNELS = [
    ("individual_only", "Individuel uniquement"),
    ("dual_part", "Les deux volets"),
    ("collective_only", "Collectif uniquement"),
]

# Key figures of the pages (6) and of the home page (3), from the final mockup.
KEY_FIGURES = [
    {
        "block": "beneficiary_coverage",
        "series": "19",
        "field": "last_value",
        "label": "des 18 ans inscrits",
    },
    {
        "block": "beneficiary",
        "field": "total_actual_beneficiaries",
        "label": "bénéficiaires actuels",
    },
    {
        "block": "cultural_partner_activity",
        "field": "total_active_partners_global",
        "label": "partenaires actifs",
    },
    {
        "block": "diversity",
        "field": "share_3plus_category_booked_beneficiaries",
        "label": "réservent 3+ catégories",
    },
    {
        "block": "diversity_amount",
        "series": "spent",
        "field": "last_value",
        "label": "dépensés à l’expiration",
    },
    {
        "block": "institution_activity",
        "field": "share_engaged_institutions",
        "label": "des établissements actifs",
    },
]
HOME_KEY_FIGURES = [
    {
        "block": "beneficiary",
        "field": "total_beneficiaries",
        "label": "jeunes crédités depuis 2021",
    },
    {
        "block": "beneficiary_coverage",
        "series": "19",
        "field": "last_value",
        "label": "des jeunes de 18 ans inscrits",
    },
    {
        "block": "cultural_partner_activity",
        "field": "total_active_partners_global",
        "label": "partenaires culturels actifs",
    },
]


def month_key(value: dt.date | str) -> str:
    """'YYYY-MM' of a date.

    >>> month_key(dt.date(2026, 12, 1))
    '2026-12'
    """
    return str(value)[:7]


def period_of(last_month: str) -> str:
    """Name of the publication: the semester for June and December cut-offs.

    >>> period_of("2026-12")
    '2026-S2'
    >>> period_of("2027-06")
    '2027-S1'
    >>> period_of("2026-11")
    '2026-11'
    """
    year, month = last_month.split("-")
    return {"06": f"{year}-S1", "12": f"{year}-S2"}.get(month, last_month)


def last_month_label(last_month: str) -> str:
    """French label of the cut-off.

    >>> last_month_label("2026-12")
    'fin décembre 2026'
    """
    year, month = last_month.split("-")
    return f"fin {MONTHS_FR[int(month) - 1]} {year}"


def by_territory(rows: Iterable[Row]) -> dict[str, list[Row]]:
    grouped: dict[str, list[Row]] = defaultdict(list)
    for row in rows:
        grouped[row["territory_code"]].append(row)
    return grouped


def number(value: Any) -> Any:
    """JSON number of a BigQuery value (Decimal, float or int), None kept."""
    if value is None:
        return None
    if isinstance(value, float):
        return int(value) if value.is_integer() else value
    if hasattr(value, "as_integer_ratio") and not isinstance(value, int):
        as_float = float(value)
        return int(as_float) if as_float.is_integer() else as_float
    return value


def not_available() -> dict:
    return {"secret_status": "not_available"}


def fields_block(rows: list[Row], fields: list[str]) -> dict:
    """Copy the fields of the page row; a null field is not_available."""
    if not rows:
        return not_available()
    row = rows[0]
    block = {field: number(row.get(field)) for field in fields}
    missing = {field: "not_available" for field, v in block.items() if v is None}
    if missing:
        block["field_status"] = missing
    return block


def series(
    rows: list[Row], code: str, label: str, x: str, y: str
) -> dict[str, Any] | None:
    points = sorted(
        ([str(row[x]) if x == "period" else month_key(row[x]), number(row[y])])
        for row in rows
        if row[y] is not None
    )
    if not points:
        return None
    return {"code": code, "label": label, "last_value": points[-1][1], "points": points}


def breakdown(rows: list[Row], with_share: bool = True) -> list[dict]:
    items = []
    for row in sorted(rows, key=lambda r: r["item_rank"]):
        item = {
            "code": row["item_code"],
            "label": row["item_label"],
            "value": number(row["item_value"]),
        }
        if with_share:
            item["share"] = number(row["item_share"])
        if row.get("grouped_labels"):
            item["grouped_labels"] = list(row["grouped_labels"])
        items.append(item)
    return items


def coverage_block(rows: list[Row]) -> dict:
    if not rows:
        return not_available()
    grouped: dict[str, list[Row]] = defaultdict(list)
    for row in rows:
        grouped[row["series_code"]].append(row)
    result = []
    for code in ("19", "18"):
        if code in grouped:
            label = grouped[code][0]["series_label"]
            s = series(grouped[code], code, label, "partition_month", "coverage_rate")
            if s:
                result.append(s)
    return {"series": result} if result else not_available()


def partner_activity_block(rows: list[Row]) -> dict:
    block = fields_block(rows, FIELDS["cultural_partner_activity"])
    if not rows:
        return block
    row = rows[0]
    block["breakdown"] = [
        {
            "code": code,
            "label": label,
            "value": number(row[f"total_active_partners_{code}"]),
            "share": number(row[f"share_active_partners_{code}"]),
        }
        for code, label in PARTNER_CHANNELS
    ]
    return block


def partner_booking_block(rows: list[Row]) -> dict:
    if not rows:
        return not_available()
    row = rows[0]
    block = {
        "total_bookings": number(row["total_bookings"]),
        "total_revenue_amount": number(row["total_revenue_amount"]),
        "total_collective_bookings": number(row["total_collective_bookings"]),
        "total_collective_amount_spent": number(row["total_collective_amount_spent"]),
    }
    secret = []
    if row["is_individual_secret"]:
        secret += ["total_bookings", "total_revenue_amount"]
    if row["is_collective_secret"]:
        secret += ["total_collective_bookings", "total_collective_amount_spent"]
    if len(secret) == len(block):
        block["secret_status"] = "secret"
    elif secret:
        block["field_status"] = {field: "secret" for field in secret}
    missing = {
        field: "not_available"
        for field, value in block.items()
        if value is None and field not in secret and field != "secret_status"
    }
    if missing:
        block.setdefault("field_status", {}).update(missing)
    return block


def breakdown_block(
    rows: list[Row], with_share: bool = True, total_field: str | None = None
) -> dict:
    if not rows:
        return not_available()
    block: dict[str, Any] = {}
    if total_field:
        block[total_field] = number(rows[0][total_field])
    block["breakdown"] = breakdown(rows, with_share)
    return block


def diversity_amount_block(rows: list[Row]) -> dict:
    if not rows:
        return not_available()
    result = [
        series(
            rows, "deposit", "Octroyé", "period", "avg_deposit_amount_at_expiration"
        ),
        series(
            rows, "spent", "Dépensé", "period", "avg_actual_amount_spent_at_expiration"
        ),
    ]
    result = [s for s in result if s]
    return {"series": result} if result else not_available()


def institution_activity_block(rows: list[Row], series_rows: list[Row]) -> dict:
    block = fields_block(rows, FIELDS["institution_activity"])
    if rows and series_rows:
        code = series_rows[0]["series_code"]
        s = series(
            series_rows, code, code, "partition_month", "share_engaged_institutions"
        )
        block["series"] = [s] if s else []
    elif rows:
        block["series"] = []
    return block


def territory_document(code: str, last_month: str, tables: dict) -> dict:
    """The file territories/<code>.json, from the rows of each table by page."""

    def rows(table: str) -> list[Row]:
        return tables[table].get(code, [])

    blocks = {
        "beneficiary": fields_block(rows("beneficiary"), FIELDS["beneficiary"]),
        "beneficiary_coverage": coverage_block(rows("beneficiary_coverage")),
        "cultural_partner_activity": partner_activity_block(
            rows("cultural_partner_activity")
        ),
        "cultural_partner_activity_by_type": breakdown_block(
            rows("cultural_partner_activity_by_type"), with_share=False
        ),
        "cultural_partner_booking": partner_booking_block(
            rows("cultural_partner_booking")
        ),
        "beneficiary_booking": breakdown_block(
            rows("beneficiary_booking"), total_field="total_used_bookings"
        ),
        "diversity": fields_block(rows("diversity"), FIELDS["diversity"]),
        "diversity_by_category": breakdown_block(rows("diversity_by_category")),
        "diversity_amount": diversity_amount_block(rows("diversity_amount")),
        "institution_activity": institution_activity_block(
            rows("institution_activity"), rows("institution_activity_series")
        ),
        "student_coverage": fields_block(
            rows("student_coverage"), FIELDS["student_coverage"]
        ),
        "institution_booking_collective_by_domain": breakdown_block(
            rows("institution_booking_collective_by_domain")
        ),
        "institution_booking_collective_by_format": breakdown_block(
            rows("institution_booking_collective_by_format")
        ),
    }
    return {
        "schema_version": SCHEMA_VERSION,
        "last_month": last_month,
        "code": code,
        "blocks": blocks,
    }


def territories_document(territory_rows: list[Row]) -> list[dict]:
    """The file territoires.json: FR first, then regions, overseas, departments."""
    order = {"country": 0, "region": 1, "drom": 2, "com": 3, "department": 4}
    return [
        {
            "code": row["territory_code"],
            "level": row["territory_level"],
            "slug": row["slug"],
            "label": row["label"],
            "label_in": row["label_in"],
            "parent": row["parent_code"],
            "children": list(row["children_codes"] or []),
            "insee_code": row["insee_code"],
        }
        for row in sorted(
            territory_rows,
            key=lambda r: (order[r["territory_level"]], r["territory_code"]),
        )
    ]


def manifest_document(last_month: str, generated_at: dt.datetime) -> dict:
    return {
        "schema_version": SCHEMA_VERSION,
        "period": period_of(last_month),
        "last_month": last_month,
        "last_month_label": last_month_label(last_month),
        "generated_at": generated_at.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "key_figures": KEY_FIGURES,
        "home_key_figures": HOME_KEY_FIGURES,
    }


def build_files(
    rows_by_table: dict[str, list[Row]],
    last_month: str,
    generated_at: dt.datetime,
    codes: Iterable[str] | None = None,
) -> dict[str, Any]:
    """Every file of a period, keyed by its path relative to the period folder.

    `codes` limits the territory files written (the sample files of the front);
    territoires.json always lists the 116 pages.
    """
    tables = {
        table: by_territory(rows)
        for table, rows in rows_by_table.items()
        if table != "territory"
    }
    territories = territories_document(rows_by_table["territory"])
    wanted = set(codes) if codes else {t["code"] for t in territories}
    files: dict[str, Any] = {
        "manifest.json": manifest_document(last_month, generated_at),
        "territoires.json": territories,
    }
    for territory in territories:
        if territory["code"] in wanted:
            files[f"territories/{territory['code']}.json"] = territory_document(
                territory["code"], last_month, tables
            )
    return files
