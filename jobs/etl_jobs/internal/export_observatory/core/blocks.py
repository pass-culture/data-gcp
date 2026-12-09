"""One function per block of a territory page.

Each function takes the rows of one page in one table and returns the block as
it is written in territories/<code>.json. The rows already hold the final
numbers (computed in dbt): these functions only shape them.

Three shapes cover every block:

- fields: {"total_beneficiaries": 154188, ...}
- breakdown: {"breakdown": [{"code", "label", "value", "share"}, ...]}
- series: {"series": [{"code", "label", "last_value", "points": [[x, y], ...]}]}

A value can be missing. A block with no row is {"secret_status": "not_available"};
a block under the statistical secret is {"secret_status": "secret"}; a single
missing field is listed in "field_status".
"""

import datetime as dt
from decimal import Decimal
from typing import Any

Row = dict[str, Any]
Block = dict[str, Any]

NOT_AVAILABLE: Block = {"secret_status": "not_available"}


def to_number(value: Any) -> Any:
    """JSON number of a BigQuery value: 12.0 -> 12, Decimal -> float, None kept."""
    if isinstance(value, Decimal):
        value = float(value)
    if isinstance(value, float) and value.is_integer():
        return int(value)
    return value


def to_month(value: dt.date | str) -> str:
    """'YYYY-MM' of a date."""
    return str(value)[:7]


# Shapes


def fields_block(rows: list[Row], fields: list[str]) -> Block:
    """Copy the fields of the single row of the page; a null is not_available."""
    if not rows:
        return dict(NOT_AVAILABLE)
    block = {field: to_number(rows[0].get(field)) for field in fields}
    missing = [field for field, value in block.items() if value is None]
    if missing:
        block["field_status"] = {field: "not_available" for field in missing}
    return block


def breakdown_items(rows: list[Row], with_share: bool = True) -> list[dict]:
    """Rows ranked by item_rank; « Autres » carries the labels it groups."""
    items = []
    for row in sorted(rows, key=lambda r: r["item_rank"]):
        item = {
            "code": row["item_code"],
            "label": row["item_label"],
            "value": to_number(row["item_value"]),
        }
        if with_share:
            item["share"] = to_number(row["item_share"])
        if row.get("grouped_labels"):
            item["grouped_labels"] = list(row["grouped_labels"])
        items.append(item)
    return items


def series(rows: list[Row], code: str, label: str, x: str, y: str) -> dict | None:
    """Points [x, y] sorted by x, without nulls; None when no point is left."""
    points = sorted(
        [row[x] if x == "period" else to_month(row[x]), to_number(row[y])]
        for row in rows
        if row[y] is not None
    )
    if not points:
        return None
    return {
        "code": code,
        "label": label,
        "last_value": points[-1][1],
        "points": points,
    }


def series_block(all_series: list[dict | None]) -> Block:
    kept = [s for s in all_series if s]
    return {"series": kept} if kept else dict(NOT_AVAILABLE)


# Blocks


def beneficiary_coverage(rows: list[Row]) -> Block:
    """Coverage rate by month, « 18 ans » (milestone 19) then « 17 ans » (18)."""
    by_code = {
        code: [r for r in rows if r["series_code"] == code] for code in ("19", "18")
    }
    return series_block(
        [
            series(
                code_rows,
                code,
                code_rows[0]["series_label"],
                "partition_month",
                "coverage_rate",
            )
            for code, code_rows in by_code.items()
            if code_rows
        ]
    )


def cultural_partner_activity(
    rows: list[Row], fields: list[str], channels: list[tuple[str, str]]
) -> Block:
    """Active partners, plus their breakdown by channel taken from the same row."""
    block = fields_block(rows, fields)
    if rows:
        row = rows[0]
        block["breakdown"] = [
            {
                "code": code,
                "label": label,
                "value": to_number(row[f"total_active_partners_{code}"]),
                "share": to_number(row[f"share_active_partners_{code}"]),
            }
            for code, label in channels
        ]
    return block


def cultural_partner_booking(
    rows: list[Row], individual_fields: list[str], collective_fields: list[str]
) -> Block:
    """Bookings received by venues. Each channel can be under the business secret."""
    if not rows:
        return dict(NOT_AVAILABLE)
    row = rows[0]
    block = {
        field: to_number(row[field]) for field in individual_fields + collective_fields
    }

    secret = []
    if row["is_individual_secret"]:
        secret += individual_fields
    if row["is_collective_secret"]:
        secret += collective_fields
    if len(secret) == len(block):
        return {**block, "secret_status": "secret"}

    status = {field: "secret" for field in secret}
    status |= {
        field: "not_available"
        for field, value in block.items()
        if value is None and field not in secret
    }
    if status:
        block["field_status"] = status
    return block


def breakdown_block(
    rows: list[Row], with_share: bool = True, total_field: str | None = None
) -> Block:
    """Top N (and « Autres »), with the page total when the block shows one."""
    if not rows:
        return dict(NOT_AVAILABLE)
    block: Block = {}
    if total_field:
        block[total_field] = to_number(rows[0][total_field])
    block["breakdown"] = breakdown_items(rows, with_share)
    return block


def diversity_amount(rows: list[Row]) -> Block:
    """Average amount granted and spent at expiration, by quarter."""
    return series_block(
        [
            series(
                rows, "deposit", "Octroyé", "period", "avg_deposit_amount_at_expiration"
            ),
            series(
                rows,
                "spent",
                "Dépensé",
                "period",
                "avg_actual_amount_spent_at_expiration",
            ),
        ]
    )


def institution_activity(
    rows: list[Row], series_rows: list[Row], fields: list[str]
) -> Block:
    """School tiles, plus the monthly share of schools that booked."""
    block = fields_block(rows, fields)
    if rows:
        code = series_rows[0]["series_code"] if series_rows else ""
        monthly = series(
            series_rows, code, code, "partition_month", "share_engaged_institutions"
        )
        block["series"] = [monthly] if monthly else []
    return block
