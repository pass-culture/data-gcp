"""One function per block of a territory page."""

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
    return str(value)[:7]


def fields_block(rows: list[Row], fields: list[str]) -> Block:
    """Copy the fields of the single row of the page; a null is not_available."""
    if not rows:
        return dict(NOT_AVAILABLE)
    block = {field: to_number(rows[0].get(field)) for field in fields}
    missing = [field for field, value in block.items() if value is None]
    if missing:
        block["field_status"] = dict.fromkeys(missing, "not_available")
    return block


def breakdown_items(rows: list[Row], with_share: bool = True) -> list[dict]:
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


def series(
    rows: list[Row], code: str, label: str, x: str, y: str, keep_nulls: bool = False
) -> dict | None:
    """Points [x, y] sorted by x; None when no point has a value.

    Null points are dropped, or kept as gaps with keep_nulls; last_value is then
    the value of the last point, null when it is a gap.
    """
    points = sorted(
        (
            [row[x] if x == "period" else to_month(row[x]), to_number(row[y])]
            for row in rows
            if keep_nulls or row[y] is not None
        ),
        key=lambda point: point[0],
    )
    if all(point[1] is None for point in points):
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


def series_by(
    rows: list[Row], key: str, label: str | None, x: str, y: str
) -> list[dict]:
    """One series per value of the `key` column, largest first.

    The series code is that value; its label is the `label` column, or the code.
    """
    series_list = []
    for value in sorted({row[key] for row in rows}, reverse=True):
        key_rows = [row for row in rows if row[key] == value]
        code = str(value)
        name = key_rows[0][label] if label else code
        series_list.append(series(key_rows, code, name, x, y))
    return [s for s in series_list if s]


def beneficiary_coverage(rows: list[Row]) -> Block:
    """One series per milestone age: « 18 ans » (19) first, then « 17 ans » (18)."""
    return series_block(
        series_by(
            rows, "milestone_age", "age_label", "partition_month", "coverage_rate"
        )
    )


def cultural_partner_activity(
    rows: list[Row], fields: list[str], channels: list[tuple[str, str]]
) -> Block:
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

    status = dict.fromkeys(secret, "secret")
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
    if not rows:
        return dict(NOT_AVAILABLE)
    block: Block = {}
    if total_field:
        block[total_field] = to_number(rows[0][total_field])
    block["breakdown"] = breakdown_items(rows, with_share)
    return block


def diversity_amount(rows: list[Row]) -> Block:
    """The 9 quarters on every page; a quarter without expired credit is a null point."""
    return series_block(
        [
            series(
                rows,
                "deposit",
                "Octroyé",
                "period",
                "avg_deposit_amount_at_expiration",
                keep_nulls=True,
            ),
            series(
                rows,
                "spent",
                "Dépensé",
                "period",
                "avg_actual_amount_spent_at_expiration",
                keep_nulls=True,
            ),
        ]
    )


def institution_activity(
    rows: list[Row], series_rows: list[Row], fields: list[str]
) -> Block:
    """One series per school year, the year shown first, then the previous one."""
    block = fields_block(rows, fields)
    if rows:
        block["series"] = series_by(
            series_rows,
            "scholar_year",
            None,
            "partition_month",
            "share_engaged_institutions",
        )
    return block
