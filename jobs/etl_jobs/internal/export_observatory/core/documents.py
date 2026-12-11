"""The three kinds of files of a period, built from the rows of every table."""

import datetime as dt
import json
from collections import defaultdict
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from core import blocks
from core.blocks import Row
from core.config import (
    COLLECTIVE_BOOKING_FIELDS,
    CULTURAL_PARTNER_ACTIVITY_FIELDS,
    FIELD_BLOCKS,
    HOME_KEY_FIGURES,
    INDIVIDUAL_BOOKING_FIELDS,
    INSTITUTION_ACTIVITY_FIELDS,
    KEY_FIGURES,
    PARTNER_CHANNELS,
)
from core.period import last_month_label, period_of

SCHEMA_VERSION = "1.0.0"
TERRITORIES_PATH = Path(__file__).parent.parent / "static" / "territories.json"


def group_by_page(rows: Iterable[Row]) -> dict[str, list[Row]]:
    pages: dict[str, list[Row]] = defaultdict(list)
    for row in rows:
        pages[row["territory_code"]].append(row)
    return pages


def page_blocks(page: dict[str, list[Row]]) -> dict[str, dict]:
    return {
        "beneficiary": blocks.fields_block(
            page["beneficiary"], FIELD_BLOCKS["beneficiary"]
        ),
        "beneficiary_coverage": blocks.beneficiary_coverage(
            page["beneficiary_coverage"]
        ),
        "cultural_partner_activity": blocks.cultural_partner_activity(
            page["cultural_partner_activity"],
            CULTURAL_PARTNER_ACTIVITY_FIELDS,
            PARTNER_CHANNELS,
        ),
        "cultural_partner_activity_by_type": blocks.breakdown_block(
            page["cultural_partner_activity_by_type"], with_share=False
        ),
        "cultural_partner_booking": blocks.cultural_partner_booking(
            page["cultural_partner_booking"],
            INDIVIDUAL_BOOKING_FIELDS,
            COLLECTIVE_BOOKING_FIELDS,
        ),
        "beneficiary_booking": blocks.breakdown_block(
            page["beneficiary_booking"], total_field="total_used_bookings"
        ),
        "diversity": blocks.fields_block(page["diversity"], FIELD_BLOCKS["diversity"]),
        "diversity_by_category": blocks.breakdown_block(page["diversity_by_category"]),
        "diversity_amount": blocks.diversity_amount(page["diversity_amount"]),
        "institution_activity": blocks.institution_activity(
            page["institution_activity"],
            page["institution_engaged_share_cumulative"],
            INSTITUTION_ACTIVITY_FIELDS,
        ),
        "student_coverage": blocks.fields_block(
            page["student_coverage"], FIELD_BLOCKS["student_coverage"]
        ),
        "institution_booking_collective_by_domain": blocks.breakdown_block(
            page["institution_booking_collective_by_domain"]
        ),
        "institution_booking_collective_by_format": blocks.breakdown_block(
            page["institution_booking_collective_by_format"]
        ),
    }


def territory_document(code: str, last_month: str, page: dict[str, list[Row]]) -> dict:
    return {
        "schema_version": SCHEMA_VERSION,
        "last_month": last_month,
        "code": code,
        "blocks": page_blocks(page),
    }


def load_territories(path: Path = TERRITORIES_PATH) -> list[dict]:
    return json.loads(path.read_text(encoding="utf-8"))


def unknown_pages(
    territories: list[dict], rows_by_table: dict[str, list[Row]]
) -> set[str]:
    """Page codes of the tables missing from territories.json."""
    codes = {t["code"] for t in territories}
    return {
        row["territory_code"]
        for rows in rows_by_table.values()
        for row in rows
        if row["territory_code"] not in codes
    }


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
    territories: list[dict],
    last_month: str,
    generated_at: dt.datetime,
    codes: Iterable[str] | None = None,
) -> dict[str, Any]:
    """Every file of a period, keyed by its path in the period folder.

    `codes` limits the page files (samples for the front team); territories.json
    always lists the 116 pages.
    """
    unknown = unknown_pages(territories, rows_by_table)
    if unknown:
        raise ValueError(f"pages missing from territories.json: {sorted(unknown)}")
    pages_by_table = {
        table: group_by_page(rows) for table, rows in rows_by_table.items()
    }
    wanted = set(codes or [t["code"] for t in territories])

    files: dict[str, Any] = {
        "manifest.json": manifest_document(last_month, generated_at),
        "territories.json": territories,
    }
    for territory in territories:
        code = territory["code"]
        if code in wanted:
            page = {
                table: pages.get(code, []) for table, pages in pages_by_table.items()
            }
            files[f"territories/{code}.json"] = territory_document(
                code, last_month, page
            )
    return files
