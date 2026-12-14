"""Rows shaped like the export_observatory tables, for one page (D69)."""

import datetime as dt

import pytest

from core.config import TABLES

MONTH = dt.date(2026, 12, 1)
PAGE = "D69"


def territory(code, level, parent=None, children=()):
    return {
        "code": code,
        "level": level,
        "slug": f"page-{code.lower()}",
        "label": code,
        "label_in": f"en {code}",
        "parent": parent,
        "children": list(children),
        "insee_code": code[1:] if code != "FR" else None,
        "notes": [],
    }


@pytest.fixture
def territories():
    departments = [f"D{n:02d}" for n in range(1, 96) if n != 20] + ["D2A", "D2B"]
    regions = [f"R{n:02d}" for n in range(1, 20)]
    return (
        [territory("FR", "country", children=regions)]
        + [territory(r, "region", "FR", departments) for r in regions]
        + [territory(d, "department", "R01") for d in departments]
    )


def row(**values):
    return {"territory_code": PAGE, "last_month": MONTH, **values}


def item(rank, value, share=None, grouped=()):
    values = {
        "item_rank": rank,
        "item_code": f"code_{rank}",
        "item_label": f"Libellé {rank}",
        "item_value": value,
        "grouped_labels": list(grouped),
    }
    if share is not None:
        values["item_share"] = share
    return row(**values)


def partner_activity_row():
    channels = {
        "individual_only": (248, 32),
        "dual_part": (97, 12),
        "collective_only": (436, 56),
    }
    return row(
        total_active_partners_global=781,
        total_cumulative_activated_partners_global=855,
        share_active_partners_collective=68,
        **{f"total_active_partners_{c}": v for c, (v, _) in channels.items()},
        **{f"share_active_partners_{c}": s for c, (_, s) in channels.items()},
    )


@pytest.fixture
def rows_by_table():
    tables = {
        "beneficiary": [
            row(
                total_beneficiaries=154188,
                total_actual_beneficiaries=40000,
                share_in_qpv=12,
                share_rural=None,
            )
        ],
        "beneficiary_coverage": [
            row(
                milestone_age=19,
                age_label="18 ans",
                partition_month=dt.date(2026, month, 1),
                coverage_rate=80.0 + month / 10,
            )
            for month in (11, 12)
        ],
        "cultural_partner_activity": [partner_activity_row()],
        "cultural_partner_activity_by_type": [item(1, 220), item(2, 130)],
        "cultural_partner_booking": [
            row(
                is_individual_secret=True,
                total_bookings=None,
                total_revenue_amount=None,
                is_collective_secret=False,
                total_collective_bookings=21761,
                total_collective_amount_spent=9727448,
            )
        ],
        "beneficiary_booking": [
            {**item(1, 800, 80), "total_used_bookings": 1000},
            {**item(2, 200, 20, ["A", "B"]), "total_used_bookings": 1000},
        ],
        "diversity": [],
        "diversity_by_category": [item(1, 14113, 75)],
        "diversity_amount": [
            row(
                quarter_month=dt.date(2026, 10, 1),
                period="2026-Q4",
                avg_deposit_amount_at_expiration=335,
                avg_actual_amount_spent_at_expiration=289,
            )
        ],
        "institution_activity": [
            row(
                scholar_year="2025-2026",
                total_institutions=308,
                total_engaged_institutions=291,
                share_engaged_institutions=94,
                total_collective_bookings=2965,
                total_collective_amount_spent=1072402,
                share_deposit_spent=65,
            )
        ],
        "institution_engaged_share_cumulative": [
            row(
                scholar_year="2024-2025",
                partition_month=dt.date(2025, 6, 1),
                share_engaged_institutions=90.1,
            ),
            row(
                scholar_year="2025-2026",
                partition_month=dt.date(2026, 6, 1),
                share_engaged_institutions=93.5,
            ),
        ],
        "student_coverage": [],
        "institution_booking_collective_by_domain": [item(1, 973, 27)],
        "institution_booking_collective_by_format": [item(1, 958, 28.7)],
    }
    assert sorted(tables) == sorted(TABLES)
    return tables
