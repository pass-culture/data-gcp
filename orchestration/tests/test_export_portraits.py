"""Tests of the Portraits de territoire JSON export (no BigQuery, no GCS)."""

import datetime as dt

import pytest
from dependencies.export_portraits.blocks import (
    build_files,
    last_month_label,
    partner_booking_block,
    period_of,
)
from dependencies.export_portraits.export import validate_files

LAST_MONTH = "2026-12"
GENERATED_AT = dt.datetime(2027, 1, 15, 6, 0, tzinfo=dt.timezone.utc)
MONTH = dt.date(2026, 12, 1)


def territory(code, level, slug, label, parent=None, children=(), insee=None):
    return {
        "territory_code": code,
        "territory_level": level,
        "slug": slug,
        "label": label,
        "label_in": f"en {label}",
        "parent_code": parent,
        "children_codes": list(children),
        "insee_code": insee,
    }


def item(code, rank, value, share=None, grouped=()):
    row = {
        "territory_code": code,
        "last_month": MONTH,
        "item_rank": rank,
        "item_code": f"code_{rank}",
        "item_label": f"Libellé {rank}",
        "item_value": value,
        "grouped_labels": list(grouped),
    }
    if share is not None:
        row["item_share"] = share
    return row


def fake_tables():
    """116 pages with real codes: FR, 19 regions or overseas, 96 departments."""
    deps = [f"D{n:02d}" for n in range(1, 96) if n != 20] + ["D2A", "D2B"]
    regions = [f"R{n:02d}" for n in range(1, 20)]
    territories = (
        [territory("FR", "country", "france", "France", children=regions)]
        + [
            territory(r, "region", f"region-{r.lower()}", r, "FR", deps, r[1:])
            for r in regions
        ]
        + [
            territory(d, "department", f"dep-{d.lower()}", d, "R01", insee=d[1:])
            for d in deps
        ]
    )
    code = "D69"
    return {
        "territory": territories,
        "beneficiary": [
            {
                "territory_code": code,
                "last_month": MONTH,
                "total_beneficiaries": 154188,
                "total_actual_beneficiaries": 40000,
                "share_in_qpv": 12,
                "share_rural": None,
            }
        ],
        "beneficiary_coverage": [
            {
                "territory_code": code,
                "last_month": MONTH,
                "series_code": "19",
                "series_label": "18 ans",
                "partition_month": dt.date(2026, m, 1),
                "coverage_rate": 80.0 + m / 10,
            }
            for m in (11, 12)
        ],
        "cultural_partner_activity": [
            {
                "territory_code": code,
                "last_month": MONTH,
                "total_active_partners_global": 781,
                "total_cumulative_activated_partners_global": 855,
                "share_active_partners_collective": 68,
                **{
                    f"total_active_partners_{c}": v
                    for c, v in [
                        ("individual_only", 248),
                        ("dual_part", 97),
                        ("collective_only", 436),
                    ]
                },
                **{
                    f"share_active_partners_{c}": v
                    for c, v in [
                        ("individual_only", 32),
                        ("dual_part", 12),
                        ("collective_only", 56),
                    ]
                },
            }
        ],
        "cultural_partner_activity_by_type": [item(code, 1, 220), item(code, 2, 130)],
        "cultural_partner_booking": [
            {
                "territory_code": code,
                "last_month": MONTH,
                "is_individual_secret": True,
                "total_bookings": None,
                "total_revenue_amount": None,
                "is_collective_secret": False,
                "total_collective_bookings": 21761,
                "total_collective_amount_spent": 9727448,
            }
        ],
        "beneficiary_booking": [
            {**item(code, 1, 800, 80), "total_used_bookings": 1000},
            {**item(code, 2, 200, 20, ["A", "B"]), "total_used_bookings": 1000},
        ],
        "diversity": [],
        "diversity_by_category": [item(code, 1, 14113, 75)],
        "diversity_amount": [
            {
                "territory_code": code,
                "last_month": MONTH,
                "quarter_month": dt.date(2026, 10, 1),
                "period": "2026-Q4",
                "avg_deposit_amount_at_expiration": 335,
                "avg_actual_amount_spent_at_expiration": 289,
            }
        ],
        "institution_activity": [
            {
                "territory_code": code,
                "last_month": MONTH,
                "scholar_year": "2025-2026",
                "total_institutions": 308,
                "total_engaged_institutions": 291,
                "share_engaged_institutions": 94,
                "total_collective_bookings": 2965,
                "total_collective_amount_spent": 1072402,
                "share_deposit_spent": 65,
            }
        ],
        "institution_activity_series": [
            {
                "territory_code": code,
                "last_month": MONTH,
                "series_code": "2025-2026",
                "partition_month": dt.date(2026, 6, 1),
                "share_engaged_institutions": 93.5,
            }
        ],
        "student_coverage": [],
        "institution_booking_collective_by_domain": [item(code, 1, 973, 27)],
        "institution_booking_collective_by_format": [item(code, 1, 958, 28.7)],
    }


@pytest.fixture(scope="module")
def files():
    return build_files(fake_tables(), LAST_MONTH, GENERATED_AT)


def test_one_file_per_page_plus_manifest_and_list(files):
    assert len(files) == 118
    assert "territories/D69.json" in files
    assert [t["code"] for t in files["territoires.json"]][:2] == ["FR", "R01"]


def test_every_file_meets_the_contract(files):
    assert validate_files(files) == []


def test_contract_rejects_a_missing_block(files):
    broken = dict(files["territories/D69.json"])
    broken["blocks"] = {k: v for k, v in broken["blocks"].items() if k != "diversity"}
    assert validate_files({"territories/D69.json": broken})


def test_page_values(files):
    blocks = files["territories/D69.json"]["blocks"]
    assert blocks["beneficiary"]["field_status"] == {"share_rural": "not_available"}
    assert blocks["beneficiary_coverage"]["series"][0]["last_value"] == 81.2
    assert blocks["beneficiary_coverage"]["series"][0]["points"][0] == ["2026-11", 81.1]
    assert blocks["diversity"] == {"secret_status": "not_available"}
    assert blocks["beneficiary_booking"]["breakdown"][1]["grouped_labels"] == ["A", "B"]
    assert "grouped_labels" not in blocks["beneficiary_booking"]["breakdown"][0]
    assert blocks["diversity_amount"]["series"][1]["last_value"] == 289
    assert blocks["institution_activity"]["series"][0]["points"] == [["2026-06", 93.5]]


def test_page_without_rows_is_not_available(files):
    blocks = files["territories/D01.json"]["blocks"]
    assert all(b == {"secret_status": "not_available"} for b in blocks.values())


def test_secret_venue_bookings():
    row = fake_tables()["cultural_partner_booking"][0]
    block = partner_booking_block([row])
    assert block["field_status"] == {
        "total_bookings": "secret",
        "total_revenue_amount": "secret",
    }
    both = partner_booking_block([{**row, "is_collective_secret": True}])
    assert both["secret_status"] == "secret"


def test_codes_limit_the_territory_files():
    files = build_files(fake_tables(), LAST_MONTH, GENERATED_AT, codes=["D69", "FR"])
    assert sorted(files) == [
        "manifest.json",
        "territoires.json",
        "territories/D69.json",
        "territories/FR.json",
    ]
    assert len(files["territoires.json"]) == 116


@pytest.mark.parametrize(
    "last_month, period, label",
    [
        ("2026-12", "2026-S2", "fin décembre 2026"),
        ("2027-06", "2027-S1", "fin juin 2027"),
        ("2026-11", "2026-11", "fin novembre 2026"),
    ],
)
def test_period(last_month, period, label):
    assert period_of(last_month) == period
    assert last_month_label(last_month) == label
