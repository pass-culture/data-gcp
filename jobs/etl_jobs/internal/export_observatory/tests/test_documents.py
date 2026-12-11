import datetime as dt

import pytest

from core.contract import contract_errors
from core.documents import build_files, load_territories
from core.period import last_month_label, period_of

GENERATED_AT = dt.datetime(2027, 1, 15, 6, 0, tzinfo=dt.UTC)


@pytest.fixture
def files(rows_by_table, territories):
    return build_files(rows_by_table, territories, "2026-12", GENERATED_AT)


def test_one_file_per_page_plus_manifest_and_list(files):
    assert len(files) == 118
    assert [t["code"] for t in files["territories.json"]][:2] == ["FR", "R01"]


def test_every_file_meets_the_contract(files):
    assert contract_errors(files) == []


def test_contract_rejects_a_missing_block(files):
    page = files["territories/D69.json"]
    broken = {
        **page,
        "blocks": {k: v for k, v in page["blocks"].items() if k != "diversity"},
    }
    assert contract_errors({"territories/D69.json": broken})


def test_page_values(files):
    page = files["territories/D69.json"]["blocks"]
    assert page["beneficiary"]["field_status"] == {"share_rural": "not_available"}
    assert page["beneficiary_coverage"]["series"][0]["last_value"] == 81.2
    assert page["diversity"] == {"secret_status": "not_available"}
    assert page["beneficiary_booking"]["total_used_bookings"] == 1000
    assert page["beneficiary_booking"]["breakdown"][1]["grouped_labels"] == ["A", "B"]
    assert page["cultural_partner_activity"]["breakdown"][0]["value"] == 248
    assert page["diversity_amount"]["series"][1]["last_value"] == 289
    assert page["institution_activity"]["series"][0]["points"] == [["2026-06", 93.5]]


def test_schools_series_shows_the_year_then_the_previous_one(files):
    series = files["territories/D69.json"]["blocks"]["institution_activity"]["series"]
    assert [s["code"] for s in series] == ["2025-2026", "2024-2025"]
    assert series[1]["points"] == [["2025-06", 90.1]]


def test_page_without_rows_is_all_not_available(files):
    page = files["territories/D01.json"]["blocks"]
    assert all(block == {"secret_status": "not_available"} for block in page.values())


def test_codes_limit_the_page_files(rows_by_table, territories):
    files = build_files(
        rows_by_table, territories, "2026-12", GENERATED_AT, codes=["D69", "FR"]
    )
    assert sorted(files) == [
        "manifest.json",
        "territories.json",
        "territories/D69.json",
        "territories/FR.json",
    ]
    assert len(files["territories.json"]) == 116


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


def test_unknown_page_fails(rows_by_table, territories):
    rows_by_table["diversity"] = [{"territory_code": "D99"}]
    with pytest.raises(ValueError, match="D99"):
        build_files(rows_by_table, territories, "2026-12", GENERATED_AT)


def test_static_territories_meet_the_contract():
    territories = load_territories()
    assert contract_errors({"territories.json": territories}) == []
    codes = [t["code"] for t in territories]
    assert len(set(codes)) == 116
    assert {t["parent"] for t in territories} - set(codes) == {None}
