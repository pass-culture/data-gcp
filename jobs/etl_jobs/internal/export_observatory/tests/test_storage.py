import datetime as dt

import pytest

from core.storage import EmptyTableError, StaleTableError, check_rows


def rows(code="FR", month=dt.date(2026, 12, 1)):
    return [{"territory_code": code, "last_month": month}]


def test_table_at_the_month_passes():
    check_rows("table", rows() + rows("D69"), "2026-12")


@pytest.mark.parametrize("table_rows", [[], rows("D69")])
def test_table_without_france_fails(table_rows):
    with pytest.raises(EmptyTableError, match="France"):
        check_rows("table", table_rows, "2026-12")


def test_table_at_another_month_fails():
    with pytest.raises(StaleTableError, match="2026-11"):
        check_rows("table", rows(month=dt.date(2026, 11, 1)), "2026-12")
