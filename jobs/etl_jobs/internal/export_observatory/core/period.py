"""Names of a publication period."""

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


def period_of(last_month: str) -> str:
    """Folder of the files: the semester for the June and December cut-offs.

    Any other month (dev and stg samples) keeps its own name.
    """
    year, month = last_month.split("-")
    return {"06": f"{year}-S1", "12": f"{year}-S2"}.get(month, last_month)


def last_month_label(last_month: str) -> str:
    """French label of the cut-off, e.g. 'fin décembre 2026'."""
    year, month = last_month.split("-")
    return f"fin {MONTHS_FR[int(month) - 1]} {year}"
