"""Coverage of one ML workflow: share of candidates linked, ties and bookings."""

import os

import matplotlib.pyplot as plt
import pandas as pd
import seaborn as sns
from loguru import logger
from matplotlib.backends.backend_pdf import PdfPages

CANDIDATE_ID_COL = "item_id_candidate"


SUBCATEGORY_COL = "offer_subcategory_id_candidate"


BOOKING_COL = "booking_count"

# Local folder of the coverage artifacts; logged as `coverage/<type>/` in MLflow.
COVERAGE_DIR = "coverage"


def _rate(numerator: float, denominator: float) -> float:
    """Share between 0 and 1; 0 when the denominator is 0."""
    return float(numerator) / float(denominator) if denominator else 0.0


def flag_matched_candidates(
    candidates: pd.DataFrame, linked_items: pd.DataFrame
) -> pd.DataFrame:
    """
    One row per candidate, with the number of links the linkage gave it.

    Args:
        candidates (pd.DataFrame): Candidates, with `item_id_candidate`.
        linked_items (pd.DataFrame): Linkage output, one row per link, with
            `item_id_candidate`.

    Returns:
        pd.DataFrame: The candidates, deduplicated on `item_id_candidate`, with
        `match_count` (0 when unmatched) and `is_matched`.
    """
    match_count = linked_items.groupby(CANDIDATE_ID_COL).size().rename("match_count")
    flagged = candidates.drop_duplicates(CANDIDATE_ID_COL).merge(
        match_count, left_on=CANDIDATE_ID_COL, right_index=True, how="left"
    )
    flagged["match_count"] = flagged["match_count"].fillna(0).astype(int)
    flagged["is_matched"] = flagged["match_count"] > 0
    return flagged


def compute_matching_metrics(flagged: pd.DataFrame) -> dict[str, float]:
    """
    Overall coverage metrics of one linkage step.

    Args:
        flagged (pd.DataFrame): Output of `flag_matched_candidates`.

    Returns:
        dict[str, float]: `candidates_count`, `matched_offers_count`,
        `coverage_rate`, `tied_offers_rate` (matched candidates with several links,
        among matched candidates) and, when bookings are known,
        `booking_coverage_rate`.
    """
    candidates_count = len(flagged)
    matched_count = int(flagged["is_matched"].sum())
    tied_count = int((flagged["match_count"] > 1).sum())
    metrics = {
        "candidates_count": candidates_count,
        "matched_offers_count": matched_count,
        "coverage_rate": _rate(matched_count, candidates_count),
        "tied_offers_rate": _rate(tied_count, matched_count),
    }
    if BOOKING_COL in flagged.columns:
        bookings = flagged[BOOKING_COL].fillna(0)
        metrics["booking_coverage_rate"] = _rate(
            bookings[flagged["is_matched"]].sum(), bookings.sum()
        )
    return metrics


def compute_subcategory_metrics(flagged: pd.DataFrame) -> pd.DataFrame:
    """
    Coverage metrics per candidate subcategory.

    Args:
        flagged (pd.DataFrame): Output of `flag_matched_candidates`, with
            `offer_subcategory_id_candidate`.

    Returns:
        pd.DataFrame: One row per subcategory with `candidates_count`,
        `matched_offers_count`, `tied_offers_count`, `coverage_rate`,
        `tied_offers_rate` and, when bookings are known, `booking_coverage_rate`.
    """
    bookings = (
        flagged[BOOKING_COL].fillna(0)
        if BOOKING_COL in flagged.columns
        else pd.Series(0, index=flagged.index)
    )
    data = flagged.assign(
        is_tied=flagged["match_count"] > 1,
        bookings=bookings,
        matched_bookings=bookings.where(flagged["is_matched"], 0),
    )
    metrics = (
        data.groupby(SUBCATEGORY_COL)
        .agg(
            candidates_count=(CANDIDATE_ID_COL, "size"),
            matched_offers_count=("is_matched", "sum"),
            tied_offers_count=("is_tied", "sum"),
            bookings=("bookings", "sum"),
            matched_bookings=("matched_bookings", "sum"),
        )
        .reset_index()
    )
    metrics["coverage_rate"] = [
        _rate(m, c)
        for m, c in zip(
            metrics["matched_offers_count"], metrics["candidates_count"], strict=False
        )
    ]
    metrics["tied_offers_rate"] = [
        _rate(t, m)
        for t, m in zip(
            metrics["tied_offers_count"], metrics["matched_offers_count"], strict=False
        )
    ]
    if BOOKING_COL in flagged.columns:
        metrics["booking_coverage_rate"] = [
            _rate(m, b)
            for m, b in zip(
                metrics["matched_bookings"], metrics["bookings"], strict=False
            )
        ]
    return metrics.drop(columns=["bookings", "matched_bookings"])


def plot_graphs(metrics: dict[str, float], flagged: pd.DataFrame, output_file: str):
    with PdfPages(output_file) as pdf:
        # Coverage Pie Chart
        plt.figure(figsize=(12, 12))
        plt.pie(
            [metrics["coverage_rate"], 1 - metrics["coverage_rate"]],
            labels=["Matched Offers", "Unmatched Offers"],
            autopct="%1.1f%%",
            startangle=140,
            colors=["#66b3ff", "#ffcc99"],
        )
        plt.title("Overall Coverage of Offers")
        plt.axis("equal")
        pdf.savefig()
        plt.close()

        # Match Frequency Histogram
        match_counts = flagged.loc[flagged["is_matched"], "match_count"]
        plt.figure(figsize=(16, 9))
        if match_counts.empty:
            # No matched offers: `.max()` would be NaN and `int(NaN)` raises.
            # Emit a placeholder page instead of crashing the whole evaluation.
            logger.warning("No matched offers; skipping match frequency histogram.")
            plt.text(
                0.5,
                0.5,
                "No matched offers",
                ha="center",
                va="center",
                fontsize=20,
            )
            plt.axis("off")
        else:
            max_match_count = int(match_counts.max())
            sns.histplot(
                match_counts,
                bins=range(1, max_match_count + 2),
                kde=False,
                color="skyblue",
            )
            plt.title("Match Frequency Distribution")
            plt.xlabel("Number of Matches per Offer")
            plt.ylabel("Number of Offers")
            plt.xticks(range(1, max_match_count + 1))
        plt.tight_layout()
        pdf.savefig()
        plt.close()

        # Percentage of offers with several best-score matches
        plt.figure(figsize=(16, 9))
        plt.bar(
            ["Duplicates", "Unique Matches"],
            [
                100 * metrics["tied_offers_rate"],
                100 * (1 - metrics["tied_offers_rate"]),
            ],
            color=["#ff9999", "#99ff99"],
        )
        plt.title("Percentage of Duplicate Matches")
        plt.ylabel("Percentage (%)")
        plt.ylim(0, 100)
        plt.tight_layout()
        pdf.savefig()
        plt.close()

        if "booking_coverage_rate" in metrics:
            logger.info("Plot Booking Count Coverage...")
            plt.figure(figsize=(12, 12))
            plt.pie(
                [
                    metrics["booking_coverage_rate"],
                    1 - metrics["booking_coverage_rate"],
                ],
                labels=["Matched offers", "Unmatched offers"],
                autopct="%1.1f%%",
                startangle=140,
                colors=["#66b3ff", "#ffcc99"],
            )
            plt.title("Overall Booking Coverage")
            plt.axis("equal")
            pdf.savefig()
            plt.close()


def plot_subcat_graphs(subcat_metrics: pd.DataFrame, output_file: str):
    charts = [
        ("coverage_rate", "Coverage by Subcategory", "Coverage (share)", "Blues_d"),
        (
            "tied_offers_rate",
            "Percentage of Duplicate Matches by Subcategory",
            "Tied offers (share)",
            "Reds_d",
        ),
        (
            "booking_coverage_rate",
            "Booking Count Coverage by Offer Subcategory ID",
            "Booking coverage (share)",
            "viridis",
        ),
    ]
    with PdfPages(output_file) as pdf:
        for column, title, ylabel, palette in charts:
            if column not in subcat_metrics.columns:
                continue
            plt.figure(figsize=(24, 12))
            sns.barplot(
                data=subcat_metrics,
                x=SUBCATEGORY_COL,
                y=column,
                hue=SUBCATEGORY_COL,
                palette=palette,
                legend=False,
            )
            plt.title(title)
            plt.xlabel("Offer Subcategory ID")
            plt.ylabel(ylabel)
            plt.xticks(rotation=45, ha="right", fontsize=6)
            plt.tight_layout()
            pdf.savefig()
            plt.close()


def build_evaluation_paths(linkage_type: str) -> dict:
    """
    Build evaluation paths for storing evaluation plots and tables.

    Args:
        linkage_type (str): Type of linkage (product/offer).

    Returns:
        dict: The folder (`dir`) and the paths of the overall plots, the
        subcategory plots and the subcategory metrics table in it.
    """
    evaluation_dir = os.path.join(COVERAGE_DIR, linkage_type)
    os.makedirs(evaluation_dir, exist_ok=True)
    return {
        "dir": evaluation_dir,
        "evaluation_plots": os.path.join(evaluation_dir, "evaluation_plots.pdf"),
        "subcategory_evaluation_plots": os.path.join(
            evaluation_dir, "subcategory_evaluation_plots.pdf"
        ),
        "subcategory_metrics": os.path.join(
            evaluation_dir, f"subcategory_metrics_{linkage_type}.csv"
        ),
    }
