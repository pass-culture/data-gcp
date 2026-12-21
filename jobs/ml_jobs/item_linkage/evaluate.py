import os

import matplotlib.pyplot as plt
import mlflow
import pandas as pd
import seaborn as sns
import typer
from loguru import logger
from matplotlib.backends.backend_pdf import PdfPages

from constants import EVALUATION_FEATURES
from utils.common import read_parquet_files_from_gcs_directory
from utils.mlflow_tools import start_linkage_run

app = typer.Typer()

CANDIDATE_ID_COL = "item_id_candidate"
SUBCATEGORY_COL = "offer_subcategory_id_candidate"
BOOKING_COL = "booking_count"


def _pct(numerator: float, denominator: float) -> float:
    return float(numerator) / float(denominator) * 100 if denominator else 0.0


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
        `coverage_pct`, `tied_offers_pct` (matched candidates with several links,
        among matched candidates) and, when bookings are known,
        `booking_coverage_pct`.
    """
    candidates_count = len(flagged)
    matched_count = int(flagged["is_matched"].sum())
    tied_count = int((flagged["match_count"] > 1).sum())
    metrics = {
        "candidates_count": candidates_count,
        "matched_offers_count": matched_count,
        "coverage_pct": _pct(matched_count, candidates_count),
        "tied_offers_pct": _pct(tied_count, matched_count),
    }
    if BOOKING_COL in flagged.columns:
        bookings = flagged[BOOKING_COL].fillna(0)
        metrics["booking_coverage_pct"] = _pct(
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
        `matched_offers_count`, `tied_offers_count`, `coverage_pct`,
        `tied_offers_pct` and, when bookings are known, `booking_coverage_pct`.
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
    metrics["coverage_pct"] = [
        _pct(m, c)
        for m, c in zip(metrics["matched_offers_count"], metrics["candidates_count"])
    ]
    metrics["tied_offers_pct"] = [
        _pct(t, m)
        for t, m in zip(metrics["tied_offers_count"], metrics["matched_offers_count"])
    ]
    if BOOKING_COL in flagged.columns:
        metrics["booking_coverage_pct"] = [
            _pct(m, b) for m, b in zip(metrics["matched_bookings"], metrics["bookings"])
        ]
    return metrics.drop(columns=["bookings", "matched_bookings"])


def plot_graphs(metrics: dict[str, float], flagged: pd.DataFrame, output_file: str):
    with PdfPages(output_file) as pdf:
        # Coverage Pie Chart
        plt.figure(figsize=(12, 12))
        plt.pie(
            [metrics["coverage_pct"], 100 - metrics["coverage_pct"]],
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
            [metrics["tied_offers_pct"], 100 - metrics["tied_offers_pct"]],
            color=["#ff9999", "#99ff99"],
        )
        plt.title("Percentage of Duplicate Matches")
        plt.ylabel("Percentage (%)")
        plt.ylim(0, 100)
        plt.tight_layout()
        pdf.savefig()
        plt.close()

        if "booking_coverage_pct" in metrics:
            logger.info("Plot Booking Count Coverage...")
            plt.figure(figsize=(12, 12))
            plt.pie(
                [
                    metrics["booking_coverage_pct"],
                    100 - metrics["booking_coverage_pct"],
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
        ("coverage_pct", "Coverage by Subcategory", "Coverage (%)", "Blues_d"),
        (
            "tied_offers_pct",
            "Percentage of Duplicate Matches by Subcategory",
            "Percentage of Duplicates (%)",
            "Reds_d",
        ),
        (
            "booking_coverage_pct",
            "Booking Count Coverage by Offer Subcategory ID",
            "Coverage Percentage",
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
        dict: Paths for the overall plots, the subcategory plots and the
        subcategory metrics table.
    """
    BASE_DIR = "plots"
    evaluation_dir = os.path.join(BASE_DIR, linkage_type)
    os.makedirs(evaluation_dir, exist_ok=True)
    return {
        "evaluation_plots": os.path.join(evaluation_dir, "evaluation_plots.pdf"),
        "subcategory_evaluation_plots": os.path.join(
            evaluation_dir, "subcategory_evaluation_plots.pdf"
        ),
        "subcategory_metrics": os.path.join(
            evaluation_dir, f"subcategory_metrics_{linkage_type}.csv"
        ),
    }


@app.command()
def main(
    linkage_type: str = typer.Option(default=..., help="Type of linkage to evaluate"),
    input_candidates_path: str = typer.Option(
        default=..., help="Path to linkage candidates"
    ),
    linkage_path: str = typer.Option(default=..., help="Path to linkage output"),
) -> None:
    """
    Evaluation of linkage results.

    This function:
      1) Reads the candidates and the linkage output.
      2) Computes the coverage metrics, overall and per subcategory.
      3) Logs the metrics to MLflow, and the plots and the subcategory table as
         artifacts.

    Args:
        linkage_type (str): The type of linkage to evaluate.
        input_candidates_path (str): The GCS path where linkage candidates are found.
        linkage_path (str): The GCS path where the final linkage output is found.
    """
    candidates_clean = read_parquet_files_from_gcs_directory(
        input_candidates_path, columns=EVALUATION_FEATURES
    ).rename(
        columns={
            "item_id": CANDIDATE_ID_COL,
            "offer_subcategory_id": SUBCATEGORY_COL,
        }
    )
    linkage = read_parquet_files_from_gcs_directory(linkage_path)
    logger.info(f"linkage: {linkage.columns}")
    logger.info(f"candidates_clean: {candidates_clean.columns}")

    flagged = flag_matched_candidates(candidates_clean, linkage)
    metrics = compute_matching_metrics(flagged)
    subcat_metrics = compute_subcategory_metrics(flagged)
    logger.info(f"{linkage_type} evaluation metrics: {metrics}")

    paths = build_evaluation_paths(linkage_type)
    logger.info(f"paths: {paths}")
    plot_graphs(metrics, flagged, output_file=paths["evaluation_plots"])
    plot_subcat_graphs(
        subcat_metrics, output_file=paths["subcategory_evaluation_plots"]
    )
    subcat_metrics.to_csv(paths["subcategory_metrics"], index=False)

    # Counts are logged by link_items.py from the same files: only the rates here.
    with start_linkage_run():
        mlflow.log_metrics(
            {
                f"{linkage_type}_{name}": value
                for name, value in metrics.items()
                if name.endswith("_pct")
            }
        )
        mlflow.log_artifact("plots", artifact_path="")


if __name__ == "__main__":
    app()
