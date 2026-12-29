from typing import Optional

import typer

from src.matching.link import run

app = typer.Typer()


@app.command()
def main(
    linkage_type: str = typer.Option(default=..., help="Type of linkage to perform"),
    input_sources_path: str = typer.Option(default=...),
    input_candidates_path: str = typer.Option(default=...),
    linkage_candidates_path: str = typer.Option(default=...),
    output_path: str = typer.Option(default=..., help="Output GCS path"),
    unmatched_elements_path: Optional[str] = typer.Option(
        default=None, help="Output GCS path for unmatched elements"
    ),
    recompute_product_ties: bool = typer.Option(
        default=False,
        help="On a product tie, ignore the previous item_id and keep the oldest "
        "product (product linkage only)",
    ),
) -> None:
    """
    Perform record linkage and upload the results to GCS.

    This function:
      1) Reads the sources data from the specified path.
      2) Reads the candidates data from the specified path.
      3) Reads the existing linkage candidates.
      4) Performs record linkage using configured block and compare operations.
      5) Identifies any unmatched records and optionally saves them.
      6) Writes the final linkage output to the specified GCS path.

    Args:
        linkage_type (str): Type of linkage to perform.
        input_sources_path (str): Path to the sources data.
        input_candidates_path (str): Path to the candidates data.
        linkage_candidates_path (str): Path to the linkage candidates data.
        output_path (str): The GCS path to save the final linkage results.
        unmatched_elements_path (Optional[str]): Optional path to save the unmatched elements.
        recompute_product_ties (bool): Product linkage only: resolve ties without
            preferring the previous item_id (see resolve_product_ties).
    """
    run(
        linkage_type=linkage_type,
        input_sources_path=input_sources_path,
        input_candidates_path=input_candidates_path,
        linkage_candidates_path=linkage_candidates_path,
        output_path=output_path,
        unmatched_elements_path=unmatched_elements_path,
        recompute_product_ties=recompute_product_ties,
    )


if __name__ == "__main__":
    app()
