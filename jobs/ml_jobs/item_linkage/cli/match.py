from typing import Optional

import typer

from src.matching.link import run

app = typer.Typer()


@app.command(help=run.__doc__)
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
