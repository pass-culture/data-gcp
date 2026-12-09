"""Export the territory pages of the observatory site to JSON files.

    read     every table of export_observatory_<env> (dbt models exp_observatory__*)
    build    manifest.json, territories.json, territories/<code>.json
    check    every file against schema/observatory.schema.json
    write    gs://<bucket>/<period>/... and/or a local folder

Nothing is written when one file breaks the contract.
"""

import datetime as dt
import logging
from pathlib import Path

import typer

from core.contract import contract_errors
from core.documents import build_files
from core.period import period_of
from core.storage import read_tables, write_bucket, write_folder

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

app = typer.Typer()


@app.command()
def run(
    project: str = typer.Option(..., help="GCP project of the tables"),
    dataset: str = typer.Option(..., help="export_observatory_<env>"),
    last_month: str = typer.Option(..., help="Cut-off month, YYYY-MM"),
    bucket: str = typer.Option("", help="GCS bucket, without gs://"),
    prefix: str = typer.Option("", help="Folder in the bucket, before <period>"),
    out_dir: Path | None = typer.Option(None, help="Also write the files here"),
    codes: str = typer.Option("", help="Only these pages, e.g. 'FR R84 D69'"),
    table_prefix: str = typer.Option(
        "", help="exp_observatory__ to read a personal dbt dataset"
    ),
) -> None:
    if not bucket and not out_dir:
        raise typer.BadParameter("give --bucket, --out-dir or both")

    rows_by_table = read_tables(project, dataset, last_month, table_prefix)
    files = build_files(
        rows_by_table, last_month, dt.datetime.now(dt.UTC), codes.split() or None
    )
    logger.info("%s files built for %s", len(files), last_month)

    errors = contract_errors(files)
    if errors:
        for error in errors[:50]:
            logger.error(error)
        raise typer.Exit(code=1)

    period = period_of(last_month)
    if out_dir:
        write_folder(files, out_dir / period)
        logger.info("written to %s", out_dir / period)
    if bucket:
        folder = f"{prefix.strip('/')}/{period}".lstrip("/")
        write_bucket(files, bucket, folder)
        logger.info("written to gs://%s/%s", bucket, folder)


if __name__ == "__main__":
    app()
