"""Offline Contextual Thompson Sampling training command."""

from pathlib import Path

import typer
from loguru import logger
from src.constants import DEFAULT_MODEL_VERSION, DEFAULT_W_CLICK, DEFAULT_W_DIV
from src.workflows import train_policy


def run(
    input_path: Path = typer.Option(
        ..., "--input", help="Local reward-mart export (.parquet, .csv, or .jsonl)"
    ),
    feature_schema_path: Path = typer.Option(
        ..., "--feature-schema", help="Versioned snapshot-to-scalar JSON schema"
    ),
    output_path: Path = typer.Option(
        ..., "--output", help="Local Vertex-compatible policy JSON artifact"
    ),
    model_version: str = typer.Option(
        DEFAULT_MODEL_VERSION, "--model-version", help="Policy artifact version"
    ),
    w_click: float = typer.Option(
        DEFAULT_W_CLICK, "--w-click", help="Logged global reward-policy weight"
    ),
    w_div: float = typer.Option(
        DEFAULT_W_DIV, "--w-div", help="Logged global reward-policy weight"
    ),
    seed: int = typer.Option(0, "--seed", help="Contextual Thompson RNG seed"),
    n_samples: int = typer.Option(
        4096, "--n-samples", help="Monte Carlo posterior samples"
    ),
) -> None:
    """Fit the v1 policy on upstream-computed rewards for seen items only."""
    seen_rows = train_policy(
        input_path=input_path,
        feature_schema_path=feature_schema_path,
        output_path=output_path,
        model_version=model_version,
        w_click=w_click,
        w_div=w_div,
        seed=seed,
        n_samples=n_samples,
    )
    logger.info(
        "Saved CTS artifact {} using {} seen training rows; weights recorded "
        "as w_click={} and w_div={}",
        output_path,
        seen_rows,
        w_click,
        w_div,
    )
