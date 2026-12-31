"""Held-out IPS and doubly robust evaluation command."""

from pathlib import Path
from typing import Optional

import typer
from loguru import logger
from src.workflows import evaluate_policy


def run(
    policy_path: Path = typer.Option(
        ..., "--policy", help="Previously fitted local Vertex-compatible JSON artifact"
    ),
    policy_training_data_path: Path = typer.Option(
        ...,
        "--policy-training-data",
        help="Exact local file used to fit the saved target policy",
    ),
    reward_model_data_path: Path = typer.Option(
        ...,
        "--reward-model-data",
        help="Independent local data used only to fit the DR reward model",
    ),
    evaluation_data_path: Path = typer.Option(
        ..., "--evaluation-data", help="Held-out logged decision/reward data"
    ),
    output_path: Path = typer.Option(
        ..., "--output", help="Local JSON file for IPS/DR results"
    ),
    reward_model_alpha: float = typer.Option(
        1.0, "--reward-model-alpha", help="Positive ridge regularization value"
    ),
    w_click: Optional[float] = typer.Option(
        None, "--w-click", help="Optional reward re-weighting override"
    ),
    w_div: Optional[float] = typer.Option(
        None, "--w-div", help="Optional diversity reward re-weighting override"
    ),
) -> None:
    """Evaluate the fixed policy; evaluation rows never fit either model."""
    report = evaluate_policy(
        policy_path=policy_path,
        policy_training_data_path=policy_training_data_path,
        reward_model_data_path=reward_model_data_path,
        evaluation_data_path=evaluation_data_path,
        output_path=output_path,
        reward_model_alpha=reward_model_alpha,
        w_click=w_click,
        w_div=w_div,
    )
    logger.info(
        "Offline evaluation complete: n={} IPS={} DR={} overlap_verified={}",
        report["n_events"],
        report["ips"],
        report["dr"],
        report["overlap_verified"],
    )
