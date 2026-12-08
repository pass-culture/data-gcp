"""
DBT execution functions using dbt-core Python API.
Simple implementation that mirrors the original bash scripts functionality.
"""

import logging
import os
import shutil
import tempfile
from copy import copy
from datetime import datetime
from pathlib import Path
from typing import List, Optional

import yaml
from airflow.exceptions import AirflowSkipException
from common.access_gcp_secrets import access_secret_data
from common.config import (
    APPLICATIVE_EXTERNAL_CONNECTION_ID,
    ENV_SHORT_NAME,
    GCP_PROJECT_ID,
    PATH_TO_DBT_PROJECT,
    PATH_TO_DBT_TARGET,
)
from dbt.cli.main import dbtRunner, dbtRunnerResult

RECORD_KEY_SALT_SECRET_ID = f"dbt-record-key-salt-{ENV_SHORT_NAME}"


def should_skip_scheduled_node(node_tags: List[str], ds: str) -> Optional[str]:
    """
    Check if a node should be skipped based on its schedule tags and the execution date.

    Args:
        node_tags: List of tags for the node
        ds: Airflow execution date string (YYYY-MM-DD)

    Monthly tags add up: "monthly" runs on the 1st, "monthly_<day>" on that day,
    so tags ["monthly_5", "monthly_15"] run on the 5th and the 15th.

    Returns:
        Schedule tags ('weekly', 'monthly', 'monthly_15'...) if should skip,
        None otherwise
    """
    if not node_tags or not ds:
        return None

    try:
        execution_date = datetime.strptime(ds, "%Y-%m-%d")

        # Check for weekly tag - run only on first day of week (Monday)
        if "weekly" in node_tags and execution_date.weekday() != 0:  # 0 is Monday
            return "weekly"

        monthly_tags = {
            tag: 1 if tag == "monthly" else int(tag.removeprefix("monthly_"))
            for tag in node_tags
            if tag == "monthly"
            or (tag.startswith("monthly_") and tag.removeprefix("monthly_").isdigit())
        }
        if monthly_tags and execution_date.day not in monthly_tags.values():
            return ", ".join(sorted(monthly_tags))

    except ValueError:
        logging.warning(f"Invalid date format for ds: {ds}")

    return None


def get_record_key_salt() -> str:
    """
    Fetch the salt of the statistical secret record keys (see record_key macro).

    The secret is created once per environment and must never be rotated:
    a new salt re-draws every published perturbation, which allows averaging
    the noise away across releases.
    """
    salt = access_secret_data(GCP_PROJECT_ID, RECORD_KEY_SALT_SECRET_ID)
    if salt:
        return salt
    if ENV_SHORT_NAME in ("prod", "prd"):
        raise ValueError(f"Missing secret {RECORD_KEY_SALT_SECRET_ID} in prod")
    logging.warning(f"Secret {RECORD_KEY_SALT_SECRET_ID} not found, using no salt")
    return ""


def create_tmp_folder(base_path: str) -> str:
    """Create a temporary directory for dbt target files."""
    temp_dir = tempfile.mkdtemp(prefix="dbt_target_", dir="/tmp")
    logging.debug(f"Created temporary directory: {temp_dir}")

    # Copy existing target files to temp directory
    if os.path.exists(base_path):
        for item in os.listdir(base_path):
            s = os.path.join(base_path, item)
            d = os.path.join(temp_dir, item)
            if os.path.isdir(s):
                shutil.copytree(s, d)
            else:
                shutil.copy2(s, d)

    return temp_dir


def cleanup_temp_dir(temp_dir: str) -> None:
    """Clean up temporary directory."""
    if os.path.exists(temp_dir) and temp_dir.startswith("/tmp/dbt_target_"):
        shutil.rmtree(temp_dir)
        logging.debug(f"Removed temporary directory: {temp_dir}")


def run_dbt_command(
    command: list,
    dbt_vars: dict | None = None,
    use_tmp_artifacts: bool = True,
    **context,
) -> None:
    """Execute a dbt command using dbtRunner with vars."""

    # Get parameters from context
    params = context.get("params", {})
    target = params.get("target", ENV_SHORT_NAME)
    global_cli_flags = params.get("GLOBAL_CLI_FLAGS", None)

    # Create temporary target directory
    if use_tmp_artifacts:
        temp_target_dir = create_tmp_folder(PATH_TO_DBT_TARGET)
    else:
        temp_target_dir = PATH_TO_DBT_TARGET

    try:
        # Passed as env var rather than dbt var to keep it out of the logged command
        os.environ["DBT_RECORD_KEY_SALT"] = get_record_key_salt()
        # dbt models read this env var directly: force the datacenter-aware value
        # from config.py instead of the worker's (possibly old DC) env var
        os.environ["APPLICATIVE_EXTERNAL_CONNECTION_ID"] = (
            APPLICATIVE_EXTERNAL_CONNECTION_ID
        )

        # Initialize dbt runner
        dbt = dbtRunner()

        # Merge default vars with user-provided vars
        default_vars = {
            "ENV_SHORT_NAME": ENV_SHORT_NAME,
            "scheduled_date": context.get("ds"),
        }
        if dbt_vars:
            merged_vars = {**default_vars, **dbt_vars}  # user vars override defaults
        else:
            merged_vars = default_vars

        # Convert to YAML string (safe for dbt --vars)
        vars_str = yaml.safe_dump(merged_vars)

        # Build CLI args
        cli_args = command.copy()
        cli_args.extend(["--target", target])
        cli_args.extend(["--target-path", temp_target_dir])
        cli_args.extend(["--vars", vars_str])
        cli_args.extend(["--project-dir", PATH_TO_DBT_PROJECT])
        cli_args.extend(["--profiles-dir", PATH_TO_DBT_PROJECT])

        # Add global CLI flags
        if global_cli_flags and global_cli_flags != "":
            tmp_cli_flags = copy(global_cli_flags)
            if isinstance(tmp_cli_flags, str):
                tmp_cli_flags = tmp_cli_flags.strip()
            else:
                raise TypeError(
                    f"Invalid type for GLOBAL_CLI_FLAGS: {type(global_cli_flags)}. Expected str"
                )
            g_cli_flags_list = tmp_cli_flags.split()
            assert all(
                [flag.startswith("--") for flag in g_cli_flags_list]
            ), "All flags in GLOBAL_CLI_FLAGS must start with '--'."

            if "compile" in command and "--no-write-json" in g_cli_flags_list:
                g_cli_flags_list.remove("--no-write-json")

            if len(g_cli_flags_list) > 0:
                cli_args.extend(g_cli_flags_list)

        logging.info(f"Executing dbt command: {' '.join(cli_args)}")

        # Execute dbt command
        res: dbtRunnerResult = dbt.invoke(cli_args)

        if not res.success:
            error_msg = f"dbt command failed with exit code {res.exception}."
            logging.error(error_msg)
            raise Exception(error_msg)

        logging.info("DBT run completed successfully.")

    finally:
        if use_tmp_artifacts:
            cleanup_temp_dir(temp_target_dir)


def run_dbt_with_selector(selector: str, vars: dict | None = None, **context):
    """
    Run dbt with a specific selector.
    Args:
        selector: dbt selector (e.g., "package:elementary")
        **context: Airflow context
    """
    command = ["run", "--select", selector]
    run_dbt_command(command, dbt_vars=vars, **context)


def compile_dbt(use_tmp_artifacts: bool = False, vars: dict | None = None, **context):
    """
    Compile dbt project.

    Args:
        use_tmp_artifacts: If True, use temporary directory. If False, compile directly to target.
        **context: Airflow context
    """
    command = ["compile"]
    run_dbt_command(
        command, use_tmp_artifacts=use_tmp_artifacts, dbt_vars=vars, **context
    )


def compile_dbt_with_selector(
    selector: str, use_tmp_artifacts: bool = False, vars: dict | None = None, **context
):
    """
    Compile dbt project.

    Args:
        selector: dbt selector (e.g., "package:data_gcp_dbt")
        use_tmp_artifacts: If True, use temporary directory. If False, compile directly to target.
        **context: Airflow context
    """
    command = ["compile", "--select", selector]
    run_dbt_command(
        command, use_tmp_artifacts=use_tmp_artifacts, dbt_vars=vars, **context
    )


def clean_dbt(**context):
    """Clean dbt artifacts."""
    # Clean temporary folders
    temp_folders = Path("/tmp").glob("dbt_target_*")
    for folder in temp_folders:
        try:
            shutil.rmtree(folder)
        except Exception as e:
            logging.warning(f"Could not remove {folder}: {e}")


def run_dbt_model(
    model_name: str,
    exclude_tags: Optional[List[str]] = None,
    node_tags: Optional[List[str]] = None,
    vars: dict | None = None,
    **context,
):
    """Run a specific dbt model."""
    # Check if we should skip based on schedule
    ds = context.get("ds")
    logging.info(
        f"context ds: {ds}, node_tags: {node_tags}, exclude_tags: {exclude_tags}"
    )
    skip_schedule = should_skip_scheduled_node(node_tags or [], ds)
    if skip_schedule:
        logging.info(f"Skipping node scheduled {skip_schedule}")
        raise AirflowSkipException(f"Skipping node scheduled {skip_schedule}")

    params = context.get("params", {})
    full_refresh = params.get("full_refresh", False)

    command = ["run", "--select", model_name]

    if full_refresh:
        command.append("--full-refresh")

    if exclude_tags:
        for tag in exclude_tags:
            command.extend(["--exclude", f"tag:{tag}"])

    run_dbt_command(command, dbt_vars=vars, **context)


def run_dbt_test(
    model_name: str,
    node_tags: Optional[List[str]] = None,
    vars: dict | None = None,
    **context,
):
    """Run tests for a specific dbt model."""
    # Check if we should skip based on schedule
    ds = context.get("ds")
    skip_schedule = should_skip_scheduled_node(node_tags or [], ds)
    if skip_schedule:
        logging.info(f"Skipping node scheduled {skip_schedule}")
        raise AirflowSkipException(f"Skipping node scheduled {skip_schedule}")

    command = ["test", "--select", f"{model_name},tag:critical"]
    run_dbt_command(command, dbt_vars=vars, **context)


def run_dbt_quality_tests(
    select: Optional[str] = None,
    exclude: Optional[str] = None,
    vars: dict | None = None,
    **context,
):
    """
    Run dbt tests with custom select and exclude patterns.

    Args:
        select: dbt selector pattern (e.g., "tag:weekly")
        exclude: dbt exclusion pattern (e.g., "audit tag:export")
        **context: Airflow context
    """
    command = ["test"]

    if select:
        command.extend(["--select", select])

    if exclude:
        # Split multiple exclusions and add each
        for exclusion in exclude.split():
            command.extend(["--exclude", exclusion])

    run_dbt_command(command, dbt_vars=vars, **context)


def run_dbt_snapshot(
    snapshot_name: str,
    node_tags: Optional[List[str]] = None,
    vars: dict | None = None,
    **context,
):
    """Run a specific dbt snapshot."""
    # Check if we should skip based on schedule
    ds = context.get("ds")
    skip_schedule = should_skip_scheduled_node(node_tags or [], ds)
    if skip_schedule:
        logging.info(f"Skipping node scheduled {skip_schedule}")
        raise AirflowSkipException(f"Skipping node scheduled {skip_schedule}")

    command = ["snapshot", "--select", snapshot_name]
    run_dbt_command(command, dbt_vars=vars, **context)


def run_dbt_operation(
    operation: str, args: Optional[str] = None, vars: dict | None = None, **context
):
    """
    Run a dbt operation (macro).

    Args:
        operation: Name of the dbt operation/macro to run
        vars: Variables to pass to dbt
        args: JSON string of arguments to pass to the operation
        **context: Airflow context
    """
    command = ["run-operation", operation]

    if args:
        command.extend(["--args", args])

    run_dbt_command(command, dbt_vars=vars, **context)
