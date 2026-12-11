"""Dummy VM job: logs, waits, logs again, exits.

Used by the ``test_vm_logging`` DAG to check that a deferrable SSHGCEOperator job
publishes its state and logs to ``<remote logs bucket>/vm_jobs/`` and that the
triggerer picks up the final status.
"""

import argparse
import logging
import socket
import sys
import time
from datetime import datetime, timezone

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger("vm_logging_test")


def run(wait_minutes: float, tick_seconds: int, fail: bool) -> None:
    """Log a start banner, a progress line every tick, then an end banner.

    Args:
        wait_minutes: total time to wait between the first and last log.
        tick_seconds: interval between progress lines while waiting.
        fail: exit with an error at the end, to test the failed status.
    """
    started = datetime.now(timezone.utc)
    logger.info("=== VM logging test START ===")
    logger.info("host=%s python=%s", socket.gethostname(), sys.version.split()[0])
    logger.info("started_at=%s, waiting %s minutes", started.isoformat(), wait_minutes)

    deadline = time.monotonic() + wait_minutes * 60
    tick = 0
    while (remaining := deadline - time.monotonic()) > 0:
        time.sleep(min(tick_seconds, remaining))
        tick += 1
        elapsed = (datetime.now(timezone.utc) - started).total_seconds()
        logger.info("tick %d: %.0fs elapsed", tick, elapsed)
        sys.stdout.flush()

    ended = datetime.now(timezone.utc)
    logger.info(
        "ended_at=%s (%.0fs total)",
        ended.isoformat(),
        (ended - started).total_seconds(),
    )
    if fail:
        logger.error("=== VM logging test FAILED on purpose ===")
        sys.exit(1)
    logger.info("=== VM logging test END ===")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wait-minutes", type=float, default=15)
    parser.add_argument("--tick-seconds", type=int, default=60)
    parser.add_argument("--fail", action="store_true")
    args = parser.parse_args()
    run(args.wait_minutes, args.tick_seconds, args.fail)
