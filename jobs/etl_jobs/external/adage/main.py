import logging
import os
from datetime import datetime, timedelta

from scripts.import_adage import (
    get_adage_stats,
    get_adage_stats_by_ministry,
    import_adage,
)


def run():
    since_date = datetime.now() - timedelta(days=30)
    import_adage(since_date)
    get_adage_stats()
    # New route, only served by ADAGE's test API (dev) for now.
    if os.environ["ENV_SHORT_NAME"] in ("dev", "tst"):
        get_adage_stats_by_ministry()


if __name__ == "__main__":
    logger = logging.getLogger(__name__)
    run()
    logger.info("Adage import task completed successfully")
