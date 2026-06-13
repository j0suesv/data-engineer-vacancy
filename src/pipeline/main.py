from __future__ import annotations

import logging
import sys

from pipeline.bronze import run_bronze
from pipeline.config import PATHS
from pipeline.gold import run_gold
from pipeline.quality import QualityReporter
from pipeline.silver import run_silver


def _configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        stream=sys.stdout,
    )


def main() -> int:
    _configure_logging()
    PATHS.ensure()
    log = logging.getLogger("pipeline.main")
    log.info("Pipeline iniciado. DATA_ROOT=%s", PATHS.root)

    reporter = QualityReporter()
    run_bronze(reporter)
    run_silver(reporter)
    run_gold(reporter)
    reporter.flush()

    log.info("Pipeline finalizado. DQ report en %s", reporter.path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
