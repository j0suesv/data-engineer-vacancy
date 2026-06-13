from __future__ import annotations

import logging
import sys

from pipeline.config import PATHS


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
    log.info("Fase 1 OK — esqueleto montado. Capas Bronze/Silver/Gold pendientes.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
