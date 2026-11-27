"""Format de log commun aux collecteurs (lisible dans `docker compose logs` et Airflow)."""

from __future__ import annotations

import logging
import sys
import time


class _UTCFormatter(logging.Formatter):
    converter = time.gmtime  # horodatage des logs en UTC, comme les données


def setup_logging(name: str, level: int = logging.INFO) -> logging.Logger:
    root = logging.getLogger()
    if not root.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(
            _UTCFormatter("%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
                          datefmt="%Y-%m-%dT%H:%M:%SZ")
        )
        root.addHandler(handler)
    root.setLevel(level)
    for noisy in ("botocore", "boto3", "urllib3", "s3transfer", "kafka"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    return logging.getLogger(name)
