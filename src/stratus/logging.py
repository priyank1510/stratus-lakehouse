"""Structured, JSON-first logging shared by the CLI, Dagster and tests.

Pipelines are read through log aggregators far more often than through a
terminal, so the default renderer emits JSON. Set ``STRATUS_LOG_CONSOLE=1`` for
human-readable output during local development.
"""

from __future__ import annotations

import logging
import os
import sys
from typing import Any

import structlog

_CONFIGURED = False


def configure_logging(level: str = "INFO", *, console: bool | None = None) -> None:
    """Configure structlog once per process. Safe to call repeatedly."""
    global _CONFIGURED
    if _CONFIGURED:
        return

    if console is None:
        console = os.getenv("STRATUS_LOG_CONSOLE", "0") == "1"

    logging.basicConfig(
        format="%(message)s",
        stream=sys.stdout,
        level=getattr(logging, level.upper(), logging.INFO),
    )

    processors: list[Any] = [
        structlog.contextvars.merge_contextvars,
        structlog.processors.add_log_level,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
    ]
    processors.append(
        structlog.dev.ConsoleRenderer() if console else structlog.processors.JSONRenderer()
    )

    structlog.configure(
        processors=processors,
        wrapper_class=structlog.make_filtering_bound_logger(
            getattr(logging, level.upper(), logging.INFO)
        ),
        logger_factory=structlog.PrintLoggerFactory(),
        cache_logger_on_first_use=True,
    )
    _CONFIGURED = True


def get_logger(name: str) -> structlog.stdlib.BoundLogger:
    configure_logging()
    return structlog.get_logger(name)  # type: ignore[no-any-return]
