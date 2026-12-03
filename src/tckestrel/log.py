"""One stderr logger for the tckestrel process."""

from __future__ import annotations

import logging
import os
import sys

_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR")
_HANDLER = "_tckestrel_handler"


class LogConfigError(ValueError):
    """TCKESTREL_LOG_LEVEL is not a known level."""


def resolve_level(flag: str | None) -> str:
    """Return the flag, else TCKESTREL_LOG_LEVEL, else INFO."""
    if flag is not None:
        chosen = flag
    else:
        env = os.environ.get("TCKESTREL_LOG_LEVEL")
        if env is None:
            return "INFO"
        chosen = env
    if chosen not in _LEVELS:
        raise LogConfigError(
            "tckestrel: TCKESTREL_LOG_LEVEL must be DEBUG, INFO, WARNING, or ERROR"
        )
    return chosen


def configure(level: str) -> None:
    """Attach one stderr handler to the tckestrel logger and set its level.

    A second call changes the level and points the same handler at the
    current sys.stderr. It does not add a handler.
    """
    logger = logging.getLogger("tckestrel")
    logger.setLevel(chosen_level(level))
    logger.propagate = False
    handler = _our_handler(logger)
    if handler is None:
        handler = logging.StreamHandler(sys.stderr)
        handler.setFormatter(
            logging.Formatter(
                "%(asctime)s %(levelname)s %(name)s: %(message)s",
                datefmt="%Y-%m-%d %H:%M:%S",
            )
        )
        setattr(handler, _HANDLER, True)
        logger.addHandler(handler)
    else:
        stream = handler.stream
        if stream is not sys.stderr and getattr(stream, "closed", False):
            handler.stream = sys.stderr
        elif stream is not sys.stderr:
            handler.setStream(sys.stderr)


def chosen_level(level: str) -> int:
    if level not in _LEVELS:
        raise LogConfigError(
            "tckestrel: TCKESTREL_LOG_LEVEL must be DEBUG, INFO, WARNING, or ERROR"
        )
    return getattr(logging, level)


def _our_handler(logger: logging.Logger) -> logging.Handler | None:
    for handler in logger.handlers:
        if getattr(handler, _HANDLER, False):
            return handler
    return None