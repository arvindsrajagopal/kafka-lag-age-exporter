"""JSON logging, redaction."""

from __future__ import annotations

import json
import logging
import sys
from typing import Any

_REDACTED = "REDACTED"
_SECRET_SUBSTRINGS = ("password", "secret", "token", "sasl.jaas.config")
_RESERVED_FIELDS = frozenset(logging.LogRecord("", 0, "", 0, "", (), None).__dict__.keys()) | {
    "message",
    "asctime",
}


def is_secret_field(name: str) -> bool:
    """True if `name` is a secret property."""
    lowered = name.lower()
    if any(substring in lowered for substring in _SECRET_SUBSTRINGS):
        return True
    return "key" in lowered and not lowered.endswith(".location")


def redact_fields(fields: dict[str, Any]) -> dict[str, Any]:
    """Return a copy of `fields` with every secret value replaced."""
    return {name: _REDACTED if is_secret_field(name) else value for name, value in fields.items()}


class JsonFormatter(logging.Formatter):
    """Renders a log record as one redacted JSON line."""

    def format(self, record: logging.LogRecord) -> str:
        extra = {k: v for k, v in record.__dict__.items() if k not in _RESERVED_FIELDS}
        payload: dict[str, Any] = {
            "timestamp": self.formatTime(record, "%Y-%m-%dT%H:%M:%S"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            **redact_fields(extra),
        }
        if record.exc_info:
            payload["exc_info"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def configure_logging(level: int = logging.INFO) -> None:
    """Configure the root logger to emit redacted JSON lines to stdout."""
    handler = logging.StreamHandler(stream=sys.stdout)
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(level)
