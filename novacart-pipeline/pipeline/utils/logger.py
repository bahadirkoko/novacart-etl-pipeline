"""
Structured JSON logger used by every pipeline stage.

Why JSON logs?
--------------
Plain text logs (e.g. "INFO - 342 rows loaded") are fine for humans reading
in a terminal, but impossible to query programmatically. JSON logs let you
do things like:
    grep '"level": "ERROR"' logs/pipeline.log | jq '.stage'
or pipe them into log aggregation tools (Datadog, CloudWatch, Splunk) and
filter/alert on specific fields. This is standard practice in production
data pipelines.

Every log line this formatter produces looks like:
    {"ts": "2025-11-08T14:23:01Z", "level": "INFO", "stage": "silver.orders",
     "run_id": "abc-123", "msg": "339 rows passed validation"}

Callers can attach structured fields two ways — both end up in the same
place in the JSON output:
    logger.info("rows loaded", extra={"stage": "bronze", "rows": 342})   # stdlib style
    logger.info("rows loaded", stage="bronze", rows=342)                # plain kwargs
"""

import logging
import json
import sys
from pathlib import Path
from datetime import datetime, timezone

# The only keyword arguments the stdlib logging methods actually understand.
# Anything else passed as a kwarg is treated as a structured field and folded
# into `extra` instead of raising TypeError.
_STANDARD_LOG_KWARGS = {"exc_info", "stack_info", "stacklevel", "extra"}


# ---------------------------------------------------------------------------
# PipelineLogger
# ---------------------------------------------------------------------------
# A Logger subclass that lets callers pass structured fields as plain kwargs
# instead of always wrapping them in extra={...}:
#     logger.info("bronze orders landed", stage="bronze", rows_written=342, run_id=run_id)
# is equivalent to:
#     logger.info("bronze orders landed", extra={"stage": "bronze", "rows_written": 342, "run_id": run_id})
# Real logging kwargs (exc_info, stack_info, stacklevel, extra) still pass
# straight through untouched.
# ---------------------------------------------------------------------------
class PipelineLogger(logging.Logger):
    def _fold_custom_fields(self, kwargs: dict) -> dict:
        # Split out anything that isn't a real logging kwarg — those are the
        # caller's structured fields (stage, rows, run_id, etc.)
        custom_fields = {k: v for k, v in kwargs.items() if k not in _STANDARD_LOG_KWARGS}
        for key in custom_fields:
            kwargs.pop(key)

        # Merge with any extra={} the caller also passed, custom kwargs win on conflict
        extra = {**kwargs.get("extra", {}), **custom_fields}
        if extra:
            kwargs["extra"] = extra
        return kwargs

    def debug(self, msg, *args, **kwargs):
        super().debug(msg, *args, **self._fold_custom_fields(kwargs))

    def info(self, msg, *args, **kwargs):
        super().info(msg, *args, **self._fold_custom_fields(kwargs))

    def warning(self, msg, *args, **kwargs):
        super().warning(msg, *args, **self._fold_custom_fields(kwargs))

    def error(self, msg, *args, **kwargs):
        super().error(msg, *args, **self._fold_custom_fields(kwargs))

    def critical(self, msg, *args, **kwargs):
        super().critical(msg, *args, **self._fold_custom_fields(kwargs))


# ---------------------------------------------------------------------------
# JsonFormatter
# ---------------------------------------------------------------------------
# A custom log formatter that overrides Python's default plain-text format.
# Python's logging module calls formatter.format(record) every time a log
# line is emitted — we intercept that and return a JSON string instead.
# ---------------------------------------------------------------------------
class JsonFormatter(logging.Formatter): #built in python class, inheriting from it.
    def format(self, record: logging.LogRecord) -> str:
        # Build the base payload that every single log line will contain
        payload = {
            "ts":    datetime.now(timezone.utc).isoformat(),  # always UTC — never local time in pipelines
            "level": record.levelname,                         # DEBUG / INFO / WARNING / ERROR / CRITICAL
            "stage": getattr(record, "stage", "pipeline"),    # which stage emitted this (set by caller)
            "msg":   record.getMessage(),                      # the actual log message string
        }

        # If this log line was triggered by an exception, include the full
        # traceback in the JSON so you can debug without needing the raw log file
        if record.exc_info:
            payload["exc"] = self.formatException(record.exc_info)

        # Forward ALL extra fields the caller attached — not just a hardcoded set.
        # Callers add these via: logger.info("msg", extra={"stage": "bronze", "run_id": "abc", "rows": 342})
        # We skip Python's built-in LogRecord attributes so only user-supplied extras appear in output.
        _BUILTIN_RECORD_KEYS = {
            "name", "msg", "args", "levelname", "levelno", "pathname", "filename",
            "module", "exc_info", "exc_text", "stack_info", "lineno", "funcName",
            "created", "msecs", "relativeCreated", "thread", "threadName",
            "processName", "process", "message", "taskName",
        }
        for key, value in record.__dict__.items():
            if key not in _BUILTIN_RECORD_KEYS and key not in payload:
                payload[key] = value

        # Serialize the whole dict to a single-line JSON string
        # Each log line = one complete JSON object = easy to parse line by line
        return json.dumps(payload)


# ---------------------------------------------------------------------------
# get_logger
# ---------------------------------------------------------------------------
# Factory function — every pipeline module calls this to get its own logger:
#     log = get_logger("bronze.orders", log_dir=Path("logs/"))
#
# Using named loggers (instead of the root logger) means you can tell exactly
# which module emitted each log line from the "stage" field.
# ---------------------------------------------------------------------------
def get_logger(name: str, log_dir: Path | None = None) -> logging.Logger:
    # Temporarily swap the default logger class so THIS logger (and only this
    # one) comes back as a PipelineLogger. Restoring it right after means
    # unrelated loggers (third-party libraries, etc.) are never affected.
    previous_class = logging.getLoggerClass()
    logging.setLoggerClass(PipelineLogger)
    try:
        logger = logging.getLogger(name)  # reuses existing logger if already created with this name
    finally:
        logging.setLoggerClass(previous_class)

    # Guard: if this logger already has handlers attached, return it as-is.
    # Without this check, calling get_logger("bronze.orders") twice would
    # attach duplicate handlers and every line would be printed twice.
    if logger.handlers:
        return logger

    # DEBUG level means ALL messages flow through — the handler's level
    # controls what actually gets written (here we accept everything)
    logger.setLevel(logging.DEBUG)

    # --- Console handler: prints to stdout so you see logs in the terminal ---
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    logger.addHandler(handler)

    # --- File handler: writes to logs/<name>.log (only if log_dir was given) ---
    # This gives you a persistent record you can inspect after the run finishes.
    # log_dir is optional so unit tests can call get_logger without creating files.
    if log_dir:
        log_dir.mkdir(parents=True, exist_ok=True)  # creates logs/ folder if it doesn't exist yet
        fh = logging.FileHandler(log_dir / f"{name}.log")
        fh.setFormatter(JsonFormatter())
        logger.addHandler(fh)

    return logger