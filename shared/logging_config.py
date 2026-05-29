import json
import logging
from datetime import datetime, timezone


class _JSONFormatter(logging.Formatter):
    def __init__(self, service: str):
        super().__init__()
        self.service = service

    def format(self, record: logging.LogRecord) -> str:
        log: dict = {
            "ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            "service": self.service,
            "level": record.levelname,
            "msg": record.getMessage(),
        }
        for field in ("order_id", "event_type", "item", "quantity", "status", "reason"):
            val = getattr(record, field, None)
            if val is not None:
                log[field] = val
        if record.exc_info:
            log["exc"] = self.formatException(record.exc_info)
        return json.dumps(log)


def get_logger(service: str) -> logging.Logger:
    logger = logging.getLogger(service)
    if not logger.handlers:
        logger.setLevel(logging.INFO)
        h = logging.StreamHandler()
        h.setFormatter(_JSONFormatter(service))
        logger.addHandler(h)
    return logger
