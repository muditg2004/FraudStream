import json
import logging
from datetime import UTC, datetime


class JsonFormatter(logging.Formatter):
    def __init__(self, service: str):
        super().__init__()
        self.service = service

    def format(self, record: logging.LogRecord) -> str:
        fields = {
            "timestamp": datetime.fromtimestamp(record.created, UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "service": self.service,
        }
        for key in (
            "request_id",
            "topic",
            "partition",
            "offset",
            "status_code",
            "risk_level",
            "model_version",
            "error_type",
            "group_id",
            "attempt",
            "delay_ms",
            "reason",
            "partitions",
            "kafka_code",
        ):
            value = getattr(record, key, None)
            if isinstance(value, (int, str)):
                fields[key] = value
        return json.dumps(fields, sort_keys=True)


def configure_logging(service: str, level: str) -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter(service))
    logger = logging.getLogger("fraudstream")
    logger.handlers = [handler]
    logger.propagate = False
    logger.setLevel(level)
