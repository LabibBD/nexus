import json
import logging
import socket
from datetime import UTC, datetime

from prometheus_client import CollectorRegistry, Counter, Histogram, ProcessCollector


class JsonFormatter(logging.Formatter):
    def __init__(self, role: str) -> None:
        super().__init__()
        self._role = role
        self._hostname = socket.gethostname()

    def format(self, record: logging.LogRecord) -> str:
        entry = {
            "timestamp": datetime.fromtimestamp(record.created, UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "role": self._role,
            "hostname": self._hostname,
            "pid": record.process,
            "message": record.getMessage(),
        }
        for field in ("job_id", "event_id", "message_id", "outcome", "action",
                      "method", "route", "status", "duration_seconds"):
            if field in record.__dict__:
                entry[field] = record.__dict__[field]
        if record.exc_info:
            entry["exception"] = self.formatException(record.exc_info)
        return json.dumps(entry, default=str)


def configure_logging(role: str) -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter(role))
    logging.basicConfig(level=logging.INFO, handlers=[handler])


def process_registry() -> CollectorRegistry:
    registry = CollectorRegistry()
    ProcessCollector(registry=registry)
    return registry


class RuntimeMetrics:
    def __init__(self, role: str) -> None:
        self.registry = process_registry()
        self._role = role
        self._iterations = Counter(
            "nexus_runtime_iterations_total",
            "Runtime loop iterations by outcome, including idle polls.",
            ["role", "outcome"],
            registry=self.registry,
        )
        self._latency = Histogram(
            "nexus_runtime_iteration_duration_seconds",
            "Runtime loop duration, including broker long polling.",
            ["role"],
            buckets=(0.005, 0.025, 0.1, 0.5, 1, 2.5, 5, 15, 30),
            registry=self.registry,
        ).labels(role)
        self.initialization_failures = Counter(
            "nexus_runtime_initialization_failures_total",
            "Failed runtime dependency initialization attempts.",
            ["role"],
            registry=self.registry,
        ).labels(role)

    def observe(self, outcome: str, seconds: float) -> None:
        self._iterations.labels(self._role, outcome).inc()
        self._latency.observe(seconds)
