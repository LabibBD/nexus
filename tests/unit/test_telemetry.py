import json
import logging

from fastapi.testclient import TestClient
from prometheus_client import CONTENT_TYPE_LATEST

from nexus.main import create_app
from nexus.telemetry import JsonFormatter, RuntimeMetrics


def test_json_formatter_emits_structured_fields_and_exception():
    record = logging.LogRecord("nexus.test", logging.ERROR, __file__, 1, "failed", (), None)
    record.outcome = "error"
    try:
        raise RuntimeError("dependency unavailable")
    except RuntimeError as exc:
        record.exc_info = (RuntimeError, exc, exc.__traceback__)

    payload = json.loads(JsonFormatter("worker").format(record))

    assert payload["role"] == "worker"
    assert payload["outcome"] == "error"
    assert payload["message"] == "failed"
    assert "dependency unavailable" in payload["exception"]


def test_metrics_use_route_templates_with_no_job_ids():
    with TestClient(create_app()) as client:
        response = client.post("/api/v1/jobs", json={"task_type": "sha256", "input_text": "hash"})
        job_id = response.json()["id"]
        assert client.get(f"/api/v1/jobs/{job_id}").status_code == 200
        assert client.get("/some-unknown-path").status_code == 404
        result = client.get("/metrics")

    assert result.status_code == 200
    assert result.headers["content-type"] == CONTENT_TYPE_LATEST
    assert 'nexus_http_requests_total{method="GET",route="/api/v1/jobs/{job_id}",status="200"}' in (
        result.text
    )
    assert 'route="<unmatched>",status="404"}' in result.text
    assert "some-unknown-path" not in result.text
    assert job_id not in result.text


def test_runtime_metrics_report_outcomes_and_durations():
    metrics = RuntimeMetrics("worker")
    metrics.observe("completed", 0.01)
    metrics.observe("error", 0.1)
    metrics.initialization_failures.inc()

    assert metrics.registry.get_sample_value(
        "nexus_runtime_iterations_total", {"role": "worker", "outcome": "completed"}
    ) == 1
    assert metrics.registry.get_sample_value(
        "nexus_runtime_iteration_duration_seconds_count", {"role": "worker"}
    ) == 2
    assert metrics.registry.get_sample_value(
        "nexus_runtime_initialization_failures_total", {"role": "worker"}
    ) == 1
