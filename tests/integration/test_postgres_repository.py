import os
import signal
import subprocess
import sys
import time
from contextlib import contextmanager
from dataclasses import replace
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError

from nexus.db.session import build_engine, build_session_factory
from nexus.domain.jobs import Job, JobStatus, TaskType
from nexus.repositories.postgres import PostgresJobRepository


@pytest.fixture(scope="module")
def engine():
    database_url = os.environ.get("NEXUS_TEST_DATABASE_URL")

    if not database_url:
        pytest.skip("PostgreSQL test database is not configured")

    url = make_url(database_url)

    if url.database != "nexus_test":
        pytest.fail("Integration tests require the nexus_test database")

    db_engine = build_engine(database_url)

    try:
        yield db_engine
    finally:
        db_engine.dispose()


@pytest.fixture
def repository(engine):
    with engine.begin() as connection:
        connection.execute(text("TRUNCATE TABLE audit_outbox, outbox, jobs"))

    try:
        yield PostgresJobRepository(build_session_factory(engine))
    finally:
        with engine.begin() as connection:
            connection.execute(text("TRUNCATE TABLE audit_outbox, outbox, jobs"))


def test_add_and_retrieve_job(repository):
    job = Job.submit(TaskType.SHA256, "hello")

    repository.add(job)

    assert repository.get(job.id) == job


def test_missing_job(repository):
    assert repository.get(uuid4()) is None


def test_empty_repository(repository):
    assert repository.list_jobs(10, 0) == []


def test_pagination(repository):
    jobs = [Job.submit(TaskType.SHA256, str(i)) for i in range(5)]

    for job in reversed(jobs):
        repository.add(job)

    expected = sorted(
        jobs,
        key=lambda job: (job.created_at, job.id),
    )

    assert repository.list_jobs(2, 1) == expected[1:3]


def test_duplicate_job_rejected(repository):
    job = Job.submit(TaskType.SHA256, "hello")
    repository.add(job)

    with pytest.raises(ValueError, match="Job already exists"):
        repository.add(job.start())

    assert repository.get(job.id) == job

    second = Job.submit(TaskType.SHA256, "second")
    repository.add(second)

    assert repository.get(second.id) == second


def test_persistence_across_repository_instances(
    repository,
    engine,
):
    job = Job.submit(TaskType.SHA256, "persistent job")
    repository.add(job)

    new_repository = PostgresJobRepository(build_session_factory(engine))

    assert new_repository.get(job.id) == job


def test_database_rejects_inconsistent_state(repository):
    job = Job.submit(TaskType.SHA256, "hello")

    invalid = replace(
        job,
        status=JobStatus.SUCCEEDED,
        result=None,
    )

    with pytest.raises(IntegrityError):
        repository.add(invalid)

    assert repository.get(job.id) is None


def test_persistent_api_across_applications(
    repository,
    monkeypatch,
):
    from fastapi.testclient import TestClient

    from nexus.main import create_postgres_app

    monkeypatch.setenv(
        "NEXUS_DATABASE_URL",
        os.environ["NEXUS_TEST_DATABASE_URL"],
    )

    with TestClient(create_postgres_app()) as client:
        response = client.post(
            "/api/v1/jobs",
            json={
                "task_type": "sha256",
                "input_text": "persistent API test",
            },
        )

        assert response.status_code == 201
        created = response.json()

    with TestClient(create_postgres_app()) as client:
        response = client.get(f"/api/v1/jobs/{created['id']}")

        assert response.status_code == 200
        assert response.json() == created


def test_pending_job_creates_outbox_event(
    repository,
    engine,
):
    job = Job.submit(TaskType.SHA256, "outbox test")
    repository.add(job)

    with engine.connect() as connection:
        row = connection.execute(
            text("SELECT job_id, published_at FROM outbox WHERE job_id = :job_id"),
            {"job_id": job.id},
        ).one()

    assert row.job_id == job.id
    assert row.published_at is None


def test_outbox_failure_rolls_back_job(
    repository,
    engine,
):
    from sqlalchemy import event

    from nexus.db.models import OutboxRow

    job = Job.submit(TaskType.SHA256, "rollback test")

    def fail_insert(mapper, connection, target):
        raise RuntimeError("Simulated outbox failure")

    event.listen(
        OutboxRow,
        "before_insert",
        fail_insert,
    )

    try:
        with pytest.raises(
            RuntimeError,
            match="Simulated outbox failure",
        ):
            repository.add(job)
    finally:
        event.remove(
            OutboxRow,
            "before_insert",
            fail_insert,
        )

    assert repository.get(job.id) is None

    with engine.connect() as connection:
        count = connection.execute(text("SELECT COUNT(*) FROM outbox")).scalar_one()

    assert count == 0


def test_terminal_job_does_not_create_outbox(
    repository,
    engine,
):
    job = Job.submit(TaskType.SHA256, "hello")
    completed = job.start().succeed("result")

    repository.add(completed)

    assert repository.get(job.id) == completed

    with engine.connect() as connection:
        count = connection.execute(text("SELECT COUNT(*) FROM outbox")).scalar_one()

    assert count == 0


def test_publisher_empty_outbox(repository, engine):
    from unittest.mock import Mock

    from nexus.services.publisher import OutboxPublisher

    queue = Mock()
    publisher = OutboxPublisher(build_session_factory(engine), queue)

    assert publisher.publish_one() is None
    queue.publish.assert_not_called()


def test_publisher_delivers_to_sqs(repository, engine):
    from nexus.messaging.messages import decode_job_message
    from nexus.messaging.sqs import (
        SQSJobQueue,
        create_local_sqs_client,
    )
    from nexus.services.publisher import OutboxPublisher

    endpoint = os.environ.get("NEXUS_TEST_SQS_ENDPOINT_URL")

    if not endpoint:
        pytest.skip("SQS test endpoint not configured")

    client = create_local_sqs_client(endpoint)
    queue_url = None

    try:
        queue_url = client.create_queue(QueueName=f"nexus-publisher-{uuid4().hex}")["QueueUrl"]

        queue = SQSJobQueue(client, queue_url)

        job = Job.submit(TaskType.SHA256, "publish me")
        repository.add(job)

        publisher = OutboxPublisher(build_session_factory(engine), queue)

        assert publisher.publish_one() == job.id

        delivery = queue.receive(wait_seconds=2)

        assert delivery is not None
        assert decode_job_message(delivery.body) == job.id

        queue.acknowledge(delivery)

        with engine.connect() as connection:
            published_at = connection.execute(
                text("SELECT published_at FROM outbox WHERE job_id = :job_id"),
                {"job_id": job.id},
            ).scalar_one()

        assert published_at is not None
        assert publisher.publish_one() is None
        assert queue.receive(wait_seconds=1) is None

    finally:
        try:
            if queue_url is not None:
                client.delete_queue(QueueUrl=queue_url)
        finally:
            client.close()


def test_publisher_retries_failed_send(repository, engine):
    from unittest.mock import Mock

    from nexus.services.publisher import OutboxPublisher

    job = Job.submit(TaskType.SHA256, "retry test")
    repository.add(job)

    queue = Mock()
    queue.publish.side_effect = RuntimeError("Queue unavailable")

    publisher = OutboxPublisher(build_session_factory(engine), queue)

    with pytest.raises(RuntimeError, match="Queue unavailable"):
        publisher.publish_one()

    with engine.connect() as connection:
        published_at = connection.execute(
            text("SELECT published_at FROM outbox WHERE job_id = :job_id"),
            {"job_id": job.id},
        ).scalar_one()

    assert published_at is None

    queue.publish.side_effect = None
    queue.publish.return_value = "message-id"

    assert publisher.publish_one() == job.id
    assert publisher.publish_one() is None
    assert queue.publish.call_count == 2


def test_publisher_duplicate_after_database_failure(
    repository,
    engine,
):
    from unittest.mock import Mock, call

    from sqlalchemy import event

    from nexus.db.models import OutboxRow
    from nexus.services.publisher import OutboxPublisher

    job = Job.submit(TaskType.SHA256, "duplicate test")
    repository.add(job)

    queue = Mock()
    publisher = OutboxPublisher(build_session_factory(engine), queue)

    def fail_update(mapper, connection, target):
        raise RuntimeError("Failure after message send")

    event.listen(OutboxRow, "before_update", fail_update)

    try:
        with pytest.raises(RuntimeError, match="Failure after message send"):
            publisher.publish_one()
    finally:
        event.remove(OutboxRow, "before_update", fail_update)

    queue.publish.assert_called_once_with(job.id)

    assert publisher.publish_one() == job.id
    assert publisher.publish_one() is None

    assert queue.publish.call_args_list == [
        call(job.id),
        call(job.id),
    ]


def test_concurrent_publishers_skip_locked_rows(
    repository,
    engine,
):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from unittest.mock import Mock

    from nexus.services.publisher import OutboxPublisher

    first = Job.submit(TaskType.SHA256, "first")
    second = Job.submit(TaskType.SHA256, "second")

    repository.add(first)
    repository.add(second)

    ordered = sorted(
        [first, second],
        key=lambda job: (job.created_at, job.id),
    )

    entered = Event()
    release = Event()

    def delayed_publish(job_id):
        entered.set()

        if not release.wait(timeout=10):
            raise TimeoutError("Publisher synchronization failed")

        return "first-message"

    queue_a = Mock()
    queue_a.publish.side_effect = delayed_publish

    queue_b = Mock()

    sessions = build_session_factory(engine)

    publisher_a = OutboxPublisher(sessions, queue_a)
    publisher_b = OutboxPublisher(sessions, queue_b)

    with ThreadPoolExecutor(max_workers=2) as executor:
        future_a = executor.submit(publisher_a.publish_one)

        try:
            assert entered.wait(timeout=5)

            future_b = executor.submit(publisher_b.publish_one)

            assert future_b.result(timeout=5) == ordered[1].id

        finally:
            release.set()

        assert future_a.result(timeout=5) == ordered[0].id

    queue_a.publish.assert_called_once_with(ordered[0].id)
    queue_b.publish.assert_called_once_with(ordered[1].id)

    assert publisher_a.publish_one() is None


@pytest.fixture
def worker_queue():
    from nexus.messaging.sqs import (
        SQSJobQueue,
        create_local_sqs_client,
    )

    endpoint = os.environ.get("NEXUS_TEST_SQS_ENDPOINT_URL")

    if not endpoint:
        pytest.skip("SQS test endpoint not configured")

    client = create_local_sqs_client(endpoint)
    queue_url = None

    try:
        queue_url = client.create_queue(QueueName=f"nexus-worker-{uuid4().hex}")["QueueUrl"]

        yield SQSJobQueue(client, queue_url)

    finally:
        try:
            if queue_url is not None:
                client.delete_queue(QueueUrl=queue_url)
        finally:
            client.close()


def test_worker_idle(repository):
    from unittest.mock import Mock

    from nexus.services.worker import Worker

    queue = Mock()
    queue.receive.return_value = None

    assert Worker(repository, queue).run_once() is None
    queue.acknowledge.assert_not_called()


def test_worker_invalid_message(repository):
    from unittest.mock import Mock

    from nexus.messaging.queue import Delivery
    from nexus.repositories.jobs import ExecutionOutcome
    from nexus.services.worker import Worker

    queue = Mock()
    queue.receive.return_value = Delivery("message", "receipt", "invalid JSON")

    outcome = Worker(repository, queue).run_once()

    assert outcome == ExecutionOutcome.RETRY
    queue.acknowledge.assert_not_called()


def test_worker_missing_job(repository):
    from unittest.mock import Mock

    from nexus.messaging.messages import encode_job_message
    from nexus.messaging.queue import Delivery
    from nexus.repositories.jobs import ExecutionOutcome
    from nexus.services.worker import Worker

    queue = Mock()
    queue.receive.return_value = Delivery(
        "message",
        "receipt",
        encode_job_message(uuid4()),
    )

    outcome = Worker(repository, queue).run_once()

    assert outcome == ExecutionOutcome.RETRY
    queue.acknowledge.assert_not_called()


def test_worker_end_to_end_and_duplicate(
    repository,
    engine,
    worker_queue,
):
    from unittest.mock import Mock

    from nexus.repositories.jobs import ExecutionOutcome
    from nexus.services.publisher import OutboxPublisher
    from nexus.services.worker import Worker, hash_job

    job = Job.submit(TaskType.SHA256, "hello")
    repository.add(job)

    publisher = OutboxPublisher(
        build_session_factory(engine),
        worker_queue,
    )

    assert publisher.publish_one() == job.id

    # Simulate duplicate publication.
    worker_queue.publish(job.id)

    execute = Mock(side_effect=hash_job)

    worker = Worker(repository, worker_queue, execute)

    assert worker.run_once(wait_seconds=2) == ExecutionOutcome.COMPLETED

    completed = repository.get(job.id)

    assert completed is not None
    assert completed.status == JobStatus.SUCCEEDED
    assert completed.result == ("2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824")

    assert worker.run_once(wait_seconds=2) == ExecutionOutcome.ALREADY_TERMINAL

    assert execute.call_count == 1
    assert repository.get(job.id) == completed

    assert worker_queue.receive(wait_seconds=1) is None


def test_worker_execution_failure_rolls_back(
    repository,
):
    from unittest.mock import Mock

    from nexus.messaging.messages import encode_job_message
    from nexus.messaging.queue import Delivery
    from nexus.repositories.jobs import ExecutionOutcome
    from nexus.services.worker import Worker, hash_job

    job = Job.submit(TaskType.SHA256, "retry")
    repository.add(job)

    queue = Mock()
    queue.receive.return_value = Delivery(
        "message",
        "receipt",
        encode_job_message(job.id),
    )

    execute = Mock(side_effect=RuntimeError("Injected execution failure"))

    worker = Worker(repository, queue, execute)

    with pytest.raises(RuntimeError, match="Injected execution failure"):
        worker.run_once()

    assert repository.get(job.id) == job
    queue.acknowledge.assert_not_called()

    execute.side_effect = hash_job

    assert worker.run_once() == ExecutionOutcome.COMPLETED

    queue.acknowledge.assert_called_once()


def test_concurrent_execution_claim(
    repository,
):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from unittest.mock import Mock

    from nexus.repositories.jobs import ExecutionOutcome
    from nexus.services.worker import hash_job

    job = Job.submit(TaskType.SHA256, "concurrent")
    repository.add(job)

    entered = Event()
    release = Event()

    def delayed_execute(running):
        assert running.status == JobStatus.RUNNING

        entered.set()

        if not release.wait(timeout=10):
            raise TimeoutError("Worker synchronization failed")

        return hash_job(running)

    competing_execute = Mock()

    with ThreadPoolExecutor(max_workers=2) as executor:
        first = executor.submit(
            repository.execute_pending,
            job.id,
            delayed_execute,
        )

        try:
            assert entered.wait(timeout=5)

            second = executor.submit(
                repository.execute_pending,
                job.id,
                competing_execute,
            )

            assert second.result(timeout=5) == ExecutionOutcome.RETRY

        finally:
            release.set()

        assert first.result(timeout=5) == ExecutionOutcome.COMPLETED

    competing_execute.assert_not_called()

    assert (
        repository.execute_pending(job.id, competing_execute) == ExecutionOutcome.ALREADY_TERMINAL
    )

    competing_execute.assert_not_called()


def test_worker_acknowledgement_failure(
    repository,
):
    from unittest.mock import Mock

    from nexus.messaging.messages import encode_job_message
    from nexus.messaging.queue import Delivery
    from nexus.repositories.jobs import ExecutionOutcome
    from nexus.services.worker import Worker, hash_job

    job = Job.submit(TaskType.SHA256, "ack failure")
    repository.add(job)

    queue = Mock()
    queue.receive.return_value = Delivery(
        "message",
        "first-receipt",
        encode_job_message(job.id),
    )

    queue.acknowledge.side_effect = RuntimeError("Acknowledgement failed")

    execute = Mock(side_effect=hash_job)
    worker = Worker(repository, queue, execute)

    with pytest.raises(RuntimeError, match="Acknowledgement failed"):
        worker.run_once()

    completed = repository.get(job.id)

    assert completed is not None
    assert completed.status == JobStatus.SUCCEEDED

    redelivery = Delivery(
        "message",
        "second-receipt",
        encode_job_message(job.id),
    )

    queue.receive.return_value = redelivery
    queue.acknowledge.side_effect = None

    assert worker.run_once() == ExecutionOutcome.ALREADY_TERMINAL

    assert execute.call_count == 1
    assert repository.get(job.id) == completed

    queue.acknowledge.assert_called_with(redelivery)


def test_existing_running_job_deferred(repository):
    from unittest.mock import Mock

    from nexus.repositories.jobs import ExecutionOutcome

    job = Job.submit(TaskType.SHA256, "running").start()
    repository.add(job)

    execute = Mock()

    assert repository.execute_pending(job.id, execute) == ExecutionOutcome.RETRY

    execute.assert_not_called()


def test_failed_job_not_reexecuted(repository):
    from unittest.mock import Mock

    from nexus.repositories.jobs import ExecutionOutcome

    job = Job.submit(TaskType.SHA256, "failed").start().fail("permanent failure")

    repository.add(job)

    execute = Mock()

    assert repository.execute_pending(job.id, execute) == ExecutionOutcome.ALREADY_TERMINAL

    execute.assert_not_called()
    assert repository.get(job.id) == job


def read_audit_rows(engine):
    with engine.connect() as connection:
        return (
            connection.execute(text("SELECT * FROM audit_outbox ORDER BY occurred_at, event_id"))
            .mappings()
            .all()
        )


def test_execution_records_audit_events(repository, engine):
    from nexus.repositories.jobs import ExecutionOutcome
    from nexus.services.worker import hash_job

    job = Job.submit(TaskType.SHA256, "audit history")
    repository.add(job)

    assert (
        repository.execute_pending(job.id, hash_job, worker_id="test-worker")
        == ExecutionOutcome.COMPLETED
    )

    rows = read_audit_rows(engine)

    assert len(rows) == 2
    assert [row["event_type"] for row in rows] == ["started", "completed"]
    assert all(row["job_id"] == job.id for row in rows)
    assert all(row["worker_id"] == "test-worker" for row in rows)
    assert all(row["attempt"] == 1 for row in rows)
    assert all(row["delivered_at"] is None for row in rows)

    assert repository.execute_pending(job.id, hash_job) == ExecutionOutcome.ALREADY_TERMINAL

    assert read_audit_rows(engine) == rows


def test_audit_insert_failure_rolls_back_job(repository, engine):
    from sqlalchemy import event

    from nexus.db.models import AuditOutboxRow
    from nexus.services.worker import hash_job

    job = Job.submit(TaskType.SHA256, "audit rollback")
    repository.add(job)

    def fail_insert(mapper, connection, target):
        raise RuntimeError("Injected audit insert failure")

    event.listen(AuditOutboxRow, "before_insert", fail_insert)

    try:
        with pytest.raises(RuntimeError, match="Injected audit insert failure"):
            repository.execute_pending(job.id, hash_job)
    finally:
        event.remove(AuditOutboxRow, "before_insert", fail_insert)

    assert repository.get(job.id) == job
    assert read_audit_rows(engine) == []


def test_failed_execution_creates_no_success_audit(repository, engine):
    job = Job.submit(TaskType.SHA256, "failed execution")
    repository.add(job)

    def fail_execution(running):
        raise RuntimeError("Computation failed")

    with pytest.raises(RuntimeError, match="Computation failed"):
        repository.execute_pending(job.id, fail_execution)

    assert repository.get(job.id) == job
    assert read_audit_rows(engine) == []


def test_audit_publisher_empty(repository, engine):
    from unittest.mock import Mock

    from nexus.services.audit_publisher import AuditPublisher

    destination = Mock()

    publisher = AuditPublisher(build_session_factory(engine), destination)

    assert publisher.publish_one() is None
    destination.append.assert_not_called()


def test_audit_publisher_failed_delivery(repository, engine):
    from unittest.mock import Mock

    from nexus.services.audit_publisher import AuditPublisher
    from nexus.services.worker import hash_job

    job = Job.submit(TaskType.SHA256, "retry audit")
    repository.add(job)
    repository.execute_pending(job.id, hash_job)

    destination = Mock()
    destination.append.side_effect = RuntimeError("DynamoDB unavailable")

    publisher = AuditPublisher(build_session_factory(engine), destination)

    with pytest.raises(RuntimeError, match="DynamoDB unavailable"):
        publisher.publish_one()

    assert all(row["delivered_at"] is None for row in read_audit_rows(engine))

    assert repository.get(job.id).status == JobStatus.SUCCEEDED

    destination.append.side_effect = None
    destination.append.return_value = True

    first_id = publisher.publish_one()
    second_id = publisher.publish_one()

    assert first_id is not None
    assert second_id is not None
    assert first_id != second_id

    assert publisher.publish_one() is None

    assert all(row["delivered_at"] is not None for row in read_audit_rows(engine))


def test_audit_publisher_idempotent_replay(repository, engine):
    from sqlalchemy import event

    from nexus.db.models import AuditOutboxRow
    from nexus.repositories.dynamodb import (
        DynamoDBExecutionEventRepository,
        create_local_dynamodb_resource,
        ensure_event_table,
    )
    from nexus.services.audit_publisher import AuditPublisher
    from nexus.services.worker import hash_job

    endpoint = os.environ.get("NEXUS_TEST_DYNAMODB_ENDPOINT_URL")

    if not endpoint:
        pytest.skip("DynamoDB test endpoint not configured")

    resource = create_local_dynamodb_resource(endpoint)
    table = None

    try:
        table = ensure_event_table(
            resource,
            f"nexus-audit-test-{uuid4().hex}",
        )

        destination = DynamoDBExecutionEventRepository(table)

        job = Job.submit(TaskType.SHA256, "audit replay")
        repository.add(job)
        repository.execute_pending(job.id, hash_job)

        publisher = AuditPublisher(build_session_factory(engine), destination)

        def fail_update(mapper, connection, target):
            raise RuntimeError("Failure after DynamoDB write")

        event.listen(AuditOutboxRow, "before_update", fail_update)

        try:
            with pytest.raises(RuntimeError, match="Failure after DynamoDB write"):
                publisher.publish_one()
        finally:
            event.remove(AuditOutboxRow, "before_update", fail_update)

        remote_events = destination.list_events(job.id).events
        assert len(remote_events) == 1

        first_event = remote_events[0]

        assert all(row["delivered_at"] is None for row in read_audit_rows(engine))

        assert publisher.publish_one() == first_event.event_id

        assert destination.list_events(job.id).events == (first_event,)

        assert publisher.publish_one() is not None
        assert publisher.publish_one() is None

        events = destination.list_events(job.id).events

        assert len(events) == 2
        assert [item.event_type.value for item in events] == ["started", "completed"]

        assert all(row["delivered_at"] is not None for row in read_audit_rows(engine))

    finally:
        try:
            if table is not None:
                table.delete()
        finally:
            resource.meta.client.close()


def read_retry_state(engine, job_id):
    with engine.connect() as connection:
        return (
            connection.execute(
                text(
                    "SELECT attempt_count, next_attempt_at, updated_at FROM jobs WHERE id = :job_id"
                ),
                {"job_id": job_id},
            )
            .mappings()
            .one()
        )


def make_retry_due(engine, job_id):
    with engine.begin() as connection:
        connection.execute(
            text(
                "UPDATE jobs SET next_attempt_at = "
                "CURRENT_TIMESTAMP - INTERVAL '1 second' "
                "WHERE id = :job_id"
            ),
            {"job_id": job_id},
        )


def test_retry_backoff_and_eventual_success(repository, engine):
    from nexus.domain.retries import RetryableTaskError
    from nexus.repositories.jobs import ExecutionOutcome
    from nexus.services.worker import hash_job

    job = Job.submit(TaskType.SHA256, "recoverable failure")
    repository.add(job)

    calls = []

    def execute(running):
        calls.append(running.id)

        if len(calls) == 1:
            raise RetryableTaskError("Temporary task failure")

        return hash_job(running)

    assert repository.execute_pending(job.id, execute) == ExecutionOutcome.RETRY

    assert repository.get(job.id).status == JobStatus.PENDING

    first = read_retry_state(engine, job.id)

    assert first["attempt_count"] == 1

    delay = (first["next_attempt_at"] - first["updated_at"]).total_seconds()

    assert delay == 2

    # Force the gate safely into the future, independently
    # of the speed of the test machine.
    with engine.begin() as connection:
        connection.execute(
            text(
                "UPDATE jobs SET next_attempt_at = "
                "CURRENT_TIMESTAMP + INTERVAL '1 hour' "
                "WHERE id = :job_id"
            ),
            {"job_id": job.id},
        )

    assert repository.execute_pending(job.id, execute) == ExecutionOutcome.RETRY

    assert len(calls) == 1

    assert read_retry_state(engine, job.id)["attempt_count"] == 1

    make_retry_due(engine, job.id)

    assert repository.execute_pending(job.id, execute) == ExecutionOutcome.COMPLETED

    final = repository.get(job.id)

    assert final.status == JobStatus.SUCCEEDED
    assert final.result == hash_job(job)

    state = read_retry_state(engine, job.id)

    assert state["attempt_count"] == 2
    assert state["next_attempt_at"] is None

    rows = read_audit_rows(engine)

    assert [(row["event_type"], row["attempt"]) for row in rows] == [
        ("started", 1),
        ("failed", 1),
        ("started", 2),
        ("completed", 2),
    ]


def test_retry_budget_exhausted(repository, engine):
    from unittest.mock import Mock

    from nexus.domain.retries import RetryableTaskError
    from nexus.messaging.messages import encode_job_message
    from nexus.messaging.queue import Delivery
    from nexus.repositories.jobs import ExecutionOutcome
    from nexus.services.worker import Worker

    job = Job.submit(TaskType.SHA256, "permanent failure")
    repository.add(job)

    delivery = Delivery(
        "test-message",
        "test-receipt",
        encode_job_message(job.id),
    )

    queue = Mock()
    queue.receive.return_value = delivery

    execute = Mock(side_effect=RetryableTaskError("Persistent computation failure"))

    worker = Worker(
        repository,
        queue,
        execute,
        worker_id="retry-test",
    )

    for attempt in (1, 2):
        assert worker.run_once() == ExecutionOutcome.RETRY

        queue.acknowledge.assert_not_called()

        state = read_retry_state(engine, job.id)

        assert state["attempt_count"] == attempt

        delay = (state["next_attempt_at"] - state["updated_at"]).total_seconds()

        assert delay == 2**attempt

        make_retry_due(engine, job.id)

    assert worker.run_once() == ExecutionOutcome.FAILED

    queue.acknowledge.assert_called_once_with(delivery)

    final = repository.get(job.id)

    assert final.status == JobStatus.FAILED
    assert final.error == "Persistent computation failure"
    assert final.result is None

    state = read_retry_state(engine, job.id)

    assert state["attempt_count"] == 3
    assert state["next_attempt_at"] is None

    assert execute.call_count == 3

    # Redelivery must not trigger a fourth computation.
    assert worker.run_once() == ExecutionOutcome.ALREADY_TERMINAL
    assert execute.call_count == 3

    rows = read_audit_rows(engine)

    assert [(row["event_type"], row["attempt"]) for row in rows] == [
        ("started", 1),
        ("failed", 1),
        ("started", 2),
        ("failed", 2),
        ("started", 3),
        ("failed", 3),
    ]


def test_unexpected_error_preserves_retry_budget(repository, engine):
    job = Job.submit(TaskType.SHA256, "unexpected failure")
    repository.add(job)

    def execute(running):
        raise RuntimeError("Unexpected executor error")

    with pytest.raises(
        RuntimeError,
        match="Unexpected executor error",
    ):
        repository.execute_pending(job.id, execute)

    assert repository.get(job.id) == job

    state = read_retry_state(engine, job.id)

    assert state["attempt_count"] == 0
    assert state["next_attempt_at"] is None

    assert read_audit_rows(engine) == []


def test_worker_schedules_retry_on_real_queue(repository, engine, worker_queue):
    from unittest.mock import Mock

    from nexus.domain.retries import RetryableTaskError
    from nexus.repositories.jobs import ExecutionOutcome
    from nexus.services.worker import Worker, hash_job

    job = Job.submit(TaskType.SHA256, "queue visibility")
    repository.add(job)
    worker_queue.publish(job.id)
    execute = Mock(side_effect=[RetryableTaskError("retry once"), hash_job(job)])
    worker = Worker(repository, worker_queue, execute)

    assert worker.run_once(wait_seconds=2) == ExecutionOutcome.RETRY
    assert read_retry_state(engine, job.id)["attempt_count"] == 1
    assert worker.run_once(wait_seconds=0) is None

    # The receive completes well before the default 30-second visibility timeout.
    assert worker.run_once(wait_seconds=5) == ExecutionOutcome.COMPLETED
    assert read_retry_state(engine, job.id)["attempt_count"] == 2
    assert execute.call_count == 2


def test_visibility_failure_preserves_committed_retry(repository, engine):
    from unittest.mock import Mock

    from nexus.domain.retries import RetryableTaskError
    from nexus.messaging.messages import encode_job_message
    from nexus.messaging.queue import Delivery
    from nexus.repositories.jobs import ExecutionOutcome
    from nexus.services.worker import Worker, hash_job

    job = Job.submit(TaskType.SHA256, "visibility failure")
    repository.add(job)
    queue = Mock()
    queue.receive.return_value = Delivery("message", "receipt", encode_job_message(job.id))
    queue.defer.side_effect = RuntimeError("visibility update failed")
    execute = Mock(side_effect=[RetryableTaskError("retry once"), hash_job(job)])
    worker = Worker(repository, queue, execute)

    with pytest.raises(RuntimeError, match="visibility update failed"):
        worker.run_once()

    assert read_retry_state(engine, job.id)["attempt_count"] == 1
    queue.acknowledge.assert_not_called()
    queue.defer.assert_called_once()

    make_retry_due(engine, job.id)
    assert worker.run_once() == ExecutionOutcome.COMPLETED
    assert read_retry_state(engine, job.id)["attempt_count"] == 2


def test_dead_letter_replay_survives_failed_send_and_delete(repository, engine, worker_queue):
    from unittest.mock import Mock

    from nexus.messaging.messages import encode_job_message
    from nexus.messaging.queue import Delivery
    from nexus.repositories.jobs import ExecutionOutcome
    from nexus.services.dead_letter import DeadLetterOutcome, DeadLetterReconciler
    from nexus.services.worker import Worker

    job = Job.submit(TaskType.SHA256, "replay only once in SQL")
    repository.add(job)
    delivery = Delivery("dead-id", "receipt", encode_job_message(job.id))
    dead = Mock()
    dead.receive.return_value = delivery
    source = Mock(wraps=worker_queue)
    reconciler = DeadLetterReconciler(repository, dead, source)

    preview = reconciler.reconcile_one()
    assert preview.outcome == DeadLetterOutcome.PENDING
    assert preview.action == "retained"
    source.publish.assert_not_called()
    dead.acknowledge.assert_not_called()

    source.publish.side_effect = OSError("send failed")
    with pytest.raises(OSError, match="send failed"):
        reconciler.reconcile_one(apply=True)
    dead.acknowledge.assert_not_called()
    source.publish.side_effect = None

    dead.acknowledge.side_effect = OSError("delete failed")
    with pytest.raises(OSError, match="delete failed"):
        reconciler.reconcile_one(apply=True)
    dead.acknowledge.side_effect = None
    assert reconciler.reconcile_one(apply=True).action == "replayed"

    worker = Worker(repository, worker_queue)
    assert worker.run_once(wait_seconds=2) == ExecutionOutcome.COMPLETED
    assert worker.run_once(wait_seconds=2) == ExecutionOutcome.ALREADY_TERMINAL
    assert read_retry_state(engine, job.id)["attempt_count"] == 1
    assert [row["event_type"] for row in read_audit_rows(engine)] == ["started", "completed"]

    result = reconciler.reconcile_one(apply=True)
    assert result.outcome == DeadLetterOutcome.TERMINAL
    assert result.action == "acknowledged"
    assert source.publish.call_count == 3


@pytest.mark.parametrize("case", ["malformed", "missing", "running"])
def test_dead_letter_retains_unresolved_messages(repository, case):
    from unittest.mock import Mock

    from nexus.messaging.messages import encode_job_message
    from nexus.messaging.queue import Delivery
    from nexus.services.dead_letter import DeadLetterReconciler

    job = Job.submit(TaskType.SHA256, "manual review").start()
    if case == "running":
        repository.add(job)
    body = "invalid" if case == "malformed" else encode_job_message(job.id)
    dead = Mock()
    dead.receive.return_value = Delivery("message", "receipt", body)
    source = Mock()

    result = DeadLetterReconciler(repository, dead, source).reconcile_one(apply=True)

    assert result.outcome == case
    assert result.action == "retained"
    source.publish.assert_not_called()
    dead.acknowledge.assert_not_called()


@pytest.fixture
def reliability_queues():
    from nexus.messaging.sqs import create_local_sqs_client, ensure_job_queue

    endpoint = os.environ.get("NEXUS_TEST_SQS_ENDPOINT_URL")
    if not endpoint:
        pytest.skip("SQS test endpoint not configured")

    name = f"nexus-reliability-{uuid4().hex}"
    client = create_local_sqs_client(endpoint)
    urls = []
    try:
        urls.append(ensure_job_queue(client, name, max_receives=1))
        urls.append(client.get_queue_url(QueueName=f"{name}-dlq")["QueueUrl"])
        yield name, client, *urls
    finally:
        try:
            for url in urls:
                client.delete_queue(QueueUrl=url)
        finally:
            client.close()


def test_reconcile_cli_previews_and_replays_real_dead_letter(
    repository, reliability_queues, monkeypatch, caplog
):
    import logging
    import sys
    from unittest.mock import Mock

    from nexus import runtime
    from nexus.messaging.sqs import SQSJobQueue
    from nexus.services.worker import Worker

    name, client, source_url, dead_url = reliability_queues
    source = SQSJobQueue(client, source_url)
    dead = SQSJobQueue(client, dead_url)
    job = Job.submit(TaskType.SHA256, "real broker redrive")
    repository.add(job)
    source.publish(job.id)
    received = source.receive(wait_seconds=2)
    assert received is not None
    source.defer(received, 0)
    assert source.receive(wait_seconds=1) is None

    # Keep the preview immediately eligible for an explicit second invocation.
    client.set_queue_attributes(QueueUrl=dead_url, Attributes={"VisibilityTimeout": "0"})
    monkeypatch.setenv("NEXUS_DATABASE_URL", os.environ["NEXUS_TEST_DATABASE_URL"])
    monkeypatch.setenv("NEXUS_SQS_ENDPOINT_URL", os.environ["NEXUS_TEST_SQS_ENDPOINT_URL"])
    monkeypatch.setenv("NEXUS_SQS_QUEUE_NAME", name)
    monkeypatch.setattr(runtime.signal, "signal", Mock())
    monkeypatch.setattr(sys, "argv", ["nexus.runtime", "reconcile-dlq", "--limit", "1"])
    caplog.set_level(logging.INFO)
    runtime.main()
    assert "outcome=pending action=retained" in caplog.text
    assert source.receive(wait_seconds=0) is None

    monkeypatch.setattr(sys, "argv", [*sys.argv, "--apply"])
    runtime.main()
    assert "outcome=pending action=replayed" in caplog.text
    assert dead.receive(wait_seconds=0) is None
    assert Worker(repository, source).run_once(wait_seconds=2) == "completed"


@contextmanager
def runtime_process(env, log, *args):
    with log.open("w") as output:
        process = subprocess.Popen(
            [sys.executable, *args], env=env, stdout=output, stderr=subprocess.STDOUT
        )
        try:
            yield process
        finally:
            if process.poll() is None:
                process.terminate()
            try:
                process.wait(timeout=8)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)


def wait_for_process(process, log, condition, description, *, timeout=15):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        assert process.poll() is None, log.read_text()
        if condition():
            return
        time.sleep(0.05)
    pytest.fail(f"Timed out waiting for {description}\n{log.read_text()}")


def test_worker_sigkill_rolls_back_and_recovers_original_delivery(
    repository, engine, reliability_queues, tmp_path
):
    from nexus.messaging.sqs import SQSJobQueue
    from nexus.services.worker import hash_job

    name, client, source_url, _ = reliability_queues
    queue = SQSJobQueue(client, source_url)
    env = {
        **os.environ,
        "NEXUS_DATABASE_URL": os.environ["NEXUS_TEST_DATABASE_URL"],
        "NEXUS_SQS_ENDPOINT_URL": os.environ["NEXUS_TEST_SQS_ENDPOINT_URL"],
        "NEXUS_SQS_QUEUE_NAME": name,
        "NEXUS_TEST_CRASH_MARKER": str(tmp_path / "computed"),
    }
    # Pause after computation inside the production transaction but before commit.
    crash_worker = """
import os
import sys
from functools import partial
from pathlib import Path
from threading import Event

from nexus import runtime
from nexus.services.worker import Worker, hash_job

def execute(job):
    result = hash_job(job)
    Path(os.environ["NEXUS_TEST_CRASH_MARKER"]).touch()
    Event().wait()
    return result

runtime.Worker = partial(Worker, execute=execute)
sys.argv = ["nexus.runtime", "worker"]
runtime.main()
"""
    job = Job.submit(TaskType.SHA256, "crash after computation")
    repository.add(job)
    crash_log = tmp_path / "crash-worker.log"
    with runtime_process(env, crash_log, "-c", crash_worker) as process:
        queue.publish(job.id)
        wait_for_process(
            process,
            crash_log,
            (tmp_path / "computed").exists,
            "hash completion inside the uncommitted transaction",
        )
        killed_at = time.monotonic()
        process.kill()
        assert process.wait(timeout=5) == -signal.SIGKILL

    assert repository.get(job.id) == job
    assert read_retry_state(engine, job.id)["attempt_count"] == 0
    assert read_audit_rows(engine) == []
    assert queue.receive(wait_seconds=0) is None

    recovery_log = tmp_path / "recovery-worker.log"
    with runtime_process(env, recovery_log, "-m", "nexus.runtime", "worker") as process:
        wait_for_process(
            process,
            recovery_log,
            lambda: "outcome=completed" in recovery_log.read_text(),
            "original delivery to commit after visibility expiry",
            timeout=45,
        )
        recovery_seconds = time.monotonic() - killed_at
        queue.publish(job.id)
        wait_for_process(
            process,
            recovery_log,
            lambda: "outcome=already_terminal" in recovery_log.read_text(),
            "duplicate acknowledgement",
        )

    finished = repository.get(job.id)
    assert finished.status == JobStatus.SUCCEEDED
    assert finished.result == hash_job(job)
    assert read_retry_state(engine, job.id)["attempt_count"] == 1
    assert [row["event_type"] for row in read_audit_rows(engine)] == ["started", "completed"]
    assert queue.receive(wait_seconds=0) is None
    print(f"SIGKILL to committed result observed in worker log: {recovery_seconds:.2f}s")


@pytest.mark.skipif(
    os.environ.get("NEXUS_TEST_DYNAMODB_OUTAGE") != "1",
    reason="Set NEXUS_TEST_DYNAMODB_OUTAGE=1 to stop and restart local DynamoDB",
)
def test_audit_publisher_recovers_from_real_dynamodb_outage(
    repository, engine, reliability_queues, tmp_path
):
    from contextlib import ExitStack
    from urllib.parse import urlsplit

    from nexus.repositories.dynamodb import (
        DynamoDBExecutionEventRepository,
        create_local_dynamodb_resource,
    )
    from nexus.services.worker import hash_job

    endpoint = os.environ.get("NEXUS_TEST_DYNAMODB_ENDPOINT_URL")
    if not endpoint or urlsplit(endpoint).hostname not in {"127.0.0.1", "localhost"}:
        pytest.fail("Outage experiment requires the local Compose DynamoDB endpoint")

    name, _, _, _ = reliability_queues
    table_name = f"nexus-outage-test-{uuid4().hex}"
    env = {
        **os.environ,
        "NEXUS_DATABASE_URL": os.environ["NEXUS_TEST_DATABASE_URL"],
        "NEXUS_SQS_ENDPOINT_URL": os.environ["NEXUS_TEST_SQS_ENDPOINT_URL"],
        "NEXUS_SQS_QUEUE_NAME": name,
        "NEXUS_DYNAMODB_ENDPOINT_URL": endpoint,
        "NEXUS_DYNAMODB_TABLE_NAME": table_name,
    }
    resource = create_local_dynamodb_resource(endpoint)
    table = resource.Table(table_name)
    events = DynamoDBExecutionEventRepository(table)
    jobs = [Job.submit(TaskType.SHA256, f"outage job {index}") for index in range(3)]

    def compose(*args):
        subprocess.run(["docker", "compose", *args, "dynamodb"], check=True, timeout=45)

    def audit_drained():
        rows = read_audit_rows(engine)
        return len(rows) == 2 * len(jobs) and all(row["delivered_at"] for row in rows)

    try:
        with ExitStack() as processes:
            logs = {}
            runtimes = {}
            for role in ("audit-publisher", "worker", "publisher"):
                log = tmp_path / f"{role}.log"
                process = processes.enter_context(
                    runtime_process(env, log, "-m", "nexus.runtime", role)
                )
                wait_for_process(
                    process,
                    log,
                    lambda role=role, log=log: f"{role} started" in log.read_text(),
                    role,
                )
                logs[role] = log
                runtimes[role] = process

            audit = runtimes["audit-publisher"]
            audit_log = logs["audit-publisher"]
            try:
                compose("stop")
                stopped_at = time.monotonic()
                for job in jobs:
                    repository.add(job)

                wait_for_process(
                    runtimes["worker"],
                    logs["worker"],
                    lambda: all(
                        repository.get(job.id).status == JobStatus.SUCCEEDED for job in jobs
                    ),
                    "jobs to commit while DynamoDB is stopped",
                )
                sql_completed_at = time.monotonic()
                wait_for_process(
                    audit,
                    audit_log,
                    lambda: "EndpointConnectionError" in audit_log.read_text(),
                    "audit publisher to observe the unavailable endpoint",
                )
                rows = read_audit_rows(engine)
                assert len(rows) == 6
                assert all(row["delivered_at"] is None for row in rows)
            finally:
                restart_requested_at = time.monotonic()
                compose("start")

            wait_for_process(audit, audit_log, audit_drained, "audit backlog to drain", timeout=40)
            drained_at = time.monotonic()
            histories = {}
            for job in jobs:
                assert repository.get(job.id).result == hash_job(job)
                assert read_retry_state(engine, job.id)["attempt_count"] == 1
                history = events.list_events(job.id).events
                assert [event.event_type.value for event in history] == ["started", "completed"]
                assert all(event.attempt == 1 for event in history)
                histories[job.id] = history

            # Simulate a DynamoDB write whose SQL delivery marker was lost.
            with engine.begin() as connection:
                connection.execute(
                    text(
                        "UPDATE audit_outbox SET delivered_at = NULL "
                        "WHERE job_id = :job_id AND event_type = 'completed'"
                    ),
                    {"job_id": jobs[0].id},
                )
            wait_for_process(audit, audit_log, audit_drained, "idempotent audit replay")
            assert events.list_events(jobs[0].id).events == histories[jobs[0].id]

            print(
                f"DynamoDB stop completion to 3 committed SQL results: "
                f"{sql_completed_at - stopped_at:.2f}s; "
                f"restart request to 6 delivered audit events: "
                f"{drained_at - restart_requested_at:.2f}s; undelivered after recovery: 0"
            )
    finally:
        try:
            table.delete()
        except resource.meta.client.exceptions.ResourceNotFoundException:
            pass
        finally:
            resource.meta.client.close()


@pytest.mark.parametrize("terminal", ["succeeded", "failed"])
def test_duplicate_can_acknowledge_locked_terminal_job(repository, engine, terminal):
    from unittest.mock import Mock

    from nexus.repositories.jobs import ExecutionOutcome

    running = Job.submit(TaskType.SHA256, "locked terminal duplicate").start()
    job = running.succeed("result") if terminal == "succeeded" else running.fail("error")
    repository.add(job)
    execute = Mock()

    with engine.begin() as blocker:
        blocker.execute(text("SELECT id FROM jobs WHERE id = :id FOR UPDATE"), {"id": job.id})
        assert repository.execute_pending(job.id, execute) == ExecutionOutcome.ALREADY_TERMINAL

    execute.assert_not_called()
    assert repository.get(job.id) == job
    assert read_retry_state(engine, job.id)["attempt_count"] == 0
    assert read_audit_rows(engine) == []
