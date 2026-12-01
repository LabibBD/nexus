import argparse
import logging
import os
import signal
from collections.abc import Callable
from pathlib import Path
from threading import Event

from botocore.exceptions import BotoCoreError, ClientError
from dotenv import load_dotenv
from sqlalchemy import text

from nexus.db.session import build_engine, build_session_factory, configured_database_url
from nexus.messaging.sqs import SQSJobQueue, create_local_sqs_client, ensure_job_queue
from nexus.repositories.dynamodb import (
    DynamoDBExecutionEventRepository,
    create_local_dynamodb_resource,
    ensure_event_table,
)
from nexus.repositories.postgres import PostgresJobRepository
from nexus.services.audit_publisher import AuditPublisher
from nexus.services.dead_letter import DeadLetterReconciler
from nexus.services.publisher import OutboxPublisher
from nexus.services.worker import Worker

logger = logging.getLogger(__name__)


def initialize[T](operation: Callable[[], T], stop: Event, role: str) -> T | None:
    while not stop.is_set():
        try:
            return operation()
        except (BotoCoreError, ClientError):
            logger.exception("%s initialization failed; retrying", role)
            stop.wait(2)
    return None


def main() -> None:
    parser = argparse.ArgumentParser(description="NEXUS distributed processing runtime")

    parser.add_argument(
        "role",
        choices=["publisher", "worker", "audit-publisher", "reconcile-dlq"],
    )

    parser.add_argument("--apply", action="store_true", help="Apply dead-letter actions")
    parser.add_argument("--limit", type=int, help="Inspect at most this many dead-letter messages")
    args = parser.parse_args()
    if args.role != "reconcile-dlq" and (args.apply or args.limit is not None):
        parser.error("--apply and --limit require reconcile-dlq")
    limit = 10 if args.limit is None else args.limit
    if not 1 <= limit <= 100:
        parser.error("--limit must be between 1 and 100")

    load_dotenv()

    database_url = configured_database_url()
    if not database_url:
        raise RuntimeError("NEXUS_DATABASE_URL is not configured")

    health_path = os.environ.get("NEXUS_HEALTH_FILE")
    heartbeat = Path(health_path) if health_path and args.role != "reconcile-dlq" else None
    if heartbeat is not None:
        heartbeat.unlink(missing_ok=True)

    logging.basicConfig(
        level=logging.INFO,
        format=("%(asctime)s %(levelname)s pid=%(process)d %(message)s"),
    )

    stop = Event()

    def request_shutdown(signum, frame):
        stop.set()

    signal.signal(signal.SIGINT, request_shutdown)
    signal.signal(signal.SIGTERM, request_shutdown)

    engine = build_engine(database_url)
    client = None

    try:
        with engine.connect() as connection:
            for table in ("jobs", "outbox", "audit_outbox"):
                connection.execute(text(f"SELECT 1 FROM {table} LIMIT 0"))

        sessions = build_session_factory(engine)

        if args.role == "audit-publisher":
            resource = create_local_dynamodb_resource(os.environ["NEXUS_DYNAMODB_ENDPOINT_URL"])

            client = resource.meta.client

            table_name = os.environ.get(
                "NEXUS_DYNAMODB_TABLE_NAME",
                "nexus-execution-events",
            )

            table = initialize(lambda: ensure_event_table(resource, table_name), stop, args.role)
            if table is None:
                return

            audit = AuditPublisher(
                sessions,
                DynamoDBExecutionEventRepository(table),
            )

            run_once = audit.publish_one

            logger.info(
                "audit-publisher started on table %s",
                table_name,
            )

        else:
            endpoint = os.environ["NEXUS_SQS_ENDPOINT_URL"]

            queue_name = os.environ.get("NEXUS_SQS_QUEUE_NAME", "nexus-jobs")

            client = create_local_sqs_client(endpoint)

            if args.role == "reconcile-dlq":
                queue_url = client.get_queue_url(QueueName=queue_name)["QueueUrl"]
            else:
                queue_url = initialize(
                    lambda: ensure_job_queue(client, queue_name), stop, args.role
                )
                if queue_url is None:
                    return

            queue = SQSJobQueue(client, queue_url)

            if args.role == "reconcile-dlq":
                dead_url = client.get_queue_url(QueueName=f"{queue_name}-dlq")["QueueUrl"]
                reconciler = DeadLetterReconciler(
                    PostgresJobRepository(sessions), SQSJobQueue(client, dead_url), queue
                )
                for _ in range(limit):
                    if stop.is_set():
                        break
                    result = reconciler.reconcile_one(apply=args.apply)
                    if result is None:
                        break
                    logger.info(
                        "dlq message=%s job=%s outcome=%s action=%s",
                        result.message_id, result.job_id, result.outcome, result.action,
                    )
                return

            if args.role == "publisher":
                publisher = OutboxPublisher(sessions, queue)
                run_once = publisher.publish_one

            else:
                worker = Worker(PostgresJobRepository(sessions), queue)

                def run_once():
                    return worker.run_once(wait_seconds=2)

            logger.info(
                "%s started on queue %s",
                args.role,
                queue_name,
            )

        while not stop.is_set():
            try:
                outcome = run_once()
                if heartbeat is not None:
                    heartbeat.touch()

                if outcome is None:
                    stop.wait(0.25)
                else:
                    logger.info("%s outcome=%s", args.role, outcome)

            except Exception:
                if heartbeat is not None:
                    heartbeat.unlink(missing_ok=True)
                logger.exception(
                    "%s operation failed; retrying",
                    args.role,
                )
                stop.wait(1)

    finally:
        if heartbeat is not None:
            heartbeat.unlink(missing_ok=True)
        if client is not None:
            client.close()

        engine.dispose()

        logger.info("%s stopped", args.role)


if __name__ == "__main__":
    main()
