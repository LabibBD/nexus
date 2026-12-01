import argparse
import logging
import os
import signal
from threading import Event

from dotenv import load_dotenv
from sqlalchemy import text

from nexus.db.session import build_engine, build_session_factory
from nexus.messaging.sqs import SQSJobQueue, create_local_sqs_client
from nexus.repositories.postgres import PostgresJobRepository
from nexus.services.publisher import OutboxPublisher
from nexus.services.worker import Worker

logger = logging.getLogger(__name__)


def main() -> None:
    parser = argparse.ArgumentParser(description="NEXUS distributed processing runtime")
    parser.add_argument("role", choices=["publisher", "worker"])
    args = parser.parse_args()

    load_dotenv()

    database_url = os.environ["NEXUS_DATABASE_URL"]
    endpoint = os.environ["NEXUS_SQS_ENDPOINT_URL"]
    queue_name = os.environ.get("NEXUS_SQS_QUEUE_NAME", "nexus-jobs")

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
            connection.execute(text("SELECT 1 FROM jobs LIMIT 0"))
            connection.execute(text("SELECT 1 FROM outbox LIMIT 0"))

        client = create_local_sqs_client(endpoint)

        queue_url = client.create_queue(
            QueueName=queue_name,
            Attributes={"VisibilityTimeout": "30"},
        )["QueueUrl"]

        queue = SQSJobQueue(client, queue_url)
        sessions = build_session_factory(engine)

        logger.info(
            "%s started on queue %s",
            args.role,
            queue_name,
        )

        if args.role == "publisher":
            publisher = OutboxPublisher(sessions, queue)

            def run_once():
                return publisher.publish_one()

        else:
            worker = Worker(
                PostgresJobRepository(sessions),
                queue,
            )

            def run_once():
                return worker.run_once(wait_seconds=2)

        while not stop.is_set():
            try:
                outcome = run_once()

                if outcome is None:
                    stop.wait(0.25)
                else:
                    logger.info("%s outcome=%s", args.role, outcome)

            except Exception:
                logger.exception(
                    "%s operation failed; retrying",
                    args.role,
                )
                stop.wait(1)

    finally:
        if client is not None:
            client.close()

        engine.dispose()
        logger.info("%s stopped", args.role)


if __name__ == "__main__":
    main()
