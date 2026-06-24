import socket
import time

from datetime import datetime, UTC

from app.database import SessionLocal
from app.models import Job
from app.kafka_consumer import consumer

MAX_RETRIES = 3

WORKER_ID = socket.gethostname()

print(
    f"Worker {WORKER_ID} waiting for Kafka messages..."
)

for message in consumer:

    payload = message.value
    print(
        f"Worker {WORKER_ID} "
        f"Partition={message.partition}"
    )

    job_id = payload["job_id"]

    db = SessionLocal()

    try:

        job = db.query(Job).filter(
            Job.id == job_id
        ).first()

        if not job:

            print(
                f"Worker {WORKER_ID} "
                f"Job {job_id} not found"
            )

            db.close()
            continue

        print(
            f"Worker {WORKER_ID} "
            f"Processing Job {job.id}"
        )

        print(
            f"Worker {WORKER_ID} "
            f"TASK=[{job.task}]"
        )

        job.status = "running"
        job.claimed_by = WORKER_ID
        job.started_at = datetime.now(UTC)

        db.commit()

        try:

            if job.task.strip() == "send_email":
                raise Exception("SMTP Server Down")

            time.sleep(5)

            job.status = "completed"
            job.completed_at = datetime.now(UTC)

            db.commit()

            print(
                f"Worker {WORKER_ID} "
                f"Completed Job {job.id}"
            )

        except Exception as e:

            print(
                f"Worker {WORKER_ID} "
                f"Job {job.id} failed: {e}"
            )

            job.retry_count += 1

            if job.retry_count < MAX_RETRIES:

                print(
                    f"Worker {WORKER_ID} "
                    f"Retrying Job {job.id}"
                )

                # Push retry back to Kafka
                from app.kafka_producer import send_job

                send_job(job.id)

            else:

                job.status = "failed"

                print(
                    f"Worker {WORKER_ID} "
                    f"Job {job.id} permanently failed"
                )

            db.commit()

    finally:

        db.close()