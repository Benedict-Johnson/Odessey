import socket
import time

from datetime import datetime, UTC

from app.database import SessionLocal
from app.models import Job

MAX_RETRIES = 3

WORKER_ID = socket.gethostname()

print("Waiting for database...")
time.sleep(10)

while True:

    db = SessionLocal()

    try:

        job = (
            db.query(Job)
            .filter(Job.status == "queued")
            .with_for_update(skip_locked=True)
            .first()
        )

        if not job:
            db.close()
            time.sleep(2)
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

                job.status = "queued"
                job.claimed_by = None

                print(
                    f"Worker {WORKER_ID} "
                    f"Retrying Job {job.id} "
                    f"({job.retry_count}/{MAX_RETRIES})"
                )

            else:

                job.status = "failed"

                print(
                    f"Worker {WORKER_ID} "
                    f"Job {job.id} permanently failed"
                )

            db.commit()

    finally:

        db.close()

    time.sleep(2)