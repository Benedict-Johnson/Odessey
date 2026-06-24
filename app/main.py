from contextlib import asynccontextmanager

from fastapi import FastAPI
from sqlalchemy import func
from app.models import Base
from app.database import engine
from app.database import SessionLocal
from app.models import Job
from app.kafka_producer import send_job


@asynccontextmanager
async def lifespan(app: FastAPI):

    Base.metadata.create_all(bind=engine)

    yield


app = FastAPI(lifespan=lifespan)


@app.get("/")
def home():
    return {"message": "Job Queue Running"}


@app.post("/jobs")
def create_job(task: str):

    db = SessionLocal()

    job = Job(
        task=task,
        status="queued"
    )

    db.add(job)
    db.commit()
    db.refresh(job)

    send_job(job.id)

    return {
        "id": job.id,
        "task": job.task,
        "status": job.status
    }


@app.get("/jobs/{job_id}")
def get_job(job_id: int):

    db = SessionLocal()

    job = db.query(Job).filter(
        Job.id == job_id
    ).first()

    if not job:
        return {"error": "Job not found"}

    return {
        "id": job.id,
        "task": job.task,
        "status": job.status,
        "retry_count": job.retry_count,
        "claimed_by": job.claimed_by,
        "created_at": job.created_at,
        "started_at": job.started_at,
        "completed_at": job.completed_at
    }

@app.get("/metrics")
def get_metrics():

    db = SessionLocal()

    try:

        queued = db.query(Job).filter(
            Job.status == "queued"
        ).count()

        running = db.query(Job).filter(
            Job.status == "running"
        ).count()

        completed = db.query(Job).filter(
            Job.status == "completed"
        ).count()

        failed = db.query(Job).filter(
            Job.status == "failed"
        ).count()

        total = db.query(Job).count()

        worker_stats = {}

        workers = (
            db.query(
                Job.claimed_by,
                func.count(Job.id)
            )
            .filter(Job.claimed_by != None)
            .group_by(Job.claimed_by)
            .all()
        )

        for worker, count in workers:

            worker_stats[worker] = count

        return {
            "queued": queued,
            "running": running,
            "completed": completed,
            "failed": failed,
            "total": total,
            "workers": worker_stats
        }

    finally:

        db.close()