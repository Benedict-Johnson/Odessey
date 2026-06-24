from sqlalchemy import Column
from sqlalchemy import Integer
from sqlalchemy import String
from sqlalchemy import DateTime
from sqlalchemy.orm import declarative_base
from datetime import datetime, UTC

Base = declarative_base()

class Job(Base):

    __tablename__ = "jobs"

    id = Column(Integer, primary_key=True)

    task = Column(String)

    status = Column(String)

    retry_count = Column(Integer, default=0)

    claimed_by = Column(String, nullable=True)

    created_at = Column(
        DateTime,
        default=lambda: datetime.now(UTC)
    )

    started_at = Column(
        DateTime,
        nullable=True
    )

    completed_at = Column(
        DateTime,
        nullable=True
    )