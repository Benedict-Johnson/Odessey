# Distributed Job Queue System 🚀

![Python](https://img.shields.io/badge/Python-3.12-blue?style=for-the-badge&logo=python)
![FastAPI](https://img.shields.io/badge/FastAPI-005571?style=for-the-badge&logo=fastapi)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-316192?style=for-the-badge&logo=postgresql)
![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-231F20?style=for-the-badge&logo=apachekafka)
![Docker](https://img.shields.io/badge/Docker-2496ED?style=for-the-badge&logo=docker)
![SQLAlchemy](https://img.shields.io/badge/SQLAlchemy-D71F00?style=for-the-badge&logo=sqlalchemy)

## Overview

A high-performance, fault-tolerant distributed job queue system designed for asynchronous backend processing. This project demonstrates advanced backend engineering patterns by decoupling job ingestion from processing using Apache Kafka, persisting state in PostgreSQL, and orchestrating multiple worker instances via Docker Compose.

## Key Features

- **Asynchronous Processing**: Decoupled architecture using Kafka for high-throughput message streaming.
- **Consumer Groups & Partitioning**: Multiple worker nodes process jobs concurrently using Kafka consumer groups and topic partitions.
- **Fault Tolerance & Retries**: Automated retry mechanism for failed jobs with a configurable `MAX_RETRIES` threshold. Failed jobs are seamlessly re-queued to Kafka.
- **Concurrency Control**: Robust state management in PostgreSQL tracking exactly which worker claimed which job.
- **Real-Time Metrics**: Dedicated endpoints to monitor system health, job states (`queued`, `running`, `completed`, `failed`), and worker workloads.
- **Analytics Ready**: Integration-ready for Power BI to visualize queue health and worker performance over time.

## Architecture Diagram

```mermaid
graph TD
    Client[Client/Browser] -->|HTTP POST /jobs| API[FastAPI Server]
    API -->|Write Initial State| DB[(PostgreSQL)]
    API -->|Publish Job ID| Kafka[Apache Kafka]
    Kafka -->|Consume Message| W1[Worker 1]
    Kafka -->|Consume Message| W2[Worker 2]
    W1 -.->|Read & Update State| DB
    W2 -.->|Read & Update State| DB
    W1 -->|Re-queue on Failure| Kafka
    W2 -->|Re-queue on Failure| Kafka
```

## System Workflow

```mermaid
sequenceDiagram
    participant C as Client
    participant A as FastAPI
    participant DB as PostgreSQL
    participant K as Kafka
    participant W as Worker

    C->>A: POST /jobs {task: "send_email"}
    A->>DB: Insert Job (status="queued")
    DB-->>A: Return Job ID
    A->>K: Produce message (job_id)
    A-->>C: 200 OK (Job ID)
    K->>W: Consume message (job_id)
    W->>DB: Fetch Job & Update (status="running", claimed_by=Worker_ID)
    W->>W: Process Task
    alt Success
        W->>DB: Update (status="completed")
    else Failure
        W->>DB: Update (status="queued", retry_count++)
        W->>K: Produce message (job_id) for retry
    end
```

## Technology Stack

- **Backend**: Python 3.12, FastAPI
- **Message Broker**: Apache Kafka (KRaft mode)
- **Database**: PostgreSQL 16
- **ORM**: SQLAlchemy
- **Containerization**: Docker, Docker Compose
- **Data Visualization**: Power BI

## Distributed Processing Design

The system is built to scale horizontally. The FastAPI server acts solely as an ingestion engine and metrics provider. When a job is received, it is immediately persisted to PostgreSQL with a `queued` status, and its ID is pushed to a Kafka topic (`jobs`). This design ensures that the API remains responsive under heavy load.

Workers are independent processes that subscribe to the Kafka topic. Because they belong to the same Kafka Consumer Group (`job-workers`), Kafka automatically balances the load among them, ensuring that each job is processed exactly once by an available worker without manual intervention.

## Kafka Architecture

```mermaid
graph LR
    P[FastAPI Producer] -->|Publish| Topic(Topic: 'jobs' - 6 Partitions)
    Topic -->|Partitions 0-2| C1[Worker 1]
    Topic -->|Partitions 3-5| C2[Worker 2]
    
    subgraph Consumer Group: 'job-workers'
    C1
    C2
    end
```

- **Topic**: `jobs` (6 partitions configured dynamically on startup)
- **Producer**: Uses synchronous delivery with timeouts to ensure durability.
- **Consumer**: Utilizes `auto_offset_reset="earliest"` and deserializes JSON payloads.

## Retry & Fault Tolerance

Jobs that fail during execution are caught by a comprehensive `try/except` block in the worker logic.
- The `retry_count` is incremented in the database.
- If `retry_count < MAX_RETRIES`, the job's status reverts to `queued` and the `job_id` is published back to Kafka.
- If the maximum retries are exhausted, the status is marked as `failed`, preventing poison-pill messages from infinitely looping.

## Metrics & Monitoring

The `/metrics` endpoint provides a real-time snapshot of the system, utilizing SQL grouping to report:
- Total jobs ingested.
- Count of jobs in `queued`, `running`, `completed`, and `failed` states.
- Worker distribution (how many jobs each specific worker node has claimed).

## API Endpoints

- `GET /` - Application health check.
- `POST /jobs?task=...` - Submit a new job to the distributed queue.
- `GET /jobs/{job_id}` - Retrieve the current status, timestamps, and metadata of a specific job.
- `GET /metrics` - Retrieve system-wide metrics and worker load statistics.

## Screenshots

### Interactive API Documentation
![Swagger UI](screenshots/swagger_ui.png)
*FastAPI's auto-generated Swagger UI for simple endpoint testing and exploration.*

### Job Ingestion & Retrieval
![Submit Job](screenshots/post_jobs.png)
*Submitting a new asynchronous task via the REST API.*

![Job Completed](screenshots/get_job_id_completed.png)
*Fetching a job's details showing successful completion, the assigned worker, and precise timestamps.*

### Distributed Processing
![Services Running](screenshots/services_running.png)
*Docker Compose seamlessly orchestrating the API, Postgres, Kafka, and multiple workers.*

![Kafka Partitions](screenshots/kafka_partition_topics.png)
*Kafka topic partitions ensuring scalable and fault-tolerant message distribution.*

![Consumer Group Distribution](screenshots/customer_grp_distribution.png)
*Workers actively sharing the load through Kafka consumer groups.*

![Worker 1](screenshots/worker1.png)
*Worker 1 independently processing its assigned partitions.*

![Worker 2](screenshots/worker2.png)
*Worker 2 effortlessly handling concurrent job loads alongside Worker 1.*

### Fault Tolerance & Monitoring
![Retry Mechanism](screenshots/retry_mechanism.png)
*A worker detecting a simulated failure ("SMTP Server Down") and executing the automated retry mechanism.*

![Metrics](screenshots/get_metrics.png)
*Real-time metrics endpoint exposing queue depths, failure rates, and load distribution.*

## Power BI Dashboard

![Power BI Dashboard](screenshots/PowerBI.png)
*A robust Power BI dashboard consuming the API metrics to visualize system health, worker load distribution, and job success rates over time.*

## Installation & Setup

Ensure you have Docker and Docker Compose installed on your system.

```bash
# Clone the repository
git clone https://github.com/yourusername/job-queue.git
cd job-queue

# Start the distributed system
docker compose up --build
```

## Docker Deployment

The `docker-compose.yml` orchestrates 5 distinct containers:
- `postgres`: Persistent relational data store.
- `kafka`: Apache Kafka running in KRaft mode (eliminating the ZooKeeper dependency).
- `api`: The FastAPI backend. Runs a startup script (`init_kafka.py`) to guarantee topic existence before serving traffic.
- `worker1` & `worker2`: Independent Python instances running the continuous consumer logic.

## Project Structure

```text
.
├── app/
│   ├── database.py         # SQLAlchemy engine and session management
│   ├── kafka_consumer.py   # Kafka Consumer configuration
│   ├── kafka_producer.py   # Kafka Producer configuration
│   ├── main.py             # FastAPI app, application lifecycle, and endpoints
│   ├── models.py           # Database schema definitions
│   └── worker.py           # Worker loop and execution business logic
├── screenshots/            # Project documentation and dashboard images
├── docker-compose.yml      # Multi-container orchestration logic
├── Dockerfile              # Container definition for Python services
├── init_kafka.py           # Kafka topic initialization script
├── requirements.txt        # Python package dependencies
└── run_worker.sh           # Helper script for worker execution
```

## Example Workflow

1. Run `docker compose up --build` to spin up the infrastructure.
2. Open `http://localhost:8000/docs` in your browser.
3. Use the `/jobs` endpoint to submit multiple tasks (e.g., `process_data`).
4. Watch the terminal logs as `worker1` and `worker2` seamlessly divide the jobs via Kafka partitions.
5. Submit a `send_email` task to watch the retry mechanism trigger simulated failures up to 3 times before marking the job as `failed`.
6. Check `http://localhost:8000/metrics` to analyze the load distribution across workers.

## Scalability Discussion

This architecture is inherently built to scale. To handle a massive influx of jobs:
- Increase the number of Kafka partitions inside `init_kafka.py` (currently set to 6).
- Horizontally scale the workers using Docker Compose: `docker compose up --scale worker1=5`. Kafka will automatically and transparently rebalance the partitions across the new worker nodes.

## Future Enhancements

- **Dead Letter Queues (DLQ)**: Add a DLQ in Kafka for messages that permanently fail to allow for manual inspection.
- **Real-Time WebSockets**: Implement WebSockets in FastAPI to push real-time job status updates directly to clients.
- **Prometheus/Grafana Integration**: Migrate metrics to a dedicated time-series store for historical retention and advanced alerting.
- **Integration Testing**: Add comprehensive integration tests utilizing Testcontainers.

## Learning Outcomes

- Orchestrating multi-container distributed applications with Docker.
- Implementing highly decoupled Event-Driven Architectures (EDA).
- Handling distributed concurrency and database transaction boundaries safely.
- Utilizing Apache Kafka (KRaft, Producers, Consumer Groups, Partitions).
- Designing resilient software with retry mechanisms and fault tolerance constraints.

## Resume Impact

This project demonstrates a clear understanding of backend complexities well beyond standard CRUD applications. It showcases the ability to design scalable, asynchronous systems that mimic real-world enterprise architectures, proving deep competence in Python, Distributed Systems, Containerization, and Kafka.

---
**Author**  
*Benedict Johnson*
