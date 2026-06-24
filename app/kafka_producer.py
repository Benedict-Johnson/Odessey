from kafka import KafkaProducer
import json

producer = KafkaProducer(
    bootstrap_servers="kafka:9092",
    key_serializer=lambda k: k,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)


def send_job(job_id):

    future = producer.send(
        "jobs",
        key=str(job_id).encode(),
        value={"job_id": job_id}
    )

    metadata = future.get(timeout=10)

    print(
        f"Job {job_id} sent to "
        f"Partition {metadata.partition}"
    )

    producer.flush()