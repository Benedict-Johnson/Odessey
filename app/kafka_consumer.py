from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    "jobs",
    bootstrap_servers="kafka:9092",
    value_deserializer=lambda m: json.loads(
        m.decode("utf-8")
    ),
    group_id="job-workers",
    auto_offset_reset="earliest"
)