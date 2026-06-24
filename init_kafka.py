from kafka.admin import KafkaAdminClient
from kafka.admin import NewTopic

TOPIC_NAME = "jobs"
PARTITIONS = 6

admin = KafkaAdminClient(
    bootstrap_servers="kafka:9092"
)

topics = admin.list_topics()

if TOPIC_NAME not in topics:

    admin.create_topics([
        NewTopic(
            name=TOPIC_NAME,
            num_partitions=PARTITIONS,
            replication_factor=1
        )
    ])

    print("Topic created")

else:

    print("Topic already exists")