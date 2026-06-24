from app.kafka_consumer import consumer

print("Waiting for messages...")

for message in consumer:

    print(
        "Received:",
        message.value
    )