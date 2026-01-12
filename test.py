from kafka import KafkaConsumer
from kafka import TopicPartition

consumer = KafkaConsumer(
    bootstrap_servers=['localhost:29092'],
    api_version=(2, 0, 2)
)

tp = TopicPartition('banking_server.public.customers', 0)
consumer.assign([tp])
consumer.seek_to_beginning(tp)

print(f"Position: {consumer.position(tp)}")

# Force a poll
records = consumer.poll(timeout_ms=5000, max_records=10)

print(f"Polled records: {len(records)}")

for tp, messages in records.items():
    for msg in messages:
        print(f"Got message: {msg.offset}")