import json, time
from kafka import KafkaProducer

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "tx"
INPUT = "creditcard_mobilemoney.jsonl"

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

print("[producer] sending Kaggle transactions to Kafka")

with open(INPUT) as f:
    for line in f:
        tx = json.loads(line)
        producer.send(TOPIC, tx)
        time.sleep(0.01)  