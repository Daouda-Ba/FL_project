import json, os, time, random
from datetime import datetime, timedelta
from kafka import KafkaProducer
from synth import generate_tx

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC_TX = os.getenv("TOPIC_TX", "tx")

def main():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )

    agents = ["A", "B", "C"]
    customers = [f"C{1000+i}" for i in range(500)]

    t = datetime.utcnow() - timedelta(minutes=5)

    print(f"[producer] sending tx to {TOPIC_TX} on {KAFKA_BOOTSTRAP}")
    while True:
        agent = random.choice(agents)
        customer = random.choice(customers)

        # fraude un peu différente par agent (réalisme)
        fraud_rate = {"A": 0.008, "B": 0.012, "C": 0.010}[agent]

        tx = generate_tx(agent, customer, t, fraud_rate=fraud_rate)
        producer.send(TOPIC_TX, tx)

        t += timedelta(seconds=random.randint(1, 5))
        time.sleep(0.2)

if __name__ == "__main__":
    main()