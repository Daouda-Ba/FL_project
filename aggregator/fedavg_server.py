import sys, os
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

import json, os, time
import numpy as np
from kafka import KafkaConsumer, KafkaProducer

from edge_node.featurize import feature_dim
from serde import pack_weights, unpack_weights

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC_UPDATES = os.getenv("TOPIC_UPDATES", "model_updates")
TOPIC_GLOBAL = os.getenv("TOPIC_GLOBAL", "global_model")

MIN_NODES = int(os.getenv("MIN_NODES", "2"))      # attendre au moins 2 edges
MAX_WAIT = int(os.getenv("MAX_WAIT", "60"))       # seconds to aggregate partial round

def main():
    dim = feature_dim()
    global_W = np.zeros(dim, dtype=np.float32)
    global_round = 0

    consumer = KafkaConsumer(
        TOPIC_UPDATES,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="latest",
        enable_auto_commit=True,
        group_id="fedavg-server"
    )

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )

    bucket = {}  # node_id -> (n_samples, W, metrics)
    t0 = time.time()

    print(f"[agg] started. kafka={KAFKA_BOOTSTRAP}")

    while True:
        msg_pack = consumer.poll(timeout_ms=500)
        for _, msgs in msg_pack.items():
            for m in msgs:
                upd = m.value
                node = upd["node_id"]
                n = int(upd["n_samples"])
                W = unpack_weights(upd["model_b64"], dim)
                bucket[node] = (n, W, upd.get("metrics", {}))
                print(f"[agg] got update from {node} n={n}")

        enough = (len(bucket) >= MIN_NODES)
        timeout = ((time.time() - t0) >= MAX_WAIT and len(bucket) > 0)

        if enough or timeout:
            total = sum(n for n, _, _ in bucket.values())
            if total <= 0:
                bucket = {}
                t0 = time.time()
                continue

            newW = np.zeros(dim, dtype=np.float32)
            for node, (n, W, _) in bucket.items():
                newW += (n / total) * W

            global_W = newW
            global_round += 1

            # simple métrique globale = moyenne des F1 locales (indicatif)
            f1s = [float(m.get("f1", 0.0)) for _, _, m in bucket.values()]
            metrics = {"mean_local_f1": float(np.mean(f1s)) if f1s else 0.0, "nodes": list(bucket.keys())}

            payload = {
                "round": global_round,
                "model_b64": pack_weights(global_W),
                "metrics": metrics,
                "ts": int(time.time())
            }
            producer.send(TOPIC_GLOBAL, payload)
            producer.flush()

            print(f"[agg] published global round={global_round} nodes={metrics['nodes']} mean_f1={metrics['mean_local_f1']:.3f}")

            bucket = {}
            t0 = time.time()

if __name__ == "__main__":
    main()