import sys, os
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

import json, os, time
import numpy as np
from kafka import KafkaConsumer, KafkaProducer

from featurize import tx_to_features, feature_dim
from sgd_logreg import train_sgd, predict_proba, f1_score_from_probs
from aggregator.serde import pack_weights, unpack_weights

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC_TX = os.getenv("TOPIC_TX", "tx")
TOPIC_UPDATES = os.getenv("TOPIC_UPDATES", "model_updates")
TOPIC_GLOBAL = os.getenv("TOPIC_GLOBAL", "global_model")
NODE_ID = os.getenv("NODE_ID", "A")

BATCH_SIZE = int(os.getenv("BATCH_SIZE", "800"))   # accumulate local data then train
LOCAL_EPOCHS = int(os.getenv("LOCAL_EPOCHS", "2"))
LR = float(os.getenv("LR", "0.05"))
POS_WEIGHT = float(os.getenv("POS_WEIGHT", "18"))
ROUND_EVERY = int(os.getenv("ROUND_EVERY", "60"))  # seconds between sends

def main():
    dim = feature_dim()
    W = np.zeros(dim, dtype=np.float32)
    current_round = 0

    consumer_tx = KafkaConsumer(
        TOPIC_TX,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="latest",
        enable_auto_commit=True,
        group_id=f"edge-{NODE_ID}"
    )

    consumer_global = KafkaConsumer(
        TOPIC_GLOBAL,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="latest",
        enable_auto_commit=True,
        group_id=f"edge-global-{NODE_ID}"
    )

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )

    X_buf, y_buf = [], []
    last_send = time.time()

    print(f"[edge {NODE_ID}] started. kafka={KAFKA_BOOTSTRAP}")

    while True:
        # 1) refresh global model if available (non-blocking poll)
        msg_pack = consumer_global.poll(timeout_ms=50)
        for _, msgs in msg_pack.items():
            for m in msgs:
                gm = m.value
                if "model_b64" in gm:
                    W = unpack_weights(gm["model_b64"], dim)
                    current_round = int(gm.get("round", current_round))
                    print(f"[edge {NODE_ID}] loaded global model round={current_round}")

        # 2) read tx stream
        msg_pack = consumer_tx.poll(timeout_ms=200)
        for _, msgs in msg_pack.items():
            for m in msgs:
                tx = m.value
                if tx.get("agent_id") != NODE_ID:
                    continue
                X_buf.append(tx_to_features(tx))
                y_buf.append(int(tx["is_fraud"]))

        # 3) train when buffer full and time reached
        if len(X_buf) >= BATCH_SIZE and (time.time() - last_send) >= ROUND_EVERY:
            X = np.stack(X_buf).astype(np.float32)
            y = np.array(y_buf).astype(np.int32)

            W = train_sgd(W, X, y, lr=LR, epochs=LOCAL_EPOCHS, pos_weight=POS_WEIGHT)
            p = predict_proba(W, X)
            prec, rec, f1 = f1_score_from_probs(y, p, threshold=0.5)

            upd = {
                "node_id": NODE_ID,
                "round": current_round + 1,
                "n_samples": int(len(y)),
                "model_b64": pack_weights(W),
                "metrics": {"prec": prec, "rec": rec, "f1": f1}
            }
            producer.send(TOPIC_UPDATES, upd)
            producer.flush()

            current_round += 1
            last_send = time.time()
            print(f"[edge {NODE_ID}] sent update round={current_round} n={len(y)} f1={f1:.3f}")

            X_buf, y_buf = [], []

if __name__ == "__main__":
    main()