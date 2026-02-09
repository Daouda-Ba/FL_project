import pandas as pd
import json, uuid, random
from datetime import datetime, timedelta

INPUT = "creditcard.csv"
OUTPUT = "creditcard_mobilemoney.jsonl"

MERCHANTS = ["airtime", "cashout", "merchant_pay", "p2p"]
CHANNELS = ["APP", "USSD"]

df = pd.read_csv(INPUT)

# normalisation Amount
df["amount"] = df["Amount"]

# temps artificiel
base_time = datetime.utcnow() - timedelta(days=30)
df["timestamp"] = df["Time"].apply(
    lambda t: (base_time + timedelta(seconds=int(t)))
)

df["hour"] = df["timestamp"].dt.hour
df["day_of_week"] = df["timestamp"].dt.weekday

# split non-IID par montant
q1 = df["amount"].quantile(0.33)
q2 = df["amount"].quantile(0.66)

def assign_agent(amount):
    if amount <= q1:
        return "A"
    elif amount <= q2:
        return "B"
    else:
        return "C"

df["agent_id"] = df["amount"].apply(assign_agent)

with open(OUTPUT, "w") as f:
    for _, r in df.iterrows():
        tx = {
            "tx_id": str(uuid.uuid4()),
            "agent_id": r["agent_id"],
            "amount": float(round(r["amount"], 2)),
            "hour": int(r["hour"]),
            "day_of_week": int(r["day_of_week"]),
            "merchant_type": random.choice(MERCHANTS),
            "channel": random.choice(CHANNELS),
            "velocity_1h": random.randint(0, 5),
            "velocity_24h": random.randint(0, 15),
            "distance_from_home_km": round(random.uniform(0.1, 10.0), 2),
            "is_fraud": int(r["Class"]),
            "source": "kaggle"
        }
        f.write(json.dumps(tx) + "\n")

print("Dataset Kaggle Mobile Money prêt :", OUTPUT)