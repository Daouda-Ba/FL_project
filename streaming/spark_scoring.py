import sys, os
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

# import json, math, time
# from pyspark.sql import SparkSession
# from pyspark.sql.functions import col, from_json, expr, lit, udf
# from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType

# import numpy as np
# from edge_node.featurize import feature_dim
# from aggregator.serde import unpack_weights

# KAFKA_BOOTSTRAP = "kafka:9092"

# tx_schema = StructType([
#     StructField("tx_id", StringType(), True),
#     StructField("agent_id", StringType(), True),
#     StructField("customer_id", StringType(), True),
#     StructField("amount", DoubleType(), True),
#     StructField("timestamp", StringType(), True),
#     StructField("hour", IntegerType(), True),
#     StructField("day_of_week", IntegerType(), True),
#     StructField("lat", DoubleType(), True),
#     StructField("lon", DoubleType(), True),
#     StructField("merchant_type", StringType(), True),
#     StructField("channel", StringType(), True),
#     StructField("device_change", IntegerType(), True),
#     StructField("velocity_1h", IntegerType(), True),
#     StructField("velocity_24h", IntegerType(), True),
#     StructField("distance_from_home_km", DoubleType(), True),
#     StructField("is_fraud", IntegerType(), True),
#     StructField("fraud_type", StringType(), True),
# ])

# MERCHANT_TYPES = ["airtime", "cashout", "merchant_pay", "p2p"]
# CHANNELS = ["USSD", "APP"]

# def sigmoid(z):
#     return 1.0 / (1.0 + math.exp(-z))

# def make_features(row):
#     amount = float(row["amount"] or 0.0)
#     v1 = float(row["velocity_1h"] or 0.0)
#     v24 = float(row["velocity_24h"] or 0.0)
#     dc = float(row["device_change"] or 0.0)
#     dist = float(row["distance_from_home_km"] or 0.0)
#     hour = int(row["hour"] or 0)
#     dow = int(row["day_of_week"] or 0)

#     log_amount = math.log1p(amount)
#     hour_sin = math.sin(2 * math.pi * hour / 24.0)
#     hour_cos = math.cos(2 * math.pi * hour / 24.0)
#     dow_sin = math.sin(2 * math.pi * dow / 7.0)
#     dow_cos = math.cos(2 * math.pi * dow / 7.0)

#     merchant_oh = [0.0] * len(MERCHANT_TYPES)
#     mt = row["merchant_type"]
#     if mt in MERCHANT_TYPES:
#         merchant_oh[MERCHANT_TYPES.index(mt)] = 1.0

#     channel_oh = [0.0] * len(CHANNELS)
#     ch = row["channel"]
#     if ch in CHANNELS:
#         channel_oh[CHANNELS.index(ch)] = 1.0

#     x = np.array(
#         [log_amount, v1, v24, dc, dist,
#          hour_sin, hour_cos, dow_sin, dow_cos,
#          *merchant_oh, *channel_oh,
#          1.0],
#         dtype=np.float32
#     )
#     return x

# def main():
#     spark = (SparkSession.builder
#              .appName("fraud-scoring")
#              .getOrCreate())
#     spark.sparkContext.setLogLevel("WARN")

#     dim = feature_dim()
#     bcW = spark.sparkContext.broadcast(np.zeros(dim, dtype=np.float32))

#     # UDF scoring
#     def score_udf(amount, hour, dow, merchant_type, channel, device_change, v1, v24, dist):
#         row = {
#             "amount": amount, "hour": hour, "day_of_week": dow,
#             "merchant_type": merchant_type, "channel": channel,
#             "device_change": device_change, "velocity_1h": v1, "velocity_24h": v24,
#             "distance_from_home_km": dist
#         }
#         x = make_features(row)
#         z = float(x @ bcW.value)
#         return float(1.0 / (1.0 + math.exp(-z)))

#     score = udf(score_udf, DoubleType())

#     # stream tx
#     tx_raw = (spark.readStream.format("kafka")
#               .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
#               .option("subscribe", "tx")
#               .option("startingOffsets", "latest")
#               .load())

#     tx = (tx_raw.selectExpr("CAST(value AS STRING) as json")
#           .select(from_json(col("json"), tx_schema).alias("t"))
#           .select("t.*"))

#     scored = (tx.withColumn("risk_score",
#                             score(col("amount"), col("hour"), col("day_of_week"),
#                                   col("merchant_type"), col("channel"),
#                                   col("device_change"), col("velocity_1h"),
#                                   col("velocity_24h"), col("distance_from_home_km"))))

#     THRESH = 0.85
#     alerts = (scored.where(col("risk_score") >= lit(THRESH))
#               .selectExpr(
#                   "to_json(named_struct("
#                   "'tx_id', tx_id,"
#                   "'agent_id', agent_id,"
#                   "'customer_id', customer_id,"
#                   "'timestamp', timestamp,"
#                   "'amount', amount,"
#                   "'risk_score', risk_score,"
#                   "'merchant_type', merchant_type,"
#                   "'channel', channel"
#                   ")) as value"
#               ))

#     # update global model in driver via foreachBatch on global_model topic
#     gm_raw = (spark.readStream.format("kafka")
#               .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
#               .option("subscribe", "global_model")
#               .option("startingOffsets", "latest")
#               .load())

#     def refresh_model(batch_df, batch_id):
#         nonlocal bcW
#         rows = batch_df.selectExpr("CAST(value AS STRING) as v").collect()
#         if not rows:
#             return
#         # take last
#         v = rows[-1]["v"]
#         try:
#             obj = json.loads(v)
#             W = unpack_weights(obj["model_b64"], dim)
#             bcW.unpersist(blocking=False)
#             bcW = spark.sparkContext.broadcast(W)
#             print(f"[spark] refreshed global model round={obj.get('round')}")
#         except Exception as e:
#             print("[spark] refresh error:", e)

#     q_refresh = (gm_raw.writeStream
#                  .foreachBatch(refresh_model)
#                  .outputMode("update")
#                  .start())

#     q_alerts = (alerts.writeStream.format("kafka")
#                 .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
#                 .option("topic", "alerts")
#                 .option("checkpointLocation", "/tmp/chk-alerts")
#                 .outputMode("append")
#                 .start())

#     q_alerts.awaitTermination()

# if __name__ == "__main__":
#     main()

import json, math
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, lit, udf
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
import base64
import struct

# Kafka accessible via le nom de service Docker
KAFKA_BOOTSTRAP = "kafka:29092"

# Dimension FIXE des features (doit matcher Edge)
FEATURE_DIM = 16

tx_schema = StructType([
    StructField("tx_id", StringType(), True),
    StructField("agent_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("timestamp", StringType(), True),
    StructField("hour", IntegerType(), True),
    StructField("day_of_week", IntegerType(), True),
    StructField("lat", DoubleType(), True),
    StructField("lon", DoubleType(), True),
    StructField("merchant_type", StringType(), True),
    StructField("channel", StringType(), True),
    StructField("device_change", IntegerType(), True),
    StructField("velocity_1h", IntegerType(), True),
    StructField("velocity_24h", IntegerType(), True),
    StructField("distance_from_home_km", DoubleType(), True),
    StructField("is_fraud", IntegerType(), True),
    StructField("fraud_type", StringType(), True),
])

MERCHANT_TYPES = ["airtime", "cashout", "merchant_pay", "p2p"]
CHANNELS = ["USSD", "APP"]

def sigmoid(z: float) -> float:
    z = max(-35.0, min(35.0, z))  # évite overflow
    return 1.0 / (1.0 + math.exp(-z))

def make_features(amount, hour, dow, merchant_type, channel, device_change, v1, v24, dist):
    amount = float(amount or 0.0)
    v1 = float(v1 or 0.0)
    v24 = float(v24 or 0.0)
    dc = float(device_change or 0.0)
    dist = float(dist or 0.0)
    hour = int(hour or 0)
    dow = int(dow or 0)

    log_amount = math.log1p(amount)
    hour_sin = math.sin(2 * math.pi * hour / 24.0)
    hour_cos = math.cos(2 * math.pi * hour / 24.0)
    dow_sin = math.sin(2 * math.pi * dow / 7.0)
    dow_cos = math.cos(2 * math.pi * dow / 7.0)

    merchant_oh = [0.0] * len(MERCHANT_TYPES)
    if merchant_type in MERCHANT_TYPES:
        merchant_oh[MERCHANT_TYPES.index(merchant_type)] = 1.0

    channel_oh = [0.0] * len(CHANNELS)
    if channel in CHANNELS:
        channel_oh[CHANNELS.index(channel)] = 1.0

    return [
        log_amount, v1, v24, dc, dist,
        hour_sin, hour_cos, dow_sin, dow_cos,
        *merchant_oh, *channel_oh,
        1.0  # bias
    ]

def dot(w, x) -> float:
    return sum(wi * xi for wi, xi in zip(w, x))

def unpack_weights(s: str, dim: int):
    raw = base64.b64decode(s.encode("utf-8"))
    expected_bytes = dim * 4
    if len(raw) != expected_bytes:
        raise ValueError(
            f"Bad buffer size: got {len(raw)} bytes, expected {expected_bytes}"
        )
    return list(struct.unpack(f"{dim}f", raw))

def main():
    spark = (SparkSession.builder
             .appName("fraud-scoring")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    dim = FEATURE_DIM
    bcW = spark.sparkContext.broadcast([0.0] * dim)

    def score_udf(amount, hour, dow, merchant_type, channel, device_change, v1, v24, dist):
        x = make_features(amount, hour, dow, merchant_type, channel, device_change, v1, v24, dist)
        z = dot(bcW.value, x)
        return sigmoid(z)

    score = udf(score_udf, DoubleType())

    tx_raw = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
              .option("subscribe", "tx")
              .option("startingOffsets", "latest")
              .load())

    tx = (tx_raw.selectExpr("CAST(value AS STRING) as json")
          .select(from_json(col("json"), tx_schema).alias("t"))
          .select("t.*"))

    scored = tx.withColumn(
        "risk_score",
        score(col("amount"), col("hour"), col("day_of_week"),
              col("merchant_type"), col("channel"),
              col("device_change"), col("velocity_1h"),
              col("velocity_24h"), col("distance_from_home_km"))
    )

    alerts = (scored.where(col("risk_score") >= lit(0.85))
              .selectExpr(
                  "to_json(named_struct("
                  "'tx_id', tx_id,"
                  "'agent_id', agent_id,"
                  "'customer_id', customer_id,"
                  "'timestamp', timestamp,"
                  "'amount', amount,"
                  "'risk_score', risk_score,"
                  "'merchant_type', merchant_type,"
                  "'channel', channel"
                  ")) as value"
              ))

    gm_raw = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
              .option("subscribe", "global_model")
              .option("startingOffsets", "latest")
              .load())

    def refresh_model(batch_df, batch_id):
        nonlocal bcW
        rows = batch_df.selectExpr("CAST(value AS STRING) as v").collect()
        if not rows:
            return
        try:
            obj = json.loads(rows[-1]["v"])
            W = unpack_weights(obj["model_b64"], dim)
            if len(W) != dim:
                raise ValueError(f"Model dim mismatch: got {len(W)} expected {dim}")
            bcW.unpersist(blocking=False)
            bcW = spark.sparkContext.broadcast(W)
            print(f"[spark] refreshed global model round={obj.get('round')}")
        except Exception as e:
            print("[spark] refresh error:", e)

    q_refresh = gm_raw.writeStream.foreachBatch(refresh_model).outputMode("update").start()

    q_alerts = (alerts.writeStream.format("kafka")
                .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
                .option("topic", "alerts")
                .option("checkpointLocation", "/tmp/chk-alerts")
                .outputMode("append")
                .start())

    q_alerts.awaitTermination()

if __name__ == "__main__":
    main()