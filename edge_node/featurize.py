import math
import numpy as np

MERCHANT_TYPES = ["airtime", "cashout", "merchant_pay", "p2p"]
CHANNELS = ["USSD", "APP"]

def tx_to_features(tx: dict) -> np.ndarray:
    amount = float(tx["amount"])
    v1 = float(tx["velocity_1h"])
    v24 = float(tx["velocity_24h"])
    dc = float(tx["device_change"])
    dist = float(tx["distance_from_home_km"])
    hour = int(tx["hour"])
    dow = int(tx["day_of_week"])

    log_amount = math.log1p(amount)

    hour_sin = math.sin(2 * math.pi * hour / 24.0)
    hour_cos = math.cos(2 * math.pi * hour / 24.0)
    dow_sin = math.sin(2 * math.pi * dow / 7.0)
    dow_cos = math.cos(2 * math.pi * dow / 7.0)

    merchant_oh = [0.0] * len(MERCHANT_TYPES)
    if tx["merchant_type"] in MERCHANT_TYPES:
        merchant_oh[MERCHANT_TYPES.index(tx["merchant_type"])] = 1.0

    channel_oh = [0.0] * len(CHANNELS)
    if tx["channel"] in CHANNELS:
        channel_oh[CHANNELS.index(tx["channel"])] = 1.0

    x = np.array(
        [log_amount, v1, v24, dc, dist,
         hour_sin, hour_cos, dow_sin, dow_cos,
         *merchant_oh, *channel_oh,
         1.0],  # bias
        dtype=np.float32
    )
    return x

def feature_dim() -> int:
    return 5 + 2 + 2 + len(MERCHANT_TYPES) + len(CHANNELS) + 1