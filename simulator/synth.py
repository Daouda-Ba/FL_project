import math, random, uuid
from datetime import datetime, timezone, timedelta

MERCHANT_TYPES = ["airtime", "cashout", "merchant_pay", "p2p"]
CHANNELS = ["USSD", "APP"]

def _rand_geo(home_lat, home_lon, max_km=5.0):
    # déplacement random approx en degrés (très simplifié)
    km_per_deg = 111.0
    dlat = (random.random() - 0.5) * (2 * max_km / km_per_deg)
    dlon = (random.random() - 0.5) * (2 * max_km / km_per_deg)
    return home_lat + dlat, home_lon + dlon

def _haversine_km(lat1, lon1, lat2, lon2):
    R = 6371.0
    p = math.pi / 180.0
    dlat = (lat2 - lat1) * p
    dlon = (lon2 - lon1) * p
    a = (math.sin(dlat/2)**2
         + math.cos(lat1*p)*math.cos(lat2*p)*math.sin(dlon/2)**2)
    return 2 * R * math.asin(math.sqrt(a))

def generate_tx(agent_id: str, customer_id: str, base_time: datetime,
                home_lat=18.1, home_lon=-15.95,
                fraud_rate=0.01):
    """
    Génère 1 transaction JSON avec features + label is_fraud (0/1)
    Fraudes simples:
      - Usurpation: device_change=1 + distance élevée + montant élevé
      - Phishing: rafale micro-montants => velocity_1h élevée
      - Blanchiment: montants structurés proches de 50k + multi-agents (simulé via agent_id & pattern)
    """
    ts = base_time.replace(tzinfo=timezone.utc)

    merchant = random.choice(MERCHANT_TYPES)
    channel = random.choice(CHANNELS)

    # comportement normal
    amount = max(50.0, random.lognormvariate(7.2, 0.6))  # typiquement qq centaines à qq milliers
    device_change = 1 if random.random() < 0.02 else 0

    # vitesse "normal"
    velocity_1h = int(max(0, random.gauss(1.5, 1.2)))
    velocity_24h = int(max(0, random.gauss(6.0, 4.0)))

    lat, lon = _rand_geo(home_lat, home_lon, max_km=5.0)
    dist_km = _haversine_km(home_lat, home_lon, lat, lon)

    is_fraud = 0
    fraud_type = None

    # Tirage fraude
    if random.random() < fraud_rate:
        is_fraud = 1
        fraud_type = random.choices(
            ["usurpation", "phishing", "blanchiment"],
            weights=[0.45, 0.35, 0.20],
            k=1
        )[0]

        if fraud_type == "usurpation":
            device_change = 1
            amount *= random.uniform(3.0, 7.0)  # gros montant
            lat, lon = _rand_geo(home_lat, home_lon, max_km=80.0)
            dist_km = _haversine_km(home_lat, home_lon, lat, lon)

        elif fraud_type == "phishing":
            amount = random.uniform(50, 300)     # micro paiements
            velocity_1h = random.randint(15, 60) # rafale
            velocity_24h = max(velocity_24h, velocity_1h + random.randint(5, 20))

        elif fraud_type == "blanchiment":
            # montants structurés autour de 50k
            amount = random.choice([49800, 49900, 49750, 49500, 49000]) + random.uniform(-50, 50)
            merchant = random.choice(["p2p", "cashout"])
            velocity_24h = max(velocity_24h, random.randint(20, 80))
            # souvent proche de "home" (réseau local)
            lat, lon = _rand_geo(home_lat, home_lon, max_km=10.0)
            dist_km = _haversine_km(home_lat, home_lon, lat, lon)

    hour = ts.hour
    day_of_week = ts.weekday()  # 0=Mon

    return {
        "tx_id": str(uuid.uuid4()),
        "agent_id": agent_id,
        "customer_id": customer_id,
        "amount": float(round(amount, 2)),
        "timestamp": ts.isoformat().replace("+00:00", "Z"),
        "hour": int(hour),
        "day_of_week": int(day_of_week),
        "lat": float(round(lat, 6)),
        "lon": float(round(lon, 6)),
        "merchant_type": merchant,
        "channel": channel,
        "device_change": int(device_change),
        "velocity_1h": int(velocity_1h),
        "velocity_24h": int(velocity_24h),
        "distance_from_home_km": float(round(dist_km, 3)),
        "is_fraud": int(is_fraud),
        "fraud_type": fraud_type
    }