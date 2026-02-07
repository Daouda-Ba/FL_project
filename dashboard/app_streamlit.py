import json, os, time
import streamlit as st
from kafka import KafkaConsumer

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")

st.set_page_config(page_title="Fraud FL Dashboard", layout="wide")
st.title("Détection de fraude Mobile Money — Federated Learning (MVP)")

@st.cache_resource
def make_consumer(topic, group):
    return KafkaConsumer(
        topic,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="latest",
        enable_auto_commit=True,
        group_id=group
    )

alerts_c = make_consumer("alerts", "dash-alerts")
global_c = make_consumer("global_model", "dash-global")

col1, col2, col3 = st.columns(3)

if "alerts_total" not in st.session_state:
    st.session_state.alerts_total = 0
    st.session_state.by_agent = {"A": 0, "B": 0, "C": 0}
    st.session_state.last_global = None
    st.session_state.last_alerts = []

def poll():
    # poll alerts
    packs = alerts_c.poll(timeout_ms=200)
    for _, msgs in packs.items():
        for m in msgs:
            a = m.value
            st.session_state.alerts_total += 1
            ag = a.get("agent_id", "UNK")
            st.session_state.by_agent[ag] = st.session_state.by_agent.get(ag, 0) + 1
            st.session_state.last_alerts = ([a] + st.session_state.last_alerts)[:20]

    # poll global model metrics
    packs = global_c.poll(timeout_ms=200)
    for _, msgs in packs.items():
        for m in msgs:
            st.session_state.last_global = m.value

poll()

with col1:
    st.metric("Fraudes bloquées (alerts)", st.session_state.alerts_total)

with col2:
    st.write("### Alertes par agent")
    st.json(st.session_state.by_agent)

with col3:
    st.write("### Modèle global")
    if st.session_state.last_global:
        st.json({
            "round": st.session_state.last_global.get("round"),
            "metrics": st.session_state.last_global.get("metrics"),
            "ts": st.session_state.last_global.get("ts")
        })
    else:
        st.info("Pas encore de modèle global publié.")

st.write("### Dernières alertes")
st.dataframe(st.session_state.last_alerts, use_container_width=True)

st.caption("Auto-refresh: relance la page si besoin (ou active l'auto refresh Streamlit).")