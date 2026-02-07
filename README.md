# Détection de fraude Mobile Money — Federated Learning (MVP)

Ce projet propose un **système de détection de fraude en temps réel pour les transactions Mobile Money**, basé sur une **architecture distribuée avec Federated Learning (FL)**.  
Il est conçu comme un **MVP académique réaliste**, adapté au contexte africain (Mauritanie), où la **confidentialité des données financières** est une contrainte majeure.

---

## Contexte

Les services de Mobile Money (Bankily, Masrivi, Sadad, etc.) jouent un rôle clé dans l’inclusion financière.  
Cependant, leur forte adoption s’accompagne d’une augmentation des fraudes :

- Usurpation d’identité  
- Phishing (rafales de transactions)  
- Blanchiment via transactions structurées  

Les approches centralisées classiques posent plusieurs problèmes :
- Risques pour la **confidentialité des données clients**
- Latence réseau
- Contraintes réglementaires (Banque Centrale, protection de la vie privée)

👉 **Solution proposée** :  
Un système **Federated Learning + Streaming**, où les données restent locales (Edge) et seuls les **paramètres des modèles** sont partagés.

---

## Objectifs du projet

- Détecter les transactions frauduleuses **en temps réel**
- Permettre la **collaboration inter-agences** sans partage de données brutes
- Respecter les principes de **privacy by design**
- Mettre en place une architecture **scalable et modulaire**

---

## Architecture globale

![Architecture globale du Projet](images/architecture.png)

### Composants principaux

| Composant | Rôle |
|---------|-----|
| Simulateur | Génération de transactions JSON (fraude / non-fraude) |
| Kafka | Bus de messages temps réel |
| Edge Nodes | Entraînement local des modèles |
| Agrégateur | Fusion des modèles (FedAvg) |
| Spark Streaming | Scoring temps réel |
| Streamlit | Visualisation et monitoring |

---

## Simulation des données

Les transactions simulées contiennent :

- Montant
- Heure / jour
- Localisation
- Type de marchand
- Canal (USSD / APP)
- Vélocité (1h / 24h)
- Changement d’appareil
- Distance au domicile

### Types de fraude simulés

- **Usurpation** : device_change + grande distance + gros montant
- **Phishing** : rafales de transactions
- **Blanchiment** : montants structurés + multi-agents

Le dataset est **déséquilibré** (fraude rare), comme dans les systèmes réels.

---

## Feature Engineering

Chaque transaction est transformée en un vecteur de **16 features** :

- `log(1 + amount)`
- `velocity_1h`, `velocity_24h`
- `device_change`
- `distance_from_home_km`
- Encodage sin/cos de l’heure et du jour
- One-hot encoding :
  - `merchant_type` (airtime, cashout, merchant_pay, p2p)
  - `channel` (USSD, APP)
- Biais (`1.0`)

---

## Federated Learning (FedAvg)

Chaque nœud Edge :
1. Entraîne un modèle local sur ses données
2. Envoie uniquement les **poids du modèle** (float32 encodés en base64)


👉 Les données brutes **ne quittent jamais** les Edges.

---

## Streaming temps réel avec Spark

Spark Structured Streaming :
- Consomme les transactions depuis Kafka (`tx`)
- Recharge dynamiquement le **modèle global**
- Calcule un **risk score** par transaction
- Génère une alerte si `risk_score > threshold`

Les alertes sont publiées dans le topic Kafka `alerts`.

---

## Dashboard Streamlit

Le dashboard affiche :

- Nombre total de fraudes bloquées
- Alertes par agent (A / B / C)
- Dernières alertes détectées
- État du modèle global :
  - Round FL
  - Métriques moyennes (F1)

> Un seuil élevé limite les faux positifs ; il peut être ajusté pour la démonstration.

---

## Stack technique

- **Python 3.11**
- **Apache Kafka**
- **Apache Spark Structured Streaming**
- **Federated Learning (FedAvg maison)**
- **Docker & Docker Compose**
- **Streamlit**

---

## Structure du projet

```

fraud-fl/
├── docker-compose.yml
├── simulator/
│   └── producer_tx.py
├── edge_node/
│   ├── edge_train.py
│   └── featurize.py
├── aggregator/
│   └── fedavg_server.py
├── streaming/
│   └── spark_scoring.py
├── dashboard/
│   └── app_streamlit.py
└── README.md

````

---

## Lancement du projet (résumé)

1. Démarrer l’infrastructure :
```bash
docker compose up -d
````

2. Lancer l’agrégateur FL :

```bash
python aggregator/fedavg_server.py
```

3. Lancer les Edges :

```bash
python edge_node/edge_train.py
```

4. Lancer Spark Streaming :

```bash
docker compose exec spark bash -lc "
/opt/spark/bin/spark-submit \
  --conf spark.jars.ivy=/tmp/ivy \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  /app/streaming/spark_scoring.py
"
```

5. Générer des transactions :

```bash
python simulator/producer_tx.py
```

6. Lancer le dashboard :

```bash
streamlit run dashboard/app_streamlit.py
```

---

## Résultats obtenus

* Entraînement distribué fonctionnel
* Modèle global mis à jour par rounds FL
* Scoring temps réel opérationnel
* Alertes générées selon le seuil choisi
* Confidentialité respectée

---

## Limites et perspectives

### Limites

* Données synthétiques
* Modèle simple (logistic regression)
* Pas de gestion avancée du concept drift

### Améliorations possibles

* XGBoost ou réseaux neuronaux
* SHAP pour interprétabilité
* Stockage Elastic / Postgres
* Détection de dérive temporelle
* Sécurité avancée (chiffrement des updates FL)

---

## Conclusion

Ce MVP démontre qu’il est possible de :

* Détecter la fraude Mobile Money en temps réel
* Respecter la confidentialité des données
* Mutualiser l’intelligence entre institutions financières

---

Auteur : *Daouda Ba*