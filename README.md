# Real-Time Transport Analytics Pipeline

Pipeline Data Engineering complet pour l'ingestion, le streaming, la transformation et la visualisation en temps réel de données de transport public ouvertes au format **GTFS**.

---

## 1. Architecture globale

```text
[ Archive GTFS (Grand Poitiers) ]
               │
               ▼
   [ Extract & Validation ]  (Python, Pandas)
   - Audit referentiel (0 orphelin)
   - Normalisation horaires nocturnes (>= 24:00:00)
               │
               ▼
   [ Transformation JSON ]  (Event Generator)
   - Cle unique idempotente : evt_{trip_id}_{stop_id}_{seq}
               │
               ▼
   [ Kafka Producer ]  (confluent-kafka)
   - Partitionnement par ligne (route_id)
               │
               ▼
   [ Kafka Broker (Docker KRaft) ]  Port 29092
   - Topic : transport-events (3 partitions)
   - Topic : transport-events-dlq
               │
               ▼
   [ Streaming Processor ]  (Consommateur Python)
   - Micro-batching
   - Validation de schema & DLQ
   - Commit manuel d'offset apres validation SQL
               │
               ▼
   [ PostgreSQL (Docker) ]  Port 5433
   - Table : transport_events (ON CONFLICT DO NOTHING)
   - Vues analytiques & index
               │
               ▼
   [ Dashboard Streamlit ]  Port 8501
   - Cartographie interactive GPS
   - Distribution horaire (pointes/creuses)
   - Top lignes et arrets frequentes
```

---

## 2. Source des données

* **Réseau :** VITALIS — Réseau de transport public du Grand Poitiers.
* **Format :** GTFS statique officiel (General Transit Feed Specification).
* **Licence :** Licence Ouverte v2.0 (Open Data).
* **Fournisseur :** transport.data.gouv.fr (ID: `82146378-f019-4048-aa16-7328081b0369`).
* **Volume :** 236 lignes, 4 754 trajets, 2 673 arrêts physiques, 116 339 passages planifiés.

---

## 3. Prérequis et Installation

### Prérequis
* **Système :** Windows 10/11 (ou Linux/macOS)
* **Python :** >= 3.10
* **Docker Desktop :** Actif avec support Linux containers

### Installation
```powershell
# 1. Cloner ou ouvrir le projet
cd Projet-Data

# 2. Creer et activer l'environnement virtuel
py -m venv .venv
.\.venv\Scripts\Activate.ps1

# 3. Installer les dependances
pip install -r requirements.txt
```

---

## 4. Guide d'exécution pas à pas

### Étape 1 : Démarrer l'infrastructure Docker
```powershell
docker compose up -d
```
> Démarre **Kafka** en mode KRaft autonome sur `127.0.0.1:29092` et **PostgreSQL 16** sur `127.0.0.1:5433`.

### Étape 2 : Initialiser le schéma de la base de données
```powershell
.\.venv\Scripts\python -c "from src.db import init_database; init_database()"
```

### Étape 3 : Publier des événements dans Kafka (Producteur)
```powershell
# Option A : Publier 500 evenements depuis l'echantillon de test
.\.venv\Scripts\python src/producer.py --source sample --limit 500 --delay 0.01

# Option B : Publier tout le jeu GTFS complet a la volee
.\.venv\Scripts\python src/producer.py --source gtfs --delay 0.005
```

### Étape 4 : Consommer et insérer dans PostgreSQL (Processeur)
```powershell
# Traiter 500 evenements
.\.venv\Scripts\python src/processor.py --limit 500

# Ou laisser tourner en mode continu (ecoute temps reel)
.\.venv\Scripts\python src/processor.py
```

### Étape 5 : Lancer le Dashboard interactif Streamlit
```powershell
.\.venv\Scripts\streamlit run src/dashboard.py
```
> Le tableau de bord s'ouvre automatiquement dans votre navigateur à l'adresse **http://localhost:8501**.

---

## 5. Fonctionnalités et Garanties d'Ingénierie

1. **Idempotence et Non-Duplication :**
   * Chaque événement possède une clé déterministe `evt_{trip_id}_{stop_id}_{sequence}`.
   * L'insertion PostgreSQL utilise `ON CONFLICT (event_id) DO NOTHING`. Tout rejeu de données n'engendre aucun doublon.
2. **Garantie de livraison At-Least-Once :**
   * Le consommateur ne commite l'offset Kafka (`enable.auto.commit = False`) qu'une fois le lot de données confirmé et inséré dans PostgreSQL.
3. **Ordre chronologique par ligne :**
   * Le routage Kafka utilise le `route_id` comme clé de partitionnement, assurant que tous les arrêts d'une même ligne suivent le bon ordonnancement séquentiel.
4. **Gestion des dépassements de minuit (GTFS Spec) :**
   * Les horaires comme `24:15:00` sont automatiquement normalisés en `00:15:00 (+1 jour)` avec calcul du décalage journalier et des secondes absolues.

---

## 6. Tests automatisés

Pour exécuter la suite complète de tests unitaires :
```powershell
.\.venv\Scripts\pytest -v
```
Résultat : **10 passed** (Validation GTFS, transformation et processeur Kafka).
