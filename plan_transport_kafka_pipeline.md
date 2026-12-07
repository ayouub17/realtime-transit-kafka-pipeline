# Plan détaillé — Real-Time Transport Analytics Pipeline

## 1. Présentation du projet

**Objectif :** construire un pipeline Data Engineering qui importe des données ouvertes de transport au format GTFS, les transforme en événements, les publie dans Apache Kafka, les traite avec Python, les stocke dans PostgreSQL et expose des indicateurs analytiques dans un dashboard Streamlit.

### Résultat attendu

À la fin du projet, le dépôt doit permettre à une autre personne de :

1. récupérer ou placer un jeu de données GTFS dans le projet ;
2. démarrer Kafka et PostgreSQL avec Docker Compose ;
3. lancer l'importation et la publication des événements ;
4. observer leur traitement et leur stockage ;
5. consulter les statistiques dans le dashboard ;
6. exécuter les tests et comprendre l'architecture à partir du README.

### Périmètre et limites

- Utiliser d'abord un jeu de données GTFS statique public.
- Ne pas nécessiter de clé API ni de service payant.
- Garder un volume de données raisonnable et permettre une exécution locale sur Windows avec 16 Go de RAM.
- Distinguer clairement les **horaires planifiés** des **observations réelles**.
- Ne pas présenter des retards, nombres de passagers ou revenus simulés comme des données réelles.
- Ajouter GTFS-Realtime seulement si un flux public adapté est réellement accessible et si cette extension est utile.

---

## 2. Architecture cible

```text
Jeu de données GTFS (ZIP / CSV)
              |
              v
      Extract & Validate
       (Python, Pandas)
              |
              v
   Transformation en événements
       JSON normalisés
              |
              v
       Kafka Producer
              |
              v
 Kafka topic: transport-events
              |
              v
       Kafka Consumer
              |
       Validation / qualité
       Enrichissement / règles
              |
              v
          PostgreSQL
       /              \
      v                v
Données détaillées   Tables analytiques
       \                /
        \              /
         v            v
          Dashboard Streamlit
```

### Composants

- **GTFS :** source des lignes, trajets, arrêts et horaires planifiés.
- **Python/Pandas :** extraction, exploration, validation et transformation.
- **Apache Kafka :** transport des événements entre producteur et consommateur.
- **PostgreSQL :** stockage structuré et requêtes analytiques.
- **Streamlit :** visualisation des indicateurs.
- **Docker Compose :** exécution locale des services d'infrastructure.
- **pytest :** tests unitaires et de validation.
- **Git/GitHub :** versionnement et documentation.

### Flux statique rejoué

GTFS statique n'est pas un flux live. Pour tester Kafka sans API, le producteur republiera progressivement les événements dérivés du fichier. Ce rejeu simule une arrivée continue, mais ne transforme pas les horaires planifiés en observations de véhicules réels.

---

## 3. Structure de dossiers recommandée

```text
transport-kafka-pipeline/
├── data/
│   ├── raw/                  # Archive GTFS originale (non versionnée)
│   ├── extracted/            # Fichiers GTFS extraits (non versionnés)
│   └── sample/               # Petit échantillon anonymisé/réduit si utile
├── sql/
│   ├── 01_schema.sql
│   └── 02_analytics.sql
├── src/
│   ├── __init__.py
│   ├── config.py             # Configuration et variables d'environnement
│   ├── gtfs_loader.py        # Lecture des fichiers GTFS
│   ├── validate_gtfs.py      # Contrôles de qualité GTFS
│   ├── transform.py          # Jointures et événements JSON
│   ├── producer.py           # Publication Kafka
│   ├── processor.py          # Consommation, validation et stockage
│   ├── db.py                 # Connexion et fonctions SQL
│   └── dashboard.py          # Interface Streamlit
├── tests/
│   ├── test_validate_gtfs.py
│   ├── test_transform.py
│   └── test_processor.py
├── reports/                  # Résultats d'exploration légers
├── .env.example
├── .gitignore
├── docker-compose.yml
├── requirements.txt
├── README.md
└── LICENSE                   # Selon la licence choisie
```

Ne pas versionner les archives GTFS volumineuses, les données générées, les secrets ni l'environnement virtuel. Documenter dans le README la source et les étapes de téléchargement.

---

## 4. Phase 0 — Préparer l'environnement

### Tâches

- [ ] Vérifier Python avec `python --version`.
- [ ] Vérifier Docker Desktop et le moteur Linux.
- [ ] Vérifier `docker compose version` et `docker info`.
- [ ] Créer le dépôt Git local.
- [ ] Créer l'environnement virtuel Python.
- [ ] Créer les dossiers du projet.
- [ ] Ajouter `.gitignore` et `.env.example`.

### Commandes de départ (PowerShell)

```powershell
mkdir transport-kafka-pipeline
cd transport-kafka-pipeline

mkdir data, sql, src, tests, reports
mkdir data\raw, data\extracted, data\sample

py -m venv .venv
.\.venv\Scripts\Activate.ps1

git init
```

Si l'activation PowerShell est bloquée, exécuter les scripts via `.\.venv\Scripts\python.exe`.

### Critère de validation

Python, Git et Docker fonctionnent ; le dépôt et les dossiers sont créés.

---

## 5. Phase 1 — Choisir et explorer la source GTFS

### Sources à examiner

- Portail officiel GTFS : <https://gtfs.org/resources/>
- Catalogue français des données de transport : <https://transport.data.gouv.fr/datasets>
- Portail Open Data Maroc : <https://www.data.gov.ma/>

Choisir un jeu public dont les fichiers sont téléchargeables sans clé API. Vérifier la licence, la date de mise à jour, la zone couverte et la taille de l'archive avant de le retenir.

### Tâches

- [ ] Télécharger une archive GTFS publique.
- [ ] Noter l'URL source, la date de téléchargement, la licence et le réseau couvert.
- [ ] Placer l'archive dans `data/raw/`.
- [ ] Extraire le contenu dans `data/extracted/`.
- [ ] Vérifier la présence et la structure de `routes.txt`, `trips.txt`, `stops.txt` et `stop_times.txt`.
- [ ] Identifier les colonnes et les clés primaires/étrangères.
- [ ] Mesurer le nombre de lignes et la taille des fichiers.
- [ ] Vérifier les encodages, les valeurs manquantes et les doublons.

### Questions à résoudre avant de coder

- Le jeu comprend-il les fichiers requis ?
- Les identifiants de lignes, trajets et arrêts sont-ils cohérents ?
- Les horaires dépassant minuit sont-ils représentés par des heures supérieures à `24:00:00` ?
- Quelle est la licence d'utilisation et de redistribution ?
- Les données sont-elles assez petites pour le PC ?

### Livrable

Un court rapport d'exploration dans `reports/gtfs_profile.md` décrivant la source, les fichiers, les volumes et les problèmes de qualité.

### Critère de validation

La source est documentée, son format est compris et un petit sous-ensemble peut être lu en Python.

---

## 6. Phase 2 — Construire l'extraction et la transformation

### Objectif

Convertir les tables GTFS en événements normalisés, sans publier encore dans Kafka.

### Tâches

- [ ] Lire les fichiers avec Pandas.
- [ ] Contrôler les colonnes obligatoires avant toute jointure.
- [ ] Vérifier l'unicité de `route_id`, `trip_id` et `stop_id` dans leurs tables de référence.
- [ ] Vérifier que chaque `trip_id` référence une ligne valide.
- [ ] Vérifier que chaque `stop_id` de `stop_times.txt` existe dans `stops.txt`.
- [ ] Relier `trips` à `routes`.
- [ ] Relier `stop_times` à `trips` et `stops`.
- [ ] Trier les arrêts selon `stop_sequence`.
- [ ] Gérer correctement les horaires GTFS après minuit.
- [ ] Définir un schéma JSON stable pour les événements.
- [ ] Générer un petit fichier d'échantillon pour les tests.

### Événement recommandé

Un événement par passage planifié à un arrêt est une unité de départ pratique. Il peut contenir :

```json
{
  "event_id": "identifiant-stable",
  "event_type": "scheduled_stop",
  "source": "gtfs_static",
  "route_id": "route-id",
  "trip_id": "trip-id",
  "stop_id": "stop-id",
  "stop_sequence": 1,
  "scheduled_arrival": "08:10:00",
  "stop_name": "Nom de l'arrêt",
  "latitude": 34.0,
  "longitude": -6.8
}
```

Les valeurs ci-dessus sont illustratives. Adapter les champs à la source réelle. L'heure GTFS peut dépasser `24:00:00` ; ne pas la parser naïvement comme une heure civile sans tenir compte du jour de service.

### Qualité des données

Définir les règles pour :

- colonnes manquantes ;
- identifiants vides ;
- clés étrangères orphelines ;
- coordonnées hors plage ;
- doublons ;
- horaires invalides ;
- lignes supprimées et lignes rejetées.

Ne pas supprimer silencieusement les données invalides : compter les rejets et consigner leurs motifs dans un rapport ou un fichier de quarantaine léger.

### Livrables

- `src/gtfs_loader.py`
- `src/validate_gtfs.py`
- `src/transform.py`
- `reports/gtfs_quality_report.md`
- un échantillon JSON valide

### Critère de validation

Un petit jeu GTFS est converti de façon reproductible en événements JSON valides, avec un rapport sur les lignes acceptées et rejetées.

---

## 7. Phase 3 — Démarrer Kafka et PostgreSQL avec Docker Compose

### Tâches

- [ ] Définir les services Kafka et PostgreSQL.
- [ ] Utiliser Kafka en mode KRaft pour éviter ZooKeeper.
- [ ] Configurer les ports et les noms de services.
- [ ] Créer des volumes Docker persistants.
- [ ] Configurer un contrôle de santé pour PostgreSQL.
- [ ] Limiter raisonnablement les ressources.
- [ ] Documenter les ports et les commandes de diagnostic.
- [ ] Créer le topic `transport-events` avec un nombre limité de partitions.
- [ ] Tester la connexion depuis Windows.

### Configuration et sécurité

- Utiliser `.env` local et fournir seulement `.env.example` dans Git.
- Garder les ports accessibles localement, sans exposer les services sur Internet.
- Utiliser des mots de passe de développement uniquement.
- Limiter la rétention Kafka pour éviter que les données de test s'accumulent.
- Prévoir une commande de remise à zéro qui avertit clairement de la suppression des volumes.

### Commandes de contrôle

```powershell
docker compose config
docker compose up -d
docker compose ps
docker compose logs -f kafka
docker compose logs -f postgres
```

### Critère de validation

Les deux services démarrent, restent actifs et sont accessibles depuis les scripts Python exécutés sur Windows.

---

## 8. Phase 4 — Implémenter le producteur Kafka

### Objectif

Publier les événements GTFS dans le topic `transport-events`.

### Tâches

- [ ] Lire l'échantillon JSON ou les événements produits par `transform.py`.
- [ ] Configurer `bootstrap.servers` et le nom du topic.
- [ ] Sérialiser chaque événement en JSON UTF-8.
- [ ] Définir une clé Kafka stable, par exemple un identifiant d'événement.
- [ ] Publier les événements progressivement, avec un délai configurable.
- [ ] Vérifier les erreurs de livraison avec les callbacks.
- [ ] Appeler `poll()` et `flush()` correctement.
- [ ] Ajouter les options `--limit`, `--delay` et `--loop` si elles sont utiles.
- [ ] Permettre le rejeu d'un même jeu de données pour tester le pipeline.

### Important

Le rejeu de données statiques permet de tester un flux d'événements. Il ne constitue pas un flux temps réel du réseau de transport. Documenter cette distinction.

### Tests

- Publier quelques événements seulement.
- Lire le topic avec un consommateur console Kafka.
- Vérifier que le JSON reçu est valide et que le nombre de messages correspond au nombre envoyé.

### Livrable

`src/producer.py`

### Critère de validation

Le producteur publie un nombre contrôlé d'événements et les messages peuvent être lus depuis Kafka.

---

## 9. Phase 5 — Créer le modèle PostgreSQL

### Modèle conseillé

Commencer avec deux tables principales :

1. `transport_events` : événements individuels validés.
2. `transport_analytics` : agrégations calculées par période et dimension pertinente.

Selon le niveau de détail de la source, ajouter ensuite des tables de référence telles que `routes`, `stops` ou `trips`.

### Tâches

- [ ] Définir les types SQL et les contraintes.
- [ ] Définir la clé primaire et la règle de déduplication.
- [ ] Ajouter les index utiles, sans en multiplier inutilement.
- [ ] Créer les tables via des scripts SQL versionnés.
- [ ] Tester l'insertion d'un événement et les requêtes analytiques.
- [ ] Définir comment les schémas évolueront sans devoir supprimer les volumes.

### Critère de validation

Les tables peuvent être créées à partir des scripts SQL et acceptent un événement valide tout en rejetant ou neutralisant les doublons.

---

## 10. Phase 6 — Implémenter le consommateur et le traitement

### Pipeline du consommateur

1. Se connecter à Kafka.
2. S'abonner à `transport-events`.
3. Lire un message.
4. Décoder le JSON.
5. Valider le schéma et les valeurs.
6. Enrichir l'événement si nécessaire.
7. Insérer l'événement dans PostgreSQL.
8. Mettre à jour les agrégations.
9. Valider l'offset Kafka après la réussite du traitement.
10. Journaliser les erreurs et les compteurs.

### Gestion des erreurs

- Distinguer les erreurs de données des pannes d'infrastructure.
- Mettre de côté les messages invalides ou les publier dans un topic de quarantaine si cette extension est implémentée.
- Ne pas confirmer un message avant d'avoir terminé le traitement SQL.
- Utiliser un identifiant unique pour empêcher le double comptage lors d'une relecture.
- Documenter les limites de la garantie de livraison entre Kafka et PostgreSQL.

### Indicateurs à calculer

Pour un jeu GTFS statique :

- nombre de passages planifiés par ligne ;
- nombre de trajets et d'arrêts ;
- passages prévus par heure ou par période ;
- durée planifiée des trajets, lorsque calculable ;
- nombre de messages consommés, valides et rejetés ;
- débit de traitement en événements par seconde.

Ne calculer les retards réels, le taux de ponctualité ou les passagers transportés que si la source fournit les observations nécessaires. Sinon, ces données doivent être explicitement marquées comme simulées.

### Livrable

`src/processor.py`

### Critère de validation

Le consommateur lit les messages Kafka, stocke les événements valides, met à jour les indicateurs et gère les erreurs sans double comptage des événements déjà insérés.

---

## 11. Phase 7 — Développer les analyses SQL

### Requêtes prioritaires

- [ ] Nombre de passages planifiés par ligne.
- [ ] Nombre de passages par arrêt.
- [ ] Répartition des événements par période.
- [ ] Top des lignes selon le nombre de trajets planifiés.
- [ ] Durée planifiée moyenne par ligne, si les données le permettent.
- [ ] Nombre d'événements reçus, valides et rejetés.
- [ ] Évolution du débit de traitement pendant le rejeu.

### Livrable

`sql/02_analytics.sql` avec des requêtes documentées et des résultats faciles à reproduire.

### Critère de validation

Les requêtes retournent des résultats cohérents avec le jeu GTFS importé et avec les compteurs du consommateur.

---

## 12. Phase 8 — Construire le dashboard Streamlit

### Pages ou sections recommandées

1. **Vue générale :** volume de données importées, messages traités et rejets.
2. **Lignes :** nombre de trajets et passages planifiés par ligne.
3. **Arrêts :** arrêts les plus desservis selon les horaires.
4. **Temporalité :** répartition des passages par heure ou période.
5. **Qualité des données :** doublons, champs manquants et erreurs.
6. **Streaming :** nombre de messages consommés et débit observé pendant le rejeu.

### Tâches

- [ ] Interroger PostgreSQL avec des requêtes limitées et efficaces.
- [ ] Afficher des indicateurs clés et des graphiques lisibles.
- [ ] Ajouter des filtres de date, de ligne ou de type si les données le permettent.
- [ ] Ajouter un mécanisme d'actualisation adapté.
- [ ] Afficher clairement la date de mise à jour des données.
- [ ] Signaler que le flux provient du rejeu d'un GTFS statique.

### Livrable

`src/dashboard.py`

### Critère de validation

Le dashboard démarre localement, affiche les résultats SQL et se met à jour lorsque de nouveaux événements sont traités.

---

## 13. Phase 9 — Tests et validation de bout en bout

### Tests unitaires

- [ ] Lecture des fichiers GTFS.
- [ ] Détection de colonnes absentes.
- [ ] Validation des identifiants.
- [ ] Gestion des horaires après minuit.
- [ ] Transformation d'une ligne GTFS en événement.
- [ ] Rejet d'un événement invalide.
- [ ] Déduplication d'un événement.
- [ ] Calcul d'une agrégation simple.

### Tests d'intégration

- [ ] Démarrer Kafka et PostgreSQL.
- [ ] Publier un petit lot d'événements.
- [ ] Vérifier la consommation.
- [ ] Comparer le nombre envoyé, accepté, rejeté et enregistré.
- [ ] Redémarrer le consommateur et vérifier l'absence de double comptage.
- [ ] Vérifier le comportement en cas d'arrêt temporaire de PostgreSQL.

### Critère de validation

Les résultats sont reproductibles et les écarts entre événements produits, consommés et enregistrés sont expliqués.

---

## 14. Phase 10 — Optimiser les ressources

Pour un PC Windows avec 16 Go de RAM :

- Utiliser un seul broker Kafka en local.
- Utiliser une seule instance PostgreSQL.
- Limiter la taille du jeu GTFS initial.
- Éviter les gros volumes ou les boucles de rejeu sans limite.
- Définir une rétention Kafka raisonnable.
- Ne pas ajouter Spark, Airflow ou Elasticsearch avant d'avoir validé le pipeline de base.
- Utiliser des requêtes SQL agrégées et limiter le nombre de lignes chargées dans Streamlit.
- Arrêter les services après les tests avec `docker compose down`.
- Conserver les volumes si les données doivent être gardées.

Commandes utiles :

```powershell
docker compose stop
docker compose start
docker compose down
```

`docker compose down` conserve normalement les volumes nommés. La suppression des volumes nécessite une action distincte et efface les données persistées.

---

## 15. Phase 11 — Documentation et GitHub

### README à rédiger

- [ ] Présentation et objectifs du projet.
- [ ] Architecture du pipeline.
- [ ] Source des données, licence et date de téléchargement.
- [ ] Description des composants.
- [ ] Prérequis et installation sous Windows.
- [ ] Configuration `.env`.
- [ ] Commandes de lancement.
- [ ] Schéma des tables.
- [ ] Exemples de requêtes SQL.
- [ ] Captures d'écran du dashboard.
- [ ] Résultats de tests et limites connues.
- [ ] Distinction entre données planifiées, observées et simulées.

### Hygiène du dépôt

- Ne pas committer `.env`, `.venv`, les données volumineuses ou les secrets.
- Ajouter `.env.example`.
- Ajouter un petit échantillon de test uniquement si la licence le permet.
- Inclure la licence du code et respecter celle des données.
- Ajouter éventuellement GitHub Actions pour lancer les tests Python automatiquement.

---

## 16. Ordre de travail recommandé

| Ordre | Objectif | Livrable |
|---|---|---|
| 1 | Choisir un jeu GTFS public | Source documentée |
| 2 | Explorer les fichiers | Rapport de profil |
| 3 | Transformer GTFS en JSON | Échantillon valide |
| 4 | Démarrer Kafka et PostgreSQL | Services opérationnels |
| 5 | Publier les événements | Producteur Kafka |
| 6 | Consommer et nettoyer | Consommateur Python |
| 7 | Stocker et agréger | Tables SQL |
| 8 | Analyser les données | Requêtes SQL |
| 9 | Visualiser les résultats | Dashboard |
| 10 | Tester et documenter | Dépôt GitHub prêt à présenter |

---

## 17. Définition de « terminé »

Le projet sera considéré comme terminé lorsque :

- [ ] une source publique et sa licence sont documentées ;
- [ ] l'import GTFS est reproductible ;
- [ ] les événements sont transformés en JSON selon un schéma documenté ;
- [ ] Kafka transporte les événements ;
- [ ] le consommateur valide et traite les messages ;
- [ ] PostgreSQL conserve les données et les agrégations ;
- [ ] les requêtes analytiques donnent des résultats cohérents ;
- [ ] le dashboard présente les indicateurs ;
- [ ] les tests passent ;
- [ ] le projet peut être lancé en suivant uniquement le README ;
- [ ] les limites des données et la différence entre rejeu et temps réel sont clairement expliquées.

## 18. Références utiles

- GTFS — ressources officielles : <https://gtfs.org/resources/>
- Catalogue français des données de transport : <https://transport.data.gouv.fr/datasets>
- Open Data Maroc : <https://www.data.gov.ma/>
- Documentation Apache Kafka : <https://kafka.apache.org/documentation/>
- Client Kafka pour Python : <https://docs.confluent.io/kafka-clients/python/current/overview.html>
- Docker Compose : <https://docs.docker.com/compose/>
- PostgreSQL : <https://www.postgresql.org/docs/>
- Streamlit : <https://docs.streamlit.io/>

---

## Prochaine action

Commencer uniquement par la **Phase 1** : choisir et télécharger un jeu GTFS public, vérifier sa licence et examiner les fichiers `routes.txt`, `trips.txt`, `stops.txt` et `stop_times.txt`. Ne pas écrire les transformations avant d'avoir confirmé la structure réelle des données choisies.
