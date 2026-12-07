# Rapport d'exploration GTFS — Réseau Vitalis (Grand Poitiers)

## 1. Métadonnées de la source
- **Agence / Opérateur :** VITALIS (Grand Poitiers)
- **Fichiers analysés :** routes.txt, trips.txt, stops.txt, stop_times.txt, agency.txt, calendar.txt, calendar_dates.txt
- **Format :** GTFS statique (General Transit Feed Specification)
- **Licence :** Licence Ouverte / Open Data (transport.data.gouv.fr)

## 2. Synthèse volumétrique

| Table | Nombre d'enregistrements | Colonnes principales |
| :--- | :--- | :--- |
| `routes.txt` | 236 | route_id, agency_id, route_short_name, route_long_name, route_desc |
| `trips.txt` | 4,754 | route_id, service_id, trip_id, trip_headsign, direction_id |
| `stops.txt` | 2,673 | stop_id, stop_code, stop_name, stop_desc, stop_lat |
| `stop_times.txt` | 116,339 | trip_id, arrival_time, departure_time, stop_id, stop_sequence |

## 3. Analyse de qualité et points d'attention

- **Total des passages prévus :** 116,339 passages.
- **Arrêts physiques uniques :** 2,673 arrêts.
- **Lignes de transport :** 236 lignes.
- **Nombre de trajets planifiés :** 4,754 trajets.
- **Horaires dépassant minuit (>= 24:00:00) :** 713 passages détectés.

### Intégrité des clés
- **Unicité des arrêts (`stop_id`) :** OK (unique)
- **Unicité des lignes (`route_id`) :** OK (unique)
- **Unicité des trajets (`trip_id`) :** OK (unique)

### Valeurs manquantes (NaN)
- **`routes`** : `route_desc` (197)
- **`trips`** : Aucune valeur manquante sur les colonnes clés.
- **`stops`** : `stop_desc` (929), `parent_station` (926)
- **`stop_times`** : `stop_headsign` (116339)
- **`agency`** : `agency_fare_url` (2)
- **`calendar`** : Aucune valeur manquante sur les colonnes clés.
- **`calendar_dates`** : Aucune valeur manquante sur les colonnes clés.

---
*Rapport généré automatiquement par `src/gtfs_loader.py`.*