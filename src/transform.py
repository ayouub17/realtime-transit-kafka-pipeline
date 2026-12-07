"""Module de transformation des données GTFS en flux d'événements JSON.

Ce script effectue les jointures relationnelles entre les tables :
    stop_times -> trips -> routes -> stops
et construit des événements JSON normalisés, autonomes et enrichis.
Il génère également un échantillon de test dans data/sample/sample_events.json.
"""

import sys
import json
from pathlib import Path
from typing import Dict, Any, Generator, List
import pandas as pd

# Assurer l'accès aux modules du projet
ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from src.config import EXTRACTED_DATA_DIR, SAMPLE_DATA_DIR
from src.gtfs_loader import load_gtfs_tables
from src.validate_gtfs import normalize_gtfs_time


def build_unified_dataframe(tables: Dict[str, pd.DataFrame]) -> pd.DataFrame:
    """Joint stop_times, trips, routes et stops en un DataFrame consolidé."""
    stop_times = tables["stop_times"]
    trips = tables["trips"]
    routes = tables["routes"]
    stops = tables["stops"]

    # 1. Joindre stop_times et trips
    trips_subset = trips[["trip_id", "route_id", "service_id", "trip_headsign", "direction_id"]].copy()
    merged = pd.merge(stop_times, trips_subset, on="trip_id", how="inner")

    # 2. Joindre avec routes
    routes_cols = ["route_id", "route_short_name", "route_long_name", "route_type"]
    routes_subset = routes[[c for c in routes_cols if c in routes.columns]].copy()
    merged = pd.merge(merged, routes_subset, on="route_id", how="inner")

    # 3. Joindre avec stops
    stops_cols = ["stop_id", "stop_name", "stop_lat", "stop_lon"]
    stops_subset = stops[[c for c in stops_cols if c in stops.columns]].copy()
    merged = pd.merge(merged, stops_subset, on="stop_id", how="inner")

    # Trier chronologiquement par trajet et séquence d'arrêts
    merged.sort_values(by=["trip_id", "stop_sequence"], inplace=True)
    return merged


def row_to_event(row: pd.Series) -> Dict[str, Any]:
    """Convertit une ligne consolidée en un événement JSON normalisé."""
    raw_arrival = str(row["arrival_time"]).strip()
    norm_time = normalize_gtfs_time(raw_arrival)

    # Identifiant déterministe pour garantir l'idempotence (pas de doublon en cas de rejeu)
    trip_id = str(row["trip_id"])
    stop_id = str(row["stop_id"])
    seq = int(row["stop_sequence"])
    event_id = f"evt_{trip_id}_{stop_id}_{seq}"

    event = {
        "event_id": event_id,
        "event_type": "scheduled_passage",
        "trip_id": trip_id,
        "trip_headsign": str(row.get("trip_headsign", "")),
        "direction_id": int(row["direction_id"]) if pd.notna(row.get("direction_id")) else 0,
        "route_id": str(row["route_id"]),
        "route_short_name": str(row.get("route_short_name", "")),
        "route_long_name": str(row.get("route_long_name", "")),
        "stop_id": stop_id,
        "stop_name": str(row.get("stop_name", "")),
        "stop_sequence": seq,
        "scheduled_arrival_raw": raw_arrival,
        "scheduled_arrival_civil": norm_time["civil_time"],
        "arrival_seconds": norm_time["total_seconds"],
        "day_offset": norm_time["day_offset"],
        "latitude": float(row["stop_lat"]) if pd.notna(row.get("stop_lat")) else None,
        "longitude": float(row["stop_lon"]) if pd.notna(row.get("stop_lon")) else None,
    }
    return event


def generate_events(merged_df: pd.DataFrame) -> Generator[Dict[str, Any], None, None]:
    """Générateur Python émettant les événements un à un (économie drastique de RAM)."""
    for _, row in merged_df.iterrows():
        yield row_to_event(row)


def create_sample_events(merged_df: pd.DataFrame, sample_file: Path, limit: int = 500) -> List[Dict[str, Any]]:
    """Génère un échantillon JSON de test pour l'inspection et les tests unitaires."""
    sample_file.parent.mkdir(parents=True, exist_ok=True)
    events: List[Dict[str, Any]] = []

    for i, (_, row) in enumerate(merged_df.iterrows()):
        if i >= limit:
            break
        events.append(row_to_event(row))

    with open(sample_file, "w", encoding="utf-8") as f:
        json.dump(events, f, ensure_ascii=False, indent=2)

    print(f"[+] Échantillon de {len(events)} événements créé dans : {sample_file}")
    return events


def main():
    print("[*] Étape 1 : Chargement des tables GTFS...")
    tables = load_gtfs_tables(EXTRACTED_DATA_DIR)

    print("[*] Étape 2 : Jointure relationnelle (stop_times x trips x routes x stops)...")
    merged_df = build_unified_dataframe(tables)
    print(f"[+] {len(merged_df):,} événements consolidés prêts à l'emploi.")

    sample_path = SAMPLE_DATA_DIR / "sample_events.json"
    print(f"[*] Étape 3 : Création de l'échantillon de test (500 événements)...")
    create_sample_events(merged_df, sample_path, limit=500)

    # Afficher un aperçu du premier événement
    sample_event = row_to_event(merged_df.iloc[0])
    print("\n--- Exemple d'événement généré ---")
    print(json.dumps(sample_event, indent=2, ensure_ascii=False))
    print("----------------------------------\n")


if __name__ == "__main__":
    main()
