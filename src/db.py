"""Module d'interaction avec PostgreSQL.

Fournit la connexion a la base, l'initialisation du schema
et l'insertion idempotente par lots des evenements consommes de Kafka.
"""

import sys
from pathlib import Path
from typing import List, Dict, Any, Tuple
import psycopg2
from psycopg2.extras import execute_values

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from src.config import (
    POSTGRES_HOST,
    POSTGRES_PORT,
    POSTGRES_DB,
    POSTGRES_USER,
    POSTGRES_PASSWORD,
    SQL_DIR,
)


def get_db_connection():
    """Etablit une connexion a la base de donnees PostgreSQL."""
    return psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
    )


def init_database() -> None:
    """Applique les scripts SQL d'initialisation sur PostgreSQL."""
    schema_file = SQL_DIR / "01_schema.sql"
    if not schema_file.exists():
        raise FileNotFoundError(f"Fichier de schema introuvable : {schema_file}")

    print(f"[*] Application du schema SQL : {schema_file.name}...")
    with open(schema_file, "r", encoding="utf-8") as f:
        sql_content = f.read()

    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(sql_content)
        conn.commit()
    print("[+] Schema applique avec succes (tables, index et vues crees).")


def insert_events_batch(events: List[Dict[str, Any]]) -> Tuple[int, int]:
    """Insere un lot d'evenements avec gestion d'idempotence (ON CONFLICT DO NOTHING).
    
    Retourne : (total_traites, reellement_inseres)
    """
    if not events:
        return 0, 0

    insert_sql = """
    INSERT INTO transport_events (
        event_id, event_type, trip_id, trip_headsign, direction_id,
        route_id, route_short_name, route_long_name,
        stop_id, stop_name, stop_sequence,
        scheduled_arrival_raw, scheduled_arrival_civil, arrival_seconds, day_offset,
        latitude, longitude
    ) VALUES %s
    ON CONFLICT (event_id) DO NOTHING;
    """

    rows = []
    for evt in events:
        rows.append((
            evt.get("event_id"),
            evt.get("event_type", "scheduled_passage"),
            evt.get("trip_id"),
            evt.get("trip_headsign"),
            evt.get("direction_id", 0),
            evt.get("route_id"),
            evt.get("route_short_name"),
            evt.get("route_long_name"),
            evt.get("stop_id"),
            evt.get("stop_name"),
            evt.get("stop_sequence"),
            evt.get("scheduled_arrival_raw"),
            evt.get("scheduled_arrival_civil"),
            evt.get("arrival_seconds"),
            evt.get("day_offset", 0),
            evt.get("latitude"),
            evt.get("longitude"),
        ))

    with get_db_connection() as conn:
        with conn.cursor() as cur:
            initial_count = cur.execute("SELECT COUNT(*) FROM transport_events;")
            # On recupere le nombre de lignes avant
            cur.execute("SELECT COUNT(*) FROM transport_events;")
            count_before = cur.fetchone()[0]

            execute_values(cur, insert_sql, rows, page_size=len(rows))
            
            cur.execute("SELECT COUNT(*) FROM transport_events;")
            count_after = cur.fetchone()[0]

        conn.commit()

    inserted_new = count_after - count_before
    return len(events), inserted_new


def log_dead_letter(payload_str: str, error_reason: str) -> None:
    """Enregistre un message corrompu dans la table dead_letter_events."""
    sql = "INSERT INTO dead_letter_events (payload, error_reason) VALUES (%s, %s);"
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, (payload_str, error_reason))
        conn.commit()


def get_events_count() -> int:
    """Retourne le nombre total d'evenements presents en base."""
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM transport_events;")
            count = cur.fetchone()[0]
    return count
