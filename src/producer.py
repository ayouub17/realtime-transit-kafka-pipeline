"""Module de publication d'evenements GTFS dans Apache Kafka.

Ce script agit comme producteur de streaming (Phase 4). Il lit les evenements normalises
(depuis l'echantillon JSON data/sample/sample_events.json ou depuis le GTFS extrait)
et les publie de maniere ordonnee dans le topic Kafka transport-events.
"""

import sys
import json
import time
import argparse
from pathlib import Path
from typing import Dict, Any, Generator

# Assurer l'acces aux modules du projet
ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from src.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC_EVENTS,
    KAFKA_TOPIC_DLQ,
    SAMPLE_DATA_DIR,
    EXTRACTED_DATA_DIR,
    PRODUCER_DELAY_SECONDS,
    PRODUCER_BATCH_SIZE,
)
from src.gtfs_loader import load_gtfs_tables
from src.transform import build_unified_dataframe, generate_events


def ensure_kafka_topics(bootstrap_servers: str, topics: list[str]) -> None:
    """Verifie l'existence des topics requis et les cree si besoin."""
    admin_client = AdminClient({"bootstrap.servers": bootstrap_servers})
    metadata = admin_client.list_topics(timeout=10)

    topics_to_create = []
    for topic_name in topics:
        if topic_name not in metadata.topics:
            print(f"[*] Topic manquant detecte : '{topic_name}', creation en cours...")
            topics_to_create.append(NewTopic(topic=topic_name, num_partitions=3, replication_factor=1))

    if topics_to_create:
        futures = admin_client.create_topics(topics_to_create)
        for topic, future in futures.items():
            try:
                future.result()
                print(f"[+] Topic '{topic}' cree avec succes (3 partitions).")
            except Exception as e:
                print(f"[!] Echec de creation du topic '{topic}': {e}")
    else:
        print(f"[+] Topics Kafka verifies et prets : {', '.join(topics)}")


def delivery_callback(err, msg):
    """Callback de confirmation de livraison invoque par poll() ou flush()."""
    if err:
        print(f"[ERREUR LIVRAISON] Cle={msg.key()} Erreur={err}")


def load_events_from_sample(sample_path: Path) -> Generator[Dict[str, Any], None, None]:
    """Charge les evenements depuis l'echantillon JSON."""
    if not sample_path.exists():
        raise FileNotFoundError(f"Fichier d'echantillon introuvable : {sample_path}")
    
    with open(sample_path, "r", encoding="utf-8") as f:
        events = json.load(f)
    
    for event in events:
        yield event


def load_events_from_gtfs(extracted_dir: Path) -> Generator[Dict[str, Any], None, None]:
    """Charge et transforme les donnees GTFS completes a la volee."""
    print(f"[*] Chargement des tables GTFS depuis {extracted_dir}...")
    tables = load_gtfs_tables(extracted_dir)
    print("[*] Jointure relationnelle des tables...")
    unified_df = build_unified_dataframe(tables)
    print(f"[+] {len(unified_df)} passages prets a etre diffuses.")
    yield from generate_events(unified_df)


def run_producer(
    source: str = "sample",
    limit: int | None = 100,
    delay: float = 0.05,
    batch_size: int = 50,
    topic: str = KAFKA_TOPIC_EVENTS,
    bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS,
) -> None:
    """Publie les evenements dans le topic Kafka specifie."""
    print("=" * 60)
    print("[*] Demarrage du Producteur Kafka Transport")
    print(f"   - Broker : {bootstrap_servers}")
    print(f"   - Topic cible : {topic}")
    print(f"   - Source : {source}")
    print(f"   - Limite : {limit if limit else 'Illimite (tout le jeu)'}")
    print(f"   - Delai inter-messages : {delay}s")
    print("=" * 60)

    # 1. Creer les topics si necessaire
    ensure_kafka_topics(bootstrap_servers, [topic, KAFKA_TOPIC_DLQ])

    # 2. Configurer le Producer Confluent Kafka
    producer_conf = {
        "bootstrap.servers": bootstrap_servers,
        "client.id": "gtfs-transport-producer",
        "acks": "all",  # Garantie forte : tous les replicas acquittent
        "retries": 3,
        "linger.ms": 10,
    }
    producer = Producer(producer_conf)

    # 3. Source des donnees
    if source == "sample":
        sample_file = SAMPLE_DATA_DIR / "sample_events.json"
        event_gen = load_events_from_sample(sample_file)
    else:
        event_gen = load_events_from_gtfs(EXTRACTED_DATA_DIR)

    sent_count = 0
    start_time = time.time()

    try:
        for event in event_gen:
            if limit and sent_count >= limit:
                break

            # Cle de partitionnement : route_id permet de regrouper tous les arrets d'une meme ligne
            # sur la meme partition pour preserver l'ordre chronologique
            kafka_key = str(event.get("route_id", event.get("event_id"))).encode("utf-8")
            payload = json.dumps(event, ensure_ascii=False).encode("utf-8")

            # Publication asynchrone
            producer.produce(
                topic=topic,
                key=kafka_key,
                value=payload,
                callback=delivery_callback,
            )

            sent_count += 1

            if sent_count % batch_size == 0:
                producer.poll(0)
                elapsed = time.time() - start_time
                rate = sent_count / elapsed if elapsed > 0 else 0
                print(f"[>] Evenements publies : {sent_count} ({rate:.1f} msg/s)")

            if delay > 0:
                time.sleep(delay)

    except KeyboardInterrupt:
        print("\n[!] Interruption manuelle demandee par l'utilisateur.")
    finally:
        print("[*] Vidage du tampon Kafka (flush en cours)...")
        unflushed = producer.flush(timeout=10)
        total_time = time.time() - start_time
        avg_rate = sent_count / total_time if total_time > 0 else 0

        print("=" * 60)
        print(f"[+] Session terminee avec succes !")
        print(f"   - Messages envoyes : {sent_count}")
        print(f"   - Messages non acquittes : {unflushed}")
        print(f"   - Duree : {total_time:.2f}s")
        print(f"   - Debit moyen : {avg_rate:.1f} msg/s")
        print("=" * 60)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Producteur Kafka d'evenements GTFS")
    parser.add_argument(
        "--source",
        choices=["sample", "gtfs"],
        default="sample",
        help="Source des donnees : 'sample' (echantillon 500) ou 'gtfs' (jeu complet)",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=50,
        help="Nombre maximal d'evenements a publier (0 pour illimite)",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=PRODUCER_DELAY_SECONDS,
        help="Delai en secondes entre deux evenements",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=PRODUCER_BATCH_SIZE,
        help="Taille du lot d'evenements",
    )

    args = parser.parse_args()
    max_limit = None if args.limit <= 0 else args.limit

    run_producer(
        source=args.source,
        limit=max_limit,
        delay=args.delay,
        batch_size=args.batch_size,
    )
