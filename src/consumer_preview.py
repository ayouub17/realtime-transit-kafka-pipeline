"""Script utilitaire de lecture et d'inspection directe d'Apache Kafka.

Ce consommateur console lit les messages du topic Kafka 'transport-events'
et affiche la partition d'arrivee, l'offset, la cle et les donnees JSON decodees.
"""

import sys
import json
import argparse
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from confluent_kafka import Consumer, KafkaError
from src.config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC_EVENTS


def consume_and_display(
    topic: str = KAFKA_TOPIC_EVENTS,
    bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS,
    limit: int = 10,
    from_beginning: bool = True,
) -> None:
    """Consomme et affiche les messages Kafka recus."""
    conf = {
        "bootstrap.servers": bootstrap_servers,
        "group.id": "preview-inspect-group",
        "auto.offset.reset": "earliest" if from_beginning else "latest",
        "enable.auto.commit": True,
    }

    consumer = Consumer(conf)
    consumer.subscribe([topic])

    print("=" * 70)
    print(f"[*] Ecoute active du topic Kafka : '{topic}'")
    print(f"   - Broker : {bootstrap_servers}")
    print(f"   - Position : {'earliest (debut du topic)' if from_beginning else 'latest'}")
    print(f"   - Limite d'affichage : {limit} messages")
    print("=" * 70)

    received_count = 0
    try:
        while True:
            msg = consumer.poll(timeout=3.0)

            if msg is None:
                if received_count > 0:
                    print(f"[*] Aucun nouveau message recu apres 3 secondes d'attente.")
                    break
                else:
                    print(f"[*] En attente de messages dans le topic '{topic}'...")
                    continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    print(f"[*] Fin de partition atteinte : {msg.partition()} @ offset {msg.offset()}")
                else:
                    print(f"[!] Erreur consommateur : {msg.error()}")
                continue

            received_count += 1
            key = msg.key().decode("utf-8") if msg.key() else "N/A"
            raw_val = msg.value().decode("utf-8")
            
            try:
                data = json.loads(raw_val)
                print(f"\n[Message #{received_count}] Partition={msg.partition()} | Offset={msg.offset()} | Cle(Ligne)='{key}'")
                print(f"   - Evenement  : {data.get('event_id')}")
                print(f"   - Arret      : {data.get('stop_name')} (ID: {data.get('stop_id')}) [seq {data.get('stop_sequence')}]")
                print(f"   - Ligne      : {data.get('route_short_name')} - {data.get('route_long_name')}")
                print(f"   - Passage    : {data.get('scheduled_arrival_civil')} (brut: {data.get('scheduled_arrival_raw')}, jour+{data.get('day_offset')})")
                print(f"   - Direction  : {data.get('trip_headsign')}")
                print(f"   - GPS        : ({data.get('latitude')}, {data.get('longitude')})")
            except Exception:
                print(f"\n[Message #{received_count}] Raw: {raw_val[:120]}...")

            if limit and received_count >= limit:
                print(f"\n[+] Limite de {limit} messages atteinte.")
                break

    except KeyboardInterrupt:
        print("\n[!] Arret demande par l'utilisateur.")
    finally:
        consumer.close()
        print(f"[*] Consommateur ferme. Total visualise : {received_count} messages.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Inspecteur de messages Kafka")
    parser.add_argument("--limit", type=int, default=10, help="Nombre de messages a afficher")
    parser.add_argument("--latest", action="store_true", help="Ne lire que les nouveaux messages")
    args = parser.parse_args()

    consume_and_display(limit=args.limit, from_beginning=not args.latest)
