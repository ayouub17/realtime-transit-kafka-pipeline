"""Module de consommation et de traitement continu des evenements Kafka.

Ce processeur agit comme consommateur de streaming (Phase 6) :
1. Lit les messages du topic Kafka 'transport-events' par lots (micro-batching).
2. Valide l'integrite du payload JSON.
3. Insere de facon idempotente dans PostgreSQL via src.db.insert_events_batch().
4. Ne valide l'offset Kafka (commit) qu'APRES confirmation de l'ecriture en base.
5. Redirige les messages corrompus vers la table dead_letter_events (Dead Letter Queue).
"""

import sys
import json
import time
import argparse
from pathlib import Path
from typing import List, Dict, Any

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from confluent_kafka import Consumer, KafkaError

from src.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC_EVENTS,
    KAFKA_CONSUMER_GROUP,
)
from src.db import insert_events_batch, log_dead_letter, get_events_count


def validate_event_payload(data: Any) -> bool:
    """Verifie que l'evenement contient les champs essentiels minimaux."""
    if not isinstance(data, dict):
        return False
    required_fields = ["event_id", "route_id", "stop_id", "trip_id"]
    return all(field in data and data[field] for field in required_fields)


def run_processor(
    topic: str = KAFKA_TOPIC_EVENTS,
    consumer_group: str = KAFKA_CONSUMER_GROUP,
    bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS,
    batch_size: int = 50,
    limit: int | None = None,
    poll_timeout: float = 1.0,
) -> None:
    """Execute la boucle principale de consommation et de persistance PostgreSQL."""
    print("=" * 65)
    print("[*] Demarrage du Consommateur/Processeur Kafka -> PostgreSQL")
    print(f"   - Broker Kafka     : {bootstrap_servers}")
    print(f"   - Topic source     : {topic}")
    print(f"   - Consumer Group   : {consumer_group}")
    print(f"   - Taille lot SQL   : {batch_size}")
    print(f"   - Limite session   : {limit if limit else 'Continue (en direct)'}")
    print("=" * 65)

    conf = {
        "bootstrap.servers": bootstrap_servers,
        "group.id": consumer_group,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,  # Commit manuel apres validation SQL (Garantie de non-perte)
    }

    consumer = Consumer(conf)
    consumer.subscribe([topic])

    total_consumed = 0
    total_inserted = 0
    total_duplicates = 0
    total_corrupted = 0
    
    current_batch: List[Dict[str, Any]] = []
    start_time = time.time()
    last_msg_time = time.time()

    try:
        while True:
            # 1. Recuperer un message
            msg = consumer.poll(timeout=poll_timeout)

            if msg is None:
                # Pas de nouveau message sur cet intervalle
                if current_batch:
                    # Traiter le reliquat du lot en attente
                    processed, inserted = insert_events_batch(current_batch)
                    consumer.commit(asynchronous=False)
                    total_inserted += inserted
                    total_duplicates += (processed - inserted)
                    current_batch.clear()
                    print(f"[>] Lot vidange : {inserted} nouveaux ajoutes en base.")

                if limit and total_consumed >= limit:
                    break

                # Arret automatique si limite demandee et aucun message pendant 3s
                if limit and (time.time() - last_msg_time > 3.0):
                    print(f"[*] Fin de lot atteinte ({total_consumed}/{limit} messages).")
                    break
                continue

            last_msg_time = time.time()

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                else:
                    print(f"[!] Erreur de reception Kafka : {msg.error()}")
                    continue

            # 2. Decoder et valider le message
            raw_payload = msg.value().decode("utf-8")
            try:
                event_data = json.loads(raw_payload)
                if validate_event_payload(event_data):
                    current_batch.append(event_data)
                    total_consumed += 1
                else:
                    log_dead_letter(raw_payload, "Champs obligatoires manquants")
                    total_corrupted += 1
            except Exception as parse_err:
                log_dead_letter(raw_payload, f"JSON corrompu: {parse_err}")
                total_corrupted += 1

            # 3. Insertion batch dans PostgreSQL quand la taille cible est atteinte
            if len(current_batch) >= batch_size:
                processed, inserted = insert_events_batch(current_batch)
                # Commit Kafka uniquement apres ecriture reussie
                consumer.commit(asynchronous=False)
                total_inserted += inserted
                total_duplicates += (processed - inserted)
                current_batch.clear()

                elapsed = time.time() - start_time
                rate = total_consumed / elapsed if elapsed > 0 else 0
                print(f"[>] Traites : {total_consumed} | Nouveaux en base : {total_inserted} | Doublons ignores : {total_duplicates} ({rate:.1f} msg/s)")

            if limit and total_consumed >= limit:
                # Vider le dernier lot si plein
                if current_batch:
                    processed, inserted = insert_events_batch(current_batch)
                    consumer.commit(asynchronous=False)
                    total_inserted += inserted
                    total_duplicates += (processed - inserted)
                    current_batch.clear()
                break

    except KeyboardInterrupt:
        print("\n[!] Arret manuel demande.")
    finally:
        # Vider tout message restant avant de fermer
        if current_batch:
            processed, inserted = insert_events_batch(current_batch)
            consumer.commit(asynchronous=False)
            total_inserted += inserted
            total_duplicates += (processed - inserted)

        consumer.close()
        total_time = time.time() - start_time
        avg_rate = total_consumed / total_time if total_time > 0 else 0
        db_total = get_events_count()

        print("=" * 65)
        print("[+] Session de traitement terminee !")
        print(f"   - Messages consommes depuis Kafka : {total_consumed}")
        print(f"   - Nouveaux passages inseres en BD : {total_inserted}")
        print(f"   - Doublons neutralises           : {total_duplicates}")
        print(f"   - Messages corrompus (quarantaine): {total_corrupted}")
        print(f"   - Total actuel dans PostgreSQL   : {db_total} passages")
        print(f"   - Duree                          : {total_time:.2f}s ({avg_rate:.1f} msg/s)")
        print("=" * 65)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Consommateur de streaming Kafka -> PostgreSQL")
    parser.add_argument("--limit", type=int, default=0, help="Nombre max d'evenements a traiter (0 pour flux continu)")
    parser.add_argument("--batch-size", type=int, default=50, help="Taille des lots pour insertions PostgreSQL")
    args = parser.parse_args()

    max_limit = None if args.limit <= 0 else args.limit
    run_processor(limit=max_limit, batch_size=args.batch_size)
