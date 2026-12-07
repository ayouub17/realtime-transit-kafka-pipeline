"""Tests unitaires pour la validation et le processeur Kafka."""

import pytest
from src.processor import validate_event_payload


def test_validate_event_payload_success():
    """Verifie qu'un evenement complet et valide est accepte."""
    valid_event = {
        "event_id": "evt_101_202_1",
        "route_id": "1",
        "stop_id": "202",
        "trip_id": "101",
        "scheduled_arrival_civil": "08:15:00",
    }
    assert validate_event_payload(valid_event) is True


def test_validate_event_payload_missing_required_fields():
    """Verifie le rejet d'un payload auquel il manque des champs obligatoires."""
    invalid_event_missing_stop = {
        "event_id": "evt_101_202_1",
        "route_id": "1",
        # stop_id manquant
        "trip_id": "101",
    }
    assert validate_event_payload(invalid_event_missing_stop) is False

    invalid_event_empty_id = {
        "event_id": "",  # Vide
        "route_id": "1",
        "stop_id": "202",
        "trip_id": "101",
    }
    assert validate_event_payload(invalid_event_empty_id) is False


def test_validate_event_payload_non_dict():
    """Verifie qu'un type de donnee non-dictionnaire est rejete proprement."""
    assert validate_event_payload("ceci n'est pas un json") is False
    assert validate_event_payload(None) is False
    assert validate_event_payload([1, 2, 3]) is False
