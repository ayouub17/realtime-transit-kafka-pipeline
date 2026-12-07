"""Tests unitaires pour la transformation des événements GTFS."""

import pytest
import pandas as pd
from src.transform import row_to_event, build_unified_dataframe


def test_row_to_event_creation():
    """Vérifie la bonne structure et les types d'un événement unitaire."""
    row = pd.Series({
        "trip_id": "TRIP_123",
        "trip_headsign": "Campus Grand Poitiers",
        "direction_id": 1,
        "route_id": "ROUTE_A",
        "route_short_name": "1",
        "route_long_name": "Ligne 1 Principale",
        "stop_id": "STOP_456",
        "stop_name": "Gare Centrale",
        "stop_sequence": 4,
        "arrival_time": "08:30:00",
        "stop_lat": 46.5802,
        "stop_lon": 0.3404,
    })

    evt = row_to_event(row)
    assert evt["event_id"] == "evt_TRIP_123_STOP_456_4"
    assert evt["event_type"] == "scheduled_passage"
    assert evt["scheduled_arrival_civil"] == "08:30:00"
    assert evt["arrival_seconds"] == 8 * 3600 + 30 * 60
    assert evt["day_offset"] == 0
    assert evt["latitude"] == 46.5802
    assert evt["longitude"] == 0.3404


def test_row_to_event_with_midnight_hour():
    """Vérifie qu'un événement nocturne est normalisé sans plantage."""
    row = pd.Series({
        "trip_id": "TRIP_NIGHT",
        "trip_headsign": "Noctambule",
        "direction_id": 0,
        "route_id": "ROUTE_N",
        "route_short_name": "N1",
        "route_long_name": "Ligne Nuit",
        "stop_id": "STOP_NIGHT",
        "stop_name": "Place Leclerc",
        "stop_sequence": 1,
        "arrival_time": "25:15:00",
        "stop_lat": 46.581,
        "stop_lon": 0.341,
    })

    evt = row_to_event(row)
    assert evt["scheduled_arrival_raw"] == "25:15:00"
    assert evt["scheduled_arrival_civil"] == "01:15:00"
    assert evt["day_offset"] == 1
    assert evt["arrival_seconds"] == 25 * 3600 + 15 * 60
