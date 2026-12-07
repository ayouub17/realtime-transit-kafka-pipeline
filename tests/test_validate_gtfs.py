"""Tests unitaires pour la validation GTFS et la normalisation des horaires."""

import pytest
import pandas as pd
from src.validate_gtfs import (
    normalize_gtfs_time,
    validate_coordinates,
    validate_referential_integrity,
)


def test_normalize_gtfs_time_standard():
    """Vérifie la conversion d'un horaire civil ordinaire."""
    res = normalize_gtfs_time("08:15:30")
    assert res["is_valid"] is True
    assert res["civil_time"] == "08:15:30"
    assert res["total_seconds"] == 8 * 3600 + 15 * 60 + 30
    assert res["day_offset"] == 0


def test_normalize_gtfs_time_past_midnight():
    """Vérifie le traitement d'un horaire de nuit supérieur à 24:00:00."""
    res = normalize_gtfs_time("25:10:00")
    assert res["is_valid"] is True
    assert res["civil_time"] == "01:10:00"
    assert res["day_offset"] == 1
    assert res["total_seconds"] == 25 * 3600 + 10 * 60


def test_normalize_gtfs_time_invalid_format():
    """Vérifie le comportement face à des entrées corrompues."""
    res = normalize_gtfs_time("heure_invalide")
    assert res["is_valid"] is False
    assert res["civil_time"] is None


def test_validate_coordinates():
    """Vérifie le filtrage des coordonnées aberrantes."""
    stops_df = pd.DataFrame({
        "stop_id": ["S1", "S2", "S3"],
        "stop_lat": [46.58, 120.0, None],  # 120.0 est hors de [-90, 90]
        "stop_lon": [0.34, 0.35, 0.36]
    })
    res = validate_coordinates(stops_df)
    assert res["invalid_coords"] == 2  # Le None et le 120.0


def test_validate_referential_integrity():
    """Vérifie la détection des orphelins entre les tables."""
    routes_df = pd.DataFrame({"route_id": ["R1"]})
    trips_df = pd.DataFrame({"trip_id": ["T1", "T2"], "route_id": ["R1", "R_INCONNUE"]})
    stops_df = pd.DataFrame({"stop_id": ["S1"]})
    stop_times_df = pd.DataFrame({
        "trip_id": ["T1", "T_INCONNU"],
        "stop_id": ["S1", "S_INCONNU"],
    })

    tables = {
        "routes": routes_df,
        "trips": trips_df,
        "stops": stops_df,
        "stop_times": stop_times_df,
    }

    res = validate_referential_integrity(tables)
    assert res["orphan_trips_count"] == 1  # T2 a une route inconnue
    assert res["orphan_stop_times_trips_count"] == 1  # T_INCONNU
    assert res["orphan_stop_times_stops_count"] == 1  # S_INCONNU
