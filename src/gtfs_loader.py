"""Module de téléchargement, extraction et profilage des données GTFS.

Ce script permet d'acquérir les données ouvertes GTFS (par défaut Réseau Vitalis - Grand Poitiers),
d'extraire les fichiers textes et de générer un rapport de profilage statistique
conformément aux spécifications de la Phase 1 du projet.
"""

import os
import sys
import zipfile
import argparse
from pathlib import Path
from typing import Dict, Any

# Assurer que la racine du projet est dans sys.path (permet d'exécuter depuis la racine ou depuis src/)
ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import requests
import pandas as pd

# Importer la configuration globale du projet
from src.config import (
    RAW_DATA_DIR,
    EXTRACTED_DATA_DIR,
    REPORTS_DIR,
)

# URL officielle et stable du GTFS statique pour le réseau Vitalis (Grand Poitiers)
# Source : transport.data.gouv.fr (Resource ID: 82146378-f019-4048-aa16-7328081b0369)
DEFAULT_GTFS_URL = (
    "https://www.data.gouv.fr/api/1/datasets/r/82146378-f019-4048-aa16-7328081b0369"
)


def resolve_gtfs_download_url() -> str:
    """Retourne l'URL de téléchargement direct vérifiée du GTFS Vitalis."""
    return DEFAULT_GTFS_URL


def download_gtfs(url: str, output_path: Path) -> Path:
    """Télécharge l'archive GTFS via streaming par morceaux (chunks de 8 Ko)."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    print(f"[*] Téléchargement du GTFS depuis : {url}")
    
    headers = {"User-Agent": "Transport-Pipeline/1.0"}
    response = requests.get(url, stream=True, headers=headers, timeout=30)
    response.raise_for_status()

    total_size = int(response.headers.get("content-length", 0))
    downloaded = 0

    with open(output_path, "wb") as f:
        for chunk in response.iter_content(chunk_size=8192):
            if chunk:
                f.write(chunk)
                downloaded += len(chunk)
                if total_size > 0:
                    pct = (downloaded / total_size) * 100
                    print(f"\rProgression : {pct:.1f}% ({downloaded // 1024} Ko)", end="")

    print(f"\n[+] Téléchargement terminé avec succès : {output_path} ({output_path.stat().st_size // 1024} Ko)")
    return output_path


def extract_gtfs(zip_path: Path, extract_to: Path) -> None:
    """Extrait l'archive ZIP dans le dossier cible."""
    extract_to.mkdir(parents=True, exist_ok=True)
    print(f"[*] Extraction de {zip_path.name} vers {extract_to}...")
    
    with zipfile.ZipFile(zip_path, "r") as archive:
        archive.extractall(extract_to)
        
    extracted_files = list(extract_to.glob("*.txt"))
    print(f"[+] {len(extracted_files)} fichiers GTFS extraits :")
    for f in extracted_files:
        size_kb = f.stat().st_size / 1024
        print(f"    - {f.name} ({size_kb:.1f} Ko)")


def load_gtfs_tables(extracted_dir: Path) -> Dict[str, pd.DataFrame]:
    """Charge les tables GTFS clés en forçant les identifiants en chaînes de caractères (str)."""
    # Dictionnaire des types forcés pour éviter la conversion int non désirée
    id_dtypes = {
        "routes.txt": {"route_id": str, "agency_id": str, "route_type": str},
        "trips.txt": {"trip_id": str, "route_id": str, "service_id": str, "shape_id": str},
        "stops.txt": {"stop_id": str, "stop_code": str, "location_type": str, "parent_station": str},
        "stop_times.txt": {"trip_id": str, "stop_id": str, "stop_sequence": int},
        "calendar.txt": {"service_id": str},
    }

    tables: Dict[str, pd.DataFrame] = {}
    required_files = ["routes.txt", "trips.txt", "stops.txt", "stop_times.txt"]

    for filename in required_files:
        filepath = extracted_dir / filename
        if not filepath.exists():
            print(f"[!] Fichier manquant : {filename}")
            continue

        dtypes = id_dtypes.get(filename, {})
        print(f"[*] Chargement de {filename}...")
        df = pd.read_csv(filepath, dtype=dtypes, low_memory=False)
        tables[filename.replace(".txt", "")] = df

    # Tables optionnelles utiles
    for optional_file in ["agency.txt", "calendar.txt", "calendar_dates.txt"]:
        opt_path = extracted_dir / optional_file
        if opt_path.exists():
            dtypes = id_dtypes.get(optional_file, {})
            tables[optional_file.replace(".txt", "")] = pd.read_csv(
                opt_path, dtype=dtypes, low_memory=False
            )

    return tables


def profile_gtfs(tables: Dict[str, pd.DataFrame], output_report: Path) -> None:
    """Génère le rapport statistique d'exploration Markdown (Livrable Phase 1)."""
    output_report.parent.mkdir(parents=True, exist_ok=True)
    print(f"[*] Génération du rapport de profilage dans {output_report}...")

    routes_df = tables.get("routes", pd.DataFrame())
    trips_df = tables.get("trips", pd.DataFrame())
    stops_df = tables.get("stops", pd.DataFrame())
    stop_times_df = tables.get("stop_times", pd.DataFrame())
    agency_df = tables.get("agency", pd.DataFrame())

    agency_name = agency_df["agency_name"].iloc[0] if not agency_df.empty and "agency_name" in agency_df.columns else "Inconnu"

    # Vérification des heures > 24h dans stop_times
    over_24h_count = 0
    if not stop_times_df.empty and "arrival_time" in stop_times_df.columns:
        over_24h_series = stop_times_df["arrival_time"].astype(str).str.strip()
        over_24h_count = int(over_24h_series.str.slice(0, 2).apply(lambda h: int(h) if h.isdigit() and int(h) >= 24 else 0).gt(0).sum())

    lines = [
        "# Rapport d'exploration GTFS — Réseau Vitalis (Grand Poitiers)",
        "",
        "## 1. Métadonnées de la source",
        f"- **Agence / Opérateur :** {agency_name}",
        f"- **Fichiers analysés :** {', '.join([k + '.txt' for k in tables.keys()])}",
        "- **Format :** GTFS statique (General Transit Feed Specification)",
        "- **Licence :** Licence Ouverte / Open Data (transport.data.gouv.fr)",
        "",
        "## 2. Synthèse volumétrique",
        "",
        "| Table | Nombre d'enregistrements | Colonnes principales |",
        "| :--- | :--- | :--- |",
        f"| `routes.txt` | {len(routes_df):,} | {', '.join(routes_df.columns[:5])} |",
        f"| `trips.txt` | {len(trips_df):,} | {', '.join(trips_df.columns[:5])} |",
        f"| `stops.txt` | {len(stops_df):,} | {', '.join(stops_df.columns[:5])} |",
        f"| `stop_times.txt` | {len(stop_times_df):,} | {', '.join(stop_times_df.columns[:5])} |",
        "",
        "## 3. Analyse de qualité et points d'attention",
        "",
        f"- **Total des passages prévus :** {len(stop_times_df):,} passages.",
        f"- **Arrêts physiques uniques :** {len(stops_df):,} arrêts.",
        f"- **Lignes de transport :** {len(routes_df):,} lignes.",
        f"- **Nombre de trajets planifiés :** {len(trips_df):,} trajets.",
        f"- **Horaires dépassant minuit (>= 24:00:00) :** {over_24h_count} passages détectés.",
        "",
        "### Intégrité des clés",
        "- **Unicité des arrêts (`stop_id`) :** " + ("OK (unique)" if stops_df["stop_id"].is_unique else "DOUBLONS DÉTECTÉS !"),
        "- **Unicité des lignes (`route_id`) :** " + ("OK (unique)" if routes_df["route_id"].is_unique else "DOUBLONS DÉTECTÉS !"),
        "- **Unicité des trajets (`trip_id`) :** " + ("OK (unique)" if trips_df["trip_id"].is_unique else "DOUBLONS DÉTECTÉS !"),
        "",
        "### Valeurs manquantes (NaN)",
    ]

    for name, df in tables.items():
        nulls = df.isnull().sum()
        null_cols = nulls[nulls > 0]
        if not null_cols.empty:
            cols_info = ", ".join([f"`{col}` ({count})" for col, count in null_cols.items()])
            lines.append(f"- **`{name}`** : {cols_info}")
        else:
            lines.append(f"- **`{name}`** : Aucune valeur manquante sur les colonnes clés.")

    lines.extend([
        "",
        "---",
        "*Rapport généré automatiquement par `src/gtfs_loader.py`.*",
    ])

    report_content = "\n".join(lines)
    with open(output_report, "w", encoding="utf-8") as f:
        f.write(report_content)

    print(f"[+] Rapport enregistré avec succès dans {output_report}")


def main():
    parser = argparse.ArgumentParser(description="Téléchargement et exploration GTFS.")
    parser.add_argument("--url", type=str, default=None, help="URL de téléchargement direct de l'archive GTFS.")
    parser.add_argument("--skip-download", action="store_true", help="Passer le téléchargement si le zip existe déjà.")
    args = parser.parse_args()

    zip_path = RAW_DATA_DIR / "gtfs_vitalis.zip"
    report_path = REPORTS_DIR / "gtfs_profile.md"

    # Étape 1 : Téléchargement
    if not args.skip_download or not zip_path.exists():
        target_url = args.url if args.url else resolve_gtfs_download_url()
        download_gtfs(target_url, zip_path)
    else:
        print(f"[*] Utilisation de l'archive existante : {zip_path}")

    # Étape 2 : Extraction
    extract_gtfs(zip_path, EXTRACTED_DATA_DIR)

    # Étape 3 : Chargement
    tables = load_gtfs_tables(EXTRACTED_DATA_DIR)

    # Étape 4 : Profilage et génération du rapport
    profile_gtfs(tables, report_path)


if __name__ == "__main__":
    main()
