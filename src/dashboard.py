"""Dashboard interactif de surveillance et d'analyse en temps reel.

Application Streamlit (Phase 8) connectee a PostgreSQL pour restituer
les metriques cles, la cartographie des arrets et la distribution du trafic.
"""

import sys
from pathlib import Path
import pandas as pd
import streamlit as st

# Assurer l'acces aux modules du projet
ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from src.db import get_db_connection


# Configuration de la page Streamlit
st.set_page_config(
    page_title="Real-Time Transport Analytics | Poitiers",
    page_icon="🚌",
    layout="wide",
    initial_sidebar_state="expanded",
)

# Style CSS personnalise pour un rendu moderne et elegant
st.markdown("""
<style>
    .main { background-color: #0e1117; }
    .metric-card {
        background: linear-gradient(135deg, #1e222d 0%, #262c3a 100%);
        border: 1px solid #30363d;
        border-radius: 10px;
        padding: 16px 20px;
        color: #e6edf3;
        box-shadow: 0 4px 6px rgba(0,0,0,0.3);
    }
    .metric-value { font-size: 2rem; font-weight: 700; color: #58a6ff; }
    .metric-label { font-size: 0.9rem; color: #8b949e; text-transform: uppercase; letter-spacing: 0.05em; }
    .section-title { font-size: 1.3rem; font-weight: 600; margin-top: 1.5rem; margin-bottom: 0.8rem; color: #f0f6fc; }
</style>
""", unsafe_allow_html=True)


@st.cache_data(ttl=5)
def load_global_kpis():
    """Charge les indicateurs cles de performance."""
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT 
                    COUNT(*) AS total_passages,
                    COUNT(DISTINCT route_id) AS total_routes,
                    COUNT(DISTINCT stop_id) AS total_stops,
                    COUNT(DISTINCT trip_id) AS total_trips,
                    COALESCE(SUM(CASE WHEN day_offset > 0 THEN 1 ELSE 0 END), 0) AS night_passages
                FROM transport_events;
            """)
            row = cur.fetchone()
            return {
                "passages": row[0],
                "routes": row[1],
                "stops": row[2],
                "trips": row[3],
                "night_passages": row[4],
            }


@st.cache_data(ttl=5)
def load_hourly_distribution():
    """Charge la repartition horaire des passages."""
    query = """
        SELECT 
            EXTRACT(HOUR FROM scheduled_arrival_civil)::INTEGER AS heure,
            COUNT(*) AS total_passages
        FROM transport_events
        WHERE scheduled_arrival_civil IS NOT NULL
        GROUP BY heure
        ORDER BY heure;
    """
    with get_db_connection() as conn:
        return pd.read_sql(query, conn)


@st.cache_data(ttl=5)
def load_top_routes():
    """Charge les lignes les plus frequentees."""
    query = """
        SELECT 
            route_short_name AS "Ligne",
            route_long_name AS "Itineraire",
            COUNT(*) AS "Passages",
            COUNT(DISTINCT trip_id) AS "Trajets",
            COUNT(DISTINCT stop_id) AS "Arrets desservis"
        FROM transport_events
        GROUP BY route_short_name, route_long_name
        ORDER BY "Passages" DESC
        LIMIT 10;
    """
    with get_db_connection() as conn:
        return pd.read_sql(query, conn)


@st.cache_data(ttl=5)
def load_stops_locations():
    """Charge les coordonnees GPS des arrets pour la cartographie."""
    query = """
        SELECT 
            stop_id,
            stop_name,
            latitude AS lat,
            longitude AS lon,
            COUNT(*) AS passages_count
        FROM transport_events
        WHERE latitude IS NOT NULL AND longitude IS NOT NULL
        GROUP BY stop_id, stop_name, latitude, longitude
        ORDER BY passages_count DESC;
    """
    with get_db_connection() as conn:
        return pd.read_sql(query, conn)


@st.cache_data(ttl=5)
def load_recent_events(limit: int = 20):
    """Charge les derniers evenements inseres."""
    query = f"""
        SELECT 
            event_id AS "ID",
            route_short_name AS "Ligne",
            stop_name AS "Arret",
            stop_sequence AS "Seq",
            scheduled_arrival_civil AS "Arrivee",
            trip_headsign AS "Direction",
            inserted_at AS "Ingere a"
        FROM transport_events
        ORDER BY inserted_at DESC, event_id DESC
        LIMIT {limit};
    """
    with get_db_connection() as conn:
        return pd.read_sql(query, conn)


# ==============================================================================
# Interface Utilisateur Streamlit
# ==============================================================================

# Barre laterale
st.sidebar.title("🚌 Transport Analytics")
st.sidebar.markdown("**Pipeline Temps Reel (Kafka + PostgreSQL)**")
st.sidebar.markdown("Source : *GTFS Statique Vitalis (Grand Poitiers)*")
st.sidebar.divider()

if st.sidebar.button("🔄 Actualiser les donnees"):
    st.cache_data.clear()
    st.rerun()

st.sidebar.info("""
**Architecture :**
- **Kafka Broker :** 127.0.0.1:29092
- **Topic :** `transport-events`
- **PostgreSQL :** 127.0.0.1:5433
- **Idempotence :** Active (`ON CONFLICT DO NOTHING`)
""")

# En-tete
st.title("🚏 Supervision du Reseau de Transport en Temps Reel")
st.caption("Plateforme analytique de flux de donnees GTFS traites via Apache Kafka et stockes dans PostgreSQL.")

# 1. Cartes de metriques globales
kpis = load_global_kpis()

col1, col2, col3, col4, col5 = st.columns(5)
with col1:
    st.markdown(f"""
    <div class="metric-card">
        <div class="metric-label">Passages Enregistres</div>
        <div class="metric-value">{kpis['passages']:,}</div>
    </div>
    """, unsafe_allow_html=True)
with col2:
    st.markdown(f"""
    <div class="metric-card">
        <div class="metric-label">Lignes Actives</div>
        <div class="metric-value">{kpis['routes']}</div>
    </div>
    """, unsafe_allow_html=True)
with col3:
    st.markdown(f"""
    <div class="metric-card">
        <div class="metric-label">Arrets Desservis</div>
        <div class="metric-value">{kpis['stops']:,}</div>
    </div>
    """, unsafe_allow_html=True)
with col4:
    st.markdown(f"""
    <div class="metric-card">
        <div class="metric-label">Trajets Planifies</div>
        <div class="metric-value">{kpis['trips']:,}</div>
    </div>
    """, unsafe_allow_html=True)
with col5:
    st.markdown(f"""
    <div class="metric-card">
        <div class="metric-label">Horaires Nuit (>=24h)</div>
        <div class="metric-value">{kpis['night_passages']}</div>
    </div>
    """, unsafe_allow_html=True)

st.divider()

# Onglets principaux
tab_overview, tab_map, tab_routes, tab_stream = st.tabs([
    "📊 Analyse du Trafic",
    "🗺️ Cartographie du Reseau",
    "🚍 Top Lignes",
    "⚡ Flux en Direct (Derniers Ingeres)",
])

# Onglet 1 : Graphique de distribution horaire
with tab_overview:
    st.subheader("Distribution horaire des passages (Profil journalier)")
    hourly_df = load_hourly_distribution()
    if not hourly_df.empty:
        hourly_df.set_index("heure", inplace=True)
        st.bar_chart(hourly_df["total_passages"], color="#3182ce")
        st.caption("Visualisation des heures de pointe et creuses calculees a partir des horaires civils normalises.")
    else:
        st.info("Aucun passage a afficher pour le moment.")

# Onglet 2 : Cartographie
with tab_map:
    st.subheader("Implantation geographique des arrets de transport")
    stops_df = load_stops_locations()
    if not stops_df.empty:
        st.map(stops_df[["lat", "lon"]], zoom=12)
        st.caption(f"{len(stops_df)} arrets physiques géolocalisés sur l'agglomération de Poitiers.")
        
        with st.expander("Consulter la liste détaillée des arrêts"):
            st.dataframe(stops_df[["stop_name", "passages_count", "lat", "lon"]], use_container_width=True)
    else:
        st.warning("Aucune coordonnee GPS disponible.")

# Onglet 3 : Lignes
with tab_routes:
    st.subheader("Top des lignes les plus denses du reseau")
    routes_df = load_top_routes()
    if not routes_df.empty:
        st.dataframe(routes_df, use_container_width=True)
    else:
        st.info("Aucune ligne enregistree.")

# Onglet 4 : Flux en direct
with tab_stream:
    st.subheader("Derniers passages ingeres depuis Kafka")
    recent_df = load_recent_events(limit=25)
    if not recent_df.empty:
        st.dataframe(recent_df, use_container_width=True)
    else:
        st.info("Aucun evenement recent.")
