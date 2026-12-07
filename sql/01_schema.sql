-- ==============================================================================
-- Schema initial pour le pipeline Real-Time Transport Analytics
-- ==============================================================================

-- 1. Table principale des passages de transport planifies (stockage des evenements Kafka)
CREATE TABLE IF NOT EXISTS transport_events (
    event_id VARCHAR(120) PRIMARY KEY,
    event_type VARCHAR(50) NOT NULL DEFAULT 'scheduled_passage',
    trip_id VARCHAR(80) NOT NULL,
    trip_headsign VARCHAR(255),
    direction_id INTEGER DEFAULT 0,
    route_id VARCHAR(80) NOT NULL,
    route_short_name VARCHAR(50),
    route_long_name VARCHAR(255),
    stop_id VARCHAR(80) NOT NULL,
    stop_name VARCHAR(255) NOT NULL,
    stop_sequence INTEGER NOT NULL,
    scheduled_arrival_raw VARCHAR(20) NOT NULL,
    scheduled_arrival_civil TIME,
    arrival_seconds INTEGER,
    day_offset INTEGER DEFAULT 0,
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    inserted_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- Index pour accelerer les filtres et agregations frequentes du dashboard
CREATE INDEX IF NOT EXISTS idx_events_route_id ON transport_events(route_id);
CREATE INDEX IF NOT EXISTS idx_events_stop_id ON transport_events(stop_id);
CREATE INDEX IF NOT EXISTS idx_events_arrival_civil ON transport_events(scheduled_arrival_civil);
CREATE INDEX IF NOT EXISTS idx_events_inserted_at ON transport_events(inserted_at);

-- 2. Table pour les evenements rejetes ou corrompus (Dead Letter Queue)
CREATE TABLE IF NOT EXISTS dead_letter_events (
    id SERIAL PRIMARY KEY,
    payload TEXT NOT NULL,
    error_reason TEXT NOT NULL,
    received_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- 3. Vue analytique : Synthese par ligne (Nombre de passages, d'arrets et amplitude horaire)
CREATE OR REPLACE VIEW view_route_summary AS
SELECT 
    route_id,
    route_short_name,
    route_long_name,
    COUNT(*) AS total_passages,
    COUNT(DISTINCT trip_id) AS total_trips,
    COUNT(DISTINCT stop_id) AS total_stops_served,
    MIN(scheduled_arrival_civil) AS first_passage,
    MAX(scheduled_arrival_civil) AS last_passage
FROM transport_events
GROUP BY route_id, route_short_name, route_long_name
ORDER BY total_passages DESC;

-- 4. Vue analytique : Top 20 des arrets les plus frequentes
CREATE OR REPLACE VIEW view_top_stops AS
SELECT 
    stop_id,
    stop_name,
    latitude,
    longitude,
    COUNT(*) AS passage_count,
    COUNT(DISTINCT route_id) AS routes_count
FROM transport_events
GROUP BY stop_id, stop_name, latitude, longitude
ORDER BY passage_count DESC;

-- 5. Vue analytique : Distribution horaire des passages (pour graphique de charge)
CREATE OR REPLACE VIEW view_hourly_distribution AS
SELECT 
    EXTRACT(HOUR FROM scheduled_arrival_civil) AS passage_hour,
    COUNT(*) AS total_passages
FROM transport_events
WHERE scheduled_arrival_civil IS NOT NULL
GROUP BY passage_hour
ORDER BY passage_hour ASC;
