-- ==============================================================================
-- 02_analytics.sql : Requetes analytiques pour le transport public
-- ==============================================================================

-- 1. Volume global et couverture du reseau
SELECT 
    COUNT(*) AS total_passages,
    COUNT(DISTINCT route_id) AS total_lignes_actives,
    COUNT(DISTINCT trip_id) AS total_trajets,
    COUNT(DISTINCT stop_id) AS total_arrets_desservis
FROM transport_events;

-- 2. Top 10 des lignes les plus frequentees (en nombre de passages planifies)
SELECT 
    route_short_name,
    route_long_name,
    COUNT(*) AS nb_passages,
    COUNT(DISTINCT trip_id) AS nb_trajets,
    COUNT(DISTINCT stop_id) AS nb_arrets
FROM transport_events
GROUP BY route_short_name, route_long_name
ORDER BY nb_passages DESC
LIMIT 10;

-- 3. Distribution horaire (Heures de pointe vs Heures creuses)
SELECT 
    EXTRACT(HOUR FROM scheduled_arrival_civil) AS heure_passage,
    COUNT(*) AS nb_passages,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS pourcentage_journalier
FROM transport_events
WHERE scheduled_arrival_civil IS NOT NULL
GROUP BY heure_passage
ORDER BY heure_passage ASC;

-- 4. Top 10 des poles de correspondance (Arrets desservis par le plus de lignes distinctes)
SELECT 
    stop_name,
    latitude,
    longitude,
    COUNT(DISTINCT route_id) AS nb_lignes_differentes,
    COUNT(*) AS nb_passages_total
FROM transport_events
GROUP BY stop_name, latitude, longitude
ORDER BY nb_lignes_differentes DESC, nb_passages_total DESC
LIMIT 10;

-- 5. Statistiques sur les passages nocturnes (horaires depassant 24:00:00)
SELECT 
    day_offset,
    COUNT(*) AS nb_passages,
    ROUND(COUNT(*) * 100.0 / (SELECT COUNT(*) FROM transport_events), 2) AS pourcentage
FROM transport_events
GROUP BY day_offset
ORDER BY day_offset ASC;

-- 6. Suivi des rejets et de la qualite de streaming (Dead Letter Queue)
SELECT 
    error_reason,
    COUNT(*) AS nb_erreurs,
    MIN(received_at) AS premiere_erreur,
    MAX(received_at) AS derniere_erreur
FROM dead_letter_events
GROUP BY error_reason;
