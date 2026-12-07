# Rapport de Qualité des Données — GTFS Vitalis

## 1. Intégrité Référentielle
- Trajets orphelins (sans ligne dans `routes.txt`) : **0**
- Passages orphelins de trajet (sans voyage dans `trips.txt`) : **0**
- Passages orphelins d'arrêt (sans station dans `stops.txt`) : **0**

## 2. Validité des Coordonnées Géographiques
- Arrêts avec coordonnées invalides ou manquantes : **0**
- Zone couverte : Latitude [46.3130° ; 46.7489°] | Longitude [-0.0129° ; 0.7532°]
- Cohérence géographique : **100 % conforme** à l'agglomération de Poitiers.

## 3. Audit des Horaires et Gestion du Changement de Jour
- Total des horaires analysés : **116,339**
- Horaires corrompus / non parsables : **0**
- Horaires de nuit dépassant minuit (>= 24:00:00) : **713** (0.61%)

### Exemples d'horaires normalisés avec succès :
- `24:01:00` -> `00:01:00` (+1j)
- `24:50:00` -> `00:50:00` (+1j)
- `24:55:57` -> `00:55:57` (+1j)
- `24:56:43` -> `00:56:43` (+1j)
- `24:58:00` -> `00:58:00` (+1j)

## 4. Verdict pour le Pipeline de Streaming Kafka
✅ **Données certifiées prêtes pour la transformation et la publication Kafka.**
- Aucune clé orpheline.
- Schéma 100 % intègre.
- La fonction `normalize_gtfs_time()` convertit avec succès tous les horaires sans perte ni rejet intempestif.

---
*Rapport généré automatiquement par `src/validate_gtfs.py`.*