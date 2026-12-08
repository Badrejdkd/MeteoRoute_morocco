# Indicateurs routiers et vigilance — préparation R3

**État : run réel `r3road_20261207_01` publié et relu indépendamment.** Les
sources et chemins sont précisés dans le contrat R4.

`road_vigilance_periods` prend un run de vigilance historique, le fait météo et
un pont zone-route, ainsi qu'un snapshot et un rayon explicitement choisis. Il
produit deux DataFrames (zone et période globale) avec deux types de périodes
UTC : jour et mois. Ne pas sommer les deux niveaux.

La zone est sous vigilance pour une période si une décision horaire au moins a
`predicted_class = 1`. Pour chaque zone/période : `decision_hours`,
`vigilance_hours`, `road_segments_in_buffer` et `exposed_segments` (nombre de
segments du buffer lorsque la zone est signalée, zéro sinon). Les observations
météorologiques associées sont mesurées **aux heures de décision signalées** :
`precip_sum_vigilance_mm`, `max_gust_vigilance_kmh` et leurs nombres de mesures
valides. Un cumul nul ne doit pas être confondu avec des données manquantes ;
un cumul sans mesure valide reste NULL.

Pour une période globale : nombre de zones signalées, de zone-heures de
vigilance, nombre de segments distincts dans tous les buffers et nombre distinct
de segments présents dans au moins une zone signalée. La somme de précipitations
est une somme de mesures sur les zone-heures, pas une hauteur régionale.
Une même route associée à plusieurs zones ne compte qu'une fois au total ; les
routes sont jointes après agrégation horaire par zone et période.

Les sorties portent `vigilance_run_id`, `snapshot_sha256` et
`buffer_radius_km`. Le lanceur préparatoire `publish_road_vigilance.py` ajoute
un `run_id` neuf, vérifie les clés `(run_id, period_type, period_start, zone_id)`
et `(run_id, period_type, period_start)`, refuse un préfixe déjà utilisé et
compare les lignes relues avant d'écrire un manifeste Delta complet. Les deux
écritures et le manifeste ne forment
pas une transaction unique ; un run incomplet doit rester invisible pour R4.

Schéma Delta observé pour `zone` : `period_type`, `zone_id`,
`vigilance_run_id`, `snapshot_sha256`, `weather_kpi_run_id`, `run_id` sont
`string` ; `period_start` est `date` ; `buffer_radius_km`,
`precip_sum_vigilance_mm`, `max_gust_vigilance_kmh`,
`weather_precip_sum_mm`, `weather_max_gust_kmh` sont `double` ;
`decision_hours`, `vigilance_hours`, `valid_precip_vigilance_hours`,
`valid_gust_vigilance_hours`, `road_segments_in_buffer`, `exposed_segments`,
`weather_observed_hours` et `weather_intense_hours` sont `bigint`.

Pour `period`, les chaînes, date et rayon sont identiques (sans `zone_id`) ;
`zones_in_vigilance`, `zone_vigilance_hours`, `exposed_segments_distinct` et
`road_segments_distinct` sont `bigint` ; `precip_sum_vigilance_zone_mm` et
`max_gust_vigilance_kmh` sont `double`. Le manifeste contient également
`status`, `bridge_delta_version`, `weather_provenance`, les deux effectifs et
`published_at_utc`.

Un snapshot OSM unique appliqué aux années historiques décrit un réseau à la
date du snapshot ; il ne prouve pas que tous ces tronçons existaient pendant
les périodes météo passées. La vigilance est une simulation historique, sans
preuve de disponibilité en temps réel. Ni le pont ni l'exposition potentielle
ne renseignent une fermeture routière, un accident ou un danger réellement
observé. La météo n'est pas une mesure à chaque point du tronçon.
