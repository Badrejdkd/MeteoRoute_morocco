# Transfert R3 vers R4 : routes et exposition historique

Cette archive complète l'archive météo R3 précédente ; elle ne la remplace pas.
Elle contient les tables Delta `silver/osm_roads`, `silver/zone_buffers`,
`gold/bridge_zone_road` et les tables `zone`, `period`, `manifest` du run
`gold/kpi_vigilance_road/r3road_20261207_01`, avec leurs `_delta_log`. Chaque
table est en version Delta 0. `SHA256SUMS` liste leurs empreintes ;
`export_inventory.json` liste les effectifs et tailles.

## Restauration isolée

Décompresser dans `artifacts/r4_handoff_osm_r3_20261207/` de ton dépôt
MeteoRoute. Utiliser un MinIO déjà configuré pour R4 avec un bucket existant,
et choisir un préfixe neuf. La commande suivante place les sous-dossiers
`silver/` et `gold/` sous ce préfixe, dans un seul bucket, sans toucher aux
tables de production. Elle exige boto3 et les identifiants de R4 dans
l'environnement du conteneur ; aucun secret n'est fourni dans cette archive.

```powershell
docker compose --profile tools run --rm --no-deps -T ingestion python3 /opt/meteoroute/artifacts/r4_handoff_osm_r3_20261207/restore.py --endpoint http://minio:9000 --bucket gold --prefix r4-osm-r3-20261207
```

Le script vérifie les SHA-256, refuse un préfixe déjà occupé, crée chaque objet
avec une condition d'absence et le relit. Si la copie échoue, conserver les
objets partiels et utiliser un autre préfixe pour un nouvel essai. La
restauration dans l'environnement propre de R4 reste à exécuter et vérifier.

## Lecture Spark

Configurer Spark 3.5.5, Delta 3.3.2, S3A et le fuseau UTC :

```python
spark.conf.set('spark.sql.session.timeZone', 'UTC')
base = 's3a://gold/r4-osm-r3-20261207/'
road = base + 'gold/kpi_vigilance_road/r3road_20261207_01/'
for name, path in {
    'road_zone': road + 'zone', 'road_period': road + 'period',
    'road_manifest': road + 'manifest',
    'bridge_zone_road': base + 'gold/bridge_zone_road',
    'osm_roads': base + 'silver/osm_roads',
    'zone_buffers': base + 'silver/zone_buffers',
}.items():
    spark.read.format('delta').load(path).createOrReplaceTempView(name)
```

```sql
SELECT p.period_start, p.zones_in_vigilance, p.road_segments_distinct,
       p.exposed_segments_distinct, p.max_gust_vigilance_kmh
FROM road_period p JOIN road_manifest m ON p.run_id = m.run_id
WHERE m.status = 'complete' AND p.run_id = 'r3road_20261207_01'
  AND p.period_type = 'month'
  AND p.snapshot_sha256 = '777722012b9abff644530ad94ed1c8235153785a6e4804b2ffc0757dfe601518'
  AND p.buffer_radius_km = 10.0
ORDER BY p.period_start;

SELECT z.zone_id, z.period_start, z.vigilance_hours, z.road_segments_in_buffer,
       z.exposed_segments, z.weather_intense_hours
FROM road_zone z JOIN road_manifest m ON z.run_id = m.run_id
WHERE m.status = 'complete' AND z.run_id = 'r3road_20261207_01'
  AND z.period_type = 'day' AND z.buffer_radius_km = 10.0
  AND z.snapshot_sha256 = '777722012b9abff644530ad94ed1c8235153785a6e4804b2ffc0757dfe601518';
```

Le grain est `(run_id, period_type, period_start, zone_id)` pour `road_zone`
et `(run_id, period_type, period_start)` pour `road_period`. Le pont utilise
`(zone_id, road_segment_id, snapshot_sha256, buffer_radius_km)` et son champ
`intersection_wkb` est en EPSG:4326. Pour un total interzones, compter les
`road_segment_id` distincts ; ne jamais multiplier les KPI météo par le nombre
de tronçons, ni sommer jours et mois. Le run de vigilance est
`r37d7_20261207_full_01`, seuil 0,3 ; le run KPI météo est
`f1d652375c584ee7ad2d0c4c1037cae9`.

La vigilance est une simulation historique, pas une prévision opérationnelle.
Une exposition potentielle n'établit ni danger réel, ni accident, ni fermeture.
Le snapshot OSM du 30 novembre 2026 est appliqué rétrospectivement à 2025 : il
ne prouve pas que chaque route existait alors. Mentionner © OpenStreetMap
contributors, ODbL et Geofabrik ; le buffer de 10 km est une hypothèse spatiale.
