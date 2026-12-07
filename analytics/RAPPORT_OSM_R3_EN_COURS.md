# Intégration OSM R3 — état partiel au 7 décembre 2026

Le snapshot 26 novembre décrit par R2 n'était pas disponible localement ; son
URL GeoPackage datée testée a répondu HTTP 404. L'extrait public choisi est
`https://download.geofabrik.de/africa/morocco-261130-free.gpkg.zip`, snapshot
daté du **30 novembre 2026**. Le téléchargement a suivi une redirection vers
`http://download.geofabrik.de/africa/morocco/morocco-261130-free.gpkg.zip` :
la connexion finale n'était donc pas chiffrée. Une seconde lecture complète
depuis l'URL directe HTTPS `https://download.geofabrik.de/africa/morocco/morocco-261130-free.gpkg.zip`
a confirmé les mêmes 508 587 887 octets et la même empreinte SHA-256. Aucun
hash officiel signé indépendant du GeoPackage n'a été obtenu :
`777722012b9abff644530ad94ed1c8235153785a6e4804b2ffc0757dfe601518`.

L'archive de 508 587 887 octets est conservée sous
`artifacts/osm_r3_20261207/`. La landing MinIO est
`s3a://bronze/landing/osm/snapshot_date=2026-11-30/sha256=777722012b9a/`.
Son manifeste indique 879 719 tronçons bruts, CRS source OGC:CRS84 et couche
`gis_osm_roads_free`. Le Parquet local contient le même nombre de lignes ; les
100 premières lignes égalent la lecture R1 `pyogrio.read_arrow`. L'extraction
par lots est implémentée séparément dans `tests/integration/osm_stream_landing.py`
et réutilise l'orchestration de publication R1, sans modifier le code R1.

La table `s3a://bronze/osm_roads_raw` est créée, version Delta 0. Une relecture
Spark indépendante a confirmé 879 719 lignes, toutes associées au snapshot et
au CRS source ci-dessus. La création Bronze avec 1 Gio de driver a réussi en
66,9 secondes. Les 879 719 sont des segments bruts, avant filtres qualité et
sélection des classes routières Silver.

`s3a://silver/zone_buffers` a été créé avec le script R2, version Delta 0 :
15 zones, rayon 10 km, géométries EPSG:4326, aucune géométrie invalide lors
d'une relecture indépendante. Méthode R2 : AEQD locale puis reprojection. Le
rayon est une hypothèse et non une résolution météorologique officielle.

`s3a://silver/osm_roads` a été créé et relu indépendamment à la version Delta 0 :
428 580 lignes et identifiants de segment distincts, qualité valide et
EPSG:4326. Les 451 139 tronçons exclus sont hors des classes R2. La validation
R2 a retenu 428 580 géométries valides, aucun doublon ni rejet, et les 50
attentes Great Expectations ont réussi. Ce nombre diffère du README R2 car le
snapshot du 30 novembre diffère de celui du 26 novembre.

`s3a://gold/bridge_zone_road` a été créé en version Delta 0 avec le script R2 :
139 230 associations, 15 zones et 139 230 segments distincts. Le contrôle
indépendant `check_r37c_r2_readonly.py` a réussi, notamment les vérifications
de clés, d'orphelins et de cohérence snapshot/rayon. Les traitements ont été
exécutés séquentiellement avec un plafond de mémoire sur leurs conteneurs ; les
limites recommandées par R2 restent préférables quand les ressources le permettent.

Le run `r3road_20261207_01` est publié sous
`s3a://gold/kpi_vigilance_road/r3road_20261207_01/` : `zone` contient 5 655
lignes, `period` 377 lignes et `manifest` une ligne `complete`. La relecture
indépendante a vérifié clés, provenance, KPI météo et totaux par zone. Le rejeu
avec le même identifiant a été refusé sans écriture, ce qui évite les doublons.
En janvier 2025 : 14 zones signalées, 486 zone-heures de vigilance et 122 719
segments distincts potentiellement exposés sur 139 230. La précipitation aux
heures signalées totalise 173,8 zone-mm et la rafale maximale est 74,5 km/h.
Ces indicateurs ne décrivent pas des fermetures routières. Les grains et
formules sont documentés dans `ROAD_VIGILANCE_SPEC.md` ; trois tests Spark
synthétiques et un test de validation des chemins de publication ont réussi.

Pour reproduire ces traitements uniquement sur des destinations neuves et avec
des ressources suffisantes :

```powershell
docker compose --profile tools run --rm --no-deps -T ingestion /opt/spark/bin/spark-submit --master "local[2]" --driver-memory 4g --conf spark.sql.shuffle.partitions=32 --conf spark.memory.storageFraction=0.2 processing/batch/osm_roads_to_silver.py
docker compose --profile tools run --rm --no-deps -T ingestion /opt/spark/bin/spark-submit --master "local[2]" --driver-memory 4g --conf spark.sql.shuffle.partitions=32 --conf spark.memory.storageFraction=0.2 spatial/build_bridge_zone_road.py --radius-km 10
```

Les traitements peuvent créer des rapports et quarantaines dans MinIO en plus
des tables. Après chaque étape : contrôler les données réellement écrites, le
snapshot et les clés, puis relire depuis un autre processus. Ne pas lancer
`build_kpis.py` sans considérer qu'il écrit aussi de nouveaux runs KPI météo.
Le snapshot 2026 n'est pas un historique
du réseau de 2021 à 2025 ; ne pas interpréter l'exposition comme une fermeture.
