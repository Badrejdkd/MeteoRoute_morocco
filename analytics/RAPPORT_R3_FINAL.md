# Rapport R3 — données réelles et exposition routière

État au 7 décembre 2026. Les métriques et les tables sont celles de
l'environnement MeteoRoute local ; les volumes MinIO ne sont pas inclus dans Git.

## Météo, cube et ML

- `gold/dim_zone`, `gold/dim_date`, `gold/fact_meteo_hourly` : 15 zones et
  657 360 observations historiques 2021–2025 pour le modèle `best_match`.
- `gold/kpi_meteo_period` : run `f1d652375c584ee7ad2d0c4c1037cae9`, 28 290
  lignes ; `gold/cube_meteo_monthly` : run `9f45f4341e7a41ff922299efcee8c8ac`,
  2 018 lignes. La pluie intense utilise le seuil expérimental de 10 mm/h.
- Les trois modèles MLlib ont été comparés sur validation 2024 : PR-AUC
  LogisticRegression 0,7549, RandomForest 0,6685, GBT 0,7777. Le GBT quick
  (seed 42, profondeur 2, trois itérations) a été gelé au seuil 0,3, sans
  optimisation exhaustive. Labels expérimentaux : pluie 10 mm/h ou rafales
  50 km/h sur l'horizon de trois heures.
- Test 2025 unique après gel : 131 355 lignes, PR-AUC 0,7527221219, précision
  0,6965393630, rappel 0,7082573952, F1 0,7023495065 ; TP 5 052, FP 2 201,
  TN 122 021, FN 2 081. Modèle sauvegardé à
  `s3a://gold/r37d6/staging/r37d6_20261207_01/model` ; run MLflow local
  `9793d15c59a54a299b98cba7e920c8a1`, stockage persistant hors Git.
- `gold/fact_vigilance` : run `r37d7_20261207_full_01`, 131 400 prédictions,
  15 zones ; `gold/fact_vigilance_manifest` marque ce run `complete`. Les 45
  lignes supplémentaires par rapport au test sont les trois dernières heures
  par zone : l'inférence ne nécessite pas de label futur.

## Réseau routier et exposition

Snapshot Geofabrik du 30 novembre 2026, SHA-256
`777722012b9abff644530ad94ed1c8235153785a6e4804b2ffc0757dfe601518`.
Le téléchargement initial a été redirigé en HTTP ; une lecture complète
indépendante par HTTPS a donné la même taille et le même SHA-256. Les
879 719 tronçons Bronze sont dans `bronze/osm_roads_raw` version 0 ;
`silver/osm_roads` version 0 contient 428 580 segments distincts valides.
Les 50 attentes Great Expectations ont réussi. Les 451 139 autres tronçons
sont hors des classes routières R2 sélectionnées.

`silver/zone_buffers` version 0 contient 15 buffers de rayon 10 km construits
en AEQD locale puis stockés en EPSG:4326. `gold/bridge_zone_road` version 0
contient 139 230 liens et 139 230 segments distincts. Le contrôle R2/R3 en
lecture seule a vérifié les clés, le snapshot, les zones et les références.

Run `r3road_20261207_01` : tables Delta sous
`gold/kpi_vigilance_road/r3road_20261207_01/` : `zone` (5 655 lignes),
`period` (377 lignes) et `manifest` (`complete`), versions 0. La relecture
indépendante a vérifié les clés et la cohérence avec les KPI météo. Un rejeu
du même run a été refusé avant écriture. En janvier 2025 : 14 zones avec au
moins une décision positive, 486 zone-heures de vigilance, 122 719 segments
distincts potentiellement exposés ; cumul aux heures signalées 173,8 zone-mm,
rafale maximale 74,5 km/h. Voir `ROAD_VIGILANCE_SPEC.md` pour les grains et
formules, et `machine_learning/inference/CONTRAT_R4.md` pour la consommation.

## Contrôles et limites

Les tests synthétiques de l'exposition vérifient notamment les tronçons
partagés, les doublons, les valeurs manquantes et les agrégations jour/mois.
Les tables réelles et le manifeste ont été relus avec Spark dans un second
conteneur. Le modèle GBT n'a pas été modifié ni réentraîné lors de l'intégration.

Les conditions météorologiques sont des réanalyses utilisées en simulation
historique ; leur disponibilité opérationnelle à t n'est pas prouvée. Le
réseau OSM de 2026 est projeté rétrospectivement sur 2025, sans certitude que
chaque tronçon existait alors. Un segment potentiellement exposé n'est ni une
route fermée, ni un accident ou un danger réellement confirmé. Conserver les
attributions OpenStreetMap, ODbL et Geofabrik.

Les étapes d'ingestion, versions et commandes sont dans
`RAPPORT_OSM_R3_EN_COURS.md`. La création d'une nouvelle archive R4 ne remplace
pas la sauvegarde des tables et du modèle dans une infrastructure partagée.
