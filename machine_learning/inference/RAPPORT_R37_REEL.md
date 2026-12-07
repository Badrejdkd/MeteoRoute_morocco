# Validation R3 sur données réelles — 7 décembre 2026

Ces résultats concernent l'environnement MeteoRoute inspecté ce jour-là.
Les tables, le modèle et le stockage MLflow ne sont pas inclus dans Git ; leur
disponibilité dans un autre environnement doit être vérifiée séparément.

- Source : `s3a://gold/fact_meteo_hourly`, version Delta 1, 657 360 lignes ;
  historique `best_match` sur 15 zones.
- KPI : `s3a://gold/kpi_meteo_period`, run `f1d652375c584ee7ad2d0c4c1037cae9`,
  28 290 lignes. Cube : `s3a://gold/cube_meteo_monthly`, run
  `9f45f4341e7a41ff922299efcee8c8ac`, 2 018 lignes. Les contrôles indépendants
  ont trouvé zéro écart sur les comparaisons correspondantes.
- Jeu ML : `s3a://gold/ml_r37d3_train_validation_20261207`, version Delta 0 ;
  394 065 lignes train et 131 715 validation. GBT quick sélectionné, seed 42,
  profondeur 2, trois itérations, seuil de décision 0,3 ; définition des labels :
  pluie 10 mm/h ou rafales 50 km/h, seuils expérimentaux.
- Validation 2024 : PR-AUC 0,7777228669, précision 0,7224110879, rappel
  0,7361758827, F1 0,7292285356 ; TP 5 525, FP 2 123, TN 122 087, FN 1 980.
- Test 2025, évalué une fois après gel : 131 355 lignes, PR-AUC 0,7527221219,
  précision 0,6965393630, rappel 0,7082573952, F1 0,7023495065 ; TP 5 052,
  FP 2 201, TN 122 021, FN 2 081.
- Modèle : `s3a://gold/r37d6/staging/r37d6_20261207_01/model` ; run MLflow
  `9793d15c59a54a299b98cba7e920c8a1`. Empreintes du modèle, manifeste et run
  relus depuis un autre conteneur. Le file store initial a échoué ; un stockage
  SQLite local persistant a été vérifié. Il n'est pas transféré par ce commit.
- Vigilance : `s3a://gold/fact_vigilance`, run `r37d7_20261207_full_01`,
  131 400 lignes et 15 zones ; manifeste `s3a://gold/fact_vigilance_manifest`.
  Pilote : 360 lignes, 15 zones. Publication et vérification indépendante ont
  réussi pour les deux lots ; rejoués identiquement sans doublon. Durées pilote :
  109,5 s et 83,5 s ; lot complet : 151,3 s et 87,7 s.

La différence de 45 lignes entre le test et le replay vient des trois dernières
heures par zone : le replay n'exige pas de label futur, contrairement au test.
Il s'agit d'une simulation historique, pas d'une prévision opérationnelle ni
d'une décision de fermeture routière. Le GBT quick n'est pas optimisé
exhaustivement ; la probabilité n'est pas calibrée.
