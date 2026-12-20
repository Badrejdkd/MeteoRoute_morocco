# Comparaison finale sur le test 2025

Généré le 2026-12-20 16:30 UTC à partir de `s3a://gold/fact_meteo_hourly`. Seuils du label : pluie ≥ 10,0 mm/h ou rafales ≥ 50,0 km/h entre t+1 et t+3 h.

Chaque modèle est entraîné sur 2021–2023, son seuil est choisi sur la validation 2024, puis il est évalué une seule fois sur 2025. Modèle sélectionné sur la PR-AUC de validation : **GBTClassifier**.

| Modèle | Seuil | PR-AUC validation | PR-AUC test | Précision test | Rappel test | F1 test | TP | FP | TN | FN |
|---|---|---|---|---|---|---|---|---|---|---|
| LogisticRegression | 0,4 | 0,7549 | 0,7098 | 0,7234 | 0,5995 | 0,6556 | 4 276 | 1 635 | 122 587 | 2 857 |
| RandomForestClassifier | 0,3 | 0,6684 | 0,6269 | 0,6950 | 0,5483 | 0,6130 | 3 911 | 1 716 | 122 506 | 3 222 |
| GBTClassifier | 0,3 | 0,7797 | 0,7570 | 0,7123 | 0,7011 | 0,7067 | 5 001 | 2 020 | 122 202 | 2 132 |
| Persistance (baseline) | 1,0 | 0,7054 | 0,6677 | 0,8200 | 0,5868 | 0,6841 | 4 186 | 919 | 123 303 | 2 947 |

Contrôle : PR-AUC test du GBT réentraîné = 0,7570 ; valeur publiée par R3 = 0,7527 (écart 0,0043). Un écart non nul vient d'un fait Gold différent de celui de R3 (autre version Delta ou autre poste).

La persistance n'est pas un modèle ML : elle sert de référence minimale. Sa PR-AUC repose sur un score borné (dépassement observé à t rapporté au seuil).
