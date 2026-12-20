# Note de conformité — protection des données personnelles

**Conclusion :** MeteoRoute Morocco ne traite aucune donnée à caractère personnel. Le RGPD (UE 2016/679)
et la loi marocaine n° 09-08 (contrôle de la CNDP) ne s'appliquent donc pas aux données du lakehouse.
Les mesures ci-dessous maintiennent cette situation (CDC §8.3).

## Analyse par source

| Source | Nature des données | Donnée personnelle ? | Justification |
|---|---|---|---|
| Open-Meteo (archive et Forecast) | Variables météo horaires par point géographique (température, humidité, pluie, vent, rafales, code météo) | Non | Mesures et modèles physiques rattachés à des coordonnées de villes, jamais à une personne |
| OpenStreetMap via Geofabrik | Géométrie et attributs des tronçons routiers (`fclass`, nom de voie, référence) | Non | Les extraits « free » de Geofabrik ne contiennent ni identifiant ni pseudonyme des contributeurs |
| `config/zones.csv` | 15 villes : nom, région, coordonnées du centre | Non | Référentiel géographique public |
| Kafka, Airflow, Spark | Messages techniques, journaux d'exécution | Non | Contenu technique ; seuls les comptes d'administration locaux identifient un utilisateur |

Aucune donnée de trafic, de géolocalisation de véhicule ou de téléphone, d'accident nominatif ou de
plaque d'immatriculation n'est collectée. Le projet n'en a pas besoin pour son objectif.

## Mesures en place

| Mesure | Mise en œuvre |
|---|---|
| Minimisation | Seules 6 variables météo et les classes routières utiles sont conservées |
| Secrets hors Git | Mots de passe et clés dans `.env`, exclu par `.gitignore` |
| Moindre privilège | Compte `lakehouse-rw` pour les traitements ; compte `dashboard-ro` limité à la lecture du bucket `gold` |
| Exposition réseau | Ports des services liés à `127.0.0.1` (poste local uniquement) |
| Traçabilité | Historique Delta (`DESCRIBE HISTORY`), manifestes, `run_id`, journaux en UTC |
| Attribution des licences | Open-Meteo (CC BY 4.0) et OpenStreetMap (ODbL) cités dans les tables, le dashboard et la documentation |

## Point de vigilance

Si une évolution ajoutait des données liées à des personnes (traces GPS, signalements d'usagers,
comptes utilisateurs du dashboard), une analyse d'impact serait nécessaire avant toute collecte :
finalité, base légale, durée de conservation, pseudonymisation, et déclaration auprès de la CNDP.

*Projet pédagogique EMSI. Les indicateurs produits ne constituent pas un avis officiel de circulation.*
