# Interface React — MeteoRoute Morocco

Deuxième interface de restitution, **à côté** du tableau de bord Streamlit (qui reste inchangé dans `dashboard/`).
Elle affiche les mêmes six pages, à partir des mêmes tables Gold et des mêmes runs validés.

```
Navigateur ─► dashboard-react (React + nginx, port 8502) ─► /api ─► dashboard-api (FastAPI) ─► Delta Lake Gold sur MinIO
```

| Dossier | Rôle |
|---|---|
| `api/main.py` | API FastAPI : lit les tables Gold avec `deltalake` (sans Spark), compte MinIO en lecture seule, cache 10 min, mêmes contrôles que `dashboard/data_loader.py` |
| `web/src/App.jsx` | Barre latérale : navigation, période, zones |
| `web/src/pages/` | Les 6 pages : `Overview`, `Meteo`, `Cube`, `Vigilance`, `Roads`, `Quality` |
| `web/src/components/ui.jsx` | Cartes KPI, graphiques (Recharts), tableaux, bouton CSV |
| `web/nginx.conf` | Sert l'interface et redirige `/api` vers l'API |

## Lancer avec Docker (profil `viz`)

```powershell
docker compose --profile viz up -d --build
```

- Interface React : http://localhost:8502
- Streamlit (inchangé) : http://localhost:8501

## Routes de l'API

`/api/meta`, `/api/overview`, `/api/meteo`, `/api/cube`, `/api/vigilance`, `/api/roads`, `/api/quality`,
`/api/export/{meteorologie|cube_analytique|vigilance_historique|exposition_routiere}.csv`.
Filtres communs : `zones=CAS,TNG`, `start=2025-01-01`, `end=2025-12-31` (et `classes=` pour le cube).

## Développement sans Docker (facultatif)

```powershell
cd dashboard-react\web
npm install
npm run dev
```

L'interface de développement (http://localhost:5173) appelle l'API sur http://localhost:8000.
