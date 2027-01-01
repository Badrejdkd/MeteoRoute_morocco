import React, { useEffect, useMemo, useState } from "react";
import { getJson } from "./api.js";
import Icon from "./components/icons.jsx";
import Overview from "./pages/Overview.jsx";
import Meteo from "./pages/Meteo.jsx";
import Cube from "./pages/Cube.jsx";
import Vigilance from "./pages/Vigilance.jsx";
import Roads from "./pages/Roads.jsx";
import Quality from "./pages/Quality.jsx";

const PAGES = [
  { id: "overview", label: "Vue générale", group: "Analyse", ml: false, el: Overview },
  { id: "meteo", label: "Météorologie", group: "Analyse", ml: false, el: Meteo },
  { id: "cube", label: "Cube analytique", group: "Analyse", ml: false, el: Cube },
  { id: "vigilance", label: "Vigilance ML", group: "Intelligence", ml: true, el: Vigilance },
  { id: "roads", label: "Exposition routière", group: "Intelligence", ml: true, el: Roads },
  { id: "quality", label: "Qualité des données", group: "Gouvernance", ml: false, el: Quality },
];
const GROUPS = ["Analyse", "Intelligence", "Gouvernance"];
const frDate = (d) => new Date(d + "T00:00:00").toLocaleDateString("fr-FR", { day: "2-digit", month: "short", year: "numeric" });

const BOUNDS = { hist: ["2021-01-01", "2025-12-31"], ml: ["2025-01-01", "2025-12-31"] };

export default function App() {
  const [page, setPage] = useState(() => window.location.hash.slice(1) || "overview");
  const [meta, setMeta] = useState(null);
  const [error, setError] = useState(null);
  const [zones, setZones] = useState([]);
  const [dates, setDates] = useState({ hist: [...BOUNDS.hist], ml: [...BOUNDS.ml] });

  useEffect(() => {
    getJson("meta")
      .then((m) => { setMeta(m); setZones(m.zones.map((z) => z.zone_id)); })
      .catch((e) => setError(e.message));
  }, []);

  useEffect(() => { window.location.hash = page; }, [page]);
  useEffect(() => {
    const onHash = () => setPage(window.location.hash.slice(1) || "overview");
    window.addEventListener("hashchange", onHash);
    return () => window.removeEventListener("hashchange", onHash);
  }, []);

  const current = PAGES.find((p) => p.id === page) || PAGES[0];
  const range = current.ml ? "ml" : "hist";
  const [start, end] = dates[range];
  const filters = useMemo(() => ({ zones, start, end }), [zones, start, end]);

  const toggle = (id) => setZones((zs) => (zs.includes(id) ? zs.filter((z) => z !== id) : [...zs, id]));
  const setDate = (i, v) => setDates((d) => {
    const next = [...d[range]];
    next[i] = v;
    return { ...d, [range]: next };
  });

  const Page = current.el;

  return (
    <div className="layout">
      <aside className="sidebar">
        <div className="brand">
          <div className="brand-mark"><Icon name="meteo" size={20} /></div>
          <div>
            <div className="brand-title">MeteoRoute</div>
            <div className="brand-sub">Morocco · Big Data</div>
          </div>
        </div>

        <nav>
          {GROUPS.map((g) => (
            <div key={g} className="nav-group">
              <div className="nav-label">{g}</div>
              {PAGES.filter((p) => p.group === g).map((p) => (
                <button key={p.id} className={p.id === current.id ? "active" : ""} onClick={() => setPage(p.id)}>
                  <Icon name={p.id} size={17} />
                  <span>{p.label}</span>
                </button>
              ))}
            </div>
          ))}
        </nav>

        <div className="filters">
          <div className="filter-title">Période {current.ml ? "· prédictions 2025" : "· historique"}</div>
          <label>Du
            <input type="date" value={start} min={BOUNDS[range][0]} max={end} onChange={(e) => setDate(0, e.target.value)} />
          </label>
          <label>Au
            <input type="date" value={end} min={start} max={BOUNDS[range][1]} onChange={(e) => setDate(1, e.target.value)} />
          </label>

          <div className="filter-title row">
            <span>Zones ({zones.length}/{meta ? meta.zones.length : 15})</span>
            {meta && (
              <span className="links">
                <a onClick={() => setZones(meta.zones.map((z) => z.zone_id))}>toutes</a>
                <a onClick={() => setZones([])}>aucune</a>
              </span>
            )}
          </div>
          <div className="zone-grid">
            {meta && meta.zones.map((z) => (
              <button key={z.zone_id} title={z.zone_name}
                      className={`zone-chip ${zones.includes(z.zone_id) ? "on" : ""}`} onClick={() => toggle(z.zone_id)}>
                {z.zone_name}
              </button>
            ))}
          </div>
        </div>

        <div className="stack">
          <span className="dot" /> Architecture Lambda
          <div>Delta Lake · MinIO · Spark · Airflow</div>
        </div>
      </aside>

      <main className="content">
        <div className="topbar">
          <div className="crumbs">MeteoRoute <span>/</span> <b>{current.label}</b></div>
          <div className="top-right">
            <div className="pill"><Icon name="calendar" size={15} /> {frDate(start)} → {frDate(end)}</div>
            <div className="pill"><Icon name="pin" size={15} /> {zones.length} / {meta ? meta.zones.length : 15} zones</div>
            <div className={`pill status-pill ${error ? "ko" : meta ? "ok" : ""}`}>
              <span className="dot" /> {error ? "API hors ligne" : meta ? "API connectée" : "Connexion…"}
            </div>
          </div>
        </div>
        {error && <div className="notice error">API inaccessible : {error}</div>}
        {!error && !meta && <div className="status">Connexion à l’API…</div>}
        {meta && zones.length === 0 && <div className="notice">Sélectionnez au moins une zone.</div>}
        {meta && zones.length > 0 && <Page filters={filters} meta={meta} />}
        <footer>MeteoRoute Morocco · Projet Big Data · EMSI — Données historiques et simulation rétrospective, pas d’alertes opérationnelles.</footer>
      </main>
    </div>
  );
}
