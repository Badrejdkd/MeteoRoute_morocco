import React from "react";

const P = {
  overview: <><rect x="3" y="3" width="7" height="9" rx="1.5" /><rect x="14" y="3" width="7" height="5" rx="1.5" /><rect x="14" y="12" width="7" height="9" rx="1.5" /><rect x="3" y="16" width="7" height="5" rx="1.5" /></>,
  meteo: <><path d="M7 16a4 4 0 1 1 .9-7.9A5.5 5.5 0 0 1 18.5 9.5 3.5 3.5 0 0 1 18 16.5" /><path d="M9 19l-1 2M13 18l-1 3M17 19l-1 2" /></>,
  cube: <><path d="M12 2.5l8.5 4.75v9.5L12 21.5l-8.5-4.75v-9.5z" /><path d="M3.5 7.25L12 12l8.5-4.75M12 12v9.5" /></>,
  vigilance: <><path d="M3 12h4l2.5-6 5 12 2.5-6h4" /></>,
  roads: <><path d="M4 20L9 4M20 20L15 4" /><path d="M12 5v2M12 11v2M12 17v2" /></>,
  quality: <><path d="M12 3l8 3v6c0 4.5-3.4 8.2-8 9-4.6-.8-8-4.5-8-9V6z" /><path d="M8.5 12l2.5 2.5 4.5-5" /></>,
  download: <><path d="M12 4v11M7 10.5l5 5 5-5" /><path d="M4 19.5h16" /></>,
  calendar: <><rect x="3.5" y="5" width="17" height="15.5" rx="2" /><path d="M3.5 10h17M8 3v4M16 3v4" /></>,
  pin: <><path d="M12 21s-6.5-6-6.5-11a6.5 6.5 0 0 1 13 0c0 5-6.5 11-6.5 11z" /><circle cx="12" cy="10" r="2.3" /></>,
  clock: <><circle cx="12" cy="12" r="8.5" /><path d="M12 7.5V12l3 2" /></>,
  wind: <><path d="M3 8.5h10.5a2.5 2.5 0 1 0-2.5-2.5M3 12.5h15a2.5 2.5 0 1 1-2.5 2.5M3 16.5h8" /></>,
  drop: <><path d="M12 3.5s6 6.6 6 11a6 6 0 0 1-12 0c0-4.4 6-11 6-11z" /></>,
  gauge: <><path d="M4.5 17a8.5 8.5 0 1 1 15 0" /><path d="M12 13l4-4" /><circle cx="12" cy="13" r="1.3" /></>,
  database: <><ellipse cx="12" cy="5.5" rx="7.5" ry="2.5" /><path d="M4.5 5.5v13c0 1.4 3.4 2.5 7.5 2.5s7.5-1.1 7.5-2.5v-13M4.5 12c0 1.4 3.4 2.5 7.5 2.5s7.5-1.1 7.5-2.5" /></>,
  alert: <><path d="M12 4l9 16H3z" /><path d="M12 10v4M12 17v.5" /></>,
  layers: <><path d="M12 3l9 5-9 5-9-5z" /><path d="M3 13l9 5 9-5" /></>,
  check: <><circle cx="12" cy="12" r="8.5" /><path d="M8.5 12l2.5 2.5 4.5-5" /></>,
};

export default function Icon({ name, size = 18, className = "" }) {
  return (
    <svg className={`icon ${className}`} width={size} height={size} viewBox="0 0 24 24" fill="none"
         stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
      {P[name] || P.layers}
    </svg>
  );
}

export function iconFor(label = "") {
  const l = label.toLowerCase();
  if (l.includes("rafale")) return "wind";
  if (l.includes("précip") || l.includes("pluie") || l.includes("cumul")) return "drop";
  if (l.includes("vigilance") && l.includes("heure")) return "alert";
  if (l.includes("heure") || l.includes("épisode")) return "clock";
  if (l.includes("zone")) return "pin";
  if (l.includes("prédiction")) return "database";
  if (l.includes("taux") || l.includes("fréquence") || l.includes("seuil")) return "gauge";
  if (l.includes("expos") || l.includes("segment")) return "roads";
  if (l.includes("vigilance") || l.includes("alerte")) return "alert";
  if (l.includes("couverture") || l.includes("conforme") || l.includes("table")) return "check";
  return "layers";
}
