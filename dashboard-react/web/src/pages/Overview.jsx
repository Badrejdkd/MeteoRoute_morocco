import React from "react";
import { MapContainer, TileLayer, CircleMarker, Tooltip } from "react-leaflet";
import { useApi, PageHeader, Kpis, Panel, Status, BarChartBox, COLORS } from "../components/ui.jsx";
import { fmt } from "../api.js";

const colorFor = (pct) => (pct === null ? COLORS.gray : pct >= 5 ? COLORS.red : pct >= 1 ? COLORS.amber : COLORS.teal);

export default function Overview({ filters }) {
  const { loading, error, data } = useApi("overview", filters);
  return (
    <>
      <PageHeader title="Vue générale" subtitle="Synthèse des observations horaires par zone (KPI journaliers Gold)." />
      <Status loading={loading} error={error} empty={data && data.empty} />
      {data && !data.empty && (
        <>
          <Kpis items={[
            { label: "Zones analysées", value: data.cards.zones },
            { label: "Heures-zone observées", value: fmt(data.cards.observed_hours) },
            { label: "Heures-zone intenses", value: fmt(data.cards.intense_hours), hint: "pluie ≥ 10 mm/h" },
            { label: "Rafale maximale", value: `${fmt(data.cards.max_gust_kmh, 1)} km/h` },
          ]} />
          <div className="grid">
            <Panel title="Carte des zones" wide
                   note="Couleur selon la fréquence des heures intenses : bleu-vert < 1 %, orange de 1 à 5 %, rouge ≥ 5 %. Seuils descriptifs, pas des niveaux d’alerte officiels.">
              <div className="map">
                <MapContainer bounds={data.zones.map((z) => [z.latitude, z.longitude])} boundsOptions={{ padding: [30, 30] }}
                              scrollWheelZoom={false} style={{ height: "100%", width: "100%" }}>
                  <TileLayer attribution='&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors'
                             url="https://tile.openstreetmap.org/{z}/{x}/{y}.png" maxZoom={19} />
                  {data.zones.map((z) => (
                    <CircleMarker key={z.zone_id} center={[z.latitude, z.longitude]}
                                  radius={8 + Math.min(14, (z.intense_hours || 0) * 2)}
                                  pathOptions={{ color: colorFor(z.frequency_pct), fillColor: colorFor(z.frequency_pct), fillOpacity: 0.6, weight: 1.5 }}>
                      <Tooltip>
                        <b>{z.zone_name}</b><br />
                        Heures intenses : {fmt(z.intense_hours)}<br />
                        Cumul : {fmt(z.precip_sum_mm)} mm<br />
                        Rafale max : {fmt(z.max_gust_kmh, 1)} km/h
                      </Tooltip>
                    </CircleMarker>
                  ))}
                </MapContainer>
              </div>
            </Panel>
            <Panel title="Heures de précipitations intenses par zone" wide>
              <BarChartBox data={data.zones} x="zone_id" bars={[{ key: "intense_hours", label: "Heures intenses", color: COLORS.blue }]} />
            </Panel>
          </div>
        </>
      )}
    </>
  );
}
