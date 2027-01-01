import React from "react";
import { useApi, PageHeader, Kpis, Panel, Status, LineChartBox, BarChartBox, Download, COLORS } from "../components/ui.jsx";
import { fmt } from "../api.js";

export default function Meteo({ filters }) {
  const { loading, error, data } = useApi("meteo", filters);
  return (
    <>
      <PageHeader title="Analyse météorologique" subtitle="Évolution mensuelle des précipitations intenses et des rafales.">
        <Download name="meteorologie" filters={filters} />
      </PageHeader>
      <Status loading={loading} error={error} empty={data && data.empty} />
      {data && !data.empty && (
        <>
          <Kpis items={[
            { label: "Épisodes intenses démarrés", value: fmt(data.cards.episodes) },
            { label: "Fréquence des heures intenses", value: `${fmt(data.cards.frequency_pct, 3)} %` },
            { label: "Rafale maximale", value: `${fmt(data.cards.max_gust_kmh, 1)} km/h` },
          ]} />
          <div className="grid">
            <Panel title="Heures-zone intenses par mois">
              <LineChartBox data={data.monthly} x="month" y="intense_hours" label="Heures intenses" />
            </Panel>
            <Panel title="Rafale maximale par mois (km/h)">
              <LineChartBox data={data.monthly} x="month" y="max_gust_kmh" label="Rafale max" color={COLORS.amber} digits={1} />
            </Panel>
            <Panel title="Précipitations cumulées par zone (mm)" wide>
              <BarChartBox data={data.rain_by_zone} x="zone_id" bars={[{ key: "precip_sum_mm", label: "Cumul (mm)", color: COLORS.teal }]} />
            </Panel>
          </div>
        </>
      )}
    </>
  );
}
