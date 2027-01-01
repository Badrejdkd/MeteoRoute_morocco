import React from "react";
import { useApi, PageHeader, Kpis, Panel, Status, LineChartBox, BarChartBox, Table, Notice, Download, COLORS } from "../components/ui.jsx";
import { fmt } from "../api.js";

export default function Roads({ filters }) {
  const { loading, error, data } = useApi("roads", filters);
  return (
    <>
      <PageHeader title="Exposition routière" subtitle="Tronçons OSM situés dans un rayon de 10 km des zones en vigilance.">
        <Download name="exposition_routiere" filters={filters} />
      </PageHeader>
      <Notice>Réseau OSM du 30 novembre 2026 appliqué rétrospectivement à 2025. Une exposition n’est ni une fermeture de route ni la preuve d’un danger réel.</Notice>
      <Status loading={loading} error={error} empty={data && data.empty} />
      {data && !data.empty && (
        <>
          <Kpis items={[
            { label: "Zones couvertes", value: data.cards.zones },
            { label: "Heures-zone en vigilance", value: fmt(data.cards.vigilance_hours) },
            { label: "Maximum exposé par zone-jour", value: fmt(data.cards.max_exposed), hint: "segments routiers" },
          ]} />
          <div className="grid">
            <Panel title="Exposition maximale par zone (segments sur une journée)" wide>
              <BarChartBox data={data.by_zone} x="zone_id" bars={[{ key: "exposed_segments", label: "Segments exposés", color: COLORS.amber }]} />
            </Panel>
            <Panel title="Exposition nationale dédupliquée" wide
                   note="Série nationale sur toutes les zones, indépendante du filtre de zones. Les segments ne sont pas additionnés entre zones ni entre jours.">
              <LineChartBox data={data.national} x="period_start" y="exposed_segments_distinct" label="Segments distincts" color={COLORS.amber} />
            </Panel>
            <Panel title="Détail par zone" wide note="© OpenStreetMap contributors — ODbL. Source : Geofabrik.">
              <Table columns={[{ key: "zone_id", label: "Zone" }, { key: "exposed_segments", label: "Segments exposés (max/jour)", num: true },
                               { key: "vigilance_hours", label: "Heures en vigilance", num: true }]} rows={data.by_zone} />
            </Panel>
          </div>
        </>
      )}
    </>
  );
}
