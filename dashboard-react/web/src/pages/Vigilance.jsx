import React from "react";
import { useApi, PageHeader, Kpis, Panel, Status, LineChartBox, BarChartBox, Table, Notice, Download, COLORS } from "../components/ui.jsx";
import { fmt } from "../api.js";

export default function Vigilance({ filters }) {
  const { loading, error, data } = useApi("vigilance", filters);
  return (
    <>
      <PageHeader title="Vigilance intelligente" subtitle="Prédictions du modèle GBT sur l’année 2025 (épisode intense à t+1–t+3 h).">
        <Download name="vigilance_historique" filters={filters} />
      </PageHeader>
      <Notice kind="warn">Simulation historique 2025. Les scores du modèle ne sont pas calibrés et ne représentent pas une probabilité réelle d’accident.</Notice>
      <Status loading={loading} error={error} empty={data && data.empty} />
      {data && !data.empty && (
        <>
          <Kpis items={[
            { label: "Prédictions", value: fmt(data.cards.predictions) },
            { label: "Heures-zone en vigilance", value: fmt(data.cards.alerts) },
            { label: "Taux de vigilance", value: `${fmt(data.cards.rate_pct, 2)} %` },
            { label: "Seuil de décision", value: fmt(data.cards.threshold, 2) },
          ]} />
          <div className="grid">
            <Panel title="Heures-zone en vigilance par jour">
              <LineChartBox data={data.daily} x="day" y="vigilance_hours" label="Heures en vigilance" color={COLORS.red} />
            </Panel>
            <Panel title="Score moyen du modèle par jour">
              <LineChartBox data={data.daily} x="day" y="mean_score" label="Score moyen" digits={3} />
            </Panel>
            <Panel title="Taux de vigilance par zone (%)" wide>
              <BarChartBox data={data.by_zone} x="zone_id" digits={2} bars={[{ key: "rate_pct", label: "Taux (%)", color: COLORS.red }]} />
            </Panel>
            <Panel title="Traçabilité du modèle" wide>
              <Table columns={[{ key: "algorithm", label: "Algorithme" }, { key: "model_id", label: "Modèle" },
                               { key: "model_version", label: "Version" }, { key: "dataset_version", label: "Jeu de données" },
                               { key: "decision_threshold", label: "Seuil", num: true, digits: 2 }, { key: "run_id", label: "Run" }]}
                     rows={data.trace} />
            </Panel>
          </div>
        </>
      )}
    </>
  );
}
