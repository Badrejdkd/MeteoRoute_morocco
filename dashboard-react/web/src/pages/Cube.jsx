import React, { useState } from "react";
import { useApi, PageHeader, Panel, Status, BarChartBox, Table, Notice, Download, COLORS } from "../components/ui.jsx";

const LABELS = { below_threshold: "Sous le seuil", intense: "Intense" };
const PALETTE = [COLORS.sky, COLORS.red, COLORS.teal, COLORS.amber];

export default function Cube({ filters }) {
  const [chosen, setChosen] = useState(null);
  const extra = { classes: chosen ? chosen.join(",") : "" };
  const { loading, error, data } = useApi("cube", filters, extra);
  const classes = data ? data.classes : [];
  const active = chosen || classes;
  const toggle = (c) => setChosen(active.includes(c) ? active.filter((x) => x !== c) : [...active, c]);
  return (
    <>
      <PageHeader title="Analyse multidimensionnelle" subtitle="Cube OLAP mensuel : période × zone × classe d’intensité.">
        <Download name="cube_analytique" filters={filters} extra={extra} />
      </PageHeader>
      <Notice>Seul le niveau détaillé <code>grouping_id = 0</code> est utilisé, pour éviter le double comptage. Les mois sélectionnés sont pris en entier.</Notice>
      <div className="chips">
        {classes.map((c) => (
          <button key={c} className={`chip ${active.includes(c) ? "on" : ""}`} onClick={() => toggle(c)}>{LABELS[c] || c}</button>
        ))}
      </div>
      <Status loading={loading} error={error} empty={data && data.empty} />
      {data && !data.empty && (
        <div className="grid">
          {data.pivot_columns.map((c, i) => (
            <Panel key={c} title={`Heures observées — ${LABELS[c] || c}`} wide={data.pivot_columns.length === 1}>
              <BarChartBox data={data.pivot} x="zone_id" bars={[{ key: c, label: LABELS[c] || c, color: c === "intense" ? COLORS.red : PALETTE[i % PALETTE.length] }]} />
            </Panel>
          ))}
          <Panel title="Tableau croisé dynamique" wide>
            <Table columns={[{ key: "zone_id", label: "Zone" },
                             ...data.pivot_columns.map((c) => ({ key: c, label: LABELS[c] || c, num: true }))]}
                   rows={data.pivot} />
          </Panel>
        </div>
      )}
    </>
  );
}
