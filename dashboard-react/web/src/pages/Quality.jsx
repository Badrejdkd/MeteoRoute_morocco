import React from "react";
import { useApi, PageHeader, Kpis, Panel, Status, Table, Notice } from "../components/ui.jsx";
import { fmt } from "../api.js";

const Badge = ({ v }) => <span className={`badge ${v === "OK" ? "ok" : v === "Erreur" ? "ko" : "warn"}`}>{v}</span>;

export default function Quality({ filters }) {
  const { loading, error, data } = useApi("quality", filters);
  const ok = data ? data.checks.filter((c) => c.status === "OK").length : 0;
  return (
    <>
      <PageHeader title="Qualité et gouvernance des données" subtitle="Volumes attendus, couverture et manifestes de publication." />
      <Status loading={loading} error={error} />
      {data && (
        <>
          <Kpis items={[
            { label: "Tables au volume conforme", value: `${ok} / ${data.checks.length}` },
            { label: "Couverture des observations", value: `${fmt(data.coverage.observations_pct, 2)} %` },
            { label: "Couverture des précipitations", value: `${fmt(data.coverage.precip_pct, 2)} %` },
          ]} />
          <div className="grid">
            <Panel title="Contrôle des volumes" wide>
              <Table columns={[{ key: "table", label: "Table" }, { key: "rows", label: "Lignes", num: true },
                               { key: "expected", label: "Attendu", num: true },
                               { key: "status", label: "Statut", render: (v) => <Badge v={v} /> }]} rows={data.checks} />
            </Panel>
            <Panel title="Manifeste Machine Learning">
              <Notice kind="ok">Publication complète</Notice>
              <dl className="kv">{Object.entries(data.manifests.ml).map(([k, v]) => <React.Fragment key={k}><dt>{k}</dt><dd>{String(v)}</dd></React.Fragment>)}</dl>
            </Panel>
            <Panel title="Manifeste routier">
              <Notice kind="ok">Publication complète</Notice>
              <dl className="kv">{Object.entries(data.manifests.road).map(([k, v]) => <React.Fragment key={k}><dt>{k}</dt><dd>{String(v)}</dd></React.Fragment>)}</dl>
            </Panel>
            <Panel title="Provenance des tables Delta Lake" wide>
              <dl className="kv">{Object.entries(data.provenance).map(([k, v]) => <React.Fragment key={k}><dt>{k}</dt><dd><code>{v}</code></dd></React.Fragment>)}</dl>
            </Panel>
          </div>
        </>
      )}
    </>
  );
}
