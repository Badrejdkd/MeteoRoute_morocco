import React, { useEffect, useState } from "react";
import Icon, { iconFor } from "./icons.jsx";
import {
  ResponsiveContainer, AreaChart, Area, BarChart, Bar, XAxis, YAxis, CartesianGrid, Tooltip, Legend,
} from "recharts";
import { getJson, exportUrl, fmt } from "../api.js";

export const COLORS = { blue: "#004AAD", teal: "#0097B2", sky: "#5CA8E0", amber: "#D9822B", red: "#C0392B", gray: "#8A96A3" };

export function useApi(path, filters, extra) {
  const [state, setState] = useState({ loading: true, data: null, error: null });
  const key = JSON.stringify([path, filters, extra]);
  useEffect(() => {
    let alive = true;
    setState((s) => ({ ...s, loading: true, error: null }));
    getJson(path, filters, extra)
      .then((data) => alive && setState({ loading: false, data, error: null }))
      .catch((e) => alive && setState({ loading: false, data: null, error: e.message }));
    return () => { alive = false; };
  }, [key]);
  return state;
}

export function PageHeader({ title, subtitle, children }) {
  return (
    <div className="page-header">
      <div>
        <div className="eyebrow">Tableau de bord · Couche Gold</div>
        <h1>{title}</h1>
        {subtitle && <p>{subtitle}</p>}
      </div>
      <div className="page-actions">{children}</div>
    </div>
  );
}

export function Kpis({ items }) {
  return (
    <div className="kpis" style={{ gridTemplateColumns: `repeat(${items.length}, 1fr)` }}>
      {items.map((k, i) => (
        <div className="kpi" key={k.label}>
          <div className={`kpi-icon tone-${i % 4}`}><Icon name={k.icon || iconFor(k.label)} size={20} /></div>
          <div className="kpi-body">
            <div className="kpi-label">{k.label}</div>
            <div className="kpi-value">{k.value}</div>
            {k.hint && <div className="kpi-hint">{k.hint}</div>}
          </div>
        </div>
      ))}
    </div>
  );
}

export function Panel({ title, note, children, wide }) {
  return (
    <section className={`panel ${wide ? "wide" : ""}`}>
      {title && <div className="panel-head"><h2>{title}</h2></div>}
      <div className="panel-body">{children}</div>
      {note && <p className="note">{note}</p>}
    </section>
  );
}

export function Notice({ kind = "info", children }) {
  return <div className={`notice ${kind}`}>{children}</div>;
}

export function Status({ loading, error, empty }) {
  if (loading) return (
    <div className="skeleton">
      <div className="sk-row">{[0, 1, 2, 3].map((i) => <div key={i} className="sk sk-kpi" />)}</div>
      <div className="sk-row"><div className="sk sk-panel" /><div className="sk sk-panel" /></div>
    </div>
  );
  if (error) return <Notice kind="error">{error}</Notice>;
  if (empty) return <Notice>Aucune donnée pour cette sélection.</Notice>;
  return null;
}

export function Download({ name, filters, extra }) {
  return (
    <a className="btn" href={exportUrl(name, filters, extra)}>
      <Icon name="download" size={16} /> Exporter CSV
    </a>
  );
}

const tick = { fontSize: 11.5, fill: "#64748b" };
const tip = {
  contentStyle: { borderRadius: 10, border: "1px solid #e2e8f0", boxShadow: "0 8px 24px rgba(15,23,42,.12)", fontSize: 12.5, padding: "8px 12px" },
  labelStyle: { color: "#0f172a", fontWeight: 600, marginBottom: 4 },
  cursor: { fill: "rgba(0,74,173,.06)" },
};

export function LineChartBox({ data, x, y, label, color = COLORS.blue, height = 300, digits = 0 }) {
  const id = `g-${y}-${color.slice(1)}`;
  return (
    <ResponsiveContainer width="100%" height={height}>
      <AreaChart data={data} margin={{ top: 8, right: 12, bottom: 0, left: 0 }}>
        <defs>
          <linearGradient id={id} x1="0" y1="0" x2="0" y2="1">
            <stop offset="0%" stopColor={color} stopOpacity={0.22} />
            <stop offset="100%" stopColor={color} stopOpacity={0} />
          </linearGradient>
        </defs>
        <CartesianGrid stroke="#edf1f5" vertical={false} />
        <XAxis dataKey={x} tick={tick} minTickGap={28} axisLine={false} tickLine={false} />
        <YAxis tick={tick} width={52} axisLine={false} tickLine={false} />
        <Tooltip {...tip} cursor={{ stroke: color, strokeDasharray: "3 3" }} formatter={(v) => [fmt(v, digits), label]} />
        <Area type="monotone" dataKey={y} stroke={color} strokeWidth={2} fill={`url(#${id})`} dot={false}
              activeDot={{ r: 4, strokeWidth: 0 }} name={label} />
      </AreaChart>
    </ResponsiveContainer>
  );
}

export function BarChartBox({ data, x, bars, height = 300, digits = 0, stacked = false }) {
  return (
    <ResponsiveContainer width="100%" height={height}>
      <BarChart data={data} margin={{ top: 8, right: 12, bottom: 0, left: 0 }} barCategoryGap="22%">
        <CartesianGrid stroke="#edf1f5" vertical={false} />
        <XAxis dataKey={x} tick={tick} interval={0} axisLine={false} tickLine={false} />
        <YAxis tick={tick} width={52} axisLine={false} tickLine={false} />
        <Tooltip {...tip} formatter={(v, n) => [fmt(v, digits), n]} />
        {bars.length > 1 && <Legend iconType="circle" iconSize={8} wrapperStyle={{ fontSize: 12 }} />}
        {bars.map((b) => (
          <Bar key={b.key} dataKey={b.key} name={b.label} fill={b.color} radius={stacked ? 0 : [5, 5, 0, 0]} maxBarSize={44}
               stackId={stacked ? "s" : undefined} />
        ))}
      </BarChart>
    </ResponsiveContainer>
  );
}

export function Table({ columns, rows }) {
  return (
    <div className="table-wrap">
      <table>
        <thead>
          <tr>{columns.map((c) => <th key={c.key} className={c.num ? "num" : ""}>{c.label}</th>)}</tr>
        </thead>
        <tbody>
          {rows.map((r, i) => (
            <tr key={i}>
              {columns.map((c) => (
                <td key={c.key} className={c.num ? "num" : ""}>
                  {c.render ? c.render(r[c.key], r) : c.num ? fmt(r[c.key], c.digits || 0) : r[c.key]}
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
