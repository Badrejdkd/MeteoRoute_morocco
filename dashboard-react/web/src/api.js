export function query(filters, extra = {}) {
  const params = new URLSearchParams();
  if (filters.zones) params.set("zones", filters.zones.join(","));
  if (filters.start) params.set("start", filters.start);
  if (filters.end) params.set("end", filters.end);
  Object.entries(extra).forEach(([k, v]) => v && params.set(k, v));
  return params.toString();
}

export async function getJson(path, filters, extra) {
  const res = await fetch(`/api/${path}?${query(filters || {}, extra)}`);
  const body = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(body.detail || `Erreur ${res.status}`);
  return body;
}

export function exportUrl(name, filters, extra) {
  return `/api/export/${name}.csv?${query(filters, extra)}`;
}

export const fmt = (v, d = 0) =>
  v === null || v === undefined ? "—" : Number(v).toLocaleString("fr-FR", { minimumFractionDigits: d, maximumFractionDigits: d });
