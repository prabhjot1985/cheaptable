// API client, hash routing and formatting helpers shared by both portals.
import { useCallback, useEffect, useState } from "react";

export class ApiError extends Error {
  constructor(public status: number, public code: string, message: string) {
    super(message);
  }
}

/** Calls the portal API; JSON in and out; throws ApiError. */
export async function api<T = any>(method: string, path: string, body?: unknown, headers?: Record<string, string>): Promise<T> {
  const r = await fetch(path, {
    method,
    credentials: "same-origin",
    headers: { ...(body !== undefined ? { "content-type": "application/json" } : {}), ...headers },
    body: body !== undefined ? JSON.stringify(body) : undefined,
  });
  const text = await r.text();
  let data: any = null;
  if (text) {
    try { data = JSON.parse(text); } catch { data = text; }
  }
  if (!r.ok) {
    const code = data?.code ?? r.headers.get("x-ct-code") ?? String(r.status);
    const msg = data?.message ?? (typeof data === "string" && data ? data : r.statusText);
    if (r.status === 401) window.dispatchEvent(new CustomEvent("portal:unauthorized"));
    throw new ApiError(r.status, code, `${code}: ${msg}`);
  }
  return data as T;
}

/** Loads `fn` now, on `deps` change and every `pollMs`; `reload` re-runs it. */
export function useLoad<T>(fn: () => Promise<T>, deps: unknown[] = [], pollMs?: number) {
  const [data, setData] = useState<T | null>(null);
  const [error, setError] = useState<unknown>(null);
  const [loading, setLoading] = useState(true);
  // eslint-disable-next-line react-hooks/exhaustive-deps
  const run = useCallback(fn, deps);
  const reload = useCallback(async () => {
    try {
      const d = await run();
      setData(d);
      setError(null);
    } catch (e) {
      setError(e);
    } finally {
      setLoading(false);
    }
  }, [run]);
  useEffect(() => {
    setLoading(true);
    reload();
    if (!pollMs) return;
    const t = setInterval(reload, pollMs);
    return () => clearInterval(t);
  }, [reload, pollMs]);
  return { data, error, loading, reload };
}

/** The route after `#`, split on `/` (segments decoded). */
export function useRoute(): [string[], (r: string) => void] {
  const read = () => window.location.hash.replace(/^#\/?/, "").split("/").filter(Boolean).map(decodeURIComponent);
  const [parts, setParts] = useState(read);
  useEffect(() => {
    const h = () => setParts(read());
    window.addEventListener("hashchange", h);
    return () => window.removeEventListener("hashchange", h);
  }, []);
  const nav = useCallback((r: string) => { window.location.hash = "/" + r; }, []);
  return [parts, nav];
}

export const enc = encodeURIComponent;

export const fmtCount = (n?: number | null) => {
  if (n == null) return "—";
  if (n >= 1_000_000) return (n / 1_000_000).toFixed(1) + "M";
  if (n >= 1_000) return (n / 1_000).toFixed(1) + "k";
  return String(n);
};

export const fmtBytes = (b?: number | null) => {
  if (b == null) return "—";
  if (b >= 1024 ** 4) return (b / 1024 ** 4).toFixed(1) + " TB";
  if (b >= 1024 ** 3) return (b / 1024 ** 3).toFixed(1) + " GB";
  if (b >= 1024 ** 2) return (b / 1024 ** 2).toFixed(1) + " MB";
  if (b >= 1024) return (b / 1024).toFixed(1) + " KB";
  return b + " B";
};

export const fmtDate = (ms?: number | null) => (ms ? new Date(ms).toLocaleString() : "—");

export const fmtAgo = (ms?: number | null) => {
  if (!ms) return "—";
  const s = Math.max(0, Math.round((Date.now() - ms) / 1000));
  if (s < 60) return `${s}s ago`;
  if (s < 3600) return `${Math.round(s / 60)}m ago`;
  if (s < 86400) return `${Math.round(s / 3600)}h ago`;
  return `${Math.round(s / 86400)}d ago`;
};

export const fmtTtl = (sec?: number) => {
  if (!sec) return "none";
  if (sec % 86400 === 0) return `${sec / 86400}d`;
  if (sec % 3600 === 0) return `${sec / 3600}h`;
  if (sec % 60 === 0) return `${sec / 60}m`;
  return `${sec}s`;
};

export const modeLabel = (m?: string) => (m === "NON_HA_SINGLE_NODE" ? "Non-HA" : m === "HA_MULTI_AZ" ? "HA · 3 AZ" : m ?? "—");

export const roleLabel = (r?: string) => ({ READ_ONLY: "read only", READ_WRITE: "read + write", TENANT_ADMIN: "tenant admin" } as Record<string, string>)[r ?? ""] ?? r ?? "—";
