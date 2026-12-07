// /cheaptable — the tenant portal: tables, data, API keys, health.
import "../shared/design.css";
import { useEffect, useState } from "react";
import { createRoot } from "react-dom/client";
import { api, useRoute } from "../shared/lib";
import { NavEntry, Shell } from "../shared/shell";
import { Button, ErrorBox, Field, Loading, ToastProvider } from "../shared/ui";
import { HealthPage, KeysPage, OverviewPage } from "./pages";
import { TableDetail, TablesPage } from "./tables";

export type Session = {
  tenant: { tenant_id: string; tier: string; status: string; quotas: Record<string, number | null>; endpoint: string | null; created_at_ms: number };
  key_id: string;
  edge_configured: boolean;
};

function Login({ onDone }: { onDone: () => void }) {
  const [tenant, setTenant] = useState(() => localStorage.getItem("ct.tenant") ?? "");
  const [key, setKey] = useState("");
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState<unknown>(null);
  const submit = async (e: React.FormEvent) => {
    e.preventDefault();
    setBusy(true); setErr(null);
    try {
      await api("POST", "/api/customer/login", { tenant_id: tenant, api_key: key });
      localStorage.setItem("ct.tenant", tenant.trim().toLowerCase());
      onDone();
    } catch (e) { setErr(e); } finally { setBusy(false); }
  };
  return (
    <div className="login-wrap">
      <form className="card login-card" onSubmit={submit}>
        <div className="card-body col" style={{ gap: 16, padding: 24 }}>
          <div className="brand"><div className="brand-mark">C</div><span>cheaptable</span></div>
          <div>
            <h1 style={{ margin: 0, fontSize: 20 }}>Sign in</h1>
            <p className="muted" style={{ margin: "4px 0 0", fontSize: 13 }}>Use your tenant id and a <span className="mono">TENANT_ADMIN</span> API key.</p>
          </div>
          <Field label="Tenant id" required>
            <input className="input mono" value={tenant} onChange={(e) => setTenant(e.target.value)} placeholder="acme" autoFocus={!tenant} autoComplete="username" />
          </Field>
          <Field label="API key" required hint="ct_live_… — your operator can mint one in the ops portal.">
            <input className="input mono" type="password" value={key} onChange={(e) => setKey(e.target.value)} placeholder="ct_live_…" autoFocus={!!tenant} autoComplete="current-password" />
          </Field>
          <ErrorBox error={err} />
          <Button variant="primary" size="lg" type="submit" busy={busy} disabled={!tenant || !key} style={{ justifyContent: "center" }}>Sign in</Button>
        </div>
      </form>
    </div>
  );
}

const NAV: NavEntry[] = [
  { kind: "item", id: "overview", label: "Overview", icon: "dashboard", route: "" },
  { kind: "label", label: "KV Store" },
  { kind: "item", id: "tables", label: "Tables", icon: "kv", route: "tables" },
  { kind: "item", id: "health", label: "Health", icon: "activity", route: "health" },
  { kind: "label", label: "Access" },
  { kind: "item", id: "keys", label: "API keys", icon: "key", route: "keys" },
];

function App() {
  const [session, setSession] = useState<Session | null | undefined>(undefined);
  const [parts, nav] = useRoute();
  const load = () => api<Session>("GET", "/api/customer/session").then(setSession, () => setSession(null));
  useEffect(() => {
    load();
    const h = () => setSession(null);
    window.addEventListener("portal:unauthorized", h);
    return () => window.removeEventListener("portal:unauthorized", h);
  }, []);
  if (session === undefined) return <Loading />;
  if (session === null) return <Login onDone={load} />;

  const top = parts[0] ?? "overview";
  let body: React.ReactNode;
  let crumbs: { label: string; route?: string }[] = [];
  if (top === "tables" && parts[1]) {
    body = <TableDetail session={session} name={parts[1]} tab={parts[2] ?? "explorer"} nav={nav} />;
    crumbs = [{ label: "Tables", route: "tables" }, { label: parts[1] }];
  } else if (top === "tables" || top === "new-table") {
    body = <TablesPage session={session} nav={nav} openNew={top === "new-table"} />;
    crumbs = [{ label: "Tables" }];
  } else if (top === "keys") {
    body = <KeysPage session={session} />;
    crumbs = [{ label: "API keys" }];
  } else if (top === "health") {
    body = <HealthPage nav={nav} />;
    crumbs = [{ label: "Health" }];
  } else {
    body = <OverviewPage session={session} nav={nav} />;
    crumbs = [{ label: "Overview" }];
  }
  return (
    <Shell product="cheaptable" version="v1" context={session.tenant.tenant_id} contextSub={`${session.tenant.tier.toLowerCase()} · ${session.tenant.status.toLowerCase()}`}
      nav={NAV} active={top === "new-table" ? "tables" : top === "overview" || !NAV.some((n) => n.kind === "item" && n.id === top) ? "overview" : top} onNav={nav} crumbs={crumbs}
      user={{ name: "Tenant admin", sub: `key ${session.key_id}` }}
      onSignOut={async () => { await api("POST", "/api/customer/logout").catch(() => {}); setSession(null); }}>
      {body}
    </Shell>
  );
}

createRoot(document.getElementById("root")!).render(<ToastProvider><App /></ToastProvider>);
