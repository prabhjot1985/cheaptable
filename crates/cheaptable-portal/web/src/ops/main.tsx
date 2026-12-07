// /ops — the operator portal: control plane, etcd, nodes, shards, tenants.
import "../shared/design.css";
import { useEffect, useState } from "react";
import { createRoot } from "react-dom/client";
import { api, useRoute } from "../shared/lib";
import { NavEntry, Shell } from "../shared/shell";
import { Button, ErrorBox, Field, Loading, ToastProvider } from "../shared/ui";
import { ClusterPage, EtcdPage, NodeDetail, NodesPage, OverviewPage, ShardsPage } from "./cluster";
import { TenantDetail, TenantsPage } from "./tenants";

export type OpsSession = { ok: boolean; control_endpoint: string; etcd_endpoints: string[]; edge: { url: string; base_domain: string } | null };

function Login({ onDone }: { onDone: () => void }) {
  const [token, setToken] = useState("");
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState<unknown>(null);
  return (
    <div className="login-wrap">
      <form className="card login-card" onSubmit={async (e) => {
        e.preventDefault(); setBusy(true); setErr(null);
        try { await api("POST", "/api/ops/login", { token }); onDone(); } catch (e) { setErr(e); } finally { setBusy(false); }
      }}>
        <div className="card-body col" style={{ gap: 16, padding: 24 }}>
          <div className="brand"><div className="brand-mark">C</div><span>cheaptable</span><span className="tag warn" style={{ marginLeft: 8 }}>ops</span></div>
          <div>
            <h1 style={{ margin: 0, fontSize: 20 }}>Operator sign-in</h1>
            <p className="muted" style={{ margin: "4px 0 0", fontSize: 13 }}>The portal's <span className="mono">CT_PORTAL_OPS_TOKEN</span>.</p>
          </div>
          <Field label="Ops token" required>
            <input className="input mono" type="password" value={token} onChange={(e) => setToken(e.target.value)} autoFocus autoComplete="current-password" />
          </Field>
          <ErrorBox error={err} />
          <Button variant="primary" size="lg" type="submit" busy={busy} disabled={!token} style={{ justifyContent: "center" }}>Sign in</Button>
        </div>
      </form>
    </div>
  );
}

const NAV: NavEntry[] = [
  { kind: "item", id: "overview", label: "Overview", icon: "dashboard", route: "" },
  { kind: "label", label: "Control plane" },
  { kind: "item", id: "cluster", label: "Controllers", icon: "flow", route: "cluster" },
  { kind: "item", id: "etcd", label: "etcd", icon: "db", route: "etcd" },
  { kind: "label", label: "Data plane" },
  { kind: "item", id: "nodes", label: "Nodes", icon: "chip", route: "nodes" },
  { kind: "item", id: "shards", label: "Shards", icon: "kv", route: "shards" },
  { kind: "label", label: "Tenancy" },
  { kind: "item", id: "tenants", label: "Tenants", icon: "team", route: "tenants" },
];

function App() {
  const [session, setSession] = useState<OpsSession | null | undefined>(undefined);
  const [parts, nav] = useRoute();
  const load = () => api<OpsSession>("GET", "/api/ops/session").then(setSession, () => setSession(null));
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
  let crumbs: { label: string; route?: string }[];
  switch (top) {
    case "cluster": body = <ClusterPage session={session} />; crumbs = [{ label: "Controllers" }]; break;
    case "etcd": body = <EtcdPage />; crumbs = [{ label: "etcd" }]; break;
    case "nodes":
      if (parts[1]) { body = <NodeDetail id={parts[1]} nav={nav} />; crumbs = [{ label: "Nodes", route: "nodes" }, { label: parts[1] }]; }
      else { body = <NodesPage nav={nav} />; crumbs = [{ label: "Nodes" }]; }
      break;
    case "shards": body = <ShardsPage />; crumbs = [{ label: "Shards" }]; break;
    case "tenants":
      if (parts[1]) { body = <TenantDetail id={parts[1]} tab={parts[2] ?? "settings"} sub={parts[3]} nav={nav} />; crumbs = [{ label: "Tenants", route: "tenants" }, { label: parts[1] }]; }
      else { body = <TenantsPage nav={nav} />; crumbs = [{ label: "Tenants" }]; }
      break;
    default: body = <OverviewPage nav={nav} />; crumbs = [{ label: "Overview" }];
  }
  return (
    <Shell product="cheaptable" version="ops" context="control plane" contextSub={session.control_endpoint}
      nav={NAV} active={NAV.some((n) => n.kind === "item" && n.id === top) ? top : "overview"} onNav={nav} crumbs={crumbs}
      user={{ name: "Operator", sub: session.etcd_endpoints.length + " etcd endpoints" }}
      onSignOut={async () => { await api("POST", "/api/ops/logout").catch(() => {}); setSession(null); }}>
      {body}
    </Shell>
  );
}

createRoot(document.getElementById("root")!).render(<ToastProvider><App /></ToastProvider>);
