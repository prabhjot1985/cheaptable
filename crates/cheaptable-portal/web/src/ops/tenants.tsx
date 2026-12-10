// Ops: tenants (create, suspend, quotas, delete), their API keys and tables.
import { useEffect, useState } from "react";
import { api, enc, fmtAgo, fmtDate, fmtTtl, modeLabel, useLoad } from "../shared/lib";
import { PageHead, Tabs } from "../shared/shell";
import { Button, Card, Code, ConfirmModal, Empty, ErrorBox, Field, HealthTag, IconButton, Loading, Modal, Tag, useToast } from "../shared/ui";
import { ApiKey, HealthSummary, KeysTable, MintKeyModal, Shard, ShardTable } from "../shared/widgets";

type Quotas = Partial<Record<"max_tables" | "max_shards" | "max_wcu" | "max_rcu" | "max_bytes_per_sec" | "max_concurrent_inflight" | "max_memtable_bytes" | "max_cache_bytes", number | null>>;
type Tenant = { tenant_id: string; tier: string; status: string; quotas: Quotas; created_at_ms: number; updated_at_ms: number; endpoint: string | null; tables?: number; keys?: number };
type Table = { table_name: string; table_id: string; durability_mode: string; shard_count: number; status: string; default_ttl_sec: number; created_at_ms: number; error?: string | null; health: string; shard_health: Record<string, number> };

const TENANT_RE = /^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$/;
const QUOTA_FIELDS: [keyof Quotas, string, string][] = [
  ["max_tables", "Max tables", ""],
  ["max_shards", "Max shards", ""],
  ["max_wcu", "Writes / s", "fleet-wide"],
  ["max_rcu", "Reads / s", "fleet-wide"],
  ["max_bytes_per_sec", "Bytes / s", "fleet-wide"],
  ["max_concurrent_inflight", "Concurrent requests", ""],
  ["max_memtable_bytes", "Memtable bytes / node", ""],
  ["max_cache_bytes", "Own block cache bytes / node", ""],
];

function QuotaInputs({ value, onChange }: { value: Record<string, string>; onChange: (v: Record<string, string>) => void }) {
  return (
    <div className="grid" style={{ gridTemplateColumns: "1fr 1fr", gap: 12 }}>
      {QUOTA_FIELDS.map(([k, l, h]) => (
        <Field key={k} label={l} hint={h || undefined} error={value[k] && !/^\d+$/.test(value[k]) ? "a whole number" : null}>
          <input className="input mono" placeholder="unlimited" value={value[k] ?? ""} onChange={(e) => onChange({ ...value, [k]: e.target.value.trim() })} />
        </Field>
      ))}
    </div>
  );
}

const quotasBody = (v: Record<string, string>) => Object.fromEntries(Object.entries(v).filter(([, x]) => x !== "").map(([k, x]) => [k, Number(x)]));
const quotasValid = (v: Record<string, string>) => Object.values(v).every((x) => x === "" || /^\d+$/.test(x));
const quotaStrings = (q: Quotas) => Object.fromEntries(QUOTA_FIELDS.map(([k]) => [k, q[k] != null ? String(q[k]) : ""]));

export function TenantsPage({ nav }: { nav: (r: string) => void }) {
  const { data, error, reload } = useLoad(() => api<{ tenants: Tenant[] }>("GET", "/api/ops/tenants"), [], 10_000);
  const [open, setOpen] = useState(false);
  const [q, setQ] = useState("");
  const rows = (data?.tenants ?? []).filter((t) => t.tenant_id.includes(q.toLowerCase()));
  return (
    <div className="page-wide">
      <PageHead title="Tenants" sub="Each tenant is an isolated workspace on the edge at <tenant>.<base domain>, with its own keys, quotas and tables."
        actions={<Button variant="primary" icon="plus" onClick={() => setOpen(true)}>New tenant</Button>} />
      <ErrorBox error={error} />
      <Card padded={false}>
        <div style={{ padding: "12px 16px", borderBottom: "1px solid var(--border)", display: "flex", gap: 10, alignItems: "center" }}>
          <div className="input-affix" style={{ maxWidth: 320, flex: 1 }}><span className="affix">filter</span><input className="input" style={{ marginLeft: 8 }} value={q} onChange={(e) => setQ(e.target.value)} placeholder="tenant id…" /></div>
          <div style={{ flex: 1 }} /><span className="muted" style={{ fontSize: 12 }}>{rows.length} of {data?.tenants.length ?? 0}</span>
        </div>
        {!data ? <Loading /> : rows.length === 0 ? <Empty>No tenants{q ? " match" : " yet"}.</Empty> : (
          <table className="t">
            <thead><tr><th>Tenant</th><th>Tier</th><th>Status</th><th>Tables</th><th>Keys</th><th>Endpoint</th><th>Created</th></tr></thead>
            <tbody>{rows.map((t) => (
              <tr key={t.tenant_id} style={{ cursor: "pointer" }} onClick={() => nav(`tenants/${enc(t.tenant_id)}`)}>
                <td><span className="mono" style={{ fontWeight: 500 }}>{t.tenant_id}</span></td>
                <td><Tag tone={t.tier === "DEDICATED" ? "accent" : "default"}>{t.tier.toLowerCase()}</Tag></td>
                <td><HealthTag value={t.status} /></td>
                <td><span className="num">{t.tables}</span></td>
                <td><span className="num">{t.keys}</span></td>
                <td><span className="mono muted" style={{ fontSize: 12 }}>{t.endpoint ?? "—"}</span></td>
                <td><span className="muted" style={{ fontSize: 12 }}>{fmtDate(t.created_at_ms)}</span></td>
              </tr>))}
            </tbody>
          </table>
        )}
      </Card>
      <NewTenantModal open={open} onClose={() => setOpen(false)} onCreated={(id) => { setOpen(false); reload(); nav(`tenants/${enc(id)}/keys`); }} />
    </div>
  );
}

function NewTenantModal({ open, onClose, onCreated }: { open: boolean; onClose: () => void; onCreated: (id: string) => void }) {
  const [id, setId] = useState("");
  const [tier, setTier] = useState("SHARED");
  const [quotas, setQuotas] = useState<Record<string, string>>({});
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState<unknown>(null);
  const toast = useToast();
  useEffect(() => { if (!open) { setId(""); setTier("SHARED"); setQuotas({}); setErr(null); setBusy(false); } }, [open]);
  const valid = TENANT_RE.test(id) && quotasValid(quotas);
  return (
    <Modal open={open} onClose={onClose} title="New tenant" width={560}
      footer={<><Button variant="ghost" onClick={onClose}>Cancel</Button><Button variant="primary" busy={busy} disabled={!valid} onClick={async () => {
        setBusy(true); setErr(null);
        try { await api("POST", "/api/ops/tenants", { tenant_id: id, tier, quotas: quotasBody(quotas) }); toast(`Tenant ${id} created — mint it a TENANT_ADMIN key`); onCreated(id); }
        catch (e) { setErr(e); setBusy(false); }
      }}>Create</Button></>}>
      <div className="col" style={{ gap: 16 }}>
        <Field label="Tenant id" required hint="A DNS label: lower-case letters, digits and '-'. It becomes the tenant's hostname." error={id && !TENANT_RE.test(id) ? "Not a DNS label" : null}>
          <input className="input mono" value={id} onChange={(e) => setId(e.target.value.toLowerCase().trim())} placeholder="acme" autoFocus />
        </Field>
        <Field label="Tier" hint="Dedicated tenants are placed only on nodes started with --pool dedicated for them.">
          <select className="select" value={tier} onChange={(e) => setTier(e.target.value)}><option value="SHARED">Shared</option><option value="DEDICATED">Dedicated</option></select>
        </Field>
        <div className="nav-label" style={{ padding: "4px 0 0" }}>Quotas (empty = unlimited)</div>
        <QuotaInputs value={quotas} onChange={setQuotas} />
        <ErrorBox error={err} />
      </div>
    </Modal>
  );
}

export function TenantDetail({ id, tab, sub, nav }: { id: string; tab: string; sub?: string; nav: (r: string) => void }) {
  const { data: t, error, reload } = useLoad(() => api<Tenant>("GET", `/api/ops/tenants/${enc(id)}`), [id]);
  const base = `tenants/${enc(id)}`;
  return (
    <div className="page-wide">
      <PageHead back={() => nav("tenants")}
        title={<span className="row" style={{ gap: 10 }}><span className="mono">{id}</span>{t && <HealthTag value={t.status} />}{t && <Tag>{t.tier.toLowerCase()}</Tag>}</span>}
        sub={t?.endpoint ? <span className="mono">{t.endpoint}</span> : null} />
      <ErrorBox error={error} />
      <Tabs active={tab} onPick={(x) => nav(`${base}/${x}`)} items={[{ id: "settings", label: "Settings" }, { id: "keys", label: "API keys" }, { id: "tables", label: "Tables" }]} />
      {!t ? <Loading /> : tab === "keys" ? <TenantKeys tenant={t} /> : tab === "tables" ? <TenantTables tenant={t} sub={sub} nav={nav} /> : <TenantSettings tenant={t} onSaved={reload} onDeleted={() => nav("tenants")} />}
    </div>
  );
}

function TenantSettings({ tenant, onSaved, onDeleted }: { tenant: Tenant; onSaved: () => void; onDeleted: () => void }) {
  const [quotas, setQuotas] = useState(quotaStrings(tenant.quotas));
  const [tier, setTier] = useState(tenant.tier);
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState<unknown>(null);
  const [suspend, setSuspend] = useState(false);
  const [del, setDel] = useState(false);
  const toast = useToast();
  const suspended = tenant.status === "SUSPENDED";
  const patch = async (body: object, msg: string) => {
    await api("PATCH", `/api/ops/tenants/${enc(tenant.tenant_id)}`, body);
    toast(msg); onSaved();
  };
  return (
    <div className="grid" style={{ gridTemplateColumns: "1fr 380px", gap: 20, alignItems: "flex-start" }}>
      <Card title="Quotas and tier" subtitle="Rates are enforced by the edge, divided across proxies. Changes apply within seconds.">
        <div className="col" style={{ gap: 16 }}>
          <Field label="Tier">
            <select className="select" value={tier} onChange={(e) => setTier(e.target.value)} style={{ maxWidth: 220 }}><option value="SHARED">Shared</option><option value="DEDICATED">Dedicated</option></select>
          </Field>
          <QuotaInputs value={quotas} onChange={setQuotas} />
          <ErrorBox error={err} />
          <div><Button variant="primary" busy={busy} disabled={!quotasValid(quotas)} onClick={async () => {
            setBusy(true); setErr(null);
            try { await patch({ tier, quotas: quotasBody(quotas) }, "Tenant updated"); } catch (e) { setErr(e); } finally { setBusy(false); }
          }}>Save</Button></div>
        </div>
      </Card>
      <div className="col" style={{ gap: 16 }}>
        <Card title="Tenant">
          <div className="kv-row"><span className="k">Tables</span><span className="num">{tenant.tables ?? "—"}</span></div>
          <div className="kv-row"><span className="k">Created</span><span>{fmtDate(tenant.created_at_ms)}</span></div>
          <div className="kv-row"><span className="k">Updated</span><span>{fmtAgo(tenant.updated_at_ms)}</span></div>
          <div className="kv-row"><span className="k">Customer portal</span><span className="mono" style={{ fontSize: 12 }}><a href="/cheaptable/" style={{ color: "var(--accent)" }}>/cheaptable/</a></span></div>
        </Card>
        <Card title="Danger zone">
          <div className="col" style={{ gap: 10 }}>
            {suspended
              ? <Button size="sm" icon="play" onClick={() => patch({ status: "ACTIVE" }, `${tenant.tenant_id} resumed`)} style={{ justifyContent: "flex-start" }}>Resume tenant</Button>
              : <Button size="sm" variant="danger" icon="lock" onClick={() => setSuspend(true)} style={{ justifyContent: "flex-start" }}>Suspend tenant…</Button>}
            <Button size="sm" variant="danger" icon="trash" onClick={() => setDel(true)} style={{ justifyContent: "flex-start" }}>Delete tenant…</Button>
            <div className="muted" style={{ fontSize: 11 }}>A tenant with tables cannot be deleted. Deleting revokes all its keys.</div>
          </div>
        </Card>
      </div>
      <ConfirmModal open={suspend} onClose={() => setSuspend(false)} title={`Suspend ${tenant.tenant_id}`} confirmText="Suspend"
        body="The edge answers 403 to every request for this tenant, and its portal sign-ins stop working. Data is kept; resume at any time."
        onConfirm={() => patch({ status: "SUSPENDED" }, `${tenant.tenant_id} suspended`)} />
      <ConfirmModal open={del} onClose={() => setDel(false)} title={`Delete ${tenant.tenant_id}`} confirmText="Delete tenant" typeToConfirm={tenant.tenant_id}
        body="Removes the tenant and revokes all its API keys."
        onConfirm={async () => { await api("DELETE", `/api/ops/tenants/${enc(tenant.tenant_id)}`); toast(`${tenant.tenant_id} deleted`, "warn"); onDeleted(); }} />
    </div>
  );
}

function TenantKeys({ tenant }: { tenant: Tenant }) {
  const { data, error, reload } = useLoad(() => api<{ keys: ApiKey[] }>("GET", `/api/ops/tenants/${enc(tenant.tenant_id)}/keys`), [tenant.tenant_id]);
  const [open, setOpen] = useState(false);
  return (
    <div className="col" style={{ gap: 16 }}>
      <ErrorBox error={error} />
      <Card title="API keys" subtitle="Hand a TENANT_ADMIN key to the customer: it signs them in to the /cheaptable portal." padded={false}
        actions={<Button size="sm" variant="primary" icon="plus" onClick={() => setOpen(true)}>New key</Button>}>
        {data ? <KeysTable keys={data.keys} onRevoke={async (k) => { await api("DELETE", `/api/ops/tenants/${enc(tenant.tenant_id)}/keys/${enc(k.key_id)}`); reload(); }} /> : <Loading />}
      </Card>
      <MintKeyModal open={open} tenant={tenant.tenant_id} onClose={() => { setOpen(false); reload(); }} onMint={(b) => api("POST", `/api/ops/tenants/${enc(tenant.tenant_id)}/keys`, b)} />
    </div>
  );
}

function TenantTables({ tenant, sub, nav }: { tenant: Tenant; sub?: string; nav: (r: string) => void }) {
  const t = enc(tenant.tenant_id);
  const { data, error, reload } = useLoad(() => api<{ tables: Table[] }>("GET", `/api/ops/tenants/${t}/tables`), [t], 5_000);
  const [open, setOpen] = useState(false);
  const [del, setDel] = useState<Table | null>(null);
  const toast = useToast();
  if (sub) return <TableShards tenant={tenant.tenant_id} name={sub} back={() => nav(`tenants/${t}/tables`)} />;
  return (
    <div className="col" style={{ gap: 16 }}>
      <ErrorBox error={error} />
      <Card title="Tables" padded={false} actions={<Button size="sm" variant="primary" icon="plus" onClick={() => setOpen(true)}>New table</Button>}>
        {!data ? <Loading /> : data.tables.length === 0 ? <Empty>No tables.</Empty> : (
          <table className="t">
            <thead><tr><th>Table</th><th>Mode</th><th>Shards</th><th>TTL</th><th>Status</th><th>Health</th><th></th></tr></thead>
            <tbody>{data.tables.map((x) => (
              <tr key={x.table_name} style={{ cursor: "pointer" }} onClick={() => nav(`tenants/${t}/tables/${enc(x.table_name)}`)}>
                <td><div className="mono" style={{ fontWeight: 500 }}>{x.table_name}</div><div className="mono faint" style={{ fontSize: 11 }}>{x.table_id}</div></td>
                <td><Tag>{modeLabel(x.durability_mode)}</Tag></td>
                <td><span className="num">{x.shard_count}</span></td>
                <td><span className="num muted">{fmtTtl(x.default_ttl_sec)}</span></td>
                <td><HealthTag value={x.status} />{x.error && <div className="muted" style={{ fontSize: 11 }}>{x.error}</div>}</td>
                <td><HealthSummary counts={x.shard_health} /></td>
                <td onClick={(e) => e.stopPropagation()} style={{ width: 40 }}><IconButton icon="trash" title="Delete table" onClick={() => setDel(x)} /></td>
              </tr>))}
            </tbody>
          </table>
        )}
      </Card>
      <OpsNewTable tenant={tenant.tenant_id} open={open} onClose={() => setOpen(false)} onCreated={() => { setOpen(false); reload(); }} />
      <ConfirmModal open={!!del} onClose={() => setDel(null)} title={`Delete ${del?.table_name}`} confirmText="Delete table" typeToConfirm={del?.table_name}
        body={<>Deletes <span className="mono">{tenant.tenant_id}/{del?.table_name}</span> and all its data, on the tenant's behalf.</>}
        onConfirm={async () => { await api("DELETE", `/api/ops/tenants/${t}/tables/${enc(del!.table_name)}`); toast(`Deleting ${del!.table_name}`, "warn"); reload(); }} />
    </div>
  );
}

function OpsNewTable({ tenant, open, onClose, onCreated }: { tenant: string; open: boolean; onClose: () => void; onCreated: () => void }) {
  const [name, setName] = useState("");
  const [mode, setMode] = useState("HA_MULTI_AZ");
  const [shards, setShards] = useState(4);
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState<unknown>(null);
  useEffect(() => { if (!open) { setName(""); setMode("HA_MULTI_AZ"); setShards(4); setErr(null); setBusy(false); } }, [open]);
  return (
    <Modal open={open} onClose={onClose} title={`New table for ${tenant}`} width={460}
      footer={<><Button variant="ghost" onClick={onClose}>Cancel</Button><Button variant="primary" busy={busy} disabled={!/^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$/.test(name)} onClick={async () => {
        setBusy(true); setErr(null);
        try { await api("POST", `/api/ops/tenants/${enc(tenant)}/tables`, { table_name: name, durability_mode: mode, shard_count: shards }); onCreated(); }
        catch (e) { setErr(e); setBusy(false); }
      }}>Create</Button></>}>
      <div className="col" style={{ gap: 14 }}>
        <Field label="Name" required><input className="input mono" value={name} onChange={(e) => setName(e.target.value.trim())} autoFocus /></Field>
        <Field label="Durability"><select className="select" value={mode} onChange={(e) => setMode(e.target.value)}><option value="HA_MULTI_AZ">HA · 3 AZ</option><option value="NON_HA_SINGLE_NODE">Non-HA</option></select></Field>
        <Field label="Shards"><input className="input mono" type="number" min={1} value={shards} onChange={(e) => setShards(Number(e.target.value))} /></Field>
        <ErrorBox error={err} />
      </div>
    </Modal>
  );
}

function TableShards({ tenant, name, back }: { tenant: string; name: string; back: () => void }) {
  const { data, error } = useLoad(() => api<{ table: Table; health: string; by_health: Record<string, number>; shards: Shard[] }>("GET", `/api/ops/tenants/${enc(tenant)}/tables/${enc(name)}/shards`), [tenant, name], 5_000);
  return (
    <div className="col" style={{ gap: 16 }}>
      <div className="row"><Button size="sm" variant="ghost" icon="chev_l" onClick={back}>Tables</Button><span className="mono">{name}</span>{data && <HealthTag value={data.table.status === "ACTIVE" ? data.health : data.table.status} />}</div>
      <ErrorBox error={error} />
      {data && <Code>{JSON.stringify({ table_id: data.table.table_id, mode: data.table.durability_mode, shard_count: data.table.shard_count, status: data.table.status }, null, 2)}</Code>}
      <Card title="Shard map" subtitle={data ? <HealthSummary counts={data.by_health} /> : null} padded={false}>{!data ? <Loading /> : <ShardTable shards={data.shards} />}</Card>
    </div>
  );
}
