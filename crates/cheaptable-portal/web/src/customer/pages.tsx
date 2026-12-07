// Customer overview, API keys and health pages.
import { useState } from "react";
import { api, enc, fmtCount, modeLabel, useLoad } from "../shared/lib";
import { PageHead } from "../shared/shell";
import { Button, Card, Code, Empty, ErrorBox, HealthTag, Loading, Stat, Tag } from "../shared/ui";
import { ApiKey, HealthSummary, KeysTable, MintKeyModal, Shard, ShardGrid, ShardTable } from "../shared/widgets";
import type { Session } from "./main";

export type TableRow = {
  table_name: string; durability_mode: string; non_ha_wal_sync?: string | null; shard_count: number; status: string;
  default_ttl_sec: number; created_at_ms: number; error?: string | null; health: string; shard_health: Record<string, number>;
};
export type Overview = { tenant: Session["tenant"]; tables: TableRow[]; shards: number; keys: number; edge_reachable: boolean | null };

export const quotaText = (q: Record<string, number | null>) => {
  const parts = [
    q.max_tables != null && `${q.max_tables} tables`,
    q.max_shards != null && `${q.max_shards} shards`,
    q.max_wcu != null && `${fmtCount(q.max_wcu)} writes/s`,
    q.max_rcu != null && `${fmtCount(q.max_rcu)} reads/s`,
  ].filter(Boolean);
  return parts.length ? parts.join(" · ") : "unlimited";
};

export function OverviewPage({ session, nav }: { session: Session; nav: (r: string) => void }) {
  const { data, error } = useLoad(() => api<Overview>("GET", "/api/customer/overview"), [], 10_000);
  const ep = session.tenant.endpoint ?? "https://<your-endpoint>";
  const unhealthy = data?.tables.filter((t) => t.health !== "healthy" && t.health !== "empty") ?? [];
  return (
    <div className="page">
      <PageHead title="Overview" sub="Azure-Table-style key-value storage at object-storage prices: partition keys, row keys, ETags, entity group transactions."
        actions={<Button variant="primary" icon="plus" onClick={() => nav("new-table")}>New table</Button>} />
      <ErrorBox error={error} />
      {!data ? <Loading /> : (
        <div className="col" style={{ gap: 20 }}>
          <div className="grid" style={{ gridTemplateColumns: "repeat(4, 1fr)" }}>
            <Stat label="Tables" value={data.tables.length} delta={session.tenant.quotas.max_tables != null ? `of ${session.tenant.quotas.max_tables} allowed` : "no table quota"} />
            <Stat label="Shards" value={data.shards} delta={session.tenant.quotas.max_shards != null ? `of ${session.tenant.quotas.max_shards} allowed` : "no shard quota"} />
            <Stat label="API keys" value={data.keys} delta="tenant-scoped" />
            <Stat label="Health" value={unhealthy.length ? `${unhealthy.length} issue${unhealthy.length > 1 ? "s" : ""}` : "OK"} delta={unhealthy.length ? unhealthy.map((t) => t.table_name).join(", ") : "all shards serving"} trend={unhealthy.length ? "down" : "up"} />
          </div>
          <div className="grid" style={{ gridTemplateColumns: "1fr 380px", alignItems: "flex-start", gap: 20 }}>
            <Card title="Tables" padded={false} actions={<Button size="sm" variant="ghost" onClick={() => nav("tables")}>View all</Button>}>
              {data.tables.length === 0 ? <Empty>No tables yet. <a style={{ color: "var(--accent)", cursor: "pointer" }} onClick={() => nav("new-table")}>Create one →</a></Empty> : (
                <table className="t">
                  <thead><tr><th>Name</th><th>Mode</th><th>Shards</th><th>Health</th></tr></thead>
                  <tbody>{data.tables.slice(0, 8).map((t) => (
                    <tr key={t.table_name} style={{ cursor: "pointer" }} onClick={() => nav(`tables/${enc(t.table_name)}`)}>
                      <td><div className="row" style={{ gap: 12 }}><div className="product-icon pi-kv">KV</div><div><div style={{ fontWeight: 500 }}>{t.table_name}</div><div className="mono muted" style={{ fontSize: 11 }}>/v1/tables/{t.table_name}</div></div></div></td>
                      <td><Tag>{modeLabel(t.durability_mode)}</Tag></td>
                      <td><span className="num">{t.shard_count}</span></td>
                      <td>{t.status === "ACTIVE" ? <HealthTag value={t.health} /> : <HealthTag value={t.status} />}</td>
                    </tr>))}
                  </tbody>
                </table>
              )}
            </Card>
            <div className="col" style={{ gap: 16 }}>
              <Card title="Endpoint" subtitle="Send x-api-key with every request.">
                <div className="col" style={{ gap: 10 }}>
                  <Code>{ep}</Code>
                  <div className="row" style={{ gap: 8, fontSize: 12 }}>
                    <span className="muted">Edge</span>
                    {data.edge_reachable == null ? <Tag>not configured</Tag> : data.edge_reachable ? <Tag tone="ok" dot>reachable</Tag> : <Tag tone="danger" dot>unreachable</Tag>}
                  </div>
                </div>
              </Card>
              <Card title="Plan">
                <div className="kv-row"><span className="k">Tier</span><span className="mono">{session.tenant.tier.toLowerCase()}</span></div>
                <div className="kv-row"><span className="k">Status</span><span><HealthTag value={session.tenant.status} /></span></div>
                <div className="kv-row"><span className="k">Quotas</span><span className="mono dim" style={{ fontSize: 12 }}>{quotaText(session.tenant.quotas)}</span></div>
              </Card>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}

export function KeysPage({ session }: { session: Session }) {
  const { data, error, reload } = useLoad(() => api<{ keys: ApiKey[] }>("GET", "/api/customer/keys"));
  const [open, setOpen] = useState(false);
  return (
    <div className="page">
      <PageHead title="API keys" sub="Keys are scoped to this tenant. The edge checks them on every request; revoked keys stop working within seconds."
        actions={<Button variant="primary" icon="plus" onClick={() => setOpen(true)}>New key</Button>} />
      <ErrorBox error={error} />
      <Card padded={false}>{data ? <KeysTable keys={data.keys} onRevoke={async (k) => { await api("DELETE", `/api/customer/keys/${enc(k.key_id)}`); reload(); }} /> : <Loading />}</Card>
      <div className="muted" style={{ fontSize: 12, marginTop: 14 }}>Use a key as <span className="mono">x-api-key: ct_live_…</span> against <span className="mono">{session.tenant.endpoint}</span>.</div>
      <MintKeyModal open={open} tenant={session.tenant.tenant_id} onClose={() => { setOpen(false); reload(); }} onMint={(b) => api("POST", "/api/customer/keys", b)} />
    </div>
  );
}

type TableHealth = { table: { table_name: string; status: string }; health: string; by_health: Record<string, number>; shards: Shard[] };

export function HealthPage({ nav }: { nav: (r: string) => void }) {
  const { data, error } = useLoad(async () => {
    const o = await api<Overview>("GET", "/api/customer/overview");
    const details = await Promise.all(o.tables.map((t) => api<TableHealth>("GET", `/api/customer/tables/${enc(t.table_name)}/health`).catch(() => null)));
    return { o, details: details.filter(Boolean) as TableHealth[] };
  }, [], 5_000);
  return (
    <div className="page">
      <PageHead title="Health" sub="Every shard of every table: whether its primary serves and its replicas keep up. Refreshes every 5 s." />
      <ErrorBox error={error} />
      {!data ? <Loading /> : (
        <div className="col" style={{ gap: 16 }}>
          <Card title="Edge" subtitle="The public proxy your clients connect to.">
            <div className="row">{data.o.edge_reachable == null ? <Tag>not configured</Tag> : data.o.edge_reachable ? <Tag tone="ok" dot pulse>reachable</Tag> : <Tag tone="danger" dot>unreachable</Tag>}<span className="mono muted" style={{ fontSize: 12 }}>{data.o.tenant.endpoint}</span></div>
          </Card>
          {data.details.length === 0 && <Card><Empty>No tables yet.</Empty></Card>}
          {data.details.map((d) => (
            <Card key={d.table.table_name} title={<span className="row" style={{ gap: 10 }}>{d.table.table_name} <HealthTag value={d.table.status === "ACTIVE" ? d.health : d.table.status} /></span>}
              subtitle={<HealthSummary counts={d.by_health} />}
              actions={<Button size="sm" variant="ghost" onClick={() => nav(`tables/${enc(d.table.table_name)}/health`)}>Details</Button>}>
              <ShardGrid shards={d.shards} />
            </Card>
          ))}
        </div>
      )}
    </div>
  );
}

export { ShardTable };
