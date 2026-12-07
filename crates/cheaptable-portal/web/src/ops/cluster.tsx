// Ops: overview, controllers, etcd, nodes (drain / undrain), shards.
import { useEffect, useState } from "react";
import { api, enc, fmtAgo, fmtBytes, fmtDate, useLoad } from "../shared/lib";
import { PageHead, Tabs } from "../shared/shell";
import { Button, Card, Empty, ErrorBox, Field, HealthTag, Loading, Modal, Stat, Switch, Tag, useToast } from "../shared/ui";
import { HealthSummary, Shard, ShardGrid, ShardTable } from "../shared/widgets";
import type { OpsSession } from "./main";

type Controller = { controller_id: string; endpoint: string; started_at_ms: number; leader: boolean; lease: string };
type Reach = { ok: boolean; latency_ms?: number; error?: string };
type Overview = {
  controllers: Controller[]; control: Reach; edge_reachable: boolean | null;
  etcd: { healthy: boolean; quorum: boolean; up: number; total: number; alarms: unknown[] };
  nodes: { total: number; by_state: Record<string, number>; by_az: Record<string, number> };
  shards: { total: number; by_health: Record<string, number>; problems: Shard[] };
  tenants: number; tables: { total: number; by_status: Record<string, number> };
};

const reachTag = (r: Reach | boolean | null | undefined) => {
  if (r == null) return <Tag>not configured</Tag>;
  const ok = typeof r === "boolean" ? r : r.ok;
  return ok ? <Tag tone="ok" dot pulse>up{typeof r !== "boolean" && r.latency_ms != null ? ` · ${r.latency_ms}ms` : ""}</Tag> : <Tag tone="danger" dot>down</Tag>;
};

export function OverviewPage({ nav }: { nav: (r: string) => void }) {
  const { data, error, reload } = useLoad(() => api<Overview>("GET", "/api/ops/overview"), [], 5_000);
  const leader = data?.controllers.find((c) => c.leader);
  const ready = data?.nodes.by_state.READY ?? 0;
  const healthy = data?.shards.by_health.healthy ?? 0;
  return (
    <div className="page">
      <PageHead title="Cluster overview" sub="etcd, the control plane, partition nodes and the edge. Refreshes every 5 s."
        actions={<Button variant="ghost" icon="refresh" onClick={reload}>Refresh</Button>} />
      <ErrorBox error={error} />
      {!data ? <Loading /> : (
        <div className="col" style={{ gap: 20 }}>
          <div className="grid" style={{ gridTemplateColumns: "repeat(4, 1fr)" }}>
            <Stat label="etcd" value={`${data.etcd.up}/${data.etcd.total}`} delta={data.etcd.quorum ? (data.etcd.healthy ? "quorum · healthy" : "quorum · degraded") : "NO QUORUM"} trend={data.etcd.healthy ? "up" : "down"} />
            <Stat label="Controller" value={leader ? leader.controller_id : "none"} delta={leader ? `leader since ${fmtAgo(leader.started_at_ms)}` : "no leader elected"} trend={leader && data.control.ok ? "up" : "down"} />
            <Stat label="Nodes ready" value={`${ready}/${data.nodes.total}`} delta={Object.entries(data.nodes.by_state).filter(([s]) => s !== "READY").map(([s, n]) => `${n} ${s.toLowerCase()}`).join(" · ") || "all ready"} trend={ready === data.nodes.total ? "up" : "down"} />
            <Stat label="Shards healthy" value={`${healthy}/${data.shards.total}`} delta={data.shards.total - healthy ? `${data.shards.total - healthy} need attention` : "all serving"} trend={healthy === data.shards.total ? "up" : "down"} />
          </div>
          <div className="grid" style={{ gridTemplateColumns: "1fr 360px", gap: 20, alignItems: "flex-start" }}>
            <Card title="Shards needing attention" subtitle={<HealthSummary counts={data.shards.by_health} />} padded={false}
              actions={<Button size="sm" variant="ghost" onClick={() => nav("shards")}>All shards</Button>}>
              {data.shards.problems.length ? <ShardTable shards={data.shards.problems} showTable /> : <Empty>Every shard is healthy.</Empty>}
            </Card>
            <div className="col" style={{ gap: 16 }}>
              <Card title="Services">
                <div className="kv-row"><span className="k">etcd</span><span>{data.etcd.quorum ? <Tag tone={data.etcd.healthy ? "ok" : "warn"} dot>{data.etcd.healthy ? "healthy" : "degraded"}</Tag> : <Tag tone="danger" dot>no quorum</Tag>}</span></div>
                <div className="kv-row"><span className="k">Control (gRPC)</span><span>{reachTag(data.control)}</span></div>
                <div className="kv-row"><span className="k">Edge (valkv-apg)</span><span>{reachTag(data.edge_reachable)}</span></div>
                {data.etcd.alarms.length > 0 && <div className="err-box" style={{ marginTop: 8 }}>{data.etcd.alarms.length} etcd alarm(s) active</div>}
              </Card>
              <Card title="Fleet">
                {Object.entries(data.nodes.by_az).map(([az, n]) => <div key={az} className="kv-row"><span className="k mono">{az}</span><span className="num">{n} node{n > 1 ? "s" : ""}</span></div>)}
                <div className="kv-row"><span className="k">Tenants</span><span className="num">{data.tenants}</span></div>
                <div className="kv-row"><span className="k">Tables</span><span className="num">{data.tables.total} <span className="muted">{Object.entries(data.tables.by_status).filter(([s]) => s !== "ACTIVE").map(([s, n]) => `· ${n} ${s.toLowerCase()}`).join(" ")}</span></span></div>
              </Card>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}

export function ClusterPage({ session }: { session: OpsSession }) {
  const { data, error, reload } = useLoad(() => api<{ controllers: Controller[]; control: Reach }>("GET", "/api/ops/controllers"), [], 5_000);
  return (
    <div className="page">
      <PageHead title="Controllers" sub="cheaptable-control instances in the etcd election. The oldest key leads; writes follow it."
        actions={<Button variant="ghost" icon="refresh" onClick={reload}>Refresh</Button>} />
      <ErrorBox error={error} />
      <div className="col" style={{ gap: 16 }}>
        <Card padded={false}>
          {!data ? <Loading /> : data.controllers.length === 0 ? <Empty>No controller holds the election. Tables cannot be created or failed over.</Empty> : (
            <table className="t">
              <thead><tr><th>Controller</th><th>Role</th><th>Endpoint</th><th>Started</th><th>Lease</th></tr></thead>
              <tbody>{data.controllers.map((c) => (
                <tr key={c.lease}>
                  <td><span className="mono" style={{ color: c.leader ? "var(--accent)" : undefined }}>{c.controller_id}</span></td>
                  <td>{c.leader ? <Tag tone="accent" dot>leader</Tag> : <Tag tone="info" dot>standby</Tag>}</td>
                  <td><span className="mono dim">{c.endpoint}</span></td>
                  <td><span className="muted" style={{ fontSize: 12 }} title={fmtDate(c.started_at_ms)}>{fmtAgo(c.started_at_ms)}</span></td>
                  <td><span className="mono faint">{c.lease}</span></td>
                </tr>))}
              </tbody>
            </table>
          )}
        </Card>
        <Card title="Portal connection">
          <div className="kv-row"><span className="k">Control endpoint</span><span className="mono">{session.control_endpoint} {data && reachTag(data.control)}</span></div>
          {data && !data.control.ok && <div className="kv-row"><span className="k">Error</span><span className="mono" style={{ color: "var(--danger)" }}>{data.control.error}</span></div>}
          <div className="kv-row"><span className="k">etcd</span><span className="mono dim">{session.etcd_endpoints.join(", ")}</span></div>
          <div className="kv-row"><span className="k">Edge</span><span className="mono dim">{session.edge ? `${session.edge.url} (*.${session.edge.base_domain})` : "not configured"}</span></div>
        </Card>
      </div>
    </div>
  );
}

type EtcdHealth = {
  healthy: boolean; quorum: boolean; up: number; total: number;
  endpoints: { endpoint: string; healthy: boolean; member_id?: string; is_leader?: boolean; version?: string; db_size?: number; raft_term?: number; raft_index?: number; latency_ms?: number; error?: string; errors?: string[] }[];
  members: { id: string; name: string; peer_urls: string[]; client_urls: string[]; is_learner: boolean }[];
  alarms: { member_id: string; alarm: string }[];
};

export function EtcdPage() {
  const { data, error, reload } = useLoad(() => api<EtcdHealth>("GET", "/api/ops/etcd"), [], 5_000);
  return (
    <div className="page">
      <PageHead title="etcd" sub="The metadata store: tenants, tables, shard assignments, node leases, the controller election."
        actions={<Button variant="ghost" icon="refresh" onClick={reload}>Refresh</Button>} />
      <ErrorBox error={error} />
      {!data ? <Loading /> : (
        <div className="col" style={{ gap: 16 }}>
          <div className="grid" style={{ gridTemplateColumns: "repeat(3, 1fr)" }}>
            <Stat label="Quorum" value={data.quorum ? "yes" : "NO"} delta={`${data.up} of ${data.total} members answer`} trend={data.quorum ? "up" : "down"} />
            <Stat label="Leader" value={data.endpoints.find((e) => e.is_leader)?.member_id ?? "—"} delta={data.members.find((m) => m.id === data.endpoints.find((e) => e.is_leader)?.member_id)?.name ?? ""} />
            <Stat label="Alarms" value={data.alarms.length} delta={data.alarms.map((a) => `${a.alarm} on ${a.member_id}`).join(", ") || "none"} trend={data.alarms.length ? "down" : "up"} />
          </div>
          <Card title="Endpoints" subtitle="Status from each configured client endpoint." padded={false}>
            <table className="t">
              <thead><tr><th>Endpoint</th><th>Health</th><th>Member</th><th>Version</th><th>DB size</th><th>Raft term / index</th><th>Latency</th></tr></thead>
              <tbody>{data.endpoints.map((e) => (
                <tr key={e.endpoint}>
                  <td><span className="mono">{e.endpoint}</span></td>
                  <td>{e.healthy ? <Tag tone="ok" dot pulse>healthy</Tag> : <Tag tone="danger" dot>{e.error ?? "unhealthy"}</Tag>}</td>
                  <td><span className="mono dim">{e.member_id ?? "—"}</span> {e.is_leader && <Tag tone="accent">leader</Tag>}</td>
                  <td><span className="mono muted">{e.version ?? "—"}</span></td>
                  <td><span className="num">{fmtBytes(e.db_size)}</span></td>
                  <td><span className="num muted">{e.raft_term ?? "—"} / {e.raft_index ?? "—"}</span></td>
                  <td><span className="num muted">{e.latency_ms != null ? `${e.latency_ms} ms` : "—"}</span></td>
                </tr>))}
              </tbody>
            </table>
          </Card>
          <Card title="Members" padded={false}>
            {data.members.length === 0 ? <Empty>Could not list members.</Empty> : (
              <table className="t">
                <thead><tr><th>Name</th><th>Id</th><th>Peer URLs</th><th>Client URLs</th></tr></thead>
                <tbody>{data.members.map((m) => (
                  <tr key={m.id}>
                    <td>{m.name || <span className="muted">(unstarted)</span>} {m.is_learner && <Tag tone="info">learner</Tag>}</td>
                    <td><span className="mono dim">{m.id}</span></td>
                    <td><span className="mono muted" style={{ fontSize: 12 }}>{m.peer_urls.join(", ")}</span></td>
                    <td><span className="mono muted" style={{ fontSize: 12 }}>{m.client_urls.join(", ")}</span></td>
                  </tr>))}
                </tbody>
              </table>
            )}
          </Card>
        </div>
      )}
    </div>
  );
}

type NodeRow = {
  node_id: string; state: string; az: string | null; grpc_addr: string | null; pool: string | null; dedicated_tenant_id: string | null; version: string | null;
  started_at_ms: number | null; capacity: { nvme_total_bytes: number; nvme_free_bytes: number; max_shards: number; max_primaries: number } | null;
  primaries: number; backups: number; reports: Record<string, number> | null; drain: { requested_at_ms: number; force: boolean } | null;
};

function DrainModal({ node, onClose, onDone }: { node: NodeRow | null; onClose: () => void; onDone: () => void }) {
  const [force, setForce] = useState(false);
  const [timeout, setTimeoutSec] = useState(20);
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState<unknown>(null);
  const [result, setResult] = useState<{ moved_shards: number; remaining_shards: number; complete: boolean; errors: string[] } | null>(null);
  const toast = useToast();
  useEffect(() => { if (!node) { setForce(false); setTimeoutSec(20); setErr(null); setResult(null); setBusy(false); } }, [node]);
  return (
    <Modal open={!!node} onClose={onClose} title={`Drain ${node?.node_id}`} width={500}
      footer={result ? <Button variant="primary" onClick={() => { onDone(); onClose(); }}>Done</Button> : <>
        <Button variant="ghost" onClick={onClose}>Cancel</Button>
        <Button variant={force ? "danger" : "primary"} busy={busy} onClick={async () => {
          setBusy(true); setErr(null);
          try {
            const r = await api("POST", `/api/ops/nodes/${enc(node!.node_id)}/drain`, { force, timeout_sec: timeout });
            setResult(r);
            toast(r.complete ? `${node!.node_id} drained` : `${node!.node_id} draining: ${r.remaining_shards} shard(s) left`, r.complete ? "ok" : "warn");
          } catch (e) { setErr(e); } finally { setBusy(false); }
        }}>{force ? "Force drain" : "Drain"}</Button>
      </>}>
      {result ? (
        <div className="col" style={{ gap: 10 }}>
          <div className="kv-row"><span className="k">Moved</span><span className="num">{result.moved_shards}</span></div>
          <div className="kv-row"><span className="k">Remaining</span><span className="num">{result.remaining_shards}</span></div>
          <div className="kv-row"><span className="k">Complete</span><span>{result.complete ? <Tag tone="ok">yes</Tag> : <Tag tone="warn">not yet — continues in the background</Tag>}</span></div>
          {result.errors.map((e, i) => <div key={i} className="err-box">{e}</div>)}
        </div>
      ) : (
        <div className="col" style={{ gap: 16 }}>
          <div className="dim" style={{ fontSize: 13 }}>
            Moves every shard off <span className="mono">{node?.node_id}</span> ({node?.primaries} primaries, {node?.backups} backups) and keeps new ones away until undrained.
            Graceful by default: a primary moves only after the node flushed it to S3 and stopped serving it.
          </div>
          <div className="row" style={{ gap: 10 }}>
            <Switch checked={force} onChange={setForce} />
            <div><div style={{ fontWeight: 500 }}>Force</div><div className="muted" style={{ fontSize: 12 }}>Move without the node's confirmation. Writes it has not flushed are lost.</div></div>
          </div>
          {force && <div className="warn-box">Use force only for a node that is gone and will not come back.</div>}
          <Field label="Wait up to (seconds)" hint="The call returns then; the drain carries on either way.">
            <input className="input mono" type="number" min={1} max={120} value={timeout} onChange={(e) => setTimeoutSec(Number(e.target.value))} style={{ maxWidth: 120 }} />
          </Field>
          <ErrorBox error={err} />
        </div>
      )}
    </Modal>
  );
}

function useUndrain(reload: () => void) {
  const toast = useToast();
  return async (n: NodeRow) => {
    try { await api("POST", `/api/ops/nodes/${enc(n.node_id)}/undrain`); toast(`${n.node_id} back in service`); reload(); }
    catch (e) { toast(String((e as Error).message), "danger"); }
  };
}

const capacityText = (n: NodeRow) => n.capacity ? `${fmtBytes(n.capacity.nvme_free_bytes)} free of ${fmtBytes(n.capacity.nvme_total_bytes)}` : "—";

export function NodesPage({ nav }: { nav: (r: string) => void }) {
  const { data, error, reload } = useLoad(() => api<{ nodes: NodeRow[] }>("GET", "/api/ops/nodes"), [], 5_000);
  const [draining, setDraining] = useState<NodeRow | null>(null);
  const undrain = useUndrain(reload);
  return (
    <div className="page-wide">
      <PageHead title="Nodes" sub="Partition nodes registered in etcd (3 s leases), plus nodes shards still name whose lease expired (down)."
        actions={<Button variant="ghost" icon="refresh" onClick={reload}>Refresh</Button>} />
      <ErrorBox error={error} />
      <Card padded={false}>
        {!data ? <Loading /> : data.nodes.length === 0 ? <Empty>No nodes registered.</Empty> : (
          <table className="t">
            <thead><tr><th>Node</th><th>AZ</th><th>State</th><th>Primaries</th><th>Backups</th><th>Reports</th><th>NVMe</th><th>Up since</th><th></th></tr></thead>
            <tbody>{data.nodes.map((n) => (
              <tr key={n.node_id} style={{ cursor: "pointer" }} onClick={() => nav(`nodes/${enc(n.node_id)}`)}>
                <td><div className="mono" style={{ fontWeight: 500 }}>{n.node_id}</div><div className="mono faint" style={{ fontSize: 11 }}>{n.grpc_addr ?? "—"}{n.pool === "DEDICATED" ? ` · dedicated ${n.dedicated_tenant_id}` : ""}</div></td>
                <td><span className="mono dim">{n.az ?? "—"}</span></td>
                <td><HealthTag value={n.state} />{n.drain?.force && <Tag tone="danger">forced</Tag>}</td>
                <td><span className="num">{n.primaries}</span></td>
                <td><span className="num">{n.backups}</span></td>
                <td>{n.reports ? <div className="row" style={{ gap: 4 }}>{Object.entries(n.reports).map(([s, c]) => <Tag key={s} tone={s === "ready" ? "ok" : "danger"}>{c} {s}</Tag>)}</div> : <span className="faint">—</span>}</td>
                <td><span className="muted" style={{ fontSize: 12 }}>{capacityText(n)}</span></td>
                <td><span className="muted" style={{ fontSize: 12 }}>{fmtAgo(n.started_at_ms)}</span></td>
                <td onClick={(e) => e.stopPropagation()} style={{ width: 110 }}>
                  {n.state === "DRAINING" ? <Button size="sm" onClick={() => undrain(n)}>Undrain</Button>
                    : n.state !== "STOPPING" && <Button size="sm" variant={n.state === "DOWN" ? "danger" : "default"} onClick={() => setDraining(n)}>Drain…</Button>}
                </td>
              </tr>))}
            </tbody>
          </table>
        )}
      </Card>
      <DrainModal node={draining} onClose={() => setDraining(null)} onDone={reload} />
    </div>
  );
}

type NodeShard = { tenant_id?: string; table_name?: string; table_id: string; shard_id: number; role: string; state: string; epoch: number; health: string; report: { state: string; applied_lsn: number; epoch: number; error?: string | null } | null };

export function NodeDetail({ id, nav }: { id: string; nav: (r: string) => void }) {
  const { data, error, reload } = useLoad(() => api<{ node: NodeRow; shards: NodeShard[] }>("GET", `/api/ops/nodes/${enc(id)}`), [id], 5_000);
  const [draining, setDraining] = useState<NodeRow | null>(null);
  const undrain = useUndrain(reload);
  const n = data?.node;
  return (
    <div className="page-wide">
      <PageHead back={() => nav("nodes")} title={<span className="row" style={{ gap: 10 }}><span className="mono">{id}</span>{n && <HealthTag value={n.state} />}</span>}
        sub={n ? <span className="mono">{n.az} · {n.grpc_addr} · {n.version ? `v${n.version}` : ""}</span> : null}
        actions={n && (n.state === "DRAINING" ? <Button onClick={() => undrain(n)}>Undrain</Button> : n.state !== "STOPPING" && <Button variant="danger" icon="upload" onClick={() => setDraining(n)}>Drain…</Button>)} />
      <ErrorBox error={error} />
      {!n ? <Loading /> : (
        <div className="grid" style={{ gridTemplateColumns: "1fr 340px", gap: 20, alignItems: "flex-start" }}>
          <Card title="Shards" subtitle={`${n.primaries} primary/owner · ${n.backups} backup`} padded={false}>
            {data!.shards.length === 0 ? <Empty>This node hosts nothing.</Empty> : (
              <table className="t">
                <thead><tr><th>Table</th><th>Shard</th><th>Role</th><th>Health</th><th>Epoch</th><th>Report</th></tr></thead>
                <tbody>{data!.shards.map((s) => (
                  <tr key={`${s.table_id}/${s.shard_id}`}>
                    <td><span className="mono dim">{s.tenant_id ? `${s.tenant_id}/${s.table_name}` : s.table_id}</span></td>
                    <td><span className="num">{s.shard_id}</span></td>
                    <td>{s.role === "backup" ? <Tag tone="info">backup</Tag> : <Tag tone="accent">{s.role}</Tag>}</td>
                    <td><HealthTag value={s.health} /></td>
                    <td><span className="num">{s.epoch}</span></td>
                    <td className="wrap">{s.report ? <span className="mono muted" style={{ fontSize: 12 }}>{s.report.state} · lsn {s.report.applied_lsn}{s.report.error ? <span style={{ color: "var(--danger)" }}> · {s.report.error}</span> : null}</span> : <span className="faint">no report</span>}</td>
                  </tr>))}
                </tbody>
              </table>
            )}
          </Card>
          <Card title="Node">
            <div className="kv-row"><span className="k">Pool</span><span className="mono">{n.pool ?? "—"}{n.dedicated_tenant_id ? ` (${n.dedicated_tenant_id})` : ""}</span></div>
            <div className="kv-row"><span className="k">WAL / API</span><span className="mono dim" style={{ fontSize: 12 }}>{n.grpc_addr}</span></div>
            <div className="kv-row"><span className="k">NVMe</span><span>{capacityText(n)}</span></div>
            <div className="kv-row"><span className="k">Max shards</span><span className="num">{n.capacity?.max_shards || "—"}</span></div>
            <div className="kv-row"><span className="k">Max primaries</span><span className="num">{n.capacity?.max_primaries || "—"}</span></div>
            <div className="kv-row"><span className="k">Started</span><span>{fmtDate(n.started_at_ms)}</span></div>
            {n.drain && <div className="kv-row"><span className="k">Drain requested</span><span>{fmtAgo(n.drain.requested_at_ms)}{n.drain.force ? " (forced)" : ""}</span></div>}
          </Card>
        </div>
      )}
      <DrainModal node={draining} onClose={() => setDraining(null)} onDone={reload} />
    </div>
  );
}

export function ShardsPage() {
  const { data, error, reload } = useLoad(() => api<{ by_health: Record<string, number>; shards: Shard[] }>("GET", "/api/ops/shards"), [], 5_000);
  const [filter, setFilter] = useState("all");
  const counts = data?.by_health ?? {};
  const shown = (data?.shards ?? []).filter((s) => filter === "all" || (filter === "problems" ? s.health !== "healthy" : s.health === filter));
  return (
    <div className="page-wide">
      <PageHead title="Shards" sub="Every shard assignment in etcd, its members and what each member reports."
        actions={<Button variant="ghost" icon="refresh" onClick={reload}>Refresh</Button>} />
      <ErrorBox error={error} />
      {data && <div style={{ marginBottom: 16 }}><Card title="Map" subtitle={<HealthSummary counts={counts} />}><ShardGrid shards={data.shards} /></Card></div>}
      <Tabs active={filter} onPick={setFilter} items={[
        { id: "all", label: "All", count: data?.shards.length },
        { id: "problems", label: "Needs attention", count: (data?.shards.length ?? 0) - (counts.healthy ?? 0) },
        ...Object.keys(counts).map((h) => ({ id: h, label: h, count: counts[h] })),
      ]} />
      <Card padded={false}>{!data ? <Loading /> : <ShardTable shards={shown} showTable />}</Card>
    </div>
  );
}
