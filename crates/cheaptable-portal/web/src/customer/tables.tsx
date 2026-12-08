// Customer tables: list, create, and per-table explorer / health / connect / settings.
// Table management and data go through the public edge with the session's key.
import { useEffect, useState } from "react";
import { api, enc, fmtDate, fmtTtl, modeLabel, useLoad } from "../shared/lib";
import { PageHead, Tabs } from "../shared/shell";
import { Button, Card, Code, ConfirmModal, Empty, ErrorBox, Field, HealthTag, IconButton, Loading, Modal, Tag, copy, useToast } from "../shared/ui";
import { HealthSummary, Shard, ShardGrid, ShardTable } from "../shared/widgets";
import type { Session } from "./main";
import { Overview, TableRow } from "./pages";

const EDGE = "/api/customer/edge/v1/tables";
const TABLE_RE = /^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$/;

export function TablesPage({ session, nav, openNew }: { session: Session; nav: (r: string) => void; openNew?: boolean }) {
  const { data, error, reload } = useLoad(() => api<Overview>("GET", "/api/customer/overview"), [], 5_000);
  const [q, setQ] = useState("");
  const [open, setOpen] = useState(!!openNew);
  useEffect(() => setOpen(!!openNew), [openNew]);
  const rows = (data?.tables ?? []).filter((t) => t.table_name.toLowerCase().includes(q.toLowerCase()));
  return (
    <div className="page">
      <PageHead title="Tables" sub="Each table is split into shards by partition key hash. HA tables keep three replicas in three availability zones."
        actions={<Button variant="primary" icon="plus" onClick={() => setOpen(true)}>New table</Button>} />
      <ErrorBox error={error} />
      <Card padded={false}>
        <div style={{ padding: "12px 16px", display: "flex", gap: 10, alignItems: "center", borderBottom: "1px solid var(--border)" }}>
          <div className="input-affix" style={{ flex: 1, maxWidth: 320 }}>
            <span className="affix">filter</span>
            <input className="input" placeholder="table name…" value={q} onChange={(e) => setQ(e.target.value)} style={{ marginLeft: 8 }} />
          </div>
          <div style={{ flex: 1 }} />
          <span className="muted" style={{ fontSize: 12 }}>{rows.length} of {data?.tables.length ?? 0}</span>
        </div>
        {!data ? <Loading /> : rows.length === 0 ? <Empty>No tables{q ? " match" : " yet"}.</Empty> : (
          <table className="t">
            <thead><tr><th>Name</th><th>Mode</th><th>Shards</th><th>Default TTL</th><th>Status</th><th>Health</th><th>Created</th></tr></thead>
            <tbody>{rows.map((t) => (
              <tr key={t.table_name} style={{ cursor: "pointer" }} onClick={() => nav(`tables/${enc(t.table_name)}`)}>
                <td><div className="row" style={{ gap: 12 }}><div className="product-icon pi-kv">KV</div><div><div style={{ fontWeight: 500 }}>{t.table_name}</div><div className="mono muted" style={{ fontSize: 11 }}>/v1/tables/{t.table_name}</div></div></div></td>
                <td><Tag>{modeLabel(t.durability_mode)}{t.non_ha_wal_sync === "BUFFERED" ? " · buffered" : ""}</Tag></td>
                <td><span className="num">{t.shard_count}</span></td>
                <td><span className="num muted">{fmtTtl(t.default_ttl_sec)}</span></td>
                <td><HealthTag value={t.status} />{t.error && <div className="muted" style={{ fontSize: 11, marginTop: 4 }}>{t.error}</div>}</td>
                <td>{t.status === "ACTIVE" ? <HealthSummary counts={t.shard_health} /> : <span className="faint">—</span>}</td>
                <td><span className="muted" style={{ fontSize: 12 }}>{fmtDate(t.created_at_ms)}</span></td>
              </tr>))}
            </tbody>
          </table>
        )}
      </Card>
      <NewTableModal open={open} onClose={() => { setOpen(false); if (openNew) nav("tables"); }} session={session}
        onCreated={(name) => { setOpen(false); reload(); nav(`tables/${enc(name)}`); }} />
    </div>
  );
}

function NewTableModal({ open, onClose, onCreated, session }: { open: boolean; onClose: () => void; onCreated: (name: string) => void; session: Session }) {
  const [name, setName] = useState("");
  const [mode, setMode] = useState<"HA_MULTI_AZ" | "NON_HA_SINGLE_NODE">("HA_MULTI_AZ");
  const [sync, setSync] = useState<"FSYNC" | "BUFFERED">("FSYNC");
  const [shards, setShards] = useState(4);
  const [ttl, setTtl] = useState("");
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState<unknown>(null);
  const toast = useToast();
  useEffect(() => { if (!open) { setName(""); setMode("HA_MULTI_AZ"); setSync("FSYNC"); setShards(4); setTtl(""); setErr(null); setBusy(false); } }, [open]);
  const valid = TABLE_RE.test(name) && shards >= 1 && shards <= 1024 && (ttl === "" || /^\d+$/.test(ttl));
  return (
    <Modal open={open} onClose={onClose} title="New table" width={520}
      footer={<>
        <Button variant="ghost" onClick={onClose}>Cancel</Button>
        <Button variant="primary" icon="bolt" disabled={!valid} busy={busy} onClick={async () => {
          setBusy(true); setErr(null);
          try {
            await api("POST", EDGE, {
              table_name: name, durability_mode: mode, shard_count: shards,
              ...(mode === "NON_HA_SINGLE_NODE" ? { non_ha_wal_sync: sync } : {}),
              ...(ttl ? { default_ttl_sec: Number(ttl) } : {}),
            });
            toast(`Table ${name} created`);
            onCreated(name);
          } catch (e) { setErr(e); setBusy(false); }
        }}>Create</Button>
      </>}>
      <div className="col" style={{ gap: 18 }}>
        <Field label="Name" required hint="Letters, digits, '-' and '_'." error={name && !TABLE_RE.test(name) ? "Not a valid table name" : null}>
          <div className="input-affix"><span className="affix">/v1/tables/</span><input className="input mono" placeholder="orders" autoFocus value={name} onChange={(e) => setName(e.target.value.trim())} /></div>
          {name && session.tenant.endpoint && <div className="muted" style={{ fontSize: 11, marginTop: 4 }}>Endpoint: <span className="mono" style={{ color: "var(--accent)" }}>{session.tenant.endpoint}/v1/tables/{name}</span></div>}
        </Field>
        <Field label="Durability">
          <div className="row" style={{ gap: 8 }}>
            {([["HA_MULTI_AZ", "HA", "3 replicas · 3 AZs · quorum writes"], ["NON_HA_SINGLE_NODE", "Non-HA", "1 node · cheapest · S3 recovery"]] as const).map(([v, l, d]) => (
              <div key={v} onClick={() => setMode(v)} style={{ flex: 1, padding: 14, borderRadius: 8, cursor: "pointer", textAlign: "center", border: `1px solid ${mode === v ? "var(--accent)" : "var(--border)"}`, background: mode === v ? "oklch(0.18 0.04 115 / 0.4)" : "var(--surface-1)" }}>
                <div className="num" style={{ fontSize: 18, fontWeight: 500 }}>{l}</div>
                <div className="muted" style={{ fontSize: 11, marginTop: 4 }}>{d}</div>
              </div>
            ))}
          </div>
        </Field>
        {mode === "NON_HA_SINGLE_NODE" && (
          <Field label="WAL sync" hint="FSYNC acknowledges after the WAL is on disk; BUFFERED is faster and can lose the last writes on a crash.">
            <select className="select" value={sync} onChange={(e) => setSync(e.target.value as any)}><option value="FSYNC">FSYNC</option><option value="BUFFERED">BUFFERED</option></select>
          </Field>
        )}
        <div className="grid" style={{ gridTemplateColumns: "1fr 1fr" }}>
          <Field label="Shards" hint="More shards spread load over more nodes.">
            <input className="input mono" type="number" min={1} max={1024} value={shards} onChange={(e) => setShards(Number(e.target.value))} />
          </Field>
          <Field label="Default TTL (seconds)" hint="Empty: entities never expire.">
            <input className="input mono" placeholder="none" value={ttl} onChange={(e) => setTtl(e.target.value.trim())} />
          </Field>
        </div>
        <ErrorBox error={err} />
      </div>
    </Modal>
  );
}

type Health = { table: TableRow & { table_id: string; updated_at_ms: number; tags: Record<string, string> }; health: string; by_health: Record<string, number>; shards: Shard[] };

export function TableDetail({ session, name, tab, nav }: { session: Session; name: string; tab: string; nav: (r: string) => void }) {
  const { data, error, reload } = useLoad(() => api<Health>("GET", `/api/customer/tables/${enc(name)}/health`), [name], 5_000);
  const t = data?.table;
  const base = `tables/${enc(name)}`;
  return (
    <div className="page-wide">
      <PageHead back={() => nav("tables")}
        title={<span className="row" style={{ gap: 10 }}>{name} {t && <HealthTag value={t.status === "ACTIVE" ? data!.health : t.status} />}</span>}
        sub={t ? <span className="mono">/v1/tables/{name} · {modeLabel(t.durability_mode)} · {t.shard_count} shards · TTL {fmtTtl(t.default_ttl_sec)}</span> : null} />
      <ErrorBox error={error} />
      <Tabs active={tab} onPick={(id) => nav(`${base}/${id}`)} items={[
        { id: "explorer", label: "Explorer" }, { id: "health", label: "Health" }, { id: "connect", label: "Connect" }, { id: "settings", label: "Settings" },
      ]} />
      {!t ? <Loading /> : tab === "health" ? (
        <div className="col" style={{ gap: 16 }}>
          <Card title="Shards" subtitle={<HealthSummary counts={data!.by_health} />}><ShardGrid shards={data!.shards} /></Card>
          <Card title="Replicas" subtitle="★ primary (accepts writes) · others are backups in other AZs. Hover a chip for details." padded={false}><ShardTable shards={data!.shards} /></Card>
        </div>
      ) : tab === "connect" ? <Connect session={session} name={name} />
        : tab === "settings" ? <Settings name={name} table={t} onSaved={reload} onDeleted={() => nav("tables")} />
        : <Explorer name={name} />}
    </div>
  );
}

type Entity = { PartitionKey: string; RowKey: string; etag: string; properties: Record<string, unknown>; expires_at_ms?: number };

function Explorer({ name }: { name: string }) {
  const [pk, setPk] = useState("");
  const [rkStart, setRkStart] = useState("");
  const [rkEnd, setRkEnd] = useState("");
  const [limit, setLimit] = useState(50);
  const [rows, setRows] = useState<Entity[] | null>(null);
  const [cursor, setCursor] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState<unknown>(null);
  const [editing, setEditing] = useState<Partial<Entity> | null>(null);
  const [deleting, setDeleting] = useState<Entity | null>(null);
  const toast = useToast();

  const url = (p: string) => `${EDGE}/${enc(name)}/partitions/${enc(p)}/entities`;
  const run = async (more?: string) => {
    if (!pk) return;
    setBusy(true); setErr(null);
    try {
      const qs = new URLSearchParams({ limit: String(limit) });
      if (rkStart) qs.set("rk_start", rkStart);
      if (rkEnd) qs.set("rk_end", rkEnd);
      if (more) qs.set("cursor", more);
      const r = await api<{ entities: Entity[]; next_cursor?: string | null }>("GET", `${url(pk)}?${qs}`);
      setRows((prev) => (more ? [...(prev ?? []), ...r.entities] : r.entities));
      setCursor(r.next_cursor ?? null);
    } catch (e) { setErr(e); } finally { setBusy(false); }
  };

  return (
    <div className="col" style={{ gap: 16 }}>
      <Card title="Query a partition" subtitle="Entities of one partition, in RowKey order. Row range is inclusive start, exclusive end." padded={false}
        actions={<Button size="sm" variant="primary" icon="plus" onClick={() => setEditing({ PartitionKey: pk, RowKey: "", properties: {} })}>Put entity</Button>}>
        <form style={{ padding: 16, borderBottom: "1px solid var(--border)" }} onSubmit={(e) => { e.preventDefault(); run(); }}>
          <div className="row" style={{ gap: 8, flexWrap: "wrap" }}>
            <div className="input-affix" style={{ flex: 2, minWidth: 200 }}><span className="affix">PartitionKey</span><input className="input mono" style={{ marginLeft: 8 }} placeholder="customer-1" value={pk} onChange={(e) => setPk(e.target.value)} /></div>
            <div className="input-affix" style={{ flex: 1, minWidth: 140 }}><span className="affix">rk ≥</span><input className="input mono" style={{ marginLeft: 8 }} value={rkStart} onChange={(e) => setRkStart(e.target.value)} /></div>
            <div className="input-affix" style={{ flex: 1, minWidth: 140 }}><span className="affix">rk &lt;</span><input className="input mono" style={{ marginLeft: 8 }} value={rkEnd} onChange={(e) => setRkEnd(e.target.value)} /></div>
            <select className="select" style={{ width: 100 }} value={limit} onChange={(e) => setLimit(Number(e.target.value))}>{[10, 50, 200, 1000].map((n) => <option key={n} value={n}>limit {n}</option>)}</select>
            <Button type="submit" icon="search" busy={busy} disabled={!pk}>Query</Button>
          </div>
          {err ? <div style={{ marginTop: 10 }}><ErrorBox error={err} /></div> : null}
        </form>
        {rows === null ? <Empty>Enter a PartitionKey and query.</Empty> : rows.length === 0 ? <Empty>No entities in partition <span className="mono">{pk}</span>{rkStart || rkEnd ? " for that row range" : ""}.</Empty> : (
          <table className="t">
            <thead><tr><th>RowKey</th><th>Properties</th><th>ETag</th><th></th></tr></thead>
            <tbody>{rows.map((r) => (
              <tr key={r.RowKey}>
                <td><span className="mono" style={{ color: "var(--accent)" }}>{r.RowKey}</span></td>
                <td className="wrap"><span className="mono dim" style={{ fontSize: 12 }}>{truncate(JSON.stringify(r.properties), 100)}</span>{r.expires_at_ms ? <div className="faint" style={{ fontSize: 11 }}>expires {fmtDate(r.expires_at_ms)}</div> : null}</td>
                <td><span className="mono faint" style={{ fontSize: 11 }}>{truncate(r.etag, 18)}</span></td>
                <td style={{ width: 110 }}>
                  <div className="row" style={{ gap: 2 }}>
                    <IconButton icon="copy" title="Copy JSON" onClick={() => copy(JSON.stringify(r, null, 2), toast)} />
                    <IconButton icon="edit" title="Edit" onClick={() => setEditing(r)} />
                    <IconButton icon="trash" title="Delete" onClick={() => setDeleting(r)} />
                  </div>
                </td>
              </tr>))}
            </tbody>
          </table>
        )}
        {rows && <div className="card-foot"><span>{rows.length} entit{rows.length === 1 ? "y" : "ies"}</span><div style={{ flex: 1 }} />{cursor && <Button size="sm" busy={busy} onClick={() => run(cursor)}>Load more</Button>}</div>}
      </Card>
      <EntityModal table={name} entity={editing} onClose={() => setEditing(null)} onSaved={(p) => { setEditing(null); if (p === pk) run(); else { setPk(p); } }} />
      <ConfirmModal open={!!deleting} onClose={() => setDeleting(null)} title="Delete entity" confirmText="Delete"
        body={<>Delete <span className="mono">{deleting?.PartitionKey} / {deleting?.RowKey}</span>? Sent with <span className="mono">If-Match</span>, so it fails if the entity changed since you loaded it.</>}
        onConfirm={async () => {
          await api("DELETE", `${url(deleting!.PartitionKey)}/${enc(deleting!.RowKey)}`, undefined, { "if-match": deleting!.etag });
          toast(`Deleted ${deleting!.RowKey}`, "warn");
          setRows((rs) => rs?.filter((x) => x.RowKey !== deleting!.RowKey) ?? null);
        }} />
    </div>
  );
}

const truncate = (s: string, n: number) => (s.length > n ? s.slice(0, n) + "…" : s);

function EntityModal({ table, entity, onClose, onSaved }: { table: string; entity: Partial<Entity> | null; onClose: () => void; onSaved: (pk: string) => void }) {
  const existing = !!entity?.etag;
  const [pk, setPk] = useState("");
  const [rk, setRk] = useState("");
  const [props, setProps] = useState("{}");
  const [mode, setMode] = useState<"insert" | "upsert" | "replace" | "merge">("upsert");
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState<unknown>(null);
  const toast = useToast();
  useEffect(() => {
    if (!entity) return;
    setPk(entity.PartitionKey ?? ""); setRk(entity.RowKey ?? "");
    setProps(JSON.stringify(entity.properties ?? {}, null, 2));
    setMode(entity.etag ? "replace" : "upsert"); setErr(null); setBusy(false);
  }, [entity]);
  let parsed: Record<string, unknown> | null = null;
  try { const v = JSON.parse(props); if (v && typeof v === "object" && !Array.isArray(v)) parsed = v; } catch { /* shown below */ }
  const base = `${EDGE}/${enc(table)}/partitions/${enc(pk)}/entities`;
  const save = async () => {
    setBusy(true); setErr(null);
    try {
      const ifMatch: Record<string, string> = existing && (mode === "replace" || mode === "merge") ? { "if-match": entity!.etag! } : {};
      if (mode === "insert") await api("POST", base, { RowKey: rk, properties: parsed });
      else if (mode === "upsert") await api("PUT", `${base}/${enc(rk)}?mode=upsert`, { properties: parsed });
      else if (mode === "replace") await api("PUT", `${base}/${enc(rk)}`, { properties: parsed }, ifMatch);
      else await api("PATCH", `${base}/${enc(rk)}${existing ? "" : "?mode=upsert"}`, { properties: parsed }, ifMatch);
      toast(`Saved ${pk} / ${rk}`);
      onSaved(pk);
    } catch (e) { setErr(e); setBusy(false); }
  };
  return (
    <Modal open={!!entity} onClose={onClose} title={existing ? "Edit entity" : "Put entity"} width={600}
      footer={<><Button variant="ghost" onClick={onClose}>Cancel</Button><Button variant="primary" busy={busy} disabled={!pk || !rk || !parsed} onClick={save}>Save</Button></>}>
      <div className="col" style={{ gap: 14 }}>
        <div className="grid" style={{ gridTemplateColumns: "1fr 1fr" }}>
          <Field label="PartitionKey" required><input className="input mono" value={pk} disabled={existing} onChange={(e) => setPk(e.target.value)} autoFocus={!existing} /></Field>
          <Field label="RowKey" required><input className="input mono" value={rk} disabled={existing} onChange={(e) => setRk(e.target.value)} /></Field>
        </div>
        <Field label="Operation" hint={existing ? "Replace and merge send If-Match with the loaded ETag." : undefined}>
          <div className="row" style={{ gap: 6 }}>
            {(existing ? ["replace", "merge"] : ["upsert", "insert", "merge"] as const).map((m) => (
              <Button key={m} size="sm" variant={mode === m ? "primary" : "default"} onClick={() => setMode(m as any)}>{m}</Button>
            ))}
          </div>
        </Field>
        <Field label="Properties (JSON object)" hint={<>Strings, numbers, booleans as themselves; tagged: <span className="mono">{`{"$binary": "<b64>"}`}</span>, <span className="mono">{`{"$datetime": <ms>}`}</span>, <span className="mono">{`{"$guid": "<uuid>"}`}</span>.</>}
          error={parsed ? null : "Must be a JSON object"}>
          <textarea className="textarea input" value={props} onChange={(e) => setProps(e.target.value)} spellCheck={false} />
        </Field>
        <ErrorBox error={err} />
      </div>
    </Modal>
  );
}

function Connect({ session, name }: { session: Session; name: string }) {
  const ep = session.tenant.endpoint ?? "https://<endpoint>";
  const h = `-H "x-api-key: $CT_API_KEY"`;
  return (
    <div className="grid" style={{ gridTemplateColumns: "1fr 1fr", gap: 16, alignItems: "flex-start" }}>
      <Card title="Write" subtitle="JSON REST through the edge. Writes answer with an ETag.">
        <div className="col" style={{ gap: 12 }}>
          <Field label="Upsert an entity"><Code>{`curl -X PUT "${ep}/v1/tables/${name}/partitions/customer-1/entities/order-1?mode=upsert" \\\n  ${h} \\\n  -d '{"properties": {"total": 4200, "status": "paid"}}'`}</Code></Field>
          <Field label="Insert (fails if it exists)"><Code>{`curl -X POST "${ep}/v1/tables/${name}/partitions/customer-1/entities" \\\n  ${h} \\\n  -d '{"RowKey": "order-2", "properties": {"total": 89}}'`}</Code></Field>
          <Field label="Optimistic update"><Code>{`curl -X PATCH "${ep}/v1/tables/${name}/partitions/customer-1/entities/order-1" \\\n  ${h} -H 'If-Match: <etag>' \\\n  -d '{"properties": {"status": "shipped"}}'`}</Code></Field>
          <Field label="Batch (one partition, atomic)"><Code>{`curl -X POST "${ep}/v1/tables/${name}/partitions/customer-1/batch" \\\n  ${h} \\\n  -d '{"operations": [\n    {"op": "upsert_replace", "RowKey": "a", "properties": {"n": 1}},\n    {"op": "delete", "RowKey": "b"}\n  ]}'`}</Code></Field>
        </div>
      </Card>
      <Card title="Read">
        <div className="col" style={{ gap: 12 }}>
          <Field label="Get an entity"><Code>{`curl "${ep}/v1/tables/${name}/partitions/customer-1/entities/order-1" \\\n  ${h}`}</Code></Field>
          <Field label="Query a row range"><Code>{`curl "${ep}/v1/tables/${name}/partitions/customer-1/entities?rk_start=order-&rk_end=order.&limit=100" \\\n  ${h}`}</Code></Field>
          <Field label="Delete"><Code>{`curl -X DELETE "${ep}/v1/tables/${name}/partitions/customer-1/entities/order-1" \\\n  ${h}`}</Code></Field>
          <div className="muted" style={{ fontSize: 12 }}>Mint a key under <b>API keys</b>, then <span className="mono">export CT_API_KEY=ct_live_…</span></div>
        </div>
      </Card>
    </div>
  );
}

function Settings({ name, table, onSaved, onDeleted }: { name: string; table: Health["table"]; onSaved: () => void; onDeleted: () => void }) {
  const [ttl, setTtl] = useState(String(table.default_ttl_sec ?? 0));
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState<unknown>(null);
  const [del, setDel] = useState(false);
  const toast = useToast();
  return (
    <div className="grid" style={{ gridTemplateColumns: "1fr 380px", gap: 16, alignItems: "flex-start" }}>
      <Card title="Table">
        <div className="kv-row"><span className="k">Table id</span><span className="mono dim">{table.table_id}</span></div>
        <div className="kv-row"><span className="k">Durability</span><span>{modeLabel(table.durability_mode)}{table.non_ha_wal_sync ? ` · ${table.non_ha_wal_sync}` : ""}</span></div>
        <div className="kv-row"><span className="k">Shards</span><span className="num">{table.shard_count}</span></div>
        <div className="kv-row"><span className="k">Created</span><span>{fmtDate(table.created_at_ms)}</span></div>
        <div className="kv-row"><span className="k">Updated</span><span>{fmtDate(table.updated_at_ms)}</span></div>
        <div className="divider" />
        <Field label="Default TTL (seconds)" hint="0: entities never expire. Applies to writes without their own expiry.">
          <div className="row" style={{ gap: 8 }}>
            <input className="input mono" style={{ maxWidth: 200 }} value={ttl} onChange={(e) => setTtl(e.target.value.trim())} />
            <Button variant="primary" busy={busy} disabled={!/^\d+$/.test(ttl) || Number(ttl) === table.default_ttl_sec} onClick={async () => {
              setBusy(true); setErr(null);
              try { await api("PATCH", `${EDGE}/${enc(name)}`, { default_ttl_sec: Number(ttl) }); toast("Saved"); onSaved(); } catch (e) { setErr(e); } finally { setBusy(false); }
            }}>Save</Button>
          </div>
        </Field>
        <div style={{ marginTop: 10 }}><ErrorBox error={err} /></div>
      </Card>
      <Card title="Danger zone">
        <div className="col" style={{ gap: 10 }}>
          <div className="muted" style={{ fontSize: 12 }}>Deleting a table removes its routing at once and its data from storage. It cannot be undone.</div>
          <Button variant="danger" size="sm" icon="trash" onClick={() => setDel(true)} style={{ justifyContent: "flex-start" }}>Delete table…</Button>
        </div>
      </Card>
      <ConfirmModal open={del} onClose={() => setDel(false)} title={`Delete ${name}`} confirmText="Delete table" typeToConfirm={name}
        body="Every entity in every partition of this table will be deleted."
        onConfirm={async () => { await api("DELETE", `${EDGE}/${enc(name)}`); toast(`Deleting ${name}`, "warn"); onDeleted(); }} />
    </div>
  );
}
