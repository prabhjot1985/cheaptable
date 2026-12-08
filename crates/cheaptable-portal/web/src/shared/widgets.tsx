// Pieces both portals use: API key minting, key lists and shard maps.
import { useEffect, useState } from "react";
import { fmtAgo, fmtDate, roleLabel } from "./lib";
import { Button, Card, ConfirmModal, Empty, ErrorBox, Field, HealthTag, Icon, IconButton, Modal, Tag, copy, useToast } from "./ui";

export type ApiKey = { tenant_id: string; key_id: string; role: string; description: string; created_at_ms: number; expires_at_ms?: number | null; current?: boolean };
export type MintBody = { role: string; description: string; expires_at_ms?: number };
export type Minted = { key: ApiKey | null; api_key: string };

const EXPIRY = [
  { label: "Never", days: 0 },
  { label: "30 days", days: 30 },
  { label: "90 days", days: 90 },
  { label: "1 year", days: 365 },
];

/** Mints a key, then shows it once. */
export function MintKeyModal({ open, onClose, onMint, tenant }: { open: boolean; onClose: () => void; onMint: (b: MintBody) => Promise<Minted>; tenant: string }) {
  const [role, setRole] = useState("READ_WRITE");
  const [description, setDescription] = useState("");
  const [days, setDays] = useState(0);
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState<unknown>(null);
  const [minted, setMinted] = useState<Minted | null>(null);
  const toast = useToast();
  useEffect(() => {
    if (!open) { setRole("READ_WRITE"); setDescription(""); setDays(0); setErr(null); setMinted(null); setBusy(false); }
  }, [open]);

  if (minted) {
    return (
      <Modal open={open} onClose={onClose} title="Copy your API key" width={540}
        footer={<Button variant="primary" onClick={onClose}>I've stored it</Button>}>
        <div className="col" style={{ gap: 14 }}>
          <div className="warn-box">This is the only time the key is shown. Only its SHA-256 is kept.</div>
          <div className="secret">{minted.api_key}</div>
          <div className="row">
            <Button icon="copy" onClick={() => copy(minted.api_key, toast)}>Copy key</Button>
            <span className="muted" style={{ fontSize: 12 }}>Tenant <span className="mono">{tenant}</span> · {roleLabel(minted.key?.role)} · id <span className="mono">{minted.key?.key_id}</span></span>
          </div>
          <div className="muted" style={{ fontSize: 12 }}>Send it as the <span className="mono">x-api-key</span> header.</div>
        </div>
      </Modal>
    );
  }
  return (
    <Modal open={open} onClose={onClose} title="New API key" width={480}
      footer={<>
        <Button variant="ghost" onClick={onClose}>Cancel</Button>
        <Button variant="primary" icon="key" busy={busy} onClick={async () => {
          setBusy(true); setErr(null);
          try {
            setMinted(await onMint({ role, description: description.trim(), expires_at_ms: days ? Date.now() + days * 86_400_000 : undefined }));
          } catch (e) { setErr(e); } finally { setBusy(false); }
        }}>Generate</Button>
      </>}>
      <div className="col" style={{ gap: 16 }}>
        <Field label="Description" hint="What uses this key, e.g. checkout-service.">
          <input className="input mono" placeholder="my-server-key" value={description} onChange={(e) => setDescription(e.target.value)} autoFocus maxLength={256} />
        </Field>
        <Field label="Role">
          <div className="col" style={{ gap: 6 }}>
            {[
              ["READ_ONLY", "Read only", "Get entities, query, list and read tables."],
              ["READ_WRITE", "Read + write", "Also inserts, updates, deletes and batches."],
              ["TENANT_ADMIN", "Tenant admin", "Also creates and deletes tables, and signs in to this portal."],
            ].map(([v, l, d]) => (
              <label key={v} className="row" style={{ gap: 10, padding: 10, border: `1px solid ${role === v ? "var(--accent-dim)" : "var(--border)"}`, borderRadius: 6, cursor: "pointer", alignItems: "flex-start" }}>
                <input type="radio" name="role" checked={role === v} onChange={() => setRole(v)} style={{ marginTop: 3 }} />
                <div><div style={{ fontWeight: 500 }}>{l}</div><div className="muted" style={{ fontSize: 12 }}>{d}</div></div>
              </label>
            ))}
          </div>
        </Field>
        <Field label="Expires">
          <div className="row" style={{ gap: 6 }}>
            {EXPIRY.map((x) => (
              <Button key={x.days} size="sm" variant={days === x.days ? "primary" : "default"} onClick={() => setDays(x.days)}>{x.label}</Button>
            ))}
          </div>
        </Field>
        <ErrorBox error={err} />
      </div>
    </Modal>
  );
}

/** A tenant's keys with revoke. */
export function KeysTable({ keys, onRevoke }: { keys: ApiKey[]; onRevoke: (k: ApiKey) => Promise<void> }) {
  const [revoking, setRevoking] = useState<ApiKey | null>(null);
  const toast = useToast();
  if (!keys.length) return <Empty>No API keys yet.</Empty>;
  return (
    <>
      <table className="t">
        <thead><tr><th>Description</th><th>Key id</th><th>Role</th><th>Created</th><th>Expires</th><th></th></tr></thead>
        <tbody>
          {keys.map((k) => {
            const expired = k.expires_at_ms != null && k.expires_at_ms <= Date.now();
            return (
              <tr key={k.key_id}>
                <td>
                  <div className="row" style={{ gap: 10 }}>
                    <Icon name="key" size={13} className="muted" />
                    <span style={{ fontWeight: 500 }}>{k.description || <span className="muted">(no description)</span>}</span>
                    {k.current && <Tag tone="accent">this session</Tag>}
                  </div>
                </td>
                <td><span className="mono dim">ct_live_{k.key_id}_••••</span></td>
                <td><Tag tone={k.role === "TENANT_ADMIN" ? "warn" : k.role === "READ_WRITE" ? "accent" : "info"}>{roleLabel(k.role)}</Tag></td>
                <td><span className="muted" style={{ fontSize: 12 }} title={fmtDate(k.created_at_ms)}>{fmtAgo(k.created_at_ms)}</span></td>
                <td>{k.expires_at_ms ? <span className={expired ? "" : "muted"} style={{ fontSize: 12, color: expired ? "var(--danger)" : undefined }}>{expired ? "expired" : fmtDate(k.expires_at_ms)}</span> : <span className="faint" style={{ fontSize: 12 }}>never</span>}</td>
                <td style={{ width: 40 }}>
                  <IconButton icon="trash" title={k.current ? "You are signed in with this key" : "Revoke"} disabled={k.current} onClick={() => setRevoking(k)} />
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
      <ConfirmModal open={!!revoking} onClose={() => setRevoking(null)} title="Revoke API key" confirmText="Revoke"
        body={<>Clients using <span className="mono">ct_live_{revoking?.key_id}_…</span> ({revoking?.description || "no description"}) will be refused by the edge within seconds. This cannot be undone.</>}
        onConfirm={async () => { await onRevoke(revoking!); toast(`Revoked ${revoking!.key_id}`, "warn"); }} />
    </>
  );
}

export type Member = { role: string; az?: string | null; node_id?: string; node_state: string; ok: boolean; report?: { state: string; applied_lsn: number; epoch: number; error?: string | null } | null };
export type Shard = { shard_id: number; state: string; health: string; epoch: number; hash_start: string; hash_end: string; ha_mode: string; members: Member[]; table_name?: string; tenant_id?: string; handoff_from?: string | null };

export const ShardGrid = ({ shards }: { shards: Shard[] }) => (
  <div className="shard-grid">
    {shards.map((s) => <div key={`${s.tenant_id}/${s.table_name}/${s.shard_id}`} className={`shard-cell ${s.health}`} title={`${s.table_name ? s.table_name + " " : ""}shard ${s.shard_id}: ${s.health}`} />)}
  </div>
);

export function MemberChip({ m }: { m: Member }) {
  const title = [m.node_id, m.az, m.node_state, m.report ? `report ${m.report.state} @ epoch ${m.report.epoch}, lsn ${m.report.applied_lsn}` : "no report", m.report?.error].filter(Boolean).join(" · ");
  return (
    <span className={`member-chip ${m.ok ? "ok" : ""} ${m.role !== "backup" ? "primary" : ""}`} title={title}>
      <span className="dot" />
      {m.role !== "backup" && <Icon name="star" size={10} style={{ color: "var(--accent)" }} />}
      {m.node_id ?? m.role}
      <span className="faint">{m.az ?? "?"}</span>
    </span>
  );
}

export function ShardTable({ shards, showTable }: { shards: Shard[]; showTable?: boolean }) {
  if (!shards.length) return <Empty>No shards.</Empty>;
  return (
    <table className="t">
      <thead><tr>{showTable && <th>Table</th>}<th>Shard</th><th>Health</th><th>State</th><th>Epoch</th><th>Hash range</th><th>Members</th></tr></thead>
      <tbody>
        {shards.map((s) => (
          <tr key={`${s.tenant_id}/${s.table_name}/${s.shard_id}`}>
            {showTable && <td><span className="mono dim">{s.tenant_id}/{s.table_name}</span></td>}
            <td><span className="num">{s.shard_id}</span></td>
            <td><HealthTag value={s.health} /></td>
            <td><span className="mono muted" style={{ fontSize: 12 }}>{s.state}{s.handoff_from ? ` ← ${s.handoff_from}` : ""}</span></td>
            <td><span className="num">{s.epoch}</span></td>
            <td><span className="mono faint" style={{ fontSize: 11 }}>{s.hash_start.slice(0, 6)}…–{s.hash_end.slice(0, 6)}…</span></td>
            <td className="wrap">{s.members.map((m, i) => <MemberChip key={i} m={m} />)}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

export function HealthSummary({ counts }: { counts: Record<string, number> }) {
  const entries = Object.entries(counts ?? {});
  if (!entries.length) return <span className="muted">no shards</span>;
  return <div className="row" style={{ gap: 6, flexWrap: "wrap" }}>{entries.map(([h, n]) => <Tag key={h} tone={h === "healthy" ? "ok" : h === "unavailable" || h === "failover" ? "danger" : "warn"}>{n} {h}</Tag>)}</div>;
}

export function KeysCard({ title, subtitle, keys, onNew, onRevoke }: { title: string; subtitle?: string; keys: ApiKey[]; onNew: () => void; onRevoke: (k: ApiKey) => Promise<void> }) {
  return (
    <Card title={title} subtitle={subtitle} padded={false} actions={<Button size="sm" variant="primary" icon="plus" onClick={onNew}>New key</Button>}>
      <KeysTable keys={keys} onRevoke={onRevoke} />
    </Card>
  );
}
