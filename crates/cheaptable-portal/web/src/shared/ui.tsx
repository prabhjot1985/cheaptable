// Shared UI primitives, ported from the ValKV portal design (portal-ui.jsx).
import React, { createContext, useCallback, useContext, useEffect, useState } from "react";

const PATHS: Record<string, React.ReactNode> = {
  dashboard: <><rect x="2" y="2" width="5" height="5" rx="1" /><rect x="9" y="2" width="5" height="3" rx="1" /><rect x="9" y="7" width="5" height="7" rx="1" /><rect x="2" y="9" width="5" height="5" rx="1" /></>,
  kv: <><path d="M4.5 2.5L2 5l2.5 2.5M11.5 8.5L14 11l-2.5 2.5M9.5 3l-3 10" /></>,
  db: <><ellipse cx="8" cy="3.5" rx="5.5" ry="1.5" /><path d="M2.5 3.5v9c0 .8 2.5 1.5 5.5 1.5s5.5-.7 5.5-1.5v-9" /></>,
  key: <><circle cx="5" cy="11" r="2.5" /><path d="M7 9.5l5-5M10.5 6l1.5 1.5M9 7.5l1.5 1.5" /></>,
  team: <><circle cx="6" cy="6" r="2.2" /><circle cx="11.5" cy="7" r="1.6" /><path d="M2 13c0-2 2-3.5 4-3.5s4 1.5 4 3.5M10 13c0-1.4 1-2.5 2-2.5s2 1.1 2 2.5" /></>,
  settings: <><circle cx="8" cy="8" r="2" /><path d="M8 1v2M8 13v2M3 8H1M15 8h-2M3.5 3.5l1.5 1.5M11 11l1.5 1.5M3.5 12.5L5 11M11 5l1.5-1.5" /></>,
  plus: <><path d="M8 3v10M3 8h10" /></>,
  check: <><path d="M3 8.5L6 11.5l7-7.5" /></>,
  search: <><circle cx="7" cy="7" r="4.5" /><path d="M10.5 10.5L14 14" /></>,
  chev_d: <><path d="M3 6l5 4 5-4" /></>,
  chev_r: <><path d="M6 3l4 5-4 5" /></>,
  chev_l: <><path d="M10 3L6 8l4 5" /></>,
  docs: <><path d="M3 2h7l3 3v9H3V2z" /><path d="M10 2v3h3M5.5 8h5M5.5 10.5h5M5.5 5.5h2" /></>,
  copy: <><rect x="5" y="5" width="9" height="9" rx="1" /><path d="M2 11V2h9" /></>,
  trash: <><path d="M3 4h10M6 4V2.5h4V4M5 4l.5 9h5L11 4M7 7v4M9 7v4" /></>,
  edit: <><path d="M3 13l1-3 7-7 2 2-7 7-3 1zM10 4l2 2" /></>,
  dots: <><circle cx="3.5" cy="8" r="1" fill="currentColor" /><circle cx="8" cy="8" r="1" fill="currentColor" /><circle cx="12.5" cy="8" r="1" fill="currentColor" /></>,
  star: <><path d="M8 2l1.7 4 4.3.4-3.3 2.9 1 4.2L8 11.3 4.3 13.5l1-4.2L2 6.4l4.3-.4L8 2z" /></>,
  globe: <><circle cx="8" cy="8" r="6" /><path d="M2 8h12M8 2c2 2 3 3.7 3 6s-1 4-3 6c-2-2-3-3.7-3-6s1-4 3-6z" /></>,
  bolt: <><path d="M9 1L3 9h4l-1 6 6-8H8l1-6z" /></>,
  region: <><path d="M8 14s5-4 5-8a5 5 0 00-10 0c0 4 5 8 5 8z" /><circle cx="8" cy="6" r="2" /></>,
  upload: <><path d="M8 11V2M4 6l4-4 4 4M2 13h12" /></>,
  flow: <><circle cx="3" cy="3" r="1.5" /><circle cx="13" cy="3" r="1.5" /><circle cx="8" cy="13" r="1.5" /><path d="M4.5 3h7M3 4.5L7 12M13 4.5L9 12" /></>,
  play: <><path d="M4 2.5v11L13 8 4 2.5z" /></>,
  cli: <><rect x="1.5" y="3" width="13" height="10" rx="1.5" /><path d="M4 7l2 2-2 2M8 11h4" /></>,
  activity: <><path d="M1.5 8h3l2-5 3 10 2-5h3" /></>,
  info: <><circle cx="8" cy="8" r="6" /><path d="M8 7.5v3.5M8 5v.5" /></>,
  warn: <><path d="M8 2l6.5 11h-13L8 2z" /><path d="M8 7v3M8 11.5V12" /></>,
  lock: <><rect x="3" y="7" width="10" height="7" rx="1" /><path d="M5 7V5a3 3 0 016 0v2" /></>,
  chip: <><rect x="3" y="3" width="10" height="10" rx="1" /><path d="M1 6h2M1 10h2M13 6h2M13 10h2M6 1v2M10 1v2M6 13v2M10 13v2" /></>,
  fork: <><circle cx="4" cy="3" r="1.5" /><circle cx="12" cy="3" r="1.5" /><circle cx="8" cy="13" r="1.5" /><path d="M4 4.5v3c0 1.5 1.5 2 4 2s4-.5 4-2v-3M8 9.5v2" /></>,
  refresh: <><path d="M13 3v3.5H9.5" /><path d="M13 6.5A5.5 5.5 0 103.5 11" /></>,
  logout: <><path d="M6 2H3v12h3M10 5l3 3-3 3M13 8H6" /></>,
  close: <><path d="M4 4l8 8M12 4l-8 8" /></>,
};

export const Icon = ({ name, size = 16, strokeWidth = 1.6, ...rest }: { name: string; size?: number; strokeWidth?: number } & React.SVGProps<SVGSVGElement>) => (
  <svg width={size} height={size} viewBox="0 0 16 16" fill="none" stroke="currentColor" strokeWidth={strokeWidth} strokeLinecap="round" strokeLinejoin="round" {...rest}>
    {PATHS[name] ?? null}
  </svg>
);

export type Tone = "default" | "ok" | "warn" | "danger" | "info" | "accent";

export const Tag = ({ tone = "default", pulse = false, dot = false, children }: { tone?: Tone; pulse?: boolean; dot?: boolean; children: React.ReactNode }) => (
  <span className={`tag ${tone} ${pulse ? "pulse" : ""}`}>
    {dot && <span className="dot" />}
    {children}
  </span>
);

type ButtonProps = {
  variant?: "default" | "primary" | "ghost" | "danger";
  size?: "sm" | "md" | "lg";
  icon?: string;
  busy?: boolean;
} & React.ButtonHTMLAttributes<HTMLButtonElement>;

export const Button = ({ variant = "default", size = "md", icon, busy, children, className, disabled, type = "button", ...rest }: ButtonProps) => {
  const cls = ["btn"];
  if (variant !== "default") cls.push(`btn-${variant}`);
  if (size !== "md") cls.push(`btn-${size}`);
  if (className) cls.push(className);
  return (
    <button type={type} className={cls.join(" ")} disabled={disabled || busy} {...rest}>
      {busy ? <span className="spin" /> : icon && <Icon name={icon} size={14} />}
      {children}
    </button>
  );
};

export const IconButton = ({ icon, title, ...rest }: { icon: string; title: string } & React.ButtonHTMLAttributes<HTMLButtonElement>) => (
  <button type="button" className="icon-btn" title={title} aria-label={title} {...rest}>
    <Icon name={icon} size={13} />
  </button>
);

export const Card = ({ title, subtitle, actions, children, foot, padded = true }: { title?: React.ReactNode; subtitle?: React.ReactNode; actions?: React.ReactNode; children: React.ReactNode; foot?: React.ReactNode; padded?: boolean }) => (
  <div className="card">
    {(title || actions) && (
      <div className="card-head">
        <div>
          {title && <h3>{title}</h3>}
          {subtitle && <div className="muted" style={{ fontSize: 12, marginTop: 2 }}>{subtitle}</div>}
        </div>
        {actions && <div className="card-actions">{actions}</div>}
      </div>
    )}
    <div className={padded ? "card-body" : ""}>{children}</div>
    {foot && <div className="card-foot">{foot}</div>}
  </div>
);

export const Field = ({ label, hint, required, error, children }: { label?: string; hint?: React.ReactNode; required?: boolean; error?: string | null; children: React.ReactNode }) => (
  <div className="field">
    {label && <label className="field-label">{label} {required && <span className="req">*</span>}</label>}
    {children}
    {error ? <div className="field-hint" style={{ color: "var(--danger)" }}>{error}</div> : hint && <div className="field-hint">{hint}</div>}
  </div>
);

export const Switch = ({ checked, onChange }: { checked: boolean; onChange: (v: boolean) => void }) => (
  <div className={`switch ${checked ? "on" : ""}`} onClick={() => onChange(!checked)} role="switch" aria-checked={checked} />
);

export const Modal = ({ open, onClose, title, children, footer, width = 520 }: { open: boolean; onClose: () => void; title: React.ReactNode; children: React.ReactNode; footer?: React.ReactNode; width?: number }) => {
  useEffect(() => {
    if (!open) return;
    const h = (e: KeyboardEvent) => e.key === "Escape" && onClose();
    window.addEventListener("keydown", h);
    return () => window.removeEventListener("keydown", h);
  }, [open, onClose]);
  if (!open) return null;
  return (
    <div className="modal-backdrop" onClick={onClose}>
      <div className="modal" style={{ width }} onClick={(e) => e.stopPropagation()}>
        <div style={{ padding: 18, borderBottom: "1px solid var(--border)", display: "flex", alignItems: "center" }}>
          <h3 style={{ margin: 0, fontSize: 15 }}>{title}</h3>
          <button className="icon-btn" style={{ marginLeft: "auto" }} onClick={onClose} aria-label="Close"><Icon name="close" size={13} /></button>
        </div>
        <div style={{ padding: 18, overflowY: "auto" }}>{children}</div>
        {footer && <div style={{ padding: "12px 18px", borderTop: "1px solid var(--border)", display: "flex", justifyContent: "flex-end", gap: 8 }}>{footer}</div>}
      </div>
    </div>
  );
};

// --- Toasts --------------------------------------------------------------
type ToastTone = "ok" | "warn" | "danger";
type Toast = (msg: string, tone?: ToastTone) => void;
const ToastCtx = createContext<Toast>(() => {});

export const ToastProvider = ({ children }: { children: React.ReactNode }) => {
  const [toasts, setToasts] = useState<{ id: string; msg: string; tone: ToastTone }[]>([]);
  const push = useCallback<Toast>((msg, tone = "ok") => {
    const id = Math.random().toString(36).slice(2);
    setToasts((t) => [...t, { id, msg, tone }]);
    setTimeout(() => setToasts((t) => t.filter((x) => x.id !== id)), tone === "danger" ? 6000 : 3200);
  }, []);
  return (
    <ToastCtx.Provider value={push}>
      {children}
      <div className="toast-wrap">
        {toasts.map((t) => (
          <div key={t.id} className="toast">
            <span className="dot" style={{ background: `var(--${t.tone === "ok" ? "ok" : t.tone})` }} />
            <span>{t.msg}</span>
          </div>
        ))}
      </div>
    </ToastCtx.Provider>
  );
};
export const useToast = () => useContext(ToastCtx);

export const copy = (text: string, toast: Toast) => {
  navigator.clipboard?.writeText(text).then(() => toast("Copied to clipboard"), () => toast("Copy failed", "warn"));
};

export const Code = ({ children }: { children: string }) => {
  const toast = useToast();
  return (
    <div className="codeblock">
      <button className="icon-btn copy-btn" onClick={() => copy(children, toast)} title="Copy" style={{ background: "var(--surface-1)", border: "1px solid var(--border)" }}>
        <Icon name="copy" size={12} />
      </button>
      <pre style={{ margin: 0, fontFamily: "inherit", paddingRight: 30, whiteSpace: "pre-wrap" }}>{children}</pre>
    </div>
  );
};

export const Stat = ({ label, value, delta, trend }: { label: string; value: React.ReactNode; delta?: React.ReactNode; trend?: "up" | "down" }) => (
  <div className="stat-card">
    <div className="stat-label">{label}</div>
    <div className="stat-value">{value}</div>
    {delta && <div className={`stat-delta ${trend ?? ""}`}>{delta}</div>}
  </div>
);

export const Empty = ({ children }: { children: React.ReactNode }) => <div className="empty">{children}</div>;

export const ErrorBox = ({ error }: { error: unknown }) => (error ? <div className="err-box">{String((error as Error).message ?? error)}</div> : null);

export const Loading = () => <div className="empty"><span className="spin" /></div>;

/** Confirms a destructive action by typing its name. */
export const ConfirmModal = ({ open, onClose, title, body, confirmText, typeToConfirm, onConfirm, danger = true }: {
  open: boolean; onClose: () => void; title: string; body: React.ReactNode; confirmText: string; typeToConfirm?: string; onConfirm: () => Promise<void>; danger?: boolean;
}) => {
  const [typed, setTyped] = useState("");
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState<unknown>(null);
  useEffect(() => { if (!open) { setTyped(""); setErr(null); setBusy(false); } }, [open]);
  const ok = !typeToConfirm || typed === typeToConfirm;
  return (
    <Modal open={open} onClose={onClose} title={title} width={460}
      footer={<>
        <Button variant="ghost" onClick={onClose}>Cancel</Button>
        <Button variant={danger ? "danger" : "primary"} disabled={!ok} busy={busy} onClick={async () => {
          setBusy(true); setErr(null);
          try { await onConfirm(); onClose(); } catch (e) { setErr(e); setBusy(false); }
        }}>{confirmText}</Button>
      </>}>
      <div className="col" style={{ gap: 14 }}>
        <div className="dim" style={{ fontSize: 13 }}>{body}</div>
        {typeToConfirm && (
          <Field label={`Type ${typeToConfirm} to confirm`}>
            <input className="input mono" value={typed} onChange={(e) => setTyped(e.target.value)} autoFocus />
          </Field>
        )}
        <ErrorBox error={err} />
      </div>
    </Modal>
  );
};

/** A health word → tag tone. */
export const healthTone = (h?: string): Tone => {
  switch (h) {
    case "healthy": case "ACTIVE": case "READY": return "ok";
    case "degraded": case "moving": case "creating": case "CREATING": case "DRAINING": case "MOVING": case "STOPPING": case "releasing": return "warn";
    case "unavailable": case "failover": case "FAILED": case "DOWN": case "SUSPENDED": case "FENCING": return "danger";
    case "deleting": case "DELETING": return "info";
    default: return "default";
  }
};

export const HealthTag = ({ value }: { value?: string }) => (
  <Tag tone={healthTone(value)} dot pulse={value === "healthy" || value === "ACTIVE" || value === "READY"}>{(value ?? "unknown").toLowerCase().replace("_", " ")}</Tag>
);
