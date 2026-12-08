// The app frame from the design: sidebar + topbar with breadcrumbs.
import React from "react";
import { Icon } from "./ui";

export type NavEntry =
  | { kind: "label"; label: string }
  | { kind: "item"; id: string; label: string; icon: string; route: string; badge?: React.ReactNode };

export function Shell({ product, version, context, contextSub, nav, active, onNav, crumbs, user, onSignOut, actions, children }: {
  product: string;
  version?: string;
  context: string;
  contextSub?: string;
  nav: NavEntry[];
  active: string;
  onNav: (route: string) => void;
  crumbs: { label: string; route?: string }[];
  user: { name: string; sub: string };
  onSignOut: () => void;
  actions?: React.ReactNode;
  children: React.ReactNode;
}) {
  return (
    <div className="shell">
      <aside className="sidebar">
        <div className="brand">
          <div className="brand-mark">C</div>
          <span>{product}</span>
          {version && <span className="mono" style={{ marginLeft: "auto", fontSize: 10, color: "var(--text-faint)" }}>{version}</span>}
        </div>
        <div className="org-switch" style={{ cursor: "default" }}>
          <div className="org-avatar" />
          <div style={{ display: "flex", flexDirection: "column", lineHeight: 1.2, flex: 1, minWidth: 0 }}>
            <span className="org-name" style={{ overflow: "hidden", textOverflow: "ellipsis" }}>{context}</span>
            {contextSub && <span className="mono faint" style={{ fontSize: 10 }}>{contextSub}</span>}
          </div>
        </div>
        {nav.map((item, i) =>
          item.kind === "label" ? (
            <div key={i} className="nav-label">{item.label}</div>
          ) : (
            <div key={item.id} className={`nav-item ${active === item.id ? "active" : ""}`} onClick={() => onNav(item.route)}>
              <span className="nav-icon"><Icon name={item.icon} size={15} /></span>
              <span>{item.label}</span>
              {item.badge != null && <span className="nav-badge">{item.badge}</span>}
            </div>
          ),
        )}
        <div className="sidebar-foot">
          <div className="user-avatar" />
          <div style={{ display: "flex", flexDirection: "column", lineHeight: 1.2, minWidth: 0 }}>
            <span style={{ color: "var(--text)", fontSize: 12 }}>{user.name}</span>
            <span className="mono" style={{ fontSize: 10, overflow: "hidden", textOverflow: "ellipsis" }}>{user.sub}</span>
          </div>
          <button className="icon-btn" style={{ marginLeft: "auto" }} title="Sign out" onClick={onSignOut}><Icon name="logout" size={13} /></button>
        </div>
      </aside>
      <main className="main-col">
        <div className="topbar">
          <div className="crumbs">
            <span className="mono" style={{ color: "var(--text-faint)" }}>{context}</span>
            {crumbs.map((c, i) => (
              <React.Fragment key={i}>
                <span className="sep">/</span>
                {c.route !== undefined && i < crumbs.length - 1
                  ? <span style={{ cursor: "pointer" }} onClick={() => onNav(c.route!)}>{c.label}</span>
                  : <span className="current">{c.label}</span>}
              </React.Fragment>
            ))}
          </div>
          <div className="topbar-spacer" />
          <div className="topbar-actions">{actions}</div>
        </div>
        {children}
      </main>
    </div>
  );
}

export function PageHead({ title, sub, actions, back }: { title: React.ReactNode; sub?: React.ReactNode; actions?: React.ReactNode; back?: () => void }) {
  return (
    <div className="page-head">
      {back && <button className="icon-btn" onClick={back} title="Back"><Icon name="chev_l" /></button>}
      <div>
        <h1>{title}</h1>
        {sub && <p>{sub}</p>}
      </div>
      {actions && <div className="head-actions">{actions}</div>}
    </div>
  );
}

export function Tabs({ items, active, onPick }: { items: { id: string; label: string; count?: number }[]; active: string; onPick: (id: string) => void }) {
  return (
    <div className="tabs" style={{ marginBottom: 20, paddingLeft: 0 }}>
      {items.map((i) => (
        <div key={i.id} className={`tab ${active === i.id ? "active" : ""}`} onClick={() => onPick(i.id)}>
          {i.label}{i.count != null && <span className="tab-count">{i.count}</span>}
        </div>
      ))}
    </div>
  );
}
