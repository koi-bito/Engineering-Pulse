import type { WebSocketStatus } from "../hooks/useWebSocket.ts";
import type { Team } from "../lib/api.ts";

interface HeaderProps {
  apiHealthy: boolean | null;
  environment?: string;
  wsStatus: WebSocketStatus;
  teams?: Team[];
  activeTeamId?: string | null;
  onSelectTeam?: (teamId: string) => void;
  isAdmin?: boolean;
  activeAlertsCount?: number;
  onToggleAlerts?: () => void;
  userEmail?: string | null;
  onLogout?: () => void;
}

export function Header({
  apiHealthy,
  environment,
  wsStatus,
  teams = [],
  activeTeamId,
  onSelectTeam,
  isAdmin = false,
  activeAlertsCount = 0,
  onToggleAlerts,
  userEmail,
  onLogout,
}: HeaderProps) {
  const statusLabel =
    apiHealthy === null
      ? "API: checking"
      : apiHealthy
        ? `API: online (${environment ?? "local"})`
        : "API: offline";

  return (
    <header className="ep-header">
      <div className="ep-brand">
        <span className="ep-dot" data-healthy={String(apiHealthy)} />
        <h1>Engineering Pulse</h1>
      </div>
      <div className="ep-header-meta">
        {onToggleAlerts && (
          <button
            type="button"
            className={`ep-alerts-btn ${activeAlertsCount > 0 ? "has-alerts" : ""}`}
            onClick={onToggleAlerts}
            title="View Workflow Alerts"
          >
            ⚠️ {activeAlertsCount} {activeAlertsCount === 1 ? "Alert" : "Alerts"}
          </button>
        )}
        {teams.length > 0 && onSelectTeam && (
          <div className="ep-team-switcher">
            <label htmlFor="team-select" className="ep-team-label">
              Team:
            </label>
            <select
              id="team-select"
              className="ep-team-select"
              value={activeTeamId ?? (isAdmin ? "all" : teams[0]?.id ?? "")}
              onChange={(e) => onSelectTeam(e.target.value)}
            >
              {isAdmin && <option value="all">All Teams (Org)</option>}
              {teams.map((t) => (
                <option key={t.id} value={t.id}>
                  {t.name}
                </option>
              ))}
            </select>
          </div>
        )}
        <span className="ep-pill" data-state={wsStatus}>
          Live Feed: {wsStatus}
        </span>
        <span className="ep-status">{statusLabel}</span>
        {userEmail && <span className="ep-user-email">{userEmail}</span>}
        {onLogout && (
          <button
            type="button"
            className="ep-logout-btn"
            onClick={onLogout}
            title="Log out"
          >
            Logout
          </button>
        )}
      </div>
    </header>
  );
}
