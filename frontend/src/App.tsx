import { useEffect, useState, type FormEvent } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { AlertBanner } from "./components/AlertBanner.tsx";
import { AlertsPanel } from "./components/AlertsPanel.tsx";
import { Header } from "./components/Header.tsx";
import { OverviewPanel } from "./components/OverviewPanel.tsx";
import { SearchPanel } from "./components/SearchPanel.tsx";
import { Sidebar, type Section } from "./components/Sidebar.tsx";
import { SprintBoard } from "./components/SprintBoard.tsx";
import { RegisterPage } from "./RegisterPage.tsx";
import { useWebSocket } from "./hooks/useWebSocket.ts";
import {
  api,
  extractApiErrorMessage,
  fetchActiveAlerts,
  fetchTeams,
  getActiveTeamId,
  getAuthToken,
  getAuthUserEmail,
  getAuthUserRole,
  loginUser,
  logoutUser,
  refreshAuthToken,
  setActiveTeamId,
  setAuthToken,
  type LoginUserResponse,
  type WorkflowAlert,
} from "./lib/api.ts";
import "./App.css";

interface HealthResponse {
  status: string;
  environment: string;
  timestamp: string;
}

const SECTION_TITLES: Record<Section, string> = {
  overview: "Engineering Overview",
  sprint: "Active Sprint Board",
  search: "Event Search",
};

export function App() {
  const [section, setSection] = useState<Section>("overview");
  const [alertsOpen, setAlertsOpen] = useState(false);
  const queryClient = useQueryClient();
  const [activeTeam, setActiveTeam] = useState<string | null>(() => getActiveTeamId());
  const [token, setToken] = useState<string | null>(() => getAuthToken());
  const [userEmail, setUserEmail] = useState<string | null>(() => getAuthUserEmail());
  const [userRole, setUserRole] = useState<string | null>(() => getAuthUserRole());
  const [authBootstrapping, setAuthBootstrapping] = useState<boolean>(() => !getAuthToken());

  const [loginEmail, setLoginEmail] = useState("");
  const [loginPassword, setLoginPassword] = useState("");
  const [loginError, setLoginError] = useState<string | null>(null);
  const [isSubmitting, setIsSubmitting] = useState(false);
  const [routePath, setRoutePath] = useState<string>(() => window.location.pathname);

  useEffect(() => {
    const onPopState = () => setRoutePath(window.location.pathname);
    window.addEventListener("popstate", onPopState);
    return () => window.removeEventListener("popstate", onPopState);
  }, []);

  const navigateTo = (path: string) => {
    if (window.location.pathname !== path) {
      window.history.pushState({}, "", path);
    }
    setRoutePath(path);
  };

  // Restore in-memory access token on page reload using httpOnly refresh cookie.
  useEffect(() => {
    if (getAuthToken()) {
      setAuthBootstrapping(false);
      return;
    }
    let active = true;
    refreshAuthToken()
      .then((fresh) => {
        if (!active) return;
        if (fresh) {
          setToken(fresh);
          setUserEmail(getAuthUserEmail());
          setUserRole(getAuthUserRole());
        }
      })
      .finally(() => {
        if (active) setAuthBootstrapping(false);
      });
    return () => {
      active = false;
    };
  }, []);

  const { status: wsStatus, events } = useWebSocket({
    enabled: Boolean(token),
    token,
    teamId: activeTeam,
    refreshToken: refreshAuthToken,
    onAuthExpired: () => {
      setAuthToken(null);
      setToken(null);
      setUserEmail(null);
      setUserRole(null);
    },
    onAlert: (incoming) => {
      const alertObj = incoming.data.alert as WorkflowAlert | undefined;
      if (!alertObj || !alertObj.id) {
        queryClient.invalidateQueries({ queryKey: ["alerts", activeTeam] });
        return;
      }
      queryClient.setQueryData<WorkflowAlert[]>(["alerts", activeTeam], (prev = []) => {
        if (alertObj.status === "resolved") {
          return prev.filter((item) => item.id !== alertObj.id);
        }
        const withoutDup = prev.filter((item) => item.id !== alertObj.id);
        return [alertObj, ...withoutDup];
      });
    },
  });

  const healthQuery = useQuery({
    queryKey: ["health"],
    queryFn: async () => {
      const { data } = await api.get<HealthResponse>("/health");
      return data;
    },
    refetchInterval: 60_000,
    retry: false,
  });

  const teamsQuery = useQuery({
    queryKey: ["teams"],
    queryFn: fetchTeams,
    enabled: Boolean(token),
    staleTime: 5 * 60_000,
    retry: false,
  });

  const alertsQuery = useQuery({
    queryKey: ["alerts", activeTeam],
    queryFn: fetchActiveAlerts,
    enabled: Boolean(token),
    refetchInterval: 30_000,
    retry: false,
  });

  const alerts = alertsQuery.data ?? [];

  const handleSelectTeam = (teamId: string) => {
    const next = teamId || null;
    setActiveTeam(next);
    setActiveTeamId(next);
    queryClient.invalidateQueries();
  };

  const handleLogin = async (e?: FormEvent, customEmail?: string, customPassword?: string) => {
    if (e) e.preventDefault();
    setLoginError(null);
    setIsSubmitting(true);
    const emailToUse = customEmail || loginEmail;
    const passwordToUse = customPassword || loginPassword;
    try {
      const res = await loginUser(emailToUse, passwordToUse);
      setToken(res.access_token);
      setUserEmail(res.user?.email || emailToUse);
      setUserRole(res.user?.role || getAuthUserRole());
      queryClient.invalidateQueries();
    } catch (err) {
      setLoginError(extractApiErrorMessage(err));
    } finally {
      setIsSubmitting(false);
    }
  };

  const handleLogout = async () => {
    await logoutUser();
    setToken(null);
    setUserEmail(null);
    setUserRole(null);
    queryClient.clear();
  };

  const handleRegistered = (res: LoginUserResponse) => {
    setToken(res.access_token);
    setUserEmail(res.user?.email ?? null);
    setUserRole(res.user?.role ?? getAuthUserRole());
    queryClient.invalidateQueries();
    navigateTo("/");
  };

  const showDemoLogin = import.meta.env.VITE_SHOW_DEMO_LOGIN === "true";

  const apiHealthy = healthQuery.isPending
    ? null
    : healthQuery.isSuccess && healthQuery.data.status === "ok";

  return (
    <div className="ep-shell">
      <Header
        apiHealthy={apiHealthy}
        environment={healthQuery.data?.environment}
        wsStatus={wsStatus}
        teams={teamsQuery.data ?? []}
        activeTeamId={activeTeam}
        onSelectTeam={handleSelectTeam}
        isAdmin={userRole === "admin"}
        activeAlertsCount={alerts.length}
        onToggleAlerts={() => setAlertsOpen((prev) => !prev)}
        userEmail={userEmail}
        onLogout={token ? handleLogout : undefined}
      />

      {authBootstrapping ? (
        <div className="ep-login-container">
          <div className="ep-login-card">
            <p className="ep-muted">Restoring session...</p>
          </div>
        </div>
      ) : !token && routePath === "/register" ? (
        <RegisterPage
          onRegistered={handleRegistered}
          onNavigateSignIn={() => navigateTo("/")}
        />
      ) : !token ? (
        <div className="ep-login-container">
          <div className="ep-login-card">
            <div className="ep-login-header">
              <h2>Welcome to Engineering Pulse</h2>
              <p>Sign in to access real-time metrics, cycle times, and sprint analytics.</p>
            </div>
            {loginError && <div className="ep-login-error">{loginError}</div>}
            <form onSubmit={handleLogin} className="ep-login-form">
              <div className="ep-form-group">
                <label htmlFor="login-email">Email</label>
                <input
                  id="login-email"
                  type="email"
                  value={loginEmail}
                  onChange={(e) => setLoginEmail(e.target.value)}
                  required
                  disabled={isSubmitting}
                />
              </div>
              <div className="ep-form-group">
                <label htmlFor="login-password">Password</label>
                <input
                  id="login-password"
                  type="password"
                  value={loginPassword}
                  onChange={(e) => setLoginPassword(e.target.value)}
                  required
                  disabled={isSubmitting}
                />
              </div>
              <button type="submit" className="ep-btn ep-btn-primary" disabled={isSubmitting}>
                {isSubmitting ? "Signing in..." : "Sign In"}
              </button>
              <a
                href="/register"
                className="ep-btn ep-btn-secondary"
                onClick={(e) => {
                  e.preventDefault();
                  navigateTo("/register");
                }}
              >
                Create account
              </a>
              {showDemoLogin && (
                <button
                  type="button"
                  className="ep-btn ep-btn-secondary"
                  disabled={isSubmitting}
                  onClick={() => handleLogin(undefined, "demo@pulse.io", "demoPassword123!")}
                >
                  Quick Demo Login (demo@pulse.io)
                </button>
              )}
            </form>
          </div>
        </div>
      ) : (
        <>
          <AlertBanner alerts={alerts} />
          <div className="ep-body">
            <Sidebar active={section} onSelect={setSection} />
            <main className="ep-main">
              <div className="ep-page-head">
                <h2>{SECTION_TITLES[section]}</h2>
                {healthQuery.data?.timestamp && (
                  <span className="ep-muted">
                    Last API check:{" "}
                    {new Date(healthQuery.data.timestamp).toLocaleTimeString()}
                  </span>
                )}
              </div>

              {section === "overview" && (
                <OverviewPanel wsStatus={wsStatus} events={events} />
              )}
              {section === "sprint" && <SprintBoard />}
              {section === "search" && <SearchPanel />}
            </main>
          </div>
          <AlertsPanel
            alerts={alerts}
            isOpen={alertsOpen}
            onClose={() => setAlertsOpen(false)}
          />
        </>
      )}
    </div>
  );
}

export default App;
