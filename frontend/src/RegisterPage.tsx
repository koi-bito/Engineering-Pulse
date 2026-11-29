import { useState, type FormEvent } from "react";
import {
  extractApiErrorMessage,
  loginUser,
  registerUser,
  type LoginUserResponse,
} from "./lib/api.ts";

interface RegisterPageProps {
  onRegistered: (auth: LoginUserResponse) => void;
  onNavigateSignIn: () => void;
}

export function RegisterPage({ onRegistered, onNavigateSignIn }: RegisterPageProps) {
  const [email, setEmail] = useState("");
  const [orgName, setOrgName] = useState("");
  const [teamName, setTeamName] = useState("");
  const [password, setPassword] = useState("");
  const [confirmPassword, setConfirmPassword] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [isSubmitting, setIsSubmitting] = useState(false);

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    setError(null);

    if (password !== confirmPassword) {
      setError("Passwords do not match.");
      return;
    }

    setIsSubmitting(true);
    try {
      await registerUser({
        email: email.trim(),
        password,
        org_name: orgName.trim(),
        team_name: teamName.trim(),
      });
      const auth = await loginUser(email.trim(), password);
      onRegistered(auth);
    } catch (err) {
      setError(extractApiErrorMessage(err));
    } finally {
      setIsSubmitting(false);
    }
  };

  return (
    <div className="ep-login-container">
      <div className="ep-login-card">
        <div className="ep-login-header">
          <h2>Create Your Workspace</h2>
          <p>Register an organization, initial team, and admin account on Engineering Pulse.</p>
        </div>
        {error && <div className="ep-login-error">{error}</div>}
        <form onSubmit={handleSubmit} className="ep-login-form">
          <div className="ep-form-group">
            <label htmlFor="register-email">Work Email</label>
            <input
              id="register-email"
              type="email"
              value={email}
              onChange={(e) => setEmail(e.target.value)}
              required
              disabled={isSubmitting}
            />
          </div>
          <div className="ep-form-group">
            <label htmlFor="register-org">Organization Name</label>
            <input
              id="register-org"
              type="text"
              minLength={2}
              maxLength={100}
              value={orgName}
              onChange={(e) => setOrgName(e.target.value)}
              required
              disabled={isSubmitting}
            />
          </div>
          <div className="ep-form-group">
            <label htmlFor="register-team">Initial Team Name</label>
            <input
              id="register-team"
              type="text"
              minLength={2}
              maxLength={100}
              value={teamName}
              onChange={(e) => setTeamName(e.target.value)}
              required
              disabled={isSubmitting}
            />
          </div>
          <div className="ep-form-group">
            <label htmlFor="register-password">Password (min 8 characters)</label>
            <input
              id="register-password"
              type="password"
              minLength={8}
              value={password}
              onChange={(e) => setPassword(e.target.value)}
              required
              disabled={isSubmitting}
            />
          </div>
          <div className="ep-form-group">
            <label htmlFor="register-confirm-password">Confirm Password</label>
            <input
              id="register-confirm-password"
              type="password"
              minLength={8}
              value={confirmPassword}
              onChange={(e) => setConfirmPassword(e.target.value)}
              required
              disabled={isSubmitting}
            />
          </div>
          <button type="submit" className="ep-btn ep-btn-primary" disabled={isSubmitting}>
            {isSubmitting ? "Creating account..." : "Create Account"}
          </button>
          <a
            href="/"
            className="ep-btn ep-btn-secondary"
            onClick={(e) => {
              e.preventDefault();
              onNavigateSignIn();
            }}
          >
            Sign in instead
          </a>
        </form>
      </div>
    </div>
  );
}

export default RegisterPage;
