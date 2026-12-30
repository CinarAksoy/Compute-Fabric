import { useState, type FormEvent } from 'react';
import { normalizeLaunchInput } from '../api';

interface Props {
  notice: string | null;
  onUnlock: (token: string) => Promise<string | null>;
}

// Shown when the browser has no dashboard session. The token is held only in
// component state for the single exchange request and never stored.
export function UnlockScreen({ notice, onUnlock }: Props) {
  const [value, setValue] = useState('');
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  const submit = async (e: FormEvent) => {
    e.preventDefault();
    const token = normalizeLaunchInput(value);
    if (!token) {
      setError('Paste the 64-character launch token or the full launch URL printed by fabric-dashboard.');
      return;
    }
    setBusy(true);
    const failure = await onUnlock(token);
    setBusy(false);
    setValue('');
    setError(failure);
  };

  return (
    <div className="unlock-shell">
      <form className="card unlock-card" onSubmit={(e) => void submit(e)} autoComplete="off">
        <h1 className="card-title">Enter dashboard launch token</h1>
        <p className="small muted">
          fabric-dashboard printed a one-time launch URL when it started. Open that URL, or paste it or its token
          here. Each launch token works once; after use, the console prints the next one.
        </p>
        {notice && <div className="notice notice-warn small">{notice}</div>}
        {error && <div className="notice notice-bad small">{error}</div>}
        <label className="kv-label" htmlFor="launch-token">
          Launch token
        </label>
        <input
          id="launch-token"
          type="password"
          autoComplete="off"
          spellCheck={false}
          value={value}
          onChange={(e) => setValue(e.target.value)}
        />
        <div className="row-actions">
          <button type="submit" className="btn btn-primary" disabled={busy || value.trim() === ''}>
            Unlock
          </button>
        </div>
      </form>
    </div>
  );
}
