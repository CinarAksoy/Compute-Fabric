import { Component, type ErrorInfo, type ReactNode } from 'react';

interface Props {
  children: ReactNode;
}

interface State {
  error: Error | null;
}

// Contains a render failure (for example from unexpected upstream data) to
// the current screen. App keys it by section so navigating away resets it.
export class ErrorBoundary extends Component<Props, State> {
  state: State = { error: null };

  static getDerivedStateFromError(error: Error): State {
    return { error };
  }

  componentDidCatch(error: Error, info: ErrorInfo): void {
    console.error('Dashboard screen failed to render', error, info.componentStack);
  }

  render() {
    if (this.state.error) {
      return (
        <div className="notice notice-bad" role="alert">
          <strong>This screen failed to render.</strong> {this.state.error.message}
          <div>
            <button type="button" className="btn btn-sm" onClick={() => this.setState({ error: null })}>
              Try again
            </button>
          </div>
        </div>
      );
    }
    return this.props.children;
  }
}
