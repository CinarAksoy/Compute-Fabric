import { StrictMode } from 'react';
import { createRoot } from 'react-dom/client';
import './styles.css';
import { App } from './App';
import { takeLaunchFragment } from './api';

// Capture and clear #launch=<token> before the first render so the one-time
// token never lingers in the address bar or history.
const launchToken = takeLaunchFragment();

createRoot(document.getElementById('root')!).render(
  <StrictMode>
    <App launchToken={launchToken} />
  </StrictMode>
);
