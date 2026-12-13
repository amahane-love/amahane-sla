import type { Language } from './copy';

const STORAGE_KEY = 'amahane.preferences';
const COOKIE_KEY = 'amahane_preferences';
const host = location.hostname.toLowerCase().replace(/\.$/, '');
const sharedDomain = ['staging.amahane.love', 'amahane.love']
  .find(domain => host === domain || host.endsWith(`.${domain}`));

export const cloudOrigin = sharedDomain === 'amahane.love'
  ? 'https://cloud.amahane.love'
  : 'https://cloud.staging.amahane.love';

type Preferences = { language: Language; currency: string };

function readStoredPreferences(): { language?: unknown; currency?: unknown } | null {
  const prefix = `${COOKIE_KEY}=`;
  try {
    const cookie = document.cookie.split(';').map(part => part.trim()).find(part => part.startsWith(prefix));
    if (cookie) {
      const stored = JSON.parse(decodeURIComponent(cookie.slice(prefix.length)));
      if (stored && typeof stored === 'object') return stored;
    }
  } catch { /* The local preference is the fallback. */ }
  try {
    return JSON.parse(localStorage.getItem(STORAGE_KEY) ?? 'null');
  } catch {
    return null;
  }
}

export function readPreferences(): Preferences {
  const stored = readStoredPreferences();
  return {
    language: stored?.language === 'en-US' || stored?.language === 'ru-RU' ? stored.language
      : /^ru(?:-|$)/i.test(navigator.language) ? 'ru-RU' : 'en-US',
    // Preserve the storefront's currency when changing only language.
    currency: typeof stored?.currency === 'string' && /^[A-Z]{3}$/.test(stored.currency) ? stored.currency : 'RUB',
  };
}

export function savePreferences(preferences: Preferences) {
  const json = JSON.stringify(preferences);
  try { localStorage.setItem(STORAGE_KEY, json); } catch { /* Storage can be blocked. */ }
  const attributes = [`${COOKIE_KEY}=${encodeURIComponent(json)}`, 'Path=/', 'SameSite=Lax', 'Max-Age=31536000'];
  if (sharedDomain) attributes.push(`Domain=${sharedDomain}`);
  if (location.protocol === 'https:') attributes.push('Secure');
  try { document.cookie = attributes.join('; '); } catch { /* The in-memory choice still applies. */ }
}
