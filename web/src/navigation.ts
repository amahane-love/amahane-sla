import { cloudOrigin } from './preferences';

export const homeUrl = `${cloudOrigin}/#top`;
export const signInUrl = `${cloudOrigin}/api/auth/id/start?next=%2Faccount%2F`;
export const openServerUrl = `${cloudOrigin}/account/services/new/`;
export const navLinks = [
  { label: 'navAbout', href: `${cloudOrigin}/#about` },
  { label: 'navPricing', href: `${cloudOrigin}/#pricing` },
  { label: 'navLocations', href: `${cloudOrigin}/#locations` },
  { label: 'navFaq', href: `${cloudOrigin}/#faq` },
  { label: 'navStatus', href: '/' },
] as const;
export const legalLinks = [
  { label: 'terms', href: `${cloudOrigin}/legal/offer/` },
  { label: 'privacy', href: `${cloudOrigin}/legal/privacy/` },
  { label: 'personalData', href: `${cloudOrigin}/legal/personal-data/` },
] as const;
