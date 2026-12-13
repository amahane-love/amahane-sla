import type { Copy, Language } from './copy';

const stateOrder = ['down', 'degraded', 'maintenance', 'unknown', 'ok'] as const;
type OverallState = (typeof stateOrder)[number];
type State = OverallState | 'nodata';
export const legendStates = ['ok', 'degraded', 'down', 'maintenance', 'nodata'] as const;
export const windows = ['24h', '7d', '30d', '90d'] as const;
type Window = (typeof windows)[number];

type Day = { day?: string; state?: string; uptime?: number | null };
export type Component = {
  id?: string;
  project?: string;
  kind?: string;
  name?: string;
  nodeCode?: string;
  nodeState?: string;
  capacity?: string;
  status?: string;
  quorumSummary?: string;
  uptime?: Partial<Record<Window, number | null>>;
  coverage?: Partial<Record<Window, { insufficient?: boolean }>>;
  days?: (Day | null)[];
};
type Observer = { probeId?: string; region?: string; role?: string; status?: string; lastSeenAt?: string };
export type Snapshot = {
  generatedAt?: string;
  project?: string;
  components: (Component | null)[];
  quorum?: { observers?: Observer[] };
};

export const string = (value: unknown) => typeof value === 'string' ? value : '';
export function items<T>(value: T[] | undefined): T[] {
  return Array.isArray(value) ? value : [];
}

export function isOverallState(value: unknown): value is OverallState {
  return stateOrder.some(state => state === value);
}

export function safeState(value: unknown): State {
  return value === 'nodata' || isOverallState(value) ? value : 'unknown';
}

export function overallState(components: Snapshot['components']): OverallState {
  // Unrecognized or absent component states cannot read as operational.
  const states = new Set(components.map(component => isOverallState(component?.status) ? component.status : 'unknown'));
  return stateOrder.find(state => states.has(state)) ?? 'unknown';
}

export function formatUptime(value: unknown) {
  return typeof value === 'number' && Number.isFinite(value) ? `${value.toFixed(2)}%` : '—';
}

export function formatUpdated(value: unknown, language: Language) {
  const raw = string(value);
  if (!raw) return '';
  const date = new Date(raw);
  if (Number.isNaN(date.getTime())) return '';
  return new Intl.DateTimeFormat(language, { day: 'numeric', month: 'long', hour: '2-digit', minute: '2-digit' }).format(date);
}

export function formatQuorumSummary(summary: string, text: Copy) {
  if (!summary) return '';
  const match = /^(\d+\/\d+)\s+(ok|down)$/i.exec(summary);
  if (!match) return `SLA: ${summary}`;
  const [, count, result] = match;
  return result.toLowerCase() === 'ok' ? text.slaConfirmed(count) : text.slaDown(count);
}

// Public IDs are optional; use each node's code (or the name for an unknown kind).
// Count duplicates without tying unrelated keys to their order in the snapshot.
export function keyed<T>(values: T[], identity: (value: T) => string) {
  const counts = new Map<string, number>();
  return values.map(value => {
    const id = identity(value);
    const count = counts.get(id) ?? 0;
    counts.set(id, count + 1);
    return { key: JSON.stringify([id, count]), value };
  });
}

export function groupComponents(snapshot: Snapshot, text: Copy) {
  const components = snapshot.components.filter((component): component is Component => !!component && typeof component === 'object');
  const projectOf = (component: Component) => string(component.project) || (snapshot.project === 'all' ? '' : string(snapshot.project));
  const split = snapshot.project === 'all' || new Set(components.map(projectOf).filter(Boolean)).size > 1;
  const groups = new Map<string, { key: string; project: string; kind: string; components: Component[] }>();
  for (const component of components) {
    const project = split ? projectOf(component) : '';
    const kind = string(component.kind);
    const key = JSON.stringify([project, kind]);
    const group = groups.get(key);
    if (group) group.components.push(component);
    else groups.set(key, { key, project, kind, components: [component] });
  }
  const projectRank = (project: string) => project === 'main' ? 0 : project === 'cloud' ? 1 : 2;
  const rank = (kind: string) => kind === 'service' ? 0 : kind === 'node' ? 1 : 2;
  const projectLabel = (project: string) => project === 'main' ? 'amahane.love'
    : project === 'cloud' ? 'amahane cloud' : project || text.otherProject;
  const kindLabel = (kind: string) => kind === 'service' || kind === 'node' ? text.groups[kind] : kind || text.otherKind;
  return [...groups.values()]
    .sort((a, b) => projectRank(a.project) - projectRank(b.project) || a.project.localeCompare(b.project) || rank(a.kind) - rank(b.kind) || a.kind.localeCompare(b.kind))
    .map(({ key, project, kind, components }) => ({
      key,
      title: split ? `${projectLabel(project)} · ${kindLabel(kind)}` : kindLabel(kind),
      rows: keyed(components, component => JSON.stringify([projectOf(component), component.id || component.nodeCode || component.name])),
    }));
}
