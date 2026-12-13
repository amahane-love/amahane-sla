<script lang="ts">
  import type { Copy } from './copy';
  import { formatQuorumSummary, formatUptime, isOverallState, items, keyed, safeState, string, windows, type Component } from './status';

  let { component, text, rowKey }: { component: Component; text: Copy; rowKey: string } = $props();
  const state = $derived(safeState(component.status));
  const days = $derived(keyed(items(component.days), day => string(day?.day)));
  const known = $derived(days.filter(({ value }) => isOverallState(value?.state)).length);
  const total = $derived(days.length || 90);
  const complete = $derived(days.length > 0 && known === days.length);
  const domain = $derived(string(component.domain));
  const code = $derived(string(component.nodeCode));
  const capacity = $derived(component.capacity ?? (component.nodeState === 'overloaded' ? 'full' : ''));
  const advisory = $derived(capacity === 'full' ? text.full : capacity === 'open' ? text.open : '');
  const summary = $derived(formatQuorumSummary(string(component.quorumSummary), text));
</script>

<article class="status-row" data-state={state} data-row-key={rowKey}>
  <div class="status-id">
    <div class="status-name-row">
      <h3>{string(component.name)}</h3>
      {#if domain}<span class="status-domain">{domain}</span>{/if}
    </div>
    {#if code || advisory || summary}
      <div class="status-node-meta">
        {#if code}<small class="status-meta">{code}</small>{/if}
        {#if advisory}<span class="status-advisory">{advisory}</span>{/if}
        {#if summary}<span class="status-advisory">{summary}</span>{/if}
      </div>
    {/if}
    <dl class="status-uptime">
      {#each windows as window, index (window)}
        {@const covered = component.coverage?.[window]?.insufficient !== true}
        {@const value = formatUptime(covered ? component.uptime?.[window] : null)}
        {@const insufficient = !covered || (value === '—' && (window === '30d' || window === '90d') && !complete)}
        <div>
          <dt>{text.windows[index]}</dt>
          <dd>{value}{#if insufficient}<small class="status-window-note">{text.insufficient}</small>{/if}</dd>
        </div>
      {/each}
    </dl>
  </div>
  <div class="status-main">
    <div class="status-main-top">
      <span>{text.availability(total)}{#if !complete}<small class="status-depth-note">{text.depth(known, total)}</small>{/if}</span>
      <span class="status-pill" data-state={state}><span class="status-dot"></span>{text.states[state]}</span>
    </div>
    <div class="status-bands" role="group" aria-label={text.dayGroup(total)}>
      {#each days as { key, value: day } (key)}
        {@const dayState = safeState(day?.state)}
        {@const dayUptime = formatUptime(day?.uptime)}
        {@const label = `${string(day?.day)}: ${text.states[dayState]}${dayUptime === '—' ? '' : `, ${dayUptime}`}`}
        <button class="status-band" type="button" data-state={dayState} data-day-key={key} aria-label={label} title={label}></button>
      {/each}
    </div>
  </div>
</article>
