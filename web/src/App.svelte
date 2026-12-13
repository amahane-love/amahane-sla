<script lang="ts">
  import { onMount, tick } from 'svelte';
  import Footer from './Footer.svelte';
  import Header from './Header.svelte';
  import StatusRow from './StatusRow.svelte';
  import { copy, type Language } from './copy';
  import { readPreferences, savePreferences } from './preferences';
  import { formatUpdated, groupComponents, items, keyed, legendStates, overallState, safeState, string, type Snapshot } from './status';

  const preferences = readPreferences();
  let language = $state(preferences.language);
  const text = $derived(copy[language]);
  let snapshot = $state.raw<Snapshot | null>(null);
  let loadError = $state(false);
  let fetching = $state(false);
  let statusContent: HTMLElement;
  const controller = new AbortController();
  const groups = $derived(snapshot ? groupComponents(snapshot, text, language) : []);
  const observers = $derived(keyed(items(snapshot?.quorum?.observers), observer => string(observer?.probeId)));

  $effect(() => {
    document.documentElement.lang = language;
    document.documentElement.dataset.lang = language;
    document.title = `amahane.love · ${text.navStatus}`;
    document.querySelector('meta[name="description"]')?.setAttribute('content', text.description);
  });

  function changeLanguage(next: Language) {
    language = next;
    savePreferences({ ...preferences, language: next });
  }

  async function applySnapshot(data: Snapshot) {
    const focused = document.activeElement;
    const row = focused instanceof HTMLButtonElement && focused.classList.contains('status-band')
      ? focused.closest<HTMLElement>('[data-row-key]') : null;
    const rowKey = row?.dataset.rowKey;
    const dayKey = row && focused instanceof HTMLButtonElement ? focused.dataset.dayKey : undefined;
    const index = row ? Array.from(row.querySelectorAll('.status-band')).findIndex(button => button === focused) : -1;
    snapshot = data;
    loadError = false;

    if (!rowKey || !dayKey) return;
    await tick();
    // A keyed update normally retains the element; browsers can lose focus when
    // a keyed row moves. Restore by component/day, or use the nearest band when
    // the focused day falls out of the rolling window.
    if (document.activeElement !== document.body) return;
    const updatedRow = Array.from(statusContent.querySelectorAll<HTMLElement>('[data-row-key]'))
      .find(row => row.dataset.rowKey === rowKey);
    if (!updatedRow) return;
    const bands = Array.from(updatedRow.querySelectorAll<HTMLButtonElement>('.status-band'));
    const target = bands.find(button => button.dataset.dayKey === dayKey) ?? bands[Math.min(index, bands.length - 1)];
    target?.focus({ preventScroll: true });
  }

  async function load() {
    if (fetching) return;
    fetching = true;
    try {
      const url = new URL('/api/status', location.origin);
      const project = new URLSearchParams(location.search).get('project');
      if (project) url.searchParams.set('project', project);
      const response = await fetch(url, { headers: { Accept: 'application/json' }, cache: 'no-store', signal: controller.signal });
      if (!response.ok) throw new Error('status unavailable');
      const data: Snapshot = await response.json();
      if (!Array.isArray(data?.components)) throw new Error('invalid status response');
      await applySnapshot(data);
    } catch {
      if (!controller.signal.aborted) loadError = true;
    } finally {
      if (!controller.signal.aborted) fetching = false;
    }
  }

  onMount(() => {
    void load();
    const interval = setInterval(load, 60_000);
    return () => {
      clearInterval(interval);
      controller.abort();
    };
  });
</script>

<div class="site-shell" id="top">
  <Header {language} {text} {changeLanguage} />
  <main class="status-page section-pad">
    <header class="status-head">
      <p class="eyebrow"><span class="eyebrow-dot"></span><span>{text.eyebrow}</span></p>
      <h1><span>{text.title}</span> <em>{text.titleEm}</em></h1>
      {#if loadError}
        <div class="status-state status-state-error" data-state="down">
          <span class="status-dot"></span><span role="status">{text.error}</span>
          <button class="status-retry" type="button" onclick={load}>{text.retry}</button>
        </div>
      {:else if snapshot}
        {@const state = overallState(snapshot.components)}
        {@const raw = string(snapshot.generatedAt)}
        {@const updated = formatUpdated(raw, language)}
        <p class="status-state" data-state={state}>
          <span class="status-dot"></span>{text.overall[state]}
          {#if updated}<small>{text.updated} <time datetime={raw}>{updated}</time></small>{/if}
        </p>
      {:else}
        <p class="status-state" data-state="unknown"><span class="status-dot"></span>{text.loading}</p>
      {/if}
    </header>
    <div id="status-content" bind:this={statusContent}>
      {#if snapshot && !loadError}
        {#each groups as group (group.key)}
          <section class="status-group">
            <h2>{group.title}</h2>
            <div class="status-table">
              {#each group.rows as row (row.key)}
                <StatusRow component={row.value} {text} rowKey={JSON.stringify([row.value.kind, row.key])} />
              {/each}
            </div>
          </section>
        {/each}
        <footer class="status-legend">
          {#each legendStates as state (state)}
            <span><i data-state={state}></i>{text.states[state]}</span>
          {/each}
          <span class="status-legend-note">{text.legend}</span>
        </footer>
        {#if observers.length}
          <section class="status-group status-observers" aria-labelledby="status-observers-title">
            <h2 id="status-observers-title">{text.observers}</h2>
            <div class="status-table">
              {#each observers as { key, value: observer } (key)}
                {@const state = safeState(observer?.status === 'healthy' ? 'ok' : observer?.status)}
                {@const raw = string(observer?.lastSeenAt)}
                {@const seen = formatUpdated(raw, language)}
                <article class="status-row status-observer-row" data-state={state}>
                  <div class="status-id">
                    <h3>{string(observer?.probeId)}</h3>
                    <div class="status-node-meta"><small class="status-meta">{string(observer?.region)} · {string(observer?.role)}</small></div>
                  </div>
                  <div class="status-main status-observer-main">
                    <div class="status-main-top">
                      <span>{text.lastSeen}: {#if seen}<time datetime={raw}>{seen}</time>{:else}{text.states.unknown}{/if}</span>
                      <span class="status-pill" data-state={state}><span class="status-dot"></span>{text.states[state]}</span>
                    </div>
                  </div>
                </article>
              {/each}
            </div>
          </section>
        {/if}
      {/if}
    </div>
  </main>
  <Footer {text} />
</div>
