<script lang="ts">
  import ArrowUpRight from 'lucide-svelte/icons/arrow-up-right';
  import ChevronDown from 'lucide-svelte/icons/chevron-down';
  import LogIn from 'lucide-svelte/icons/log-in';
  import X from 'lucide-svelte/icons/x';
  import { onMount } from 'svelte';
  import type { Copy, Language } from './copy';
  import { homeUrl, navLinks, openServerUrl, signInUrl } from './navigation';

  let { language, text, changeLanguage }: { language: Language; text: Copy; changeLanguage: (language: Language) => void } = $props();
  let mobile = $state(matchMedia('(max-width: 960px)').matches);
  let menuOpen = $state(false);
  let topbar: HTMLElement;
  let menuToggle: HTMLButtonElement;
  let preferencesMenu: HTMLDetailsElement;
  let summary: HTMLElement;
  let frame = 0;

  function updateProgress() {
    frame = 0;
    const progress = Math.min(1, Math.max(0, window.scrollY / 160));
    topbar.style.setProperty('--topbar-progress', String(progress));
  }

  onMount(() => {
    const media = matchMedia('(max-width: 960px)');
    const updateMobile = () => {
      mobile = media.matches;
      menuOpen = false;
    };
    updateMobile();
    media.addEventListener('change', updateMobile);
    updateProgress();
    return () => {
      media.removeEventListener('change', updateMobile);
      if (frame) cancelAnimationFrame(frame);
    };
  });

  function pointerDown(event: PointerEvent) {
    if (event.target instanceof Node && !preferencesMenu.contains(event.target)) preferencesMenu.open = false;
  }

  function keyDown(event: KeyboardEvent) {
    if (event.key !== 'Escape') return;
    if (preferencesMenu.open) {
      preferencesMenu.open = false;
      summary.focus();
    } else if (menuOpen) {
      menuOpen = false;
      menuToggle.focus();
    }
  }
</script>

<svelte:window onscroll={() => { if (!frame) frame = requestAnimationFrame(updateProgress); }} />
<svelte:document onpointerdown={pointerDown} onkeydown={keyDown} />

{#snippet globe(size: number, strokeWidth: number)}
  <svg width={size} height={size} viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width={strokeWidth} stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
    <circle cx="12" cy="12" r="10" />
    <path d="M2 12h20M12 2a15.3 15.3 0 0 1 4 10 15.3 15.3 0 0 1-4 10 15.3 15.3 0 0 1 0-20z" />
  </svg>
{/snippet}

<header class="topbar" class:topbar--menu-open={menuOpen} bind:this={topbar}>
  <div class="brand-block">
    <a class="brand" href={homeUrl} aria-label={text.home}>amahane<span>.love</span></a>
  </div>
  <button class="menu-toggle" type="button" aria-label={menuOpen ? text.closeMenu : text.openMenu}
    aria-expanded={menuOpen} aria-controls="main-navigation" bind:this={menuToggle} onclick={() => { menuOpen = mobile && !menuOpen; }}>
    {#if menuOpen}
      <X size={21} strokeWidth={1.8} aria-hidden="true" />
    {:else}
      <svg width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
        <path d="M4 6h16M4 12h16M4 18h16" />
      </svg>
    {/if}
  </button>
  <nav class="nav-links" class:mobile-open={menuOpen} id="main-navigation" aria-label={text.mainNavigation} inert={mobile && !menuOpen}>
    {#each navLinks as { label, href } (label)}
      <a {href} onclick={() => { menuOpen = false; }}>{text[label]}</a>
    {/each}
  </nav>
  <div class="topbar-actions">
    <details class="preferences-menu" bind:this={preferencesMenu}>
      <summary aria-label={text.language} title={text.language} bind:this={summary}>
        {@render globe(17, 1.9)}
        <span class="preferences-summary"><span aria-hidden="true">{text.flag}</span> <span>{text.short}</span></span>
        <ChevronDown size={13} strokeWidth={1.8} aria-hidden="true" />
      </summary>
      <div class="preferences-popover" role="group" aria-label={text.language}>
        <label class="preferences-field" for="preference-language">
          <span>{@render globe(14, 1.8)}<span>{text.language}</span></span>
          <select id="preference-language" value={language} onchange={(event) => {
            const next = event.currentTarget.value;
            if (next === 'en-US' || next === 'ru-RU') changeLanguage(next);
          }}>
            <option value="en-US">🇺🇸 English (US)</option>
            <option value="ru-RU">🇷🇺 Русский</option>
          </select>
        </label>
      </div>
    </details>
    <a class="auth-link" href={signInUrl} aria-label={text.signIn}>
      <LogIn size={16} strokeWidth={1.9} aria-hidden="true" />
      <span>{text.signIn}</span>
    </a>
    <a class="button button-small" href={openServerUrl}>
      <span>{text.openServer}</span>
      <ArrowUpRight size={16} strokeWidth={1.9} aria-hidden="true" />
    </a>
  </div>
</header>
