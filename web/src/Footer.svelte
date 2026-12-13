<script lang="ts">
  import ArrowUp from 'lucide-svelte/icons/arrow-up';
  import ArrowUpRight from 'lucide-svelte/icons/arrow-up-right';
  import type { Copy } from './copy';
  import { homeUrl, legalLinks, navLinks, openServerUrl } from './navigation';

  let { text }: { text: Copy } = $props();
</script>

<footer id="footer" class="footer section-pad">
  <div class="footer-main">
    <div class="footer-intro">
      <a class="brand" href={homeUrl} aria-label={text.home}>amahane<span>.love</span></a>
      <p class="footer-tagline">{text.footerTagline}</p>
    </div>
    <nav class="footer-column" aria-label={text.navigation}>
      <p class="footer-label">{text.navigation}</p>
      <ul class="footer-list">
        {#each navLinks as { label, href } (label)}
          <li><a {href}>{text[label]}</a></li>
        {/each}
      </ul>
    </nav>
    <div class="footer-column">
      <p class="footer-label">{text.documents}</p>
      <ul class="footer-list footer-documents">
        {#each legalLinks as { label, href } (label)}
          <li><a {href}>
            <svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
              <path d="M14 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8Zm0 0v6h6M10 9H8m8 4H8m8 4H8" />
            </svg>
            <span>{text[label]}</span>
          </a></li>
        {/each}
      </ul>
      <a class="footer-cta" href={openServerUrl}>
        <span>{text.openServer}</span>
        <ArrowUpRight size={15} strokeWidth={1.8} aria-hidden="true" />
      </a>
    </div>
  </div>
  <div class="footer-bottom">
    <div class="footer-details">
      <span>{text.selfEmployed} · Фамилия И.О.</span>
      <span>{text.taxId} 916216036897</span>
    </div>
    <span>© 2026 amahane.love</span>
    <a class="footer-top" href="#top" aria-label={text.backToTop} title={text.backToTop}><ArrowUp size={16} strokeWidth={1.8} aria-hidden="true" /></a>
  </div>
</footer>
