/* ════════════════════════════════════════════════════════════════════════
   VALUS, Frontend (immersive institutional redesign)
   ════════════════════════════════════════════════════════════════════════ */

const $ = (id) => document.getElementById(id);

// Shown wherever a number is genuinely unavailable.  Every formatter below
// used to return ", ", which rendered as a lone comma next to real values.
const NA = "N/A";

const escHtml = (s) => String(s ?? "").replace(/[&<>"']/g, c => ({
  "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;"
}[c]));

const fmt = (n, d = 2) => {
  if (n == null || isNaN(n)) return NA;
  return Number(n).toLocaleString("en-US", { minimumFractionDigits: d, maximumFractionDigits: d });
};

const fmtPrice = (n) => n == null || isNaN(n) ? NA : `$${fmt(n, 2)}`;

// Headline rounding: whole dollars once the numbers are big enough that cents
// are noise, two places below that.  fmt(0.85, 0) is "1", so rounding a sub-$10
// name unconditionally would collapse a real range to "$1 – $1".  The precision
// is decided once from the smaller end so both ends of a band always match.
const _priceDigits = (n) => (Math.abs(n) >= 10 ? 0 : 2);
const fmtPriceCompact = (n) =>
  n == null || isNaN(n) ? NA : `$${fmt(n, _priceDigits(n))}`;
const fmtBand = (lo, hi) => {
  if (lo == null || hi == null || isNaN(lo) || isNaN(hi)) return NA;
  const d = _priceDigits(Math.min(Math.abs(lo), Math.abs(hi)));
  return `$${fmt(lo, d)} – $${fmt(hi, d)}`;
};

const fmtPct = (n, d = 1) => {
  if (n == null || isNaN(n)) return NA;
  const sign = n > 0 ? "+" : "";
  return `${sign}${fmt(n, d)}%`;
};

const fmtBig = (n) => {
  if (n == null || isNaN(n)) return NA;
  const abs = Math.abs(n), sign = n < 0 ? "-" : "";   // -$20.00B, not $-20.00B
  if (abs >= 1e12) return `${sign}$${fmt(abs / 1e12, 2)}T`;
  if (abs >= 1e9)  return `${sign}$${fmt(abs / 1e9, 2)}B`;
  if (abs >= 1e6)  return `${sign}$${fmt(abs / 1e6, 1)}M`;
  if (abs >= 1e3)  return `${sign}$${fmt(abs / 1e3, 0)}K`;
  return `${sign}$${fmt(abs, 2)}`;
};

const fmtX = (n) => n == null ? NA : `${fmt(n, 1)}×`;

// VALUS icon helper — returns inline SVG that references the sprite defined
// at the top of index.html (see #vi-* symbols).  Replaces the old colour
// emojis in JS-generated markup; inherits text colour via currentColor.
const ic = (name, cls = "") =>
  `<svg class="ic${cls ? " " + cls : ""}" aria-hidden="true"><use href="#vi-${name}"></use></svg>`;

// ── VALUS A-F grade badge (Phase 5) ──────────────────────────────────
// Renders the {grade,label,explanation,mos} payload the backend ships in
// d.valus_grade.  Two variants, default chip, used in row contexts, and
// large, used on the stock detail hero.  Returns an empty string when
// the input is null/missing so callers can string-interpolate safely.
function renderGradeBadge(g, opts) {
  if (!g || !g.grade) return "";
  const large = opts && opts.large;
  const showLabel = opts ? opts.showLabel !== false : true;
  const cls = "valus-grade" + (large ? " valus-grade--large" : "");
  const label = showLabel
    ? `<span class="valus-grade__label">${escHtml(g.label || "")}</span>`
    : "";
  return `
    <span class="${cls}" data-grade="${escHtml(g.grade)}"
          title="${escHtml((g.label || "") + ", " + (g.explanation || ""))}">
      <span class="valus-grade__letter">${escHtml(g.grade)}</span>
      ${label}
    </span>`;
}

// Pure client-side derivation: an MOS percent → A-F letter chip.  Used
// in row contexts (portfolio, watchlist) where we already have the MOS
// number snapshot and don't want to re-fetch /api/analyze to get the
// server's valus_grade payload.  Mirrors the bands in compute_valus_grade
// in app.py, keep the two in sync if you tweak thresholds.
function mosToGrade(mos) {
  if (mos == null || isNaN(mos)) return null;
  const m = Number(mos);
  let grade;
  if      (m >=  30) grade = "A";
  else if (m >=  15) grade = "B";
  else if (m >  -15) grade = "C";
  else if (m >  -30) grade = "D";
  else               grade = "F";
  return grade;
}

// Compact "grade letter + MOS%" chip suitable for table-style rows. The
// letter sits left, the MOS% sits right, both color-keyed by grade.
function mosToGradeChip(mos) {
  const g = mosToGrade(mos);
  if (!g) {
    return `<span class="valus-grade" data-grade="C"
             title="MOS unavailable"><span class="valus-grade__letter">, </span></span>`;
  }
  const sign = mos >= 0 ? "+" : "";
  const pct  = `${sign}${fmt(mos, 1)}%`;
  return `
    <span class="valus-grade" data-grade="${g}"
          title="VALUS grade ${g} · ${pct}, click for definitions">
      <span class="valus-grade__letter">${g}</span>
      <span class="valus-grade__label">${pct}</span>
    </span>`;
}

// Render a chip for a stored portfolio / watchlist item.  Prefers the
// SNAPSHOTTED grade (which captures any backend tier-override like
// Strategic Discount → B) over re-deriving from raw MOS.  Falls back to
// mosToGradeChip when the item predates the snapshot field.
function itemGradeChip(it) {
  if (!it) return mosToGradeChip(null);
  const stored = it.grade;
  // No snapshot, derive from MOS like before (back-compat for items
  // added pre-reconciliation shipping).
  if (!stored) return mosToGradeChip(it.mos);
  const mos = it.mos;
  const mosTxt = (typeof mos === "number")
    ? `${mos >= 0 ? "+" : ""}${fmt(mos, 1)}%`
    : "N/A";
  return `
    <span class="valus-grade" data-grade="${escHtml(stored)}"
          title="VALUS grade ${escHtml(stored)} · ${mosTxt}, click for definitions">
      <span class="valus-grade__letter">${escHtml(stored)}</span>
      <span class="valus-grade__label">${mosTxt}</span>
    </span>`;
}

/* ════════════════════════════════════════════════════════════════════════
   Tier color mapping
   ════════════════════════════════════════════════════════════════════════ */

const TIER_CLASSES = {
  deep_discount:      "tier-positive",
  discount:           "tier-positive",
  fair_value:         "tier-info",
  growth:             "tier-warning",
  excellence:         "tier-warning",
  miracle:            "tier-negative",
  decline:            "tier-negative",
  distress:           "tier-positive",  // distressed = market overly pessimistic = opportunity
};

function tierClassFor(tier) {
  return TIER_CLASSES[tier] || "tier-info";
}

// Stored portfolio / watchlist rows hold the stable tier KEY ("excellence"), so
// renaming a verdict label reaches rows saved months ago without a migration.
// Anything that is not a known key passes through unchanged: rows written
// before this change hold the label itself, and the ETF / crypto builders store
// their own sentinels ("ETF", "HODL").
function tierLabelFor(tier) {
  return (TIER_META[tier] && TIER_META[tier].label) || tier || "";
}

/* ════════════════════════════════════════════════════════════════════════
   Number count-up animation
   ════════════════════════════════════════════════════════════════════════ */

function animateNumber(el, from, to, durationMs, formatter) {
  if (window.matchMedia("(prefers-reduced-motion: reduce)").matches) {
    el.textContent = formatter(to);
    return;
  }
  const start = performance.now();
  function step(now) {
    const t = Math.min(1, (now - start) / durationMs);
    const eased = 1 - Math.pow(1 - t, 4);  // easeOutQuart
    const v = from + (to - from) * eased;
    el.textContent = formatter(v);
    if (t < 1) requestAnimationFrame(step);
    else el.textContent = formatter(to);
  }
  requestAnimationFrame(step);
}

/* ════════════════════════════════════════════════════════════════════════
   API layer
   ════════════════════════════════════════════════════════════════════════ */

// ── Crypto / BTC routing ──────────────────────────────────────────────────
function isBTCTicker(t) {
  const u = (t || "").toUpperCase().trim().replace(/-USD$/, "").replace(/^\$/, "");
  return u === "BTC" || u === "BITCOIN" || u === "₿" || u === "XBT";
}
function normalizeBTCTicker(t) { return isBTCTicker(t) ? "BTC-USD" : t; }

// Monotonic token for in-flight analyses.  Every await inside analyze() is
// followed by a `seq !== _ANALYZE_SEQ` bail-out, so a slow first request can
// never repaint the page under a ticker the user has since navigated away
// from.  The AbortController additionally cancels the superseded fetch.
let _ANALYZE_SEQ = 0;
let _ANALYZE_ABORT = null;

async function analyze(ticker, params = {}) {
  const seq = ++_ANALYZE_SEQ;
  if (_ANALYZE_ABORT) { try { _ANALYZE_ABORT.abort(); } catch (e) {} }
  const ctl = (typeof AbortController !== "undefined") ? new AbortController() : null;
  _ANALYZE_ABORT = ctl;
  // Disable the Analyze button + swap label so a slow Yahoo response can't
  // be double-fired by an impatient click.
  const _btn = document.getElementById("analyzeBtn");
  const _btnLabel = _btn ? _btn.textContent : null;
  if (_btn) { _btn.disabled = true; _btn.textContent = "Analyzing…"; }
  showLoading();
  hideError();
  hideLimitBanner();
  $("results").classList.add("hidden");
  $("btcHero").classList.add("hidden");
  $("etfHero")?.classList.add("hidden");
  $("portfolioPage")?.classList.add("hidden");
  $("leaderboardPage")?.classList.add("hidden");
  // Make sure hero search section is visible (in case we came from portfolio)
  document.querySelector(".hero")?.classList.remove("hidden");

  const isBTC = isBTCTicker(ticker);
  const fetchTicker = normalizeBTCTicker(ticker);

  const url = new URL("/api/analyze", window.location.origin);
  url.searchParams.set("ticker", fetchTicker);
  for (const [k, v] of Object.entries(params)) {
    if (v != null && v !== "") url.searchParams.set(k, v);
  }

  try {
    const res = await fetch(url, ctl ? { signal: ctl.signal } : undefined);
    const data = await res.json();
    if (seq !== _ANALYZE_SEQ) return;          // superseded by a newer analyze()
    if (res.status === 429) {
      hideLoading();
      showRateLimit(data);
      if (_btn) { _btn.disabled = false; _btn.textContent = _btnLabel || "Analyze"; }
      return;
    }
    if (!res.ok || data.error) {
      throw new Error(data.error || `HTTP ${res.status}`);
    }
    hideLoading();
    pushTickerToURL(ticker);
    pushRecentLocal(ticker);   // localStorage fallback for guests
    // Re-render the "Recently searched" chip row to reflect the new hit.
    // For signed-in users the server already wrote to KV via /api/analyze;
    // anon users get their list from localStorage.  Either way, refresh.
    loadRecentTickers();
    // Stop any prior stock's 30s live-tick before switching render paths.
    // renderResults() re-arms it for stocks; the BTC/ETF heroes don't, so
    // clearing here prevents a stale no-op timer leaking for the page life.
    if (_ANALYZE_TICK_TIMER) { clearInterval(_ANALYZE_TICK_TIMER); _ANALYZE_TICK_TIMER = null; }
    if (isBTC) {
      renderBTCHero(data);
    } else if (data.is_etf) {
      renderETFHero(data);
    } else {
      renderResults(data);
    }
  } catch (err) {
    // An aborted request is a superseded one, not a failure the user caused.
    if (err && err.name === "AbortError") return;
    if (seq !== _ANALYZE_SEQ) return;
    hideLoading();
    showError(err.message || "Failed to load analysis");
  } finally {
    // Only the newest run owns the button; a stale run must not re-enable it
    // while a fresher analysis is still loading.
    if (seq === _ANALYZE_SEQ && _btn) { _btn.disabled = false; _btn.textContent = _btnLabel || "Analyze"; }
  }
}

async function searchSuggestions(q) {
  if (!q || q.length < 1) return [];
  try {
    const res = await fetch(`/api/search?q=${encodeURIComponent(q)}`);
    if (!res.ok) return [];
    const data = await res.json();
    // Endpoint returns an array directly (not wrapped in {results: ...})
    return Array.isArray(data) ? data : (data.results || []);
  } catch {
    return [];
  }
}

function showLoading() { $("loading").classList.remove("hidden"); }
function hideLoading() { $("loading").classList.add("hidden"); }
function showError(msg) {
  $("errorMsg").textContent = msg;
  $("error").classList.remove("hidden");
}
function showRateLimit(data) {
  // Daily-search-limit responses ship a concrete used/limit pair + error
  // code so we can render a banner whose CTA matches the user's tier.
  // Generic 429s (Flask-Limiter spam protection, no error code) fall
  // through to a permissive copy.
  const banner = ensureLimitBanner();
  const used = (data && Number.isFinite(data.used)) ? data.used : null;
  const limit = (data && Number.isFinite(data.limit)) ? data.limit : null;

  let body = "";
  let primaryHref = null;
  let primaryLabel = null;
  let secondaryHref = null;
  let secondaryLabel = null;

  if (data && data.error === "search_limit_anon") {
    // Match the product spec verbatim. The signed-in/$2 numbers come from
    // the server payload so they stay in sync if we ever tune the tiers.
    body = `You've used your ${limit ?? 5} free searches today. ` +
           `Sign in for ${SIGNED_IN_LIMIT_LABEL}/day or upgrade to VALUS+ for unlimited, $2/month`;
    const next = window.location.pathname + window.location.search + window.location.hash;
    primaryHref = `/auth/login?next=${encodeURIComponent(next)}`;
    primaryLabel = "Sign in (free)";
    secondaryLabel = "VALUS+, Unlimited for $2/month";
  } else if (data && data.error === "search_limit_signed_in") {
    body = `You've used your ${limit ?? 8} free searches today. ` +
           `Upgrade to VALUS+ for unlimited, $2/month`;
    secondaryLabel = "VALUS+, Unlimited for $2/month";
  } else {
    body = "Daily search limit reached. Try again tomorrow, " +
           "or upgrade to VALUS+ for unlimited.";
    secondaryLabel = "VALUS+, Unlimited for $2/month";
  }

  banner.querySelector(".limit-banner__msg").textContent = body;

  const actions = banner.querySelector(".limit-banner__actions");
  actions.innerHTML = "";
  if (primaryLabel) {
    const a = document.createElement("a");
    a.href = primaryHref || "#";
    a.className = "limit-banner__btn limit-banner__btn--ghost";
    a.textContent = primaryLabel;
    actions.appendChild(a);
  }
  if (secondaryLabel) {
    const b = document.createElement("button");
    b.type = "button";
    b.className = "limit-banner__btn limit-banner__btn--gold";
    b.textContent = secondaryLabel;
    b.onclick = () => startCheckout();
    actions.appendChild(b);
  }
  banner.hidden = false;
  banner.scrollIntoView({ behavior: "smooth", block: "center" });
}

// One banner element, lazily inserted at the top of the results region so
// the user sees it without scrolling. Idempotent, replaces children, not
// the host node.
const SIGNED_IN_LIMIT_LABEL = "8";
function ensureLimitBanner() {
  let el = document.getElementById("limitBanner");
  if (el) return el;
  el = document.createElement("div");
  el.id = "limitBanner";
  el.className = "limit-banner";
  el.hidden = true;
  el.innerHTML = `
    <div class="limit-banner__inner">
      <div class="limit-banner__copy">
        <div class="limit-banner__title">Daily search limit</div>
        <div class="limit-banner__msg"></div>
      </div>
      <div class="limit-banner__actions"></div>
    </div>
  `;
  // Mount right above the error shell so it sits in a predictable place
  // on every view (hero, results, etc.). Falls back to <body> if not found.
  const host = document.querySelector(".error-shell")?.parentElement || document.body;
  host.insertBefore(el, host.firstChild);
  return el;
}

function hideLimitBanner() {
  const el = document.getElementById("limitBanner");
  if (el) el.hidden = true;
}
function hideError() { $("error").classList.add("hidden"); }

/* ════════════════════════════════════════════════════════════════════════
   Main render
   ════════════════════════════════════════════════════════════════════════ */

let _LAST_DATA = null;

// Polling handle for live-tick on the analyze view (single ticker).
let _ANALYZE_TICK_TIMER = null;

function renderResults(d) {
  _LAST_DATA = d;
  $("results").classList.remove("hidden");

  // Live-tick the analyze view: poll /api/quote every 30s for the displayed
  // ticker and patch price + MOS in place.
  if (_ANALYZE_TICK_TIMER) clearInterval(_ANALYZE_TICK_TIMER);
  if (d && d.ticker) {
    _ANALYZE_TICK_TIMER = setInterval(() => refreshAnalyzeTick(d.ticker), 30000);
  }

  // Reset scenario chart back to base for each new analysis
  _DCF_CHART_SCENARIO = "base";
  document.querySelectorAll("[data-dcf-sc]").forEach(b =>
    b.classList.toggle("active", b.dataset.dcfSc === "base")
  );

  // A new ticker opens on its valuation, not on whichever tab the previous
  // company was left on.  _pendingTickerTab lets a #tab= deep link override
  // this for the one analysis it was requested for.
  switchTickerTab(_pendingTickerTab || "dcf");
  _pendingTickerTab = null;

  // Zone 1 needs the valuation and nothing else, so it paints on its own and
  // the panels below can resolve in their own time.
  resetPanels();
  renderZone1(d);
  $("results").scrollIntoView({ behavior: "smooth", block: "start" });

  // Zone 2 on the next frame: four independent panels.
  requestAnimationFrame(() => {
    renderPanels(d);
    // Zone 3 after them: collapsed detail, never in the way of either zone.
    requestAnimationFrame(() => renderZone3(d));
  });
}

// ── Ticker-page tabs ────────────────────────────────────────────────────
// Zone 3 used to be one endless scroll.  Its 16 cards are now partitioned by
// a data-tab attribute in the markup (Valuation 10 / Lynch 1 / Analysis 5)
// and this strip toggles which set is in flow.  Same .tab-btn + lazy-init
// idiom as switchTemplatesTab, so there is one tab pattern on the page.
// Lynch is behind LYNCH_ENABLED (server-side, injected by the template). With
// it off the tab is never rendered, so it is not a tab that exists and is
// hidden -- it is absent from this list, which is what makes #tab=lynch fail
// readTabHash's membership check and fall back to DCF with no special case.
const _LYNCH_ENABLED = (typeof window !== "undefined" && window.VALUS_LYNCH_ENABLED === true);
const _TICKER_TABS = _LYNCH_ENABLED ? ["dcf", "lynch", "analysis"] : ["dcf", "analysis"];
let _activeTickerTab  = "dcf";
let _pendingTickerTab = null;   // set by a #tab= deep link, consumed once

// Financial statements are fetched on the Analysis tab's first open.  The
// loader is rebound per analysis so a new ticker re-fetches rather than
// showing the previous company's statements.
let _statementsLoader = null;
let _statementsLoaded = false;
function _loadStatementsOnce() {
  if (_statementsLoaded || typeof _statementsLoader !== "function") return;
  _statementsLoaded = true;
  try { _statementsLoader(); } catch (e) { console.error("[statements]", e); }
}

// Charts owned by each tab, resized when their tab becomes visible.
function _resizeTabCharts(name) {
  const byTab = {
    dcf:      [dcfChartInstance, valuationHistoryChartInstance, valuationHistoryIVChartInstance],
    analysis: [priceChartInstance],
    lynch:    [],            // no charts; kept so an enabled Lynch tab is a no-op here
  };
  for (const c of (byTab[name] || [])) {
    if (c && typeof c.resize === "function") { try { c.resize(); } catch (e) {} }
  }
}

function switchTickerTab(name) {
  if (!_TICKER_TABS.includes(name)) name = "dcf";
  _activeTickerTab = name;

  document.querySelectorAll("[data-ticker-tab]").forEach(btn => {
    const on = btn.dataset.tickerTab === name;
    btn.classList.toggle("active", on);
    btn.setAttribute("aria-selected", on ? "true" : "false");
    // Only the selected tab stays in the tab order; arrows move between them.
    btn.tabIndex = on ? 0 : -1;
  });

  const panels = $("tickerTabPanels");
  if (panels) {
    panels.querySelectorAll(":scope > .tabpanels__inner > .tabpanels__content > [data-tab]")
      .forEach(el => { el.hidden = el.dataset.tab !== name; });
    panels.setAttribute("aria-labelledby", `tickerTab-${name}`);
  }

  // Lazy work, once per analysis, on the tab that owns it.
  if (name === "analysis") _loadStatementsOnce();

  // Chart.js measures its container at construction, and these are built
  // eagerly by renderDetailPanels while their tab may still be hidden -- a
  // hidden container measures zero.  Resize on reveal, after layout settles.
  requestAnimationFrame(() => _resizeTabCharts(name));

  setTabHash(name);
}

// The tab lives in the hash so a view survives refresh and can be linked to.
// replaceState, not pushState: flipping tabs is not navigation, and every
// flip landing in history would make Back unusable.
function setTabHash(name) {
  const url = new URL(window.location.href);
  url.hash = name && name !== "dcf" ? `tab=${name}` : "";
  window.history.replaceState({}, "", url);
}

function readTabHash() {
  const m = (window.location.hash || "").match(/^#tab=([a-z]+)$/i);
  const t = m ? m[1].toLowerCase() : "";
  return _TICKER_TABS.includes(t) ? t : "";
}

function setupTickerTabs() {
  // Captured before bootFromURL() runs, because analyzing a ticker rewrites
  // the URL and would otherwise drop the requested tab.
  _pendingTickerTab = readTabHash() || null;

  const strip = $("tickerTabs");
  if (!strip) return;
  strip.querySelectorAll("[data-ticker-tab]").forEach(btn => {
    btn.onclick = () => switchTickerTab(btn.dataset.tickerTab);
  });
  // Left/Right move between tabs, the expected tablist behaviour.
  strip.onkeydown = (e) => {
    if (e.key !== "ArrowLeft" && e.key !== "ArrowRight") return;
    const i = _TICKER_TABS.indexOf(_activeTickerTab);
    const next = _TICKER_TABS[(i + (e.key === "ArrowRight" ? 1 : -1) + _TICKER_TABS.length) % _TICKER_TABS.length];
    switchTickerTab(next);
    const btn = strip.querySelector(`[data-ticker-tab="${next}"]`);
    if (btn) btn.focus();
    e.preventDefault();
  };
}

// Everything tiered detail. Each step is isolated: one card failing leaves
// the rest of the drawer, and both zones above it, intact.
function renderZone3(d) {
  const steps = [
    () => renderValuationDetail(d),
    () => renderAssumptionEditor(d),
    () => renderHaikuVerdict(d),
    () => renderMethodology(d),
    () => renderSanityCard(d),
    () => renderFlipCard(d),
    () => renderReverseDcfCard(d),
    () => renderScenarios(d),
    () => renderMiniStats(d),
    () => renderQualityCard(d),
    () => renderMoatCard(d),
    () => renderBuffettCard(d),
    () => renderMomentumCard(d),
    () => renderEarningsQualityCard(d),
    () => renderInsiderCard(d.ticker),
    () => renderCongressCard(d.ticker),
    () => renderDetailPanels(d),
    () => syncAddPortfolioButtonForCurrent(),
    () => syncAddWatchlistButtonForCurrent(),
    () => { if (typeof window._cdReset === "function") window._cdReset(); },
  ];
  for (const step of steps) {
    try { step(); } catch (e) { console.error("[zone3]", e); }
  }
}

/* ════════════════════════════════════════════════════════════════════════
   ETF / Index hero, special view for non-equity tickers
   ════════════════════════════════════════════════════════════════════════ */

let etfChartInstance = null;

function renderETFHero(d) {
  _LAST_DATA = d;
  // Hide every other view and show only the ETF hero
  $("results").classList.add("hidden");
  $("btcHero").classList.add("hidden");
  $("portfolioPage")?.classList.add("hidden");
  $("etfHero").classList.remove("hidden");

  $("etfName").textContent  = d.company_name || d.ticker;
  $("etfClass").textContent = d.asset_class || "ETF";
  $("etfPrice").textContent = d.current_price != null ? fmtPrice(d.current_price) : "N/A";
  $("etfHigh").textContent  = d["52w_high"] != null ? fmtPrice(d["52w_high"]) : "N/A";
  $("etfLow").textContent   = d["52w_low"]  != null ? fmtPrice(d["52w_low"])  : "N/A";
  $("etfYtd").textContent   = d.ytd_return != null ? fmtPct(d.ytd_return * 100) : "N/A";
  $("etfExpense").textContent = d.expense_ratio != null ? `${fmt(d.expense_ratio * 100, 2)}%` : "N/A";
  $("etfMessage").textContent = d.etf_message || "";

  // Render price chart (theme by YTD direction)
  const canvas = $("etfChart");
  if (canvas && d.price_history && d.price_history.length > 0) {
    const ctx = canvas.getContext("2d");
    if (etfChartInstance) etfChartInstance.destroy();
    const hist = d.price_history;
    const up = hist[hist.length - 1].close >= hist[0].close;
    const color = up ? "#5fd99a" : "#ff9288";
    etfChartInstance = new Chart(ctx, {
      type: "line",
      data: {
        labels: hist.map(h => h.date),
        datasets: [{
          data: hist.map(h => h.close),
          borderColor: color, borderWidth: 2,
          backgroundColor: up ? "rgba(95,217,154,0.10)" : "rgba(255,146,136,0.10)",
          fill: true, tension: 0.25, pointRadius: 0, pointHoverRadius: 4
        }]
      },
      options: {
        responsive: true, maintainAspectRatio: false,
        plugins: { legend: { display: false }, tooltip: {
          backgroundColor: "#15282c", borderColor: "rgba(255,255,255,0.08)", borderWidth: 1,
          titleColor: "#f5f9f7", bodyColor: "#cbd8d5",
          callbacks: { label: c => `$${fmt(c.parsed.y, 2)}` }
        } },
        scales: {
          x: { ticks: { color: "#a3b5b2", maxTicksLimit: 7, autoSkip: true, maxRotation: 0, callback: function (v) { return fmtAxisDate(this.getLabelForValue(v)); } }, grid: { display: false } },
          y: { ticks: { color: "#a3b5b2", callback: v => `$${fmt(v, 0)}` }, grid: { color: "rgba(255,255,255,0.07)" } }
        }
      }
    });
  }
  // ── Add to Portfolio ─────────────────────────────────────────────────
  // ETFs don't have an intrinsic value (DCF doesn't apply to baskets), but
  // users still want to track them alongside equities, sector defaults to
  // "ETF" so the pie/legend on the portfolio page groups them cleanly.
  const etfAdd = $("etfAddPortfolio");
  if (etfAdd) {
    const tkr  = (d.ticker || "").toUpperCase();
    const sync = () => {
      if (pfHas(tkr)) {
        etfAdd.classList.add("starred");
        etfAdd.textContent = "In Portfolio";
      } else {
        etfAdd.classList.remove("starred");
        etfAdd.textContent = "Add to Portfolio";
      }
    };
    etfAdd.onclick = () => {
      if (!tkr) return;
      if (pfHas(tkr)) {
        pfRemove(tkr);
      } else {
        pfAdd({
          ticker: tkr,
          name:   d.company_name || tkr,
          sector: d.sector || "ETF",
          price:  d.current_price ?? null,
          iv:     null,
          mos:    null,
          tier:   d.asset_class || "ETF",
          grade:  null,
        });
      }
      sync();
    };
    sync();
  }

  // ── Back to search ───────────────────────────────────────────────────
  const etfBack = $("etfBack");
  if (etfBack) etfBack.onclick = () => {
    $("etfHero").classList.add("hidden");
    $("tickerInput")?.focus();
    window.scrollTo({ top: 0, behavior: "smooth" });
  };

  $("etfHero").scrollIntoView({ behavior: "smooth", block: "start" });
}

/* ════════════════════════════════════════════════════════════════════════
   BTC HODL hero, special view for ₿ tickers
   ════════════════════════════════════════════════════════════════════════ */

let btcChartInstance = null;

function renderBTCHero(d) {
  _LAST_DATA = d;
  $("btcHero").classList.remove("hidden");
  $("results").classList.add("hidden");

  const price = d.current_price;
  const hist  = d.price_history || [];
  const high  = d["52w_high"];
  const low   = d["52w_low"];
  const mcap  = d.market_cap;

  // Animate price count-up
  animateNumber($("btcPrice"), 0, price || 0, 700, v => fmtPrice(v));

  // 24h delta, last vs second-to-last close
  if (hist.length >= 2) {
    const last = hist[hist.length - 1].close;
    const yest = hist[hist.length - 2].close;
    if (yest > 0) {
      const d24 = (last - yest) / yest * 100;
      const el = $("btcDelta24h");
      el.textContent = `24h ${fmtPct(d24)}`;
      el.classList.toggle("positive", d24 >= 0);
      el.classList.toggle("negative", d24 < 0);
    }
  }

  // 1y delta
  if (hist.length >= 30) {
    const last = hist[hist.length - 1].close;
    const first = hist[0].close;
    if (first > 0) {
      const d1y = (last - first) / first * 100;
      const el = $("btcDelta1y");
      el.textContent = `1y ${fmtPct(d1y)}`;
      el.classList.toggle("positive", d1y >= 0);
      el.classList.toggle("negative", d1y < 0);
    }
  }

  $("btcMcap").textContent = mcap != null ? fmtBig(mcap) : "N/A";
  $("btcHigh").textContent = high != null ? fmtPrice(high) : "N/A";
  $("btcLow").textContent  = low  != null ? fmtPrice(low)  : "N/A";

  // Render chart with orange BTC theme
  const canvas = $("btcChart");
  if (canvas && hist.length > 0) {
    const ctx = canvas.getContext("2d");
    if (btcChartInstance) btcChartInstance.destroy();
    const labels = hist.map(h => h.date);
    const prices = hist.map(h => h.close);
    btcChartInstance = new Chart(ctx, {
      type: "line",
      data: {
        labels,
        datasets: [{
          data: prices,
          borderColor: "#f9a94a",
          borderWidth: 2,
          backgroundColor: (ctx) => {
            const chart = ctx.chart;
            const { ctx: c, chartArea } = chart;
            if (!chartArea) return "rgba(247, 147, 26, 0.10)";
            const grad = c.createLinearGradient(0, chartArea.top, 0, chartArea.bottom);
            grad.addColorStop(0, "rgba(249,169,74,0.22)");
            grad.addColorStop(1, "rgba(249,169,74,0)");
            return grad;
          },
          fill: true, tension: 0.3, pointRadius: 0, pointHoverRadius: 5,
          pointHoverBackgroundColor: "#f9a94a", pointHoverBorderColor: "#f5f9f7"
        }]
      },
      options: {
        responsive: true, maintainAspectRatio: false,
        plugins: {
          legend: { display: false },
          tooltip: {
            backgroundColor: "#15282c", borderColor: "rgba(255,255,255,0.08)",
            borderWidth: 1, titleColor: "#f5f9f7", bodyColor: "#cbd8d5",
            callbacks: { label: c => `$${fmt(c.parsed.y, 2)}` }
          }
        },
        scales: {
          x: { ticks: { color: "#a3b5b2", maxTicksLimit: 7, autoSkip: true, maxRotation: 0, callback: function (v) { return fmtAxisDate(this.getLabelForValue(v)); } }, grid: { display: false } },
          y: { ticks: { color: "#a3b5b2", callback: v => `$${fmt(v / 1000, 0)}k` }, grid: { color: "rgba(255,255,255,0.07)" } }
        }
      }
    });
  }

  // Add to portfolio button
  const btcAdd = $("btcAddPortfolio");
  if (btcAdd) {
    const updateBtcAddState = () => {
      if (pfHas("BTC-USD")) {
        btcAdd.classList.add("starred");
        btcAdd.textContent = "In Portfolio";
      } else {
        btcAdd.classList.remove("starred");
        btcAdd.textContent = "Add to Portfolio";
      }
    };
    btcAdd.onclick = () => {
      if (pfHas("BTC-USD")) {
        pfRemove("BTC-USD");
      } else {
        pfAdd({
          ticker: "BTC-USD",
          name: "Bitcoin",
          sector: "Crypto",
          price: d.current_price,
          iv: null,
          mos: null,
          tier: "HODL",
        });
      }
      updateBtcAddState();
    };
    updateBtcAddState();
  }

  // Back to stocks
  const back = $("btcBack");
  if (back) back.onclick = () => {
    $("btcHero").classList.add("hidden");
    $("tickerInput").focus();
    window.scrollTo({ top: 0, behavior: "smooth" });
  };

  $("btcHero").scrollIntoView({ behavior: "smooth", block: "start" });
}

/* ════════════════════════════════════════════════════════════════════════
   Hero verdict card
   ════════════════════════════════════════════════════════════════════════ */

/* ════════════════════════════════════════════════════════════════════════
   Zone 1, the verdict card: six fields, nothing else
   ════════════════════════════════════════════════════════════════════════ */

// Port of agents/_shared/valuation.ts. The engine reaches its number by a
// banking blend, an analyst target or a sector method on some tickers, and the
// page must not present any of those as a discounted cash flow.
const NON_DCF_METHOD = /analyst target|multiple|p\s*\/\s*[be]\b|price[- ]to[- ](?:book|earnings|sales|revenue)|book value|ev\s*\/\s*(?:revenue|sales|ebitda)|p\s*\/\s*revenue|cash[- ]only|distress|liquidation|comparable|banking|net asset value|sultan split/i;
const METHOD_BLEND = /\+[^%]*\d\s*%|\d\s*%[^+]*\+|\bblend/i;

function valuationPathOf(d) {
  const raw = d && typeof d.iv_source_label === "string" ? d.iv_source_label.trim() : "";
  // No label: the engine's default path is a discounted cash flow.
  if (!raw) return { label: null, isDcf: true };
  return {
    label: raw,
    isDcf: /\bdcf\b/i.test(raw) && !NON_DCF_METHOD.test(raw) && !METHOD_BLEND.test(raw),
  };
}

// Plain words for the method field, in the reader's vocabulary.
function methodSentence(path) {
  if (path.isDcf) return "Discounted cash flow";
  const l = (path.label || "").toLowerCase();
  if (l.includes("analyst target")) return "Analyst price targets, not a cash-flow model";
  if (l.includes("banking"))        return "A banking blend of book value and earnings, not a cash-flow model";
  if (l.includes("multiple"))       return "Valuation multiples, not a cash-flow model";
  if (l.includes("distress") || l.includes("cash-only"))
    return "A distress-based estimate, not a cash-flow model";
  return path.label + ", not a cash-flow model";
}

const CONF_WORD = { high: "High", medium: "Medium", moderate: "Medium", low: "Low" };

// Plain-English copy for every DCF input, keyed by display label.  Module-level
// so the read-only assumptions grid and the editable assumption fields quote the
// same sentence and cannot drift apart.
const ASSUMPTION_TIPS = {
  "WACC":            "Weighted Average Cost of Capital, the blended discount rate VALUS uses to bring future cash flows to today's value. Higher WACC = lower fair value.",
  "Cost of Equity":  "What equity investors demand as a return, given the stock's risk (beta) relative to the broader market. Built from CAPM: risk-free rate + beta × equity risk premium.",
  "Cost of Debt":    "After-tax interest rate the company effectively pays on its borrowings. Lower than cost of equity because interest is tax-deductible.",
  "Beta":             "How volatile the stock is vs. the S&P 500. 1.0 = moves with the market; >1 = more volatile; <1 = less volatile. Higher beta → higher cost of equity.",
  "Stage 1 growth":  "Annual revenue/FCF growth rate VALUS assumes for years 1-5 of the forecast.",
  "Stage 2 growth":  "Growth during years 6-10, typically tapered down from Stage 1 as competition compresses margins.",
  "Terminal growth": "Perpetual growth rate after year 10. Usually 2-3% (≈ long-run GDP). Anchors the terminal-value calculation.",
  "Tax rate":         "Effective tax rate applied to operating income. Used to compute after-tax cash flows.",
  "Base FCF":         "Trailing twelve-month free cash flow, the starting point for the 10-year projection.",
  "Net debt":         "Total debt minus cash. Subtracted from enterprise value to get equity value. Negative means the company has more cash than debt.",
  "Shares out":       "Diluted shares outstanding. Equity value is divided by this to get per-share fair value.",
  "Years projected":  "How many years of explicit cash flow are forecast before applying the terminal value formula.",
};

// Attach the shared assumption copy to a ⓘ icon, given [elementId, TIPS key]
// pairs.  The floating-tip system is delegated on document and auto-augments any
// [data-tip] with tabindex, role and aria-label, so setting the attribute is the
// whole wiring: hover, tap, Enter/Space and screen readers all come along.  Each
// icon is a sibling of its label rather than part of it, so clicking the label
// text still reaches the control.
function wireTipIcons(pairs) {
  for (const [tipId, key] of pairs) {
    const el = $(tipId);
    if (!el) continue;
    const tip = ASSUMPTION_TIPS[key];
    if (tip) {
      el.setAttribute("data-tip", tip);
      // Name it ourselves: _augment derives aria-label from element text, and a
      // bare glyph would otherwise announce as "ⓘ: Annual revenue…".
      el.setAttribute("aria-label", `${key}: ${tip}`);
      el.hidden = false;
    } else {
      el.removeAttribute("data-tip");
      el.removeAttribute("aria-label");
      el.hidden = true;
    }
  }
}

// Zone 1 needs only the valuation itself, so it paints before the panels and
// never waits on them. Every slot is written on every render, so a missing
// value leaves the card the same height it already was.
function renderZone1(d) {
  const card = $("heroVerdict");
  const vs   = d.verdict_summary || {};
  const pf   = d.priced_for || {};
  const tierCls = tierClassFor(pf.tier || "fair_value");

  card.classList.remove("tier-positive", "tier-info", "tier-warning", "tier-negative");
  card.classList.add(tierCls);

  $("vName").textContent   = d.company_name || d.ticker || "N/A";
  $("vTicker").textContent = d.ticker || "";

  // 1. Verdict
  const badge = $("vTierBadge");
  badge.classList.remove("tier-positive", "tier-info", "tier-warning", "tier-negative");
  badge.classList.add(d.extreme_mos_flag ? "tier-info" : tierCls);
  $("vTierLabel").textContent = d.extreme_mos_flag
    ? "Unreliable data"
    : (pf.label || "Verdict pending");

  // 2. What it looks worth. The band is the answer; a point estimate to the
  //    cent implies a precision this model does not have.
  const lo = d.iv_range_low, hi = d.iv_range_high;
  $("vIvBandHeadline").textContent =
    d.extreme_mos_flag                ? "Not available"
    : (lo != null && hi != null)      ? fmtBand(lo, hi)
    : (d.intrinsic_value != null)     ? `about ${fmtPriceCompact(d.intrinsic_value)}`
    : "Not available";

  // 3. Price today
  animateNumber($("vPrice"), 0, d.current_price || 0, 600, v => fmtPrice(v));

  // 4. Confidence
  const conf = (d.dcf_confidence || "").toLowerCase();
  const confEl = $("vConfidence");
  if (confEl) {
    confEl.textContent = conf && conf !== "not_applicable"
      ? (CONF_WORD[conf] || (d.dcf_confidence_label || conf))
      : "Not applicable";
    // No tone class: confidence is not a good/bad axis. It reports how far the
    // model trusts its own inputs, so a green "High" would read as a buy signal.
    confEl.className = "vfield__value";
    const warn = (d.dcf_confidence_warnings || [])[0];
    confEl.title = warn ? String(warn).trim() : "";
  }

  // 5. How it was valued
  const path = valuationPathOf(d);
  const methodEl = $("vMethod");
  if (methodEl) {
    methodEl.textContent = methodSentence(path);
    methodEl.title = path.label || "";
    methodEl.classList.toggle("vfield__value--warn", !path.isDcf);
  }

  // 6. In one line
  $("vVerdict").textContent = d.extreme_mos_flag
    ? "VALUS can't produce a reliable valuation for this ticker, likely a data issue (share-class mismatch, forward-earnings spike, or a stale/split-adjusted price). Treat this as no signal."
    : (vs.verdict || pf.narrative || "");

  renderPriceLens(d);
}

// The past year's price with today's range laid over it.  The range is today's
// estimate, not a history of estimates, and the note under the chart says so.
// No history means no chart and the card falls back to one column.
function renderPriceLens(d) {
  const host = $("vLens"), body = $("vBody"), note = $("vLensNote");
  if (!host || !body || !window.ValusGlass) return;
  const ok = !d.extreme_mos_flag && d.iv_range_low != null && d.iv_range_high != null;
  const points = _filterPriceRange(d.price_history || [], "1Y");
  const lo = d.iv_range_low, hi = d.iv_range_high, px = d.current_price;
  const where = !ok || px == null ? ""
    : px < lo ? "below the range" : px > hi ? "above the range"
    // "Inside" alone reads as a contradiction beside "overvalued by 18%" when
    // the price is pressed against one end, so name the end.
    : (px - lo) / (hi - lo) >= 0.75 ? "near the top of the range"
    : (px - lo) / (hi - lo) <= 0.25 ? "near the bottom of the range" : "inside the range";
  // Banks and other non-DCF names carry one estimate and no range.
  const mid = !ok && !d.extreme_mos_flag && d.intrinsic_value > 0 ? d.intrinsic_value : null;
  const drawn = window.ValusGlass.lens(host, {
    points, price: px, lo: ok ? lo : null, hi: ok ? hi : null, mid,
    labels: {
      today: "today",
      aria: `Price over the past year, now ${fmtPrice(px)}` +
            (ok ? `, ${where} VALUS estimates today: ${fmtBand(lo, hi)}.`
                : mid ? `, against today's estimate of about ${fmtPriceCompact(mid)}.` : "."),
    },
  });
  body.classList.toggle("is-plain", !drawn);
  if (note) note.textContent = !drawn ? ""
    : ok  ? `Price over the past year. The glass is today's estimated range, and the price is ${where}.`
    : mid ? "Price over the past year. The glass bar is today's estimate."
          : "Price over the past year.";
}

/* ════════════════════════════════════════════════════════════════════════
   Zone 3, valuation detail: the numbers that used to crowd the hero
   ════════════════════════════════════════════════════════════════════════ */

function renderValuationDetail(d) {
  const iv = d.intrinsic_value || 0;
  const ivEl = $("vIV");
  if (ivEl) animateNumber(ivEl, 0, iv, 400, v => fmtPrice(v));

  // The 52-week range lives on the hr-bar slider further down this card; a
  // second copy as a headline figure said the same thing twice.

  renderIvBand(d);

  // Say how this one number relates to the range the hero leads with. The
  // point estimate is the model run at VALUS's own assumptions; the range is
  // the same model at +/-1pp of WACC and +/-0.5pp of long-run growth. The
  // estimate is NOT the midpoint of that range -- the DCF is convex in the
  // discount rate, so it usually sits below centre -- and saying "midpoint"
  // would be a fourth claim the numbers don't support.
  const relEl = $("vIvRelation");
  if (relEl) {
    const lo = d.iv_range_low, hi = d.iv_range_high;
    if (d.extreme_mos_flag || iv <= 0) {
      relEl.textContent = "";
    } else if (lo != null && hi != null && hi > lo) {
      const at = Math.round(((iv - lo) / (hi - lo)) * 100);
      const where = at <= 2  ? "at the bottom of"
                  : at >= 98 ? "at the top of"
                  : Math.abs(at - 50) <= 3 ? "near the centre of"
                  : `${at}% of the way up`;
      relEl.textContent =
        `${fmtPrice(iv)} is the estimate at VALUS's own assumptions. It sits `
        + `${where} the ${fmtPrice(lo)} to ${fmtPrice(hi)} range in the verdict above, `
        + `which moves the discount rate a point either way and long-run growth `
        + `half a point either way.`;
    } else {
      relEl.textContent =
        `${fmtPrice(iv)} is the estimate at VALUS's own assumptions. VALUS could `
        + `not price this company across a range of rates, so there is no range `
        + `to compare it against.`;
    }
  }

  // Margin of safety
  const mos = d.margin_of_safety;
  const fillEl = $("vMosFill");
  const pctEl  = $("vMosPct");
  if (pctEl) {
    if (d.extreme_mos_flag) {
      pctEl.innerHTML = `<span class="mos-na">N/A</span><span class="mos-confidence-chip" title="VALUS can't produce a reliable margin of safety for this ticker. The underlying data (often a share-class mismatch, a forward-earnings spike, or a stale/split-adjusted price) makes the valuation unreliable, treat it as no signal, not as undervalued.">data issue</span>`;
      pctEl.classList.remove("mos-pct--up", "mos-pct--down");
      if (fillEl) { fillEl.style.width = "0%"; fillEl.classList.remove("positive", "negative"); }
    } else if (mos != null) {
      pctEl.textContent = fmtPct(mos);
      pctEl.classList.toggle("mos-pct--up", mos > 0);
      pctEl.classList.toggle("mos-pct--down", mos < 0);
      if (fillEl) {
        const widthPct = Math.min(Math.abs(mos), 100) / 2;
        if (mos >= 0) {
          fillEl.style.left = "50%"; fillEl.style.right = "auto"; fillEl.style.width = `${widthPct}%`;
          fillEl.classList.add("positive"); fillEl.classList.remove("negative");
        } else {
          fillEl.style.right = "50%"; fillEl.style.left = "auto"; fillEl.style.width = `${widthPct}%`;
          fillEl.classList.add("negative"); fillEl.classList.remove("positive");
        }
      }
    } else {
      pctEl.textContent = "N/A";
      pctEl.classList.remove("mos-pct--up", "mos-pct--down");
      if (fillEl) fillEl.style.width = "0%";
    }
  }

  // Strategic floor breakdown
  const floorEl = $("vIvFloorBreakdown");
  if (floorEl) {
    const sf = d.strategic_floor;
    if (sf && sf.applied && sf.dcf_iv != null && sf.floor_iv != null) {
      floorEl.classList.remove("hidden");
      floorEl.innerHTML = `
        <span class="iv-floor__lbl">DCF model</span>
        <span class="iv-floor__val">${fmtPrice(sf.dcf_iv)}</span>
        <span class="iv-floor__sep">·</span>
        <span class="iv-floor__lbl">Strategic floor</span>
        <span class="iv-floor__val iv-floor__val--floor">${fmtPrice(sf.floor_iv)}</span>
        <span class="iv-floor__sep">·</span>
        <span class="iv-floor__lbl">Used</span>
        <span class="iv-floor__val iv-floor__val--used">${fmtPrice(d.intrinsic_value)}</span>`;
    } else {
      floorEl.classList.add("hidden");
      floorEl.innerHTML = "";
    }
  }

  // AI-adjusted IV breakdown
  const aiEl = $("vAiIvBreakdown");
  if (aiEl) {
    const ai = d.ai_adjusted_iv, meta = d.ai_dcf_tweaks;
    if (ai != null && d.intrinsic_value != null && meta) {
      const up = meta.uplift_pct;
      const upTxt = up != null ? `${up >= 0 ? "+" : ""}${up.toFixed(1)}%` : "";
      const g = meta.growth_delta_pp, w = meta.wacc_delta_pp;
      const dialTxt = [
        g ? `growth ${g >= 0 ? "+" : ""}${g.toFixed(1)}pp` : "",
        w ? `WACC ${w >= 0 ? "+" : ""}${w.toFixed(2)}pp` : "",
      ].filter(Boolean).join(" · ");
      const tip = (meta.rationale ? meta.rationale + ", " : "") + dialTxt;
      aiEl.classList.remove("hidden");
      aiEl.innerHTML = `
        <span class="iv-floor__lbl">DCF</span>
        <span class="iv-floor__val">${fmtPrice(d.intrinsic_value)}</span>
        <span class="iv-floor__sep">·</span>
        <span class="iv-floor__lbl">VALUS</span>
        <span class="iv-floor__val iv-floor__val--ai" title="${escHtml(tip)}">${fmtPrice(ai)}</span>
        <span class="iv-floor__sep">·</span>
        <span class="iv-floor__lbl">${upTxt} vs DCF</span>`;
    } else {
      aiEl.classList.add("hidden");
      aiEl.innerHTML = "";
    }
  }

  // Reasons behind the verdict
  const reasons = $("vReasons");
  if (reasons) {
    reasons.innerHTML = ((d.verdict_summary || {}).reasons || []).map((r, i) =>
      `<div class="reason"><span class="reason__num">${i + 1}</span><span class="reason__txt">${escHtml(r)}</span></div>`
    ).join("");
  }

  renderHeroInsights(d);
}

/* ════════════════════════════════════════════════════════════════════════
   Zone 2, panels: catalyst, news, red flags, company
   Each renders on its own and reports its own state. A panel that throws
   never stops the next one, and none of them can hold up zone 1.
   ════════════════════════════════════════════════════════════════════════ */

function setPanelState(id, state, message) {
  const panel = document.getElementById(id);
  if (!panel) return;
  panel.dataset.state = state;
  const msg = panel.querySelector("[data-panel-msg]");
  if (msg) msg.textContent = message || "";
  const status = panel.querySelector("[data-panel-status]");
  if (status) status.textContent = state === "unavailable" ? "not available" : "";
}

function resetPanels() {
  for (const id of ["panelCatalyst", "panelNews", "panelRedflags", "panelCompany"]) {
    setPanelState(id, "loading", "");
  }
}

function renderPanels(d) {
  const panels = [
    ["panelCatalyst", renderCatalystPanel],
    ["panelNews",     renderNewsPanel],
    ["panelRedflags", renderRedflagPanel],
    ["panelCompany",  renderCompanyPanel],
  ];
  for (const [id, fn] of panels) {
    try {
      const unavailable = fn(d);
      setPanelState(id, unavailable ? "unavailable" : "ready", unavailable || "");
    } catch (e) {
      console.error("[panel]", id, e);
      setPanelState(id, "unavailable", "This panel could not be built from the data returned.");
    }
  }
}

// Returns a reason string when the panel has nothing to show, else null.
function renderCatalystPanel(d) {
  const banner = $("vStrategicBanner");
  if (banner) {
    if (d.is_strategic && d.strategic_label) {
      banner.classList.remove("hidden");
      banner.dataset.tier = d.strategic_tier || "";
      $("vStrategicLabel").textContent  = d.strategic_label;
      $("vStrategicReason").textContent = d.strategic_reason || "";
      $("vStrategicLive").classList.toggle("hidden", !d.strategic_live_amplified);
      const chips = [];
      if (d.policy_tailwind) chips.push(`<span class="strategic-chip strategic-chip--up">⬈ Policy tailwind</span>`);
      if (d.policy_headwind) chips.push(`<span class="strategic-chip strategic-chip--down">⬊ Policy headwind</span>`);
      if (d.strategic_floor_applied) chips.push(`<span class="strategic-chip strategic-chip--info">IV floor applied</span>`);
      $("vStrategicChips").innerHTML = chips.join("");
    } else {
      banner.classList.add("hidden");
    }
  }

  const list = $("catalystList");
  const rows = [
    ...(d.catalyst_insights || []).map(t => ({ text: t, kind: "pos" })),
    ...(d.catalyst_labels   || []).map(t => ({ text: t, kind: "pos" })),
    ...(d.policy_tailwind_labels || []).map(t => ({ text: t, kind: "pos" })),
    ...(d.policy_headwind_labels || []).map(t => ({ text: t, kind: "neg" })),
  ].filter(r => r.text).slice(0, 6);

  if (list) {
    list.innerHTML = rows.map(r =>
      `<div class="catalyst-row catalyst-row--${r.kind}"><span class="catalyst-row__dot"></span><span>${escHtml(r.text)}</span></div>`
    ).join("");
  }

  const hasBanner = !!(d.is_strategic && d.strategic_label);
  return (rows.length || hasBanner) ? null : "No dated catalysts in view for this ticker.";
}

function renderNewsPanel(d) {
  renderNewsBlock(d);

  const body = $("newsSummaryBody");
  const items = [
    ...(d.catalyst_labels || []).map(l => ({ label: l, kind: "pos" })),
    ...(d.risk_labels     || []).map(l => ({ label: l, kind: "neg" })),
  ].filter(i => i.label).slice(0, 6);
  if (body) {
    body.innerHTML = items.map(it => `
      <div class="news-line news-line--${it.kind}">
        <span class="news-line__dot"></span>
        <span class="news-line__txt">${escHtml(it.label)}</span>
      </div>`).join("");
  }

  const headlines = (d.news_interpretation || []).length || (d.catalyst_insights || []).length;
  return (headlines || items.length) ? null : "No recent coverage found for this ticker.";
}

function renderRedflagPanel(d) {
  const summary = $("riskSummary");
  const chips   = $("riskChips");
  const bullets = $("riskBullets");
  if (!summary || !chips || !bullets) return "Red-flag panel is missing from the page.";

  const conf  = (d.iv_confidence || "").toLowerCase();
  const risks = (d.risk_labels || []).filter(Boolean);
  const head  = (d.policy_headwind_labels || []).filter(Boolean);
  const warns = (d.dcf_confidence_warnings || []).filter(Boolean);
  const waccRisk = !!d.wacc_risk_applied;
  const hasAnything = risks.length || head.length || warns.length || waccRisk || (conf && conf !== "high");

  if (!hasAnything) {
    summary.innerHTML = `<span class="risk-pill risk-pill--clean">Clean read, no material risk flags</span>`;
    chips.innerHTML = "";
    bullets.innerHTML = "";
    return null;
  }

  const confTone = conf === "high" ? "clean"
                 : (conf === "moderate" || conf === "medium") ? "warn"
                 : conf === "low" ? "neg" : "info";
  summary.innerHTML =
    `<span class="risk-pill risk-pill--${confTone}">${escHtml(conf ? `Confidence: ${conf}` : "Confidence: n/a")}</span>` +
    (waccRisk ? `<span class="risk-pill risk-pill--neg">WACC surcharge +100bp</span>` : "");

  chips.innerHTML = [
    ...risks.map(r => `<span class="risk-chip risk-chip--neg">${escHtml(r)}</span>`),
    ...head.map(h => `<span class="risk-chip risk-chip--neg">Policy headwind: ${escHtml(h)}</span>`),
  ].join("");
  bullets.innerHTML = warns.slice(0, 5).map(w => `<li>${escHtml(w)}</li>`).join("");
  return null;
}

function renderCompanyPanel(d) {
  const facts = d.company_facts || {};
  const factRow = ([k, v]) =>
    `<div class="fact"><dt class="fact__key">${escHtml(k)}</dt><dd class="fact__val">${escHtml(String(v))}</dd></div>`;

  // Market cap now sits with the key figures below, so it is not stated twice.
  const rows = [
    ["Sector",       d.sector || null],
    ["Industry",     d.industry || null],
    ["Headquarters", facts.headquarters || null],
    ["Employees",    facts.employees != null ? Number(facts.employees).toLocaleString() : null],
    ["CEO",          facts.ceo || null],
    ["Listed on",    d.exchange || null],
  ].filter(([, v]) => v);

  const dl = $("companyFacts");
  if (dl) dl.innerHTML = rows.map(factRow).join("");

  // Key figures: data-layer numbers only, nothing the model produced.  Each is
  // formatted before the filter so a legitimate zero still renders.
  const lo = d["52w_low"], hi = d["52w_high"];
  const figures = [
    ["P/E (TTM)",      d.pe_ratio       != null ? fmt(d.pe_ratio, 1)            : null],
    ["52-week range",  (lo != null && hi != null) ? `${fmtPrice(lo)} – ${fmtPrice(hi)}` : null],
    ["Market cap",     d.market_cap     != null ? fmtBig(d.market_cap)          : null],
    ["Dividend yield", d.dividend_yield != null ? `${fmt(d.dividend_yield, 2)}%` : null],
    ["Analyst target", d.analyst_target != null ? fmtPrice(d.analyst_target)    : null],
  ].filter(([, v]) => v);

  const kf   = $("keyFigures");
  const kfHd = $("keyFiguresHead");
  if (kf)   kf.innerHTML = figures.map(factRow).join("");
  if (kfHd) kfHd.hidden = figures.length === 0;

  const sum = $("companySummary");
  if (sum) sum.textContent = facts.summary || "";

  return (rows.length || figures.length)
    ? null
    : "No company profile or key figures available for this ticker.";
}

/* ════════════════════════════════════════════════════════════════════════
   Zone 3, the assumption editor. Auto-calibrated by default, editable here.
   ════════════════════════════════════════════════════════════════════════ */

function renderAssumptionEditor(d) {
  const num = v => (v == null || isNaN(v)) ? "" : String(Math.round(Number(v) * 10) / 10);
  const set = (id, v) => { const el = $(id); if (el) el.value = v; };
  set("drwS1", num(d.stage1_growth));
  set("drwS2", num(d.stage2_growth));
  set("drwTg", num(d.terminal_growth));
  set("drwYrs", d.projection_years || 10);

  // Quote the same copy the read-only assumptions grid uses, so the two
  // descriptions of a field can never drift apart.
  wireTipIcons([
    ["tipDrwS1",  "Stage 1 growth"],
    ["tipDrwS2",  "Stage 2 growth"],
    ["tipDrwTg",  "Terminal growth"],
    ["tipDrwYrs", "Years projected"],
  ]);

  const ticker = d.ticker;
  const apply = $("drwApply");
  if (apply) apply.onclick = () => {
    const params = {};
    const s1 = $("drwS1").value, s2 = $("drwS2").value;
    const tg = $("drwTg").value, yrs = $("drwYrs").value;
    if (yrs) params.years    = yrs;
    if (s1)  params.growth1  = s1;
    if (s2)  params.growth2  = s2;
    if (tg)  params.terminal = tg;
    analyze(ticker, params);
  };
  const reset = $("drwReset");
  if (reset) reset.onclick = () => analyze(ticker, {});
}

function renderIvBand(d) {
  const wrap = document.getElementById("vIvBand");
  if (!wrap) return;
  const lo = d.iv_range_low, hi = d.iv_range_high, mid = d.intrinsic_value;
  const px = d.current_price;
  if (lo == null || hi == null || !mid || hi <= lo) {
    wrap.classList.add("hidden");
    return;
  }
  wrap.classList.remove("hidden");

  // Zone 1 owns the range line; this draws the bar and its footnote.

  // The track is exactly the IV range: lo at 0%, hi at 100%.  The axis used to
  // widen to swallow an outside price, which kept the marker on the track but
  // squeezed the band itself into a sliver at one end.  Now the price marker
  // becomes a caret just past the end it left, matching the 52-week bar.
  const span = (hi - lo) || 1;
  const raw  = v => ((v - lo) / span) * 100;
  const pos  = v => Math.max(0, Math.min(100, raw(v)));

  const spanEl = document.getElementById("vIvBandSpan");
  spanEl.style.left  = `${pos(lo)}%`;
  spanEl.style.width = `${Math.max(1, pos(hi) - pos(lo))}%`;
  document.getElementById("vIvBandMid").style.left = `${pos(mid)}%`;

  // Endpoint reference marks. Full precision here: the rounding is a headline
  // concern, and these sit under the track as small muted numbers.
  const loEl = document.getElementById("vIvBandLow");
  const hiEl = document.getElementById("vIvBandHigh");
  if (loEl) loEl.textContent = fmtPrice(lo);
  if (hiEl) hiEl.textContent = fmtPrice(hi);

  const priceEl = document.getElementById("vIvBandPrice");
  const labelEl = document.getElementById("vIvBandPriceLabel");
  if (px != null) {
    const rawPx = raw(px);
    const at    = pos(px);
    priceEl.style.left = `${at}%`;
    priceEl.classList.remove("hidden");
    priceEl.classList.toggle("iv-band__price--below", rawPx < 0);
    priceEl.classList.toggle("iv-band__price--above", rawPx > 100);
    priceEl.title = `Today's price ${fmtPrice(px)}`;
    if (labelEl) {
      labelEl.textContent = fmtPrice(px);
      // The label rides the marker mid-track and pins flush at either end, which
      // is exactly where the caret sits when the price is out of range, so it
      // can never bleed past the card edge.  Percentages only: this card can
      // be on a hidden tab at render time, and a hidden element measures zero.
      if (at <= 8)       { labelEl.style.left = "0%";     labelEl.style.transform = "translateX(0)"; }
      else if (at >= 92) { labelEl.style.left = "100%";   labelEl.style.transform = "translateX(-100%)"; }
      else               { labelEl.style.left = `${at}%`; labelEl.style.transform = "translateX(-50%)"; }
      labelEl.hidden = false;
    }
  } else {
    priceEl.classList.add("hidden");
    priceEl.classList.remove("iv-band__price--below", "iv-band__price--above");
    if (labelEl) { labelEl.textContent = ""; labelEl.hidden = true; }
  }

  // Say why the band is the width it is, and say plainly where the price sits
  // relative to it — that is the actual question the page exists to answer.
  const parts = [];
  if (px != null) {
    if (px < lo)      parts.push(`Today's price of ${fmtPrice(px)} is below that whole range.`);
    else if (px > hi) parts.push(`Today's price of ${fmtPrice(px)} is above that whole range.`);
    else              parts.push(`Today's price of ${fmtPrice(px)} sits inside that range.`);
  }
  parts.push(
    "The range comes from moving the discount rate a percentage point either " +
    "way and the long-run growth rate half a point either way. Nobody can " +
    "observe those two numbers, so this is the ordinary uncertainty in the estimate."
  );
  const tv = d.terminal_value_share_pct;
  if (tv != null && tv > 70) {
    parts.push(
      `It is wide here because ${tv}% of the value sits beyond year ten, ` +
      "where small changes to those assumptions compound."
    );
  }
  document.getElementById("vIvBandFoot").textContent = parts.join(" ");
}

function renderHeroInsights(d) {
  // ── Market-implied scenario line (under the fair-value block) ──
  // Frames the gap between price and fair value as "what the market is
  // pricing in", not as the model being wrong.  Lynch's reframe.
  const scWrap = document.getElementById("vIvScenario");
  const scTxt  = document.getElementById("vIvScenarioText");
  if (scWrap && scTxt) {
    const ig0 = d.implied_growth_pct;
    const mg0 = d.model_growth_pct;
    if (ig0 != null && mg0 != null && Math.abs(ig0 - mg0) >= 1) {
      const verb = ig0 > mg0 ? "is pricing" : "is pricing for only";
      scTxt.innerHTML =
        `Market <strong>${verb} ${fmt(ig0, 1)}%</strong> annual growth · ` +
        `VALUS forecasts <strong>${fmt(mg0, 1)}%</strong>`;
      scWrap.classList.remove("hidden");
    } else {
      scWrap.classList.add("hidden");
    }
  }

  // ── Implied growth vs sector ceiling ──
  const ig = d.implied_growth_pct;
  const ceil = d.sector_growth_ceiling_pct;
  const igWrap = document.getElementById("viImpliedWrap");
  const igEl   = document.getElementById("viImplied");
  const igHint = document.getElementById("viImpliedHint");
  if (ig != null) {
    igEl.textContent = `${fmt(ig, 1)}%`;
    if (ceil != null) {
      const ratio = ig / ceil;
      let cls = "ok";
      if (ratio > 1.5)      cls = "speculative";
      else if (ratio > 1.2) cls = "stretched";
      else if (ratio > 0.9) cls = "ok";
      else                  cls = "conservative";
      igEl.className = `hero-insight__value ig-${cls}`;
      igHint.textContent = `vs ${fmt(ceil, 1)}% sector ceiling`;
    } else {
      igEl.className = "hero-insight__value";
      igHint.textContent = "";
    }
    igWrap.hidden = false;
  } else {
    if (igEl)   { igEl.textContent = ""; igEl.className = "hero-insight__value"; }
    if (igHint) igHint.textContent = "";
    if (igWrap) igWrap.hidden = true;
  }

  // ── 52-week range marker ──
  // The track always spans the true 52-week low..high.  When today's price sits
  // outside that span the thumb becomes a caret pinned just past the end it
  // left, and a note says how far out it is.  Clamping the dot to the edge
  // instead read as a broken control, and a price outside its own 52-week range
  // is usually real news (a fresh high or low) rather than a data glitch.
  const lo = d.fifty_two_week_low;
  const hi = d.fifty_two_week_high;
  const px = d.current_price;
  const rWrap = document.getElementById("viRangeWrap");
  const mk    = document.getElementById("viRangeMarker");
  const rl    = document.getElementById("viRangeLow");
  const rh    = document.getElementById("viRangeHigh");
  const out   = document.getElementById("viRangeOut");
  if (lo != null && hi != null && px != null && hi > lo) {
    const raw   = ((px - lo) / (hi - lo)) * 100;
    const below = raw < 0;
    const above = raw > 100;
    if (mk) {
      mk.classList.toggle("hr-bar__marker--below", below);
      mk.classList.toggle("hr-bar__marker--above", above);
      mk.style.left = `${Math.max(0, Math.min(100, raw))}%`;
      mk.title = `Today's price ${fmtPrice(px)}`;
    }
    if (rl) rl.textContent = `$${fmt(lo, 2)}`;
    if (rh) rh.textContent = `$${fmt(hi, 2)}`;
    if (out) {
      if (below || above) {
        const edge = below ? lo : hi;
        const by   = edge ? Math.abs((px - edge) / edge) * 100 : null;
        const side = below ? "below the 52-week low" : "above the 52-week high";
        out.textContent = by != null
          ? `Today ${fmtPrice(px)}, ${fmt(by, 1)}% ${side}.`
          : `Today ${fmtPrice(px)}, ${side}.`;
        out.hidden = false;
      } else {
        out.textContent = "";
        out.hidden = true;
      }
    }
    rWrap.hidden = false;
  } else {
    if (mk) {
      mk.style.left = "0%";
      mk.classList.remove("hr-bar__marker--below", "hr-bar__marker--above");
    }
    if (rl) rl.textContent = "";
    if (rh) rh.textContent = "";
    if (out) { out.textContent = ""; out.hidden = true; }
    if (rWrap) rWrap.hidden = true;
  }
}

// Renders the news chip + expandable list on the verdict card.  Called
// from renderHeroVerdict.  Hides itself gracefully when no catalysts exist.
function renderNewsBlock(d) {
  const block = document.getElementById("vNewsBlock");
  const chip  = document.getElementById("vNewsChip");
  const cnt   = document.getElementById("vNewsCount");
  const list  = document.getElementById("vNewsList");
  if (!block || !chip || !cnt || !list) return;

  const insights = d.catalyst_insights || [];
  const interp   = d.news_interpretation || [];
  const transformative = new Set((d.transformative_labels || []).map(s => (s || "").toLowerCase().slice(0, 50)));

  if (insights.length === 0 && interp.length === 0) {
    block.classList.add("hidden");
    return;
  }
  block.classList.remove("hidden");

  // Chip color tier
  chip.classList.remove("news-chip--up", "news-chip--down", "news-chip--mixed");
  if (d.has_positive_catalyst && d.has_material_risk) chip.classList.add("news-chip--mixed");
  else if (d.has_positive_catalyst) chip.classList.add("news-chip--up");
  else if (d.has_material_risk)     chip.classList.add("news-chip--down");

  // Choose the dataset to render: prefer scored news_interpretation when
  // available (richer per-headline detail), fall back to catalyst_insights
  // when interp is empty (e.g. analyst-fallback path).
  const rows = (interp.length > 0 ? interp : insights.map(s => ({ title: s }))).slice(0, 6);
  cnt.textContent = `${rows.length} catalyst${rows.length === 1 ? "" : "s"} in past 7 days`;

  list.innerHTML = rows.map(row => {
    const title = (row.title || "").toString();
    const score = row.score;
    const dur   = row.durability;
    const isTransform = transformative.has(title.toLowerCase().slice(0, 50));
    let scoreChip = "";
    if (score != null && Math.abs(score) > 0.05) {
      const sign = score > 0 ? "+" : "";
      const cls  = score > 0 ? "news-row__score--up" : "news-row__score--down";
      scoreChip = `<span class="news-row__score ${cls}">${sign}${score.toFixed(1)}${dur ? ` · ${escHtml(dur)}` : ""}</span>`;
    }
    const marker = isTransform ? `<span class="news-row__marker" title="Transformative catalyst, bumped Stage-1 growth">${ic("rocket")}</span>` : "";
    const ageStr = (row.age_days != null && !isNaN(row.age_days))
      ? `<span class="news-row__age">${Math.round(row.age_days)}d ago</span>`
      : "";
    return `<div class="news-row">${marker}<span class="news-row__title">${escHtml(title)}</span>${ageStr}${scoreChip}</div>`;
  }).join("");

  // Toggle expanded state
  chip.onclick = () => {
    const open = list.classList.toggle("hidden") === false;
    chip.setAttribute("aria-expanded", String(open));
    chip.classList.toggle("news-chip--open", open);
  };
}

// Sector-aware bear / bull case reasons.  Returns a 3-item array of
// numbered narratives explaining what would have to happen for that
// scenario to materialise.
function generateScenarioReasons(which, slot, d) {
  if (which === "base" || !slot || slot.value == null) {
    return (d.verdict_summary || {}).reasons || [];
  }
  const price   = d.current_price;
  const value   = slot.value;
  const upside  = (value - price) / price * 100;
  const sect    = (d.sector || "").toLowerCase();
  const ind     = (d.industry || "").toLowerCase();
  const isTech  = sect.includes("technology") || sect.includes("communication");
  const isFin   = sect.includes("financial");
  const isEnergy= sect.includes("energy");
  const isHC    = sect.includes("healthcare");
  const isStruct= !!d.structural_transformer;
  const isCons  = sect.includes("consumer");
  const isInd   = sect.includes("industrial");

  const ivStr   = fmtPrice(value);
  const upStr   = fmtPct(upside);

  if (which === "bull") {
    if (isStruct)  return [
      `For the bull case at ${ivStr} (${upStr}), platform optionality (AI, robotics, or autonomy) materialises faster than the market expects and revenue compounds at the upper sector ceiling.`,
      `Operating margins expand 200-500bps as platform scale kicks in; capex efficiency improves and the network effect deepens the moat.`,
      `Multiple expansion follows execution, the market re-rates the equity to reflect the optionality value embedded in the platform business.`,
    ];
    if (isTech)    return [
      `For the bull case at ${ivStr} (${upStr}), the AI tailwind compounds, cloud / software / silicon demand accelerates and operating leverage drives margins higher.`,
      `Free cash flow conversion stays at 25%+ of revenue; capital allocation continues to favor buybacks and high-ROIC R&D.`,
      `Multiple expansion comes from durable growth, the market keeps paying for moat-tech businesses with secular tailwinds.`,
    ];
    if (isFin)     return [
      `For the bull case at ${ivStr} (${upStr}), the rate environment supports net interest margin and loan growth accelerates 8%+.`,
      `Credit losses stay contained, capital ratios hold at regulatory comfort, and ROE expands toward sector-leading levels.`,
      `Capital return ramps, buybacks and dividends compound book value per share faster than peers.`,
    ];
    if (isEnergy)  return [
      `For the bull case at ${ivStr} (${upStr}), commodity prices hold elevated and capital discipline drives free-cash-flow yield to double-digits.`,
      `Production stays flat-to-up while capex remains restrained, the FCF flywheel converts directly to dividends + buybacks.`,
      `Any recession is shallow and short; demand recovery + supply constraints push margins to cycle-high levels.`,
    ];
    if (isHC)      return [
      `For the bull case at ${ivStr} (${upStr}), pipeline assets reach commercial milestones and existing franchises hold pricing power.`,
      `R&D efficiency improves and approvals/launches drive double-digit revenue growth with expanding gross margins.`,
      `Multiple expansion follows scientific success, the market pays a premium for proven execution against unmet medical needs.`,
    ];
    if (isInd || isCons) return [
      `For the bull case at ${ivStr} (${upStr}), demand stays robust through any cycle softness; pricing power offsets input-cost inflation.`,
      `Operational efficiency gains and disciplined capital deployment expand operating margins 100-300bps.`,
      `Capital return, buybacks, dividends, debt paydown, drives per-share intrinsic value higher faster than reported earnings.`,
    ];
    return [
      `For the bull case at ${ivStr} (${upStr}), revenue grows at the top of the sector band and operating margins expand on improving mix.`,
      `Capital allocation creates additional shareholder value via buybacks, dividend growth, or accretive M&A.`,
      `Multiple holds or expands, the market continues to reward execution and cash-flow durability.`,
    ];
  }

  // Bear case
  if (isStruct)  return [
    `For the bear case at ${ivStr} (${upStr}), the platform thesis stalls, AI / robotics / autonomy roadmap slips and capex stays elevated without payoff.`,
    `Growth reverts toward the base business as competition catches up; the speculative premium evaporates.`,
    `Multiple compresses as the market re-prices on actual cash flows rather than long-tail optionality.`,
  ];
  if (isTech)    return [
    `For the bear case at ${ivStr} (${upStr}), AI / cloud demand normalises and growth halves as the category matures.`,
    `Competition compresses operating margins; pricing power weakens and unit economics deteriorate.`,
    `Multiple compresses materially, the market re-rates from "growth" to "GARP" valuation framework.`,
  ];
  if (isFin)     return [
    `For the bear case at ${ivStr} (${upStr}), rates roll over and net interest margin compresses 50-100bps.`,
    `Credit losses spike on commercial real estate or consumer lending; loan-loss provisions weigh on earnings.`,
    `Regulatory capital requirements rise, restricting buybacks and forcing equity dilution at the wrong moment.`,
  ];
  if (isEnergy)  return [
    `For the bear case at ${ivStr} (${upStr}), commodity prices fall sharply on demand softness or excess supply.`,
    `Capex commitments stay fixed but cash flow contracts, dividends face risk and net debt creeps higher.`,
    `Multiple compresses on cycle fears, the market discounts a longer downturn than priced today.`,
  ];
  if (isHC)      return [
    `For the bear case at ${ivStr} (${upStr}), key pipeline assets fail or face surprise regulatory / pricing pressure.`,
    `Revenue concentration creates patent-cliff risk; competition from biosimilars or generics accelerates.`,
    `Multiple compresses as investors discount future R&D productivity and policy headwinds.`,
  ];
  if (isInd || isCons) return [
    `For the bear case at ${ivStr} (${upStr}), demand softens on macro deceleration; volumes decline mid-single-digits.`,
    `Input-cost inflation outpaces pricing power; operating margins compress 100-200bps.`,
    `Capital return slows, buybacks pause, debt paydown takes priority, and the multiple re-rates lower.`,
  ];
  return [
    `For the bear case at ${ivStr} (${upStr}), macro headwinds and competitive pressure cut revenue growth meaningfully below trend.`,
    `Operating margins compress as fixed costs absorb a smaller revenue base; cash conversion deteriorates.`,
    `Multiple re-rates lower as the market discounts a longer / deeper slowdown than currently priced.`,
  ];
}

const TIER_BY_SCENARIO = {
  bear: "tier-negative",
  base: null,           // restore original priced_for tier
  bull: "tier-positive",
};

function activateScenario(which) {
  if (!_LAST_DATA) return;
  const sc = _LAST_DATA.scenarios || {};
  const slot = sc[which];
  if (!slot || slot.value == null) return;

  // Animate IV value
  const ivEl = $("vIV");
  const cur  = parseFloat(ivEl.textContent.replace(/[^0-9.-]/g,"")) || 0;
  animateNumber(ivEl, cur, slot.value, 380, v => fmtPrice(v));

  // Swap hero card tier color (red for bear, green for bull, original for base)
  const hero = $("heroVerdict");
  hero.classList.remove("tier-positive", "tier-info", "tier-warning", "tier-negative");
  if (which === "base") {
    const orig = tierClassFor((_LAST_DATA.priced_for || {}).tier || "fair_value");
    hero.classList.add(orig);
    // Restore tier badge color too
    const tb = $("vTierBadge");
    tb.classList.remove("tier-positive", "tier-info", "tier-warning", "tier-negative");
    tb.classList.add(orig);
  } else {
    const cls = TIER_BY_SCENARIO[which];
    hero.classList.add(cls);
    const tb = $("vTierBadge");
    tb.classList.remove("tier-positive", "tier-info", "tier-warning", "tier-negative");
    tb.classList.add(cls);
  }

  // Update tier label
  const tierLabelMap = { bear: "Bear case scenario", bull: "Bull case scenario" };
  if (which === "base") {
    $("vTierLabel").textContent = (_LAST_DATA.priced_for || {}).label || "N/A";
  } else {
    $("vTierLabel").textContent = tierLabelMap[which];
  }

  // Update MOS
  if (_LAST_DATA.current_price && slot.value) {
    const newMos = (slot.value - _LAST_DATA.current_price) / _LAST_DATA.current_price * 100;
    $("vMosPct").textContent = fmtPct(newMos);
    const fillEl = $("vMosFill");
    const cap = Math.min(Math.abs(newMos), 100);
    const widthPct = cap / 2;
    if (newMos >= 0) {
      fillEl.style.left = "50%"; fillEl.style.right = "auto";
      fillEl.classList.add("positive"); fillEl.classList.remove("negative");
    } else {
      fillEl.style.right = "50%"; fillEl.style.left = "auto";
      fillEl.classList.add("negative"); fillEl.classList.remove("positive");
    }
    fillEl.style.width = `${widthPct}%`;
  }

  // Swap reasons + verdict line
  const reasons = generateScenarioReasons(which, slot, _LAST_DATA);
  const reasonsHtml = reasons.map((r, i) =>
    `<div class="reason"><span class="reason__num">${i+1}</span><span class="reason__txt">${escHtml(r)}</span></div>`
  ).join("");
  const reasonsEl = $("vReasons");
  reasonsEl.style.opacity = "0";
  setTimeout(() => {
    reasonsEl.innerHTML = reasonsHtml;
    reasonsEl.style.opacity = "1";
  }, 180);

  // Swap verdict line based on scenario
  const vline = $("vVerdict");
  if (which === "bear") {
    vline.textContent = `What would have to be true for the bear case to play out, and how the model would re-rate from there.`;
  } else if (which === "bull") {
    vline.textContent = `What would have to be true for the bull case to play out, and the upside the market hasn't yet priced in.`;
  } else {
    vline.textContent = (_LAST_DATA.verdict_summary || {}).verdict || (_LAST_DATA.priced_for || {}).narrative || "";
  }

  activateScenarioVisual(which);
}

function activateScenarioVisual(which) {
  document.querySelectorAll(".scenario-toggle__btn").forEach(btn => {
    btn.classList.toggle("active", btn.dataset.sc === which);
  });
}

/* ════════════════════════════════════════════════════════════════════════
   Methodology explainer
   ════════════════════════════════════════════════════════════════════════ */

function fmtMethodValue(s) {
  const v = s.value;
  if (v == null) return NA;
  switch (s.format) {
    case "currency_b": return fmtBig(v);
    case "currency":   return fmtPrice(v);
    case "percent":    return fmt(v * 100, 1) + "%";
    case "delta_pct":  return (v > 0 ? "+" : "") + fmt(v, 1) + "%";
    default:           return String(v);
  }
}

function valueClassFor(s) {
  if (s.format === "delta_pct" && s.value > 0) return "positive";
  if (s.format === "currency_b" && s.value < 0) return "negative";
  if (!s.active) return "muted";
  return "";
}

function renderMethodology(d) {
  const steps = d.methodology_steps || [];
  const container = $("methodSteps");
  if (!container) return;  // Section was removed from the DOM
  container.innerHTML = "";

  if (steps.length === 0) {
    container.innerHTML = `<div class="text-muted" style="padding: 16px 0; text-align: center;">Methodology breakdown unavailable for this stock.</div>`;
    return;
  }

  // Render each step
  const rows = steps.map(s => {
    const valClass = valueClassFor(s);
    const valStr = fmtMethodValue(s);
    return `
      <div class="method-step ${s.active ? '' : 'inactive'}">
        <div class="method-step__num">${s.step}</div>
        <div class="method-step__body">
          <div class="method-step__label">${escHtml(s.label)}</div>
          <div class="method-step__detail">${escHtml(s.detail || '')}</div>
        </div>
        <div class="method-step__value ${valClass}">${valStr}</div>
      </div>
    `;
  });

  // Final fair value row
  if (d.intrinsic_value != null) {
    rows.push(`
      <div class="method-step final">
        <div class="method-step__num">✓</div>
        <div class="method-step__body">
          <div class="method-step__label">Final fair value</div>
          <div class="method-step__detail">After all layers applied</div>
        </div>
        <div class="method-step__value">${fmtPrice(d.intrinsic_value)}</div>
      </div>
    `);
  }

  container.innerHTML = rows.join("");

  // Bind expand/collapse
  const card = $("methodology");
  const head = $("methodologyHead");
  const toggleMethod = () => {
    const isOpen = card.classList.toggle("expanded");
    head.setAttribute("aria-expanded", isOpen ? "true" : "false");
    if (isOpen) {
      // Re-trigger animation by clearing and re-applying
      container.querySelectorAll(".method-step").forEach(el => {
        el.style.animation = "none";
        // eslint-disable-next-line no-unused-expressions
        el.offsetHeight;
        el.style.animation = "";
      });
    }
  };
  head.onclick = toggleMethod;
  head.onkeydown = (e) => {
    if (e.key === "Enter" || e.key === " ") { e.preventDefault(); toggleMethod(); }
  };
}

/* ════════════════════════════════════════════════════════════════════════
   Scenarios
   ════════════════════════════════════════════════════════════════════════ */

function renderScenarios(d) {
  const sc = d.scenarios || {};
  const grid = $("scGrid");

  // The backend suppresses the trio when it could not test the valuation
  // across a range of rates. Say so rather than rendering three N/As.
  if (sc.unavailable) {
    grid.innerHTML =
      `<div class="sc-empty">${escHtml(sc.reason ||
        "VALUS is not showing a downside or upside case for this company.")}</div>`;
    $("scWeightNote").textContent = "";
    return;
  }

  $("scWeightNote").textContent = sc.weight_basis ? `Weights: ${sc.weight_basis}` : "";

  // Sector-aware case-narratives so users understand what each scenario assumes
  const ind = (d.industry || "").toLowerCase();
  const sect = (d.sector || "").toLowerCase();
  const isTech    = sect.includes("technology") || sect.includes("communication");
  const isFin     = sect.includes("financial");
  const isEnergy  = sect.includes("energy");
  const isStruct  = !!d.structural_transformer;

  function bullCase() {
    if (isStruct) return "Best case: platform optionality (AI, robotics, or autonomy) materialises faster than expected and drives a re-rating. Margins expand, growth stays at sector ceiling.";
    if (isTech)   return "Best case: AI tailwind compounds, operating leverage kicks in, growth holds at the upper band of the sector ceiling.";
    if (isFin)    return "Best case: rate environment supports NIM, loan growth accelerates, credit losses stay contained, ROE expands.";
    if (isEnergy) return "Best case: commodity prices hold elevated, capital discipline drives free-cash-flow yield higher, dividends and buybacks compound.";
    return "Best case: revenue grows at the top of the sector band, margins expand, capital allocation creates additional shareholder value.";
  }
  function bearCase() {
    if (isStruct) return "Worst case: platform thesis stalls, capex stays elevated without payoff, growth reverts to the base business and the premium evaporates.";
    if (isTech)   return "Worst case: AI demand normalises, competition compresses margins, growth halves and the multiple compresses with it.";
    if (isFin)    return "Worst case: rates roll over, credit losses spike, regulatory capital requirements rise, ROE compresses.";
    if (isEnergy) return "Worst case: commodity prices fall sharply, capex commitments stay fixed, FCF is squeezed and dividends face risk.";
    return "Worst case: macro headwinds, market-share losses, or margin compression cut growth meaningfully and the multiple re-rates lower.";
  }
  function baseCase() {
    return "VALUS's central forecast, Stage 1 growth tapers to Stage 2, then to terminal at sector ceiling. Discounted at the model WACC.";
  }

  // When the values come off the sensitivity band they are not growth
  // stories, they are the same forecast priced at a higher and a lower
  // discount rate. Describing them as "AI demand normalises" would put a
  // narrative on a number that does not contain one.
  const fromBand = (sc.base && sc.base.basis === "sensitivity");
  const meta = fromBand ? {
    bear: { label: "Lower end", valClass: "negative", priorityIdx: 0,
            case: "The same forecast, discounted at a rate one percentage point higher and with long-run growth half a point lower. Nothing about the business changes here, only the two assumptions nobody can observe." },
    base: { label: "Fair value", valClass: "neutral",  priorityIdx: 1,
            case: "VALUS's central estimate: Stage 1 growth tapering to Stage 2 and then to the long-run rate, discounted at the model's cost of capital." },
    bull: { label: "Upper end", valClass: "positive", priorityIdx: 2,
            case: "The same forecast at a discount rate one percentage point lower and long-run growth half a point higher. Again, the business is unchanged; only the assumptions move." },
  } : {
    bear: { label: "Bear case",  case: bearCase(), valClass: "negative", priorityIdx: 0 },
    base: { label: "Base case",  case: baseCase(), valClass: "neutral",  priorityIdx: 1 },
    bull: { label: "Bull case",  case: bullCase(), valClass: "positive", priorityIdx: 2 },
  };

  const cards = ["bear", "base", "bull"].map(key => {
    const slot = sc[key] || {};
    const v = slot.value;
    const w = slot.weight ?? 33;
    const upside = slot.upside;
    const m = meta[key];

    const barW = Math.min(Math.max(w, 5), 100);
    const s1   = slot.s1   != null ? `<span><strong>g₁</strong> ${fmt(slot.s1, 1)}%</span>` : "";
    const wacc = slot.wacc != null ? `<span><strong>WACC</strong> ${fmt(slot.wacc, 1)}%</span>` : "";
    // On the band path the card's copy talks about long-run growth moving half
    // a point, so show that figure too rather than making the reader take it
    // on trust.
    const tg   = slot.tg   != null ? `<span><strong>g∞</strong> ${fmt(slot.tg, 1)}%</span>` : "";

    return `
      <div class="sc-card ${key}">
        <div class="sc-card__head">
          <span class="sc-card__label">${m.label}</span>
          <span class="sc-card__weight">${w}% weight</span>
        </div>
        <div class="sc-card__value ${m.valClass}">${v != null ? fmtPrice(v) : NA}</div>
        <div class="sc-card__delta">${upside != null ? fmtPct(upside) + " vs current" : NA}</div>
        <div class="sc-card__bar"><div class="sc-card__bar-fill" style="--bar-width: ${barW}%; width: ${barW}%;"></div></div>
        <div class="sc-card__case">${escHtml(m.case)}</div>
        <div class="sc-card__assumptions">${s1}${wacc}${tg}</div>
      </div>
    `;
  });

  grid.innerHTML = cards.join("");

  // The probability-weighted figure is off the surface. It is a fourth
  // number for the same question -- 60/20/20 across three points of one
  // sensitivity band, which is not a probability in any sense the reader
  // would recognise -- and it differed from fair value for reasons the page
  // never explained. scenarios.weighted stays in the payload; nothing on the
  // page reads it.
}

/* ════════════════════════════════════════════════════════════════════════
   Mini stats
   ════════════════════════════════════════════════════════════════════════ */

function renderMiniStats(d) {
  $("mMcap").textContent   = d.market_cap != null ? fmtBig(d.market_cap) : "N/A";
  $("mPE").textContent     = d.pe_ratio != null ? fmtX(d.pe_ratio) : "N/A";
  const dy = d.dividend_yield;
  $("mDiv").textContent    = dy != null ? `${fmt(dy, 2)}%` : "N/A";
  const tgt = d.target_price;
  $("mTarget").textContent = tgt != null ? fmtPrice(tgt) : "N/A";

  // Color analyst target if it differs significantly from current price
  const tgtEl = $("mTarget");
  tgtEl.classList.remove("positive", "negative");
  if (tgt && d.current_price) {
    const diff = (tgt - d.current_price) / d.current_price * 100;
    if (diff > 10) tgtEl.classList.add("positive");
    else if (diff < -10) tgtEl.classList.add("negative");
  }
}

/* ════════════════════════════════════════════════════════════════════════
   Drawer content (DCF assumptions + notes + charts + tables)
   ════════════════════════════════════════════════════════════════════════ */

function renderDetailPanels(d) {
  // The financial statements are Yahoo-sourced and slow, so they stay lazy.
  // They used to load on first drawer open -- but that trigger has been
  // `display:none` since the drawer was pinned open, so nothing ever opened
  // it and the statements never loaded at all.  They now load on the first
  // open of the Analysis tab, which is the tab that contains them.
  _statementsLoader = () => renderFinancialsTabs(d).catch(() => {});
  _statementsLoaded = false;

  // ── Each renderer is wrapped so a single failure doesn't take down others
  try {
    const ag = $("assumptionsGrid");
    if (ag) {
      const rows = [
        ["WACC",            d.wacc != null ? `${fmt(d.wacc, 1)}%` : "N/A"],
        ["Cost of Equity",  d.cost_of_equity != null ? `${fmt(d.cost_of_equity, 1)}%` : "N/A"],
        ["Cost of Debt",    d.cost_of_debt != null ? `${fmt(d.cost_of_debt, 1)}%` : "N/A"],
        ["Beta",            d.beta != null ? fmt(d.beta, 2) : "N/A"],
        ["Stage 1 growth",  d.stage1_growth != null ? `${fmt(d.stage1_growth, 1)}%` : "N/A"],
        ["Stage 2 growth", d.stage2_growth != null ? `${fmt(d.stage2_growth, 1)}%` : "N/A"],
        ["Terminal growth", d.terminal_growth != null ? `${fmt(d.terminal_growth, 1)}%` : "N/A"],
        ["Tax rate",        d.tax_rate != null ? `${fmt(d.tax_rate, 1)}%` : "N/A"],
        ["Base FCF",        d.base_fcf != null ? fmtBig(d.base_fcf) : "N/A"],
        ["Net debt",        d.net_debt != null ? fmtBig(d.net_debt) : "N/A"],
        ["Shares out",      d.shares_outstanding != null ? fmtBig(d.shares_outstanding).replace("$","") : "N/A"],
        ["Years projected", d.projection_years || 10],
      ];
      const esc = s => String(s).replace(/"/g, "&quot;");
      ag.innerHTML = rows.map(([l, v]) => {
        const tip = ASSUMPTION_TIPS[l] ? ` data-tip="${esc(ASSUMPTION_TIPS[l])}"` : "";
        return `<div class="assumption" tabindex="0"${tip}><span class="assumption__label">${l}</span><span class="assumption__value numeric">${v}</span></div>`;
      }).join("");
      _alignAssumptionTooltips(ag);
      if (!ag.dataset.alignBound) {
        window.addEventListener("resize", () => _alignAssumptionTooltips(ag));
        ag.dataset.alignBound = "1";
      }
    }
  } catch (e) { console.error("[assumptions]", e); }

  try { renderComparablesCard(d); } catch (e) { console.error("[cmp]", e); }
  try { renderNotes(d); } catch (e) { console.error("[notes]", e); }
  try {
    if (d.price_history && d.price_history.length) renderPriceChart(d.price_history);
    else teardownPriceChart();
  } catch (e) { console.error("[priceChart]", e); }
  try {
    if (d.fcf_chart) renderDcfChart(d.fcf_chart);
    else teardownDcfChart();
  } catch (e) { console.error("[dcfChart]", e); }
  try { fetchAndRenderValuationHistory(d.ticker); } catch (e) { console.error("[valHist]", e); }
  try { renderProjectionTable(d); } catch (e) { console.error("[projTable]", e); }
  // If the user is already sitting on the Analysis tab when a new ticker is
  // analysed, there is no future "first open" to hang the fetch on, so pull
  // the statements in now.
  if (_activeTickerTab === "analysis") _loadStatementsOnce();
}

function renderNotes(d) {
  const list = $("notesList");
  const items = [];

  // Pull all the auxiliary info into note items
  if (d.dcf_warning) items.push({ type: "warn", text: d.dcf_warning });

  // Low-confidence diagnostics, only fire when |MoS| > 100% and the
  // backend identified a likely data-artefact culprit. Each entry maps
  // to a plain-English explanation so the user knows whether to trust
  // the IV or treat it as directional only.
  if (d.low_confidence_diagnostics && d.low_confidence_diagnostics.length) {
    const labelMap = {
      share_class_mismatch:    "Share-Class Mismatch",
      forward_earnings_spike:  "Forward-Earnings Spike",
      stale_price_data:        "Stale Price Data",
    };
    for (const flag of d.low_confidence_diagnostics) {
      items.push({
        type: "risk",
        text: `<strong>Low-confidence: ${escHtml(labelMap[flag.factor] || flag.factor)}</strong>, ${escHtml(flag.message)}`,
      });
    }
  }
  if (d.wacc_speculative_applied) {
    items.push({
      type: "info",
      text: `<strong>Speculative WACC band</strong>, auto-calibrated to 20-25% because this name is pre-profit / early-stage. Capital-structure WACC understates true cost of equity for this profile.`,
    });
  }
  if (d.expectation_gap) {
    const eg = d.expectation_gap;
    items.push({ type: "info",
      text: `<strong>Expectation Gap (${eg.score}/10)</strong>: ${eg.primary_narrative}` });
  }
  if (d.fin415_used) {
    items.push({ type: "info",
      text: `<strong>FIN 415 FCFE Model</strong> active, Ke = ${d.fin415_ke}%, Conservative target $${d.fin415_conservative}` });
  }
  if (d.reality_reconciled) {
    items.push({ type: "info",
      text: `<strong>Reality Reconciliation</strong>: ${escHtml(d.reality_reason)}` });
  }
  if (d.is_cash_rich && d.cash_rich_narrative) {
    items.push({ type: "good", text: `<strong>Cash Rich</strong>, ${escHtml(d.cash_rich_narrative)}` });
  }
  if (d.is_mag7) {
    items.push({ type: "warn",
      text: `<strong>Mag 7 Member</strong>, concentration risk: 6 of 7 Mag 7 stocks correlate with the AI productivity thesis. A 10-15% pullback could unwind multiple positions simultaneously.` });
  }
  if (d.debt_momentum && d.debt_momentum.classification && d.debt_momentum.classification !== "stable") {
    const dm = d.debt_momentum;
    const colorMap = { deleveraging: "good", speculative_distress: "risk", recovery_watch: "warn", healthy_leverage: "info" };
    items.push({ type: colorMap[dm.classification] || "info",
      text: `<strong>${escHtml(dm.label)}</strong>, ${escHtml(dm.narrative)}` });
  }
  if (d.moat_detected) {
    items.push({ type: "good",
      text: `<strong>${escHtml(d.moat_path)}</strong> moat detected, WACC adjustment ${d.moat_wacc_delta}pp.` });
  }
  if (d.structural_transformer) {
    items.push({ type: "info",
      text: `<strong>Structural Transformer</strong>, platform optionality (AI/robotics/autonomy) priced on top of base.` });
  }
  if (d.has_positive_catalyst) items.push({ type: "good", text: `<strong>Positive catalyst</strong> in recent filings.` });
  if (d.has_material_risk)     items.push({ type: "risk", text: `<strong>Material risk</strong> in recent filings.` });
  (d.dcf_notes || []).forEach(n => items.push(n));

  if (items.length === 0) {
    list.innerHTML = `<div class="text-muted" style="padding: 8px 0;">No additional notes for this stock.</div>`;
    return;
  }

  list.innerHTML = items.map(n =>
    `<div class="note-item ${n.type || 'info'}">${n.text}</div>`
  ).join("");
}

/* ════════════════════════════════════════════════════════════════════════
   Charts
   ════════════════════════════════════════════════════════════════════════ */

if (window.Chart) {
  Chart.defaults.font.family = getComputedStyle(document.body).fontFamily;
  Chart.defaults.font.size = 12.5;
}

let priceChartInstance, dcfChartInstance, valuationHistoryChartInstance, valuationHistoryIVChartInstance;

// ── Valuation History (Phase A) ──────────────────────────────────────────
// Fetches the 5y price + point-in-time IV series from /api/valuation-history
// and renders a dual-line chart. Hides the card gracefully when EDGAR data
// is unavailable (non-US filers).
async function fetchAndRenderValuationHistory(ticker) {
  const card  = $("valuationHistoryCard");
  const empty = $("vhEmpty");
  if (!card || !ticker) return;
  card.classList.remove("hidden");
  if (empty) empty.classList.add("hidden");
  try {
    const res = await fetch(`/api/valuation-history?ticker=${encodeURIComponent(ticker)}`);
    const j = await res.json();
    if (!j || j.available === false || !Array.isArray(j.iv_points) || j.iv_points.length === 0) {
      if (empty) empty.classList.remove("hidden");
      destroyValuationHistoryChart();
      return;
    }
    renderValuationHistoryChart(j);
  } catch (e) {
    console.error("[valHist] fetch failed", e);
    if (empty) empty.classList.remove("hidden");
    destroyValuationHistoryChart();
  }
}

function destroyValuationHistoryChart() {
  if (valuationHistoryChartInstance) {
    valuationHistoryChartInstance.destroy();
    valuationHistoryChartInstance = null;
  }
  if (valuationHistoryIVChartInstance) {
    valuationHistoryIVChartInstance.destroy();
    valuationHistoryIVChartInstance = null;
  }
}

// ── Quality scorecard ────────────────────────────────────────────────────
// Server emits an array of metrics with {label, value_pct|value_ratio, tier}.
// Tier ∈ {weak, ok, strong, elite} drives colour.
// ── Per-ticker Haiku Lynch Verdict ───────────────────────────────────────
// Renders d.lynch_verdict (set by /api/analyze when ANTHROPIC_API_KEY is
// configured server-side).  Hidden entirely when null so the page degrades
// gracefully on free deployments without an API key.
function renderHaikuVerdict(d) {
  const card = document.getElementById("lynchCard");
  if (!card) return;
  const lv = d && d.lynch_verdict;
  // Backend now always returns a verdict (real or DCF-fallback) so the
  // card renders consistently.  Only hide if the whole payload is missing.
  if (!lv) {
    card.classList.add("hidden");
    return;
  }
  const catLabel = {
    slowGrower:  "Slow Grower",
    stalwart:    "Stalwart",
    fastGrower:  "Fast Grower",
    cyclical:    "Cyclical",
    turnaround:  "Turnaround",
    assetPlay:   "Asset Play",
  }[lv.category] || (lv.category || "Lynch");

  // Colour comes from the server's neutral `tier` (positive|info|warning|
  // negative).  The old `verdict_key` carried the raw action token ("Buy",
  // "Avoid") and no longer exists anywhere in the system; the label fallback
  // below covers a payload cached before the namespace bump.
  const verdictClass =
    ({ positive: "tier-positive", info: "tier-info",
       warning: "tier-warning", negative: "tier-negative" })[lv.tier] ||
    ({ "Undervalued":          "tier-positive",
       "Modestly Undervalued": "tier-positive",
       "Fairly Valued":        "tier-info",
       "Slightly Overvalued":  "tier-warning",
       "Overvalued":           "tier-negative" })[lv.verdict] ||
    "tier-info";

  const cat  = document.getElementById("lynchCategory");
  const verd = document.getElementById("lynchVerdict");
  const thes = document.getElementById("lynchThesis");
  const bulls = document.getElementById("lynchBulls");
  const bears = document.getElementById("lynchBears");
  const back   = document.getElementById("lynchBackstop");
  const regime = document.getElementById("lynchRegime");
  const asof   = document.getElementById("lynchAsOf");
  if (asof) {
    asof.textContent = lv.as_of_label || "";
    asof.classList.toggle("hidden", !lv.as_of_label);
  }
  if (cat)  cat.textContent  = catLabel;
  if (verd) {
    verd.textContent = lv.verdict || "Fairly Valued";   // never an action word
    verd.className   = "lynch-verdict " + verdictClass;
  }
  const plainEl = document.getElementById("lynchPlain");
  if (plainEl) {
    plainEl.textContent = lv.plain || "";
    plainEl.classList.toggle("hidden", !lv.plain);
  }
  if (thes) thes.textContent = lv.thesis || "";
  if (bulls) bulls.innerHTML = (lv.bull_points || [])
    .map(p => `<li>${escHtml(p)}</li>`).join("");
  if (bears) bears.innerHTML = (lv.bear_points || [])
    .map(p => `<li>${escHtml(p)}</li>`).join("");
  if (back) {
    if (lv.sovereign_backstop) {
      back.textContent = "Sovereign backstop: " + lv.sovereign_backstop;
      back.classList.remove("hidden");
    } else {
      back.classList.add("hidden");
    }
  }
  if (regime) {
    const regimeMap = {
      momentum_runup:      ["Momentum Melt-Up",    "lynch-regime--momentum"],
      squeeze_risk:        ["Squeeze Risk",         "lynch-regime--squeeze"],
      post_runup_pullback: ["Post-Runup Pullback",  "lynch-regime--pullback"],
      broken:              ["Broken",               "lynch-regime--broken"],
    };
    const r = regimeMap[lv.regime];
    if (r) {
      regime.textContent = r[0];
      regime.className   = "lynch-regime " + r[1];
    } else {
      regime.className = "lynch-regime hidden";
    }
  }
  card.classList.remove("hidden");
}

// ── Risk analysis card ──────────────────────────────────────────────────
// Surfaces the risk signals already computed server-side: IV confidence,
// risk_labels, policy headwinds/tailwinds, dcf_confidence_warnings, and the
// WACC risk surcharge flag.  Empty-state shows a single clean-read line.
// ── Congressional STOCK Act trades ───────────────────────────────────────
// Fetches /api/congress?ticker=… separately so a slow community feed never
// blocks the main analyze render.  Hides on no data.
async function renderCongressCard(ticker) {
  const card    = document.getElementById("congressCard");
  const summary = document.getElementById("congressSummary");
  const list    = document.getElementById("congressList");
  const insightsGrid = document.getElementById("insightsGrid");
  if (!card || !ticker) return;
  card.hidden = true;
  try {
    const r = await fetch(`/api/congress?ticker=${encodeURIComponent(ticker)}`);
    const j = await r.json();
    if (!j.available || !Array.isArray(j.items) || j.items.length === 0) {
      card.hidden = true;
      return;
    }
    const buys  = j.buys  || 0;
    const sells = j.sells || 0;
    let tone = "quiet", pill = "Quiet";
    if (buys + sells >= 5)        { tone = "active";   pill = "Active"; }
    else if (buys + sells >= 2)   { tone = "moderate"; pill = "Moderate"; }
    if (buys > sells * 2)         { pill = "Net buying"; tone = "active"; }
    else if (sells > buys * 2)    { pill = "Net selling"; tone = "moderate"; }

    summary.innerHTML =
      `<span class="insider-pill insider-pill--${tone}">` +
      `${j.filings} filing${j.filings === 1 ? "" : "s"} · ${j.members || "?"} member${(j.members||0) === 1 ? "" : "s"} · ${pill}</span>`;

    list.innerHTML = j.items.slice(0, 6).map(it => {
      const txClass = it.type === "buy" ? "pos" : it.type === "sell" ? "neg" : "info";
      const chamberTag = (it.chamber || "").charAt(0).toUpperCase() + (it.chamber || "").slice(1);
      return `
        <div class="insider-row">
          <span class="insider-row__date">${escHtml(it.date)}</span>
          <span class="insider-row__name">${escHtml(it.member || "Unknown")}</span>
          <span class="insider-row__role">${escHtml(chamberTag)} · <span class="risk-chip risk-chip--${txClass}">${escHtml(it.type)}</span> ${escHtml(it.amount || "")}</span>
        </div>`;
    }).join("");
    card.hidden = false;
    if (insightsGrid) insightsGrid.classList.remove("hidden");
  } catch {
    card.hidden = true;
  }
}

function renderQualityCard(d) {
  const card = document.getElementById("qualityCard");
  const grid = document.getElementById("qualityGrid");
  const insightsGrid = document.getElementById("insightsGrid");
  if (!card || !grid) return;
  const metrics = d.quality_metrics;
  if (!Array.isArray(metrics) || metrics.length === 0) {
    card.hidden = true;
    return;
  }

  // Composite 0-100 score header.  Hidden when backend didn't populate it
  // (older cached payloads from before the intel rev get None here).
  const block = document.getElementById("qualityScoreBlock");
  const score = d.quality_score;
  if (block && score && Number.isFinite(score.score)) {
    document.getElementById("qualityScoreNum").textContent = score.score;
    const grade = document.getElementById("qualityScoreGrade");
    grade.textContent = score.grade || "N/A";
    block.classList.remove("hidden");
    block.dataset.grade = (score.grade || "").toLowerCase();
  } else if (block) {
    block.classList.add("hidden");
  }

  grid.innerHTML = metrics.map(m => {
    const v = m.value_pct != null ? `${fmt(m.value_pct, 1)}%`
            : m.value_ratio != null ? `${fmt(m.value_ratio, 2)}×`
            : "N/A";
    return `
      <div class="quality-cell q-${m.tier || 'ok'}">
        <span class="quality-cell__label">${escHtml(m.label)}</span>
        <span class="quality-cell__value">${v}</span>
      </div>`;
  }).join("");
  card.hidden = false;
  if (insightsGrid) insightsGrid.classList.remove("hidden");
}

// ── Moat breakdown card ────────────────────────────────────────────────
function renderMoatCard(d) {
  const card = document.getElementById("moatCard");
  const list = document.getElementById("moatList");
  const insightsGrid = document.getElementById("insightsGrid");
  if (!card || !list) return;
  const mb = d.moat_breakdown;
  if (!mb || !Array.isArray(mb.categories) || mb.categories.length === 0) {
    card.hidden = true;
    return;
  }
  const strengthLabel = ({wide: "Wide moat", narrow: "Narrow moat",
                         single: "Single edge", none: "No structural moat"})[mb.strength] || "N/A";
  document.getElementById("moatStrength").textContent =
    `${strengthLabel} · ${mb.n_applies}/4 dimensions`;
  list.innerHTML = mb.categories.map(c => `
    <div class="moat-row ${c.applies ? "moat-row--on" : "moat-row--off"}">
      <span class="moat-row__icon" aria-hidden="true">${c.applies ? "✓" : "·"}</span>
      <div class="moat-row__body">
        <span class="moat-row__label">${escHtml(c.label)}</span>
        <span class="moat-row__why">${escHtml(c.why || "")}</span>
      </div>
    </div>
  `).join("");
  card.hidden = false;
  if (insightsGrid) insightsGrid.classList.remove("hidden");
}

// ── Buffett checklist card ──────────────────────────────────────────────
function renderBuffettCard(d) {
  const card = document.getElementById("buffettCard");
  const list = document.getElementById("buffettList");
  const insightsGrid = document.getElementById("insightsGrid");
  if (!card || !list) return;
  const b = d.buffett_checklist;
  if (!b || !Array.isArray(b.rows) || b.rows.length === 0) {
    card.hidden = true;
    return;
  }
  const score = document.getElementById("buffettScore");
  if (score) {
    if (Number.isFinite(b.passes) && Number.isFinite(b.evaluated)) {
      score.textContent = `Passes ${b.passes}/${b.evaluated} criteria`;
    } else {
      score.textContent = "N/A";
    }
  }
  list.innerHTML = b.rows.map(r => {
    const cls = r.passes === true ? "buf-row--pass"
              : r.passes === false ? "buf-row--fail"
              : "buf-row--na";
    const icon = r.passes === true ? "✓" : r.passes === false ? "✕" : "N/A";
    return `
      <li class="buf-row ${cls}" title="${escHtml(r.hint || '')}">
        <span class="buf-row__icon" aria-hidden="true">${icon}</span>
        <span class="buf-row__label">${escHtml(r.label)}</span>
        <span class="buf-row__value">${escHtml(r.value != null ? r.value : "N/A")}</span>
      </li>
    `;
  }).join("");
  card.hidden = false;
  if (insightsGrid) insightsGrid.classList.remove("hidden");
}

// ── Momentum overlay card ──────────────────────────────────────────────
function renderMomentumCard(d) {
  const card = document.getElementById("momentumCard");
  if (!card) return;
  const m = d.momentum_overlay;
  if (!m || !m.tier) { card.hidden = true; return; }
  const tierEl = document.getElementById("momentumTier");
  if (tierEl) {
    tierEl.textContent = m.label || "N/A";
    tierEl.dataset.tier = m.tier;
  }
  document.getElementById("momPrice").textContent = m.price != null ? fmtPrice(m.price) : "N/A";
  document.getElementById("momMa50").textContent  = m.ma50  != null ? fmtPrice(m.ma50)  : "N/A";
  document.getElementById("momMa200").textContent = m.ma200 != null ? fmtPrice(m.ma200) : "N/A";
  const fmtGap = (g) => g == null ? "" : `${g >= 0 ? "+" : ""}${fmt(g, 1)}%`;
  const setGap = (id, g) => {
    const el = document.getElementById(id);
    if (!el) return;
    if (g == null) { el.textContent = ""; return; }
    el.textContent = fmtGap(g);
    el.classList.toggle("positive", g >= 0);
    el.classList.toggle("negative", g < 0);
  };
  setGap("momMa50Gap",  m.ma50_gap_pct);
  setGap("momMa200Gap", m.ma200_gap_pct);
  card.hidden = false;
  const insightsGrid = document.getElementById("insightsGrid");
  if (insightsGrid) insightsGrid.classList.remove("hidden");
}

// ── Earnings quality (FCF vs reported EPS) ──────────────────────────────
function renderEarningsQualityCard(d) {
  const card = document.getElementById("earningsQualityCard");
  if (!card) return;
  const eq = d.earnings_quality;
  if (!eq || !eq.tier) { card.hidden = true; return; }
  const tierEl = document.getElementById("eqTier");
  if (tierEl) {
    tierEl.textContent = eq.label || "N/A";
    tierEl.dataset.tier = eq.tier;
  }
  document.getElementById("eqNarrative").textContent = eq.narrative || "";
  card.hidden = false;
  const insightsGrid = document.getElementById("insightsGrid");
  if (insightsGrid) insightsGrid.classList.remove("hidden");
}

// ── Sanity check vs Wall Street ────────────────────────────────────────
function renderSanityCard(d) {
  const card = document.getElementById("sanityCard");
  const grid = document.getElementById("verdictGrid");
  if (!card) return;
  const s = d.sanity_check;
  if (!s || !s.tier) { card.hidden = true; return; }
  document.getElementById("sanityValusIv").textContent = fmtPrice(s.valus_iv);
  document.getElementById("sanityAnalyst").textContent = fmtPrice(s.analyst_target);
  const gap = document.getElementById("sanityGap");
  gap.textContent = `${s.gap_pct >= 0 ? "+" : ""}${fmt(s.gap_pct, 1)}%`;
  gap.classList.toggle("positive", s.gap_pct >= 0);
  gap.classList.toggle("negative", s.gap_pct < 0);
  const tier = document.getElementById("sanityTier");
  tier.textContent = s.label || "";
  tier.dataset.tier = s.tier;
  document.getElementById("sanityNarrative").textContent = s.narrative || "";
  card.hidden = false;
  if (grid) grid.classList.remove("hidden");
}

// ── What would flip the verdict ────────────────────────────────────────
function renderFlipCard(d) {
  const card = document.getElementById("flipCard");
  const list = document.getElementById("flipList");
  const grid = document.getElementById("verdictGrid");
  if (!card || !list) return;
  const f = d.what_would_flip;
  if (!f || !Array.isArray(f.rows) || f.rows.length === 0) {
    card.hidden = true;
    return;
  }
  list.innerHTML = f.rows.map(r => {
    const tone = r.delta_pct == null ? "neutral"
               : r.delta_pct > 0 ? "positive" : "negative";
    return `
      <div class="flip-row">
        <span class="flip-row__label">${escHtml(r.label)}</span>
        <span class="flip-row__needs">${escHtml(r.needs)}</span>
        <span class="flip-row__delta ${tone}">${r.delta_pct == null ? "" :
          (r.delta_pct >= 0 ? "+" : "") + fmt(r.delta_pct, 1) + "% from here"}</span>
      </div>
    `;
  }).join("");
  card.hidden = false;
  if (grid) grid.classList.remove("hidden");
}

// ── Reverse-DCF realism card ───────────────────────────────────────────
function renderReverseDcfCard(d) {
  const card = document.getElementById("reverseDcfCard");
  const grid = document.getElementById("verdictGrid");
  if (!card) return;
  const r = d.reverse_dcf_realism;
  if (!r || !r.tier) { card.hidden = true; return; }
  document.getElementById("rdcfImplied").textContent  = `${fmt(r.implied_pct, 1)}%`;
  document.getElementById("rdcfCeiling").textContent = `${fmt(r.sector_ceiling, 1)}%`;
  const tier = document.getElementById("reverseDcfTier");
  tier.textContent = r.label || "";
  tier.dataset.tier = r.tier;
  document.getElementById("rdcfNarrative").textContent = r.narrative || "";
  card.hidden = false;
  if (grid) grid.classList.remove("hidden");
}

// ── Insider activity (Form 4) ────────────────────────────────────────────
// Async, fetches /api/insider when a ticker is analyzed. Hides card on
// failure or no recent filings.
async function renderInsiderCard(ticker) {
  const card = document.getElementById("insiderCard");
  const summary = document.getElementById("insiderSummary");
  const list = document.getElementById("insiderList");
  const insightsGrid = document.getElementById("insightsGrid");
  if (!card || !ticker) return;
  card.hidden = true;
  try {
    const r = await fetch(`/api/insider?ticker=${encodeURIComponent(ticker)}`);
    const j = await r.json();
    if (!j.available || !Array.isArray(j.items) || j.items.length === 0) {
      card.hidden = true;
      return;
    }
    // Prefer the NET buy/sell sentiment pill, single, clear read.  Fall
    // back to the activity tone if sentiment wasn't computed (no buy/sell
    // breakdown in payload).
    const s = j.sentiment;
    if (s && s.tier) {
      summary.innerHTML =
        `<span class="insider-pill insider-pill--${s.tier}">${escHtml(s.label)}</span>` +
        `<span class="insider-pill-sub">${s.buys} buy${s.buys === 1 ? "" : "s"} · ${s.sells} sell${s.sells === 1 ? "" : "s"} · ${j.filings} filing${j.filings === 1 ? "" : "s"}</span>`;
    } else {
      const tone = j.filings >= 5 ? "active" : j.filings >= 2 ? "moderate" : "quiet";
      const pill = tone === "active" ? "Active" : tone === "moderate" ? "Moderate" : "Quiet";
      summary.innerHTML =
        `<span class="insider-pill insider-pill--${tone}">${j.filings} Form 4 filing${j.filings === 1 ? "" : "s"} · ${pill}</span>`;
    }
    list.innerHTML = j.items.slice(0, 6).map(it => {
      // Only allow http(s) hrefs; escHtml alone wouldn't neutralize a
      // javascript:/data: scheme, so gate the scheme before rendering.
      const safeUrl = /^https?:\/\//i.test(it.url || "") ? it.url : "#";
      return `
      <a class="insider-row" href="${escHtml(safeUrl)}" target="_blank" rel="noopener">
        <span class="insider-row__date">${escHtml(it.date)}</span>
        <span class="insider-row__name">Form 4 filing</span>
        <span class="insider-row__role">View ↗</span>
      </a>
    `;
    }).join("");
    card.hidden = false;
    if (insightsGrid) insightsGrid.classList.remove("hidden");
  } catch {
    card.hidden = true;
  }
}

// ── News & catalysts summary ─────────────────────────────────────────────
// Reuses the catalyst_insights / news_interpretation already on the payload.
// Top 3 lines, deduped, with sentiment tint.
// #5: compact date label for chart x-axes, "2021-06-01" -> "Jun '21".
const _MONTHS_SHORT = ["Jan","Feb","Mar","Apr","May","Jun","Jul","Aug","Sep","Oct","Nov","Dec"];
function fmtAxisDate(lbl) {
  if (typeof lbl !== "string") return lbl;
  const m = lbl.match(/^(\d{4})-(\d{2})/);
  if (!m) return lbl;
  return `${_MONTHS_SHORT[parseInt(m[2], 10) - 1] || ""} '${m[1].slice(2)}`;
}

function renderValuationHistoryChart(payload) {
  const canvas = $("valuationHistoryChart");
  if (!canvas) return;
  destroyValuationHistoryChart();

  const ivPts    = payload.iv_points    || [];
  const pricePts = payload.price_points || [];

  // Unified date axis. Prefer monthly price labels; fall back to IV dates
  // when price history is unavailable (e.g. yfinance rate-limited).
  const labels = (pricePts.length ? pricePts.map(p => p.date)
                                  : ivPts.map(p => p.date));

  // For each label (monthly), find the most recent IV point ≤ that date
  // → produces a step-line that updates each year when a new 10-K lands.
  const ivByDate = ivPts.map(p => ({ date: p.date, iv: p.iv }));
  const ivStep   = labels.map(lbl => {
    let last = null;
    for (const p of ivByDate) {
      if (p.date <= lbl) last = p.iv;
      else break;
    }
    return last;
  });

  const priceSeries = pricePts.map(p => p.price);

  // Smooth IV curve, interpolate between yearly IV anchor points instead
  // of stepping. Cleaner reference baseline, like AlphaSpread's chart.
  const ivSmooth = (() => {
    const out = new Array(labels.length).fill(null);
    if (!ivByDate.length) return out;
    const idxByDate = labels.map((d, i) => ({ d, i }));
    const anchors = ivByDate.map(p => {
      const a = idxByDate.find(x => x.d >= p.date);
      return { idx: a ? a.i : labels.length - 1, iv: p.iv };
    });
    for (let i = 0; i < anchors.length; i++) {
      const a = anchors[i];
      const b = anchors[i + 1];
      if (!b) {
        for (let k = a.idx; k < out.length; k++) out[k] = a.iv;
        break;
      }
      const span = Math.max(b.idx - a.idx, 1);
      for (let k = a.idx; k <= b.idx; k++) {
        const t = (k - a.idx) / span;
        out[k] = a.iv + (b.iv - a.iv) * t;
      }
    }
    // Backfill any leading gap with the first anchor value
    const firstIdx = out.findIndex(v => v != null);
    if (firstIdx > 0) for (let k = 0; k < firstIdx; k++) out[k] = out[firstIdx];
    return out;
  })();

  // Price line color: red if currently overvalued, green if undervalued
  const latestIv = ivPts[ivPts.length - 1]?.iv;
  const latestPx = priceSeries[priceSeries.length - 1];
  const overvalued = latestIv && latestPx ? latestPx > latestIv * 1.10 : false;
  const undervalued = latestIv && latestPx ? latestPx < latestIv * 0.90 : false;
  const priceColor = overvalued ? "#ef4444" : undervalued ? "#22c55e" : "#8fc1ee";
  const priceFill  = overvalued ? "rgba(239,68,68,0.08)"
                   : undervalued ? "rgba(34,197,94,0.08)"
                   : "rgba(96,165,250,0.08)";

  const ctx = canvas.getContext("2d");

  // End-of-line label plugin: paints a small "IV $X.XX" pill at the right
  // edge of the chart so the intrinsic value is the most obvious thing on
  // the canvas, not just one of two indistinct lines.
  const ivEndLabelPlugin = {
    id: "ivEndLabel",
    afterDatasetsDraw(chart) {
      const ds = chart.data.datasets[0];               // IV is dataset 0
      if (!ds || !Array.isArray(ds.data)) return;
      let lastIdx = -1, lastVal = null;
      for (let i = ds.data.length - 1; i >= 0; i--) {
        if (ds.data[i] != null) { lastIdx = i; lastVal = ds.data[i]; break; }
      }
      if (lastIdx < 0 || lastVal == null) return;
      const meta = chart.getDatasetMeta(0);
      const point = meta?.data?.[lastIdx];
      if (!point) return;
      const c = chart.ctx;
      const text = `IV $${fmt(lastVal, 2)}`;
      c.save();
      c.font = "600 11px ui-sans-serif, system-ui, sans-serif";
      const padX = 7, padY = 3;
      const tw = c.measureText(text).width;
      const w = tw + padX * 2;
      const h = 18;
      // Clamp so the pill never paints past the right edge.
      const x = Math.min(point.x + 8, chart.chartArea.right - w);
      const y = Math.max(point.y - h / 2, chart.chartArea.top + 2);
      c.fillStyle = "rgba(94, 234, 212, 0.18)";
      c.strokeStyle = "rgba(94, 234, 212, 0.95)";
      c.lineWidth = 1;
      const r = 5;
      c.beginPath();
      c.moveTo(x + r, y);
      c.lineTo(x + w - r, y);
      c.quadraticCurveTo(x + w, y, x + w, y + r);
      c.lineTo(x + w, y + h - r);
      c.quadraticCurveTo(x + w, y + h, x + w - r, y + h);
      c.lineTo(x + r, y + h);
      c.quadraticCurveTo(x, y + h, x, y + h - r);
      c.lineTo(x, y + r);
      c.quadraticCurveTo(x, y, x + r, y);
      c.closePath();
      c.fill();
      c.stroke();
      c.fillStyle = "#5eead4";
      c.textBaseline = "middle";
      c.fillText(text, x + padX, y + h / 2 + 0.5);
      c.restore();
    },
  };

  valuationHistoryChartInstance = new Chart(ctx, {
    type: "line",
    plugins: [ivEndLabelPlugin],
    data: {
      labels,
      datasets: [
        // IV, solid mint line, the primary signal of the chart. Sits on
        // top of the price band so the model's number is unmissable.
        {
          label: "Intrinsic Value (VALUS)",
          data: ivSmooth,
          borderColor: "#5eead4",
          backgroundColor: "rgba(0,0,0,0)",
          borderWidth: 2.5,
          fill: false,
          tension: 0.3,
          pointRadius: 0,
          pointHoverRadius: 5,
          order: 0,
        },
        // Price, tinted band beneath the IV line. Color signals the
        // current valuation state (red = overvalued, green = undervalued).
        {
          label: "Price",
          data: priceSeries,
          borderColor: priceColor,
          backgroundColor: priceFill,
          borderWidth: 2,
          fill: "origin",
          tension: 0.25,
          pointRadius: 0,
          pointHoverRadius: 4,
          order: 1,
        },
      ],
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      interaction: { mode: "index", intersect: false },
      plugins: {
        legend: { display: false },
        tooltip: {
          backgroundColor: "#15282c",
          borderColor: "rgba(255,255,255,0.08)",
          borderWidth: 1,
          titleColor: "#f5f9f7",
          bodyColor: "#cbd8d5",
          callbacks: {
            label: (c) => {
              const v = c.parsed.y;
              if (v == null) return null;
              return `${c.dataset.label}: $${fmt(v, 2)}`;
            },
            afterBody: (items) => {
              const lbl = items?.[0]?.label;
              const ivPt = ivByDate.filter(p => p.date <= lbl).slice(-1)[0];
              if (!ivPt) return null;
              const orig = ivPts.find(p => p.date === ivPt.date);
              if (!orig) return null;
              const lines = [`As of ${orig.date}:`];
              if (orig.cagr_at_date != null) lines.push(`Trailing 3y rev CAGR: ${fmt(orig.cagr_at_date,1)}%`);
              if (orig.growth_used  != null) lines.push(`Growth used: ${fmt(orig.growth_used,1)}%`);
              if (orig.fcf          != null) lines.push(`FCF: $${fmt(orig.fcf/1e9, 2)}B`);
              return lines;
            },
          },
        },
      },
      scales: {
        x: {
          ticks: {
            color: "#a3b5b2", maxRotation: 0, autoSkip: true, maxTicksLimit: 7,
            font: { size: 11 },
            callback: function (v) { return fmtAxisDate(this.getLabelForValue(v)); },
          },
          grid:  { display: false },
        },
        y: {
          ticks: { color: "#a3b5b2", callback: v => `$${fmt(v, 0)}` },
          grid:  { color: "rgba(255,255,255,0.07)" },
          beginAtZero: false,
        },
      },
    },
  });

  // ── Cyclical-pattern caveat ───────────────────────────────────────────
  // When the deterministic IV is consistently far below price across the
  // full 5y window, surface a banner, pure DCF systematically underestimates
  // value for cyclicals at trough (autos, airlines, semis, materials).
  const caveat = document.getElementById("vhCaveat");
  const caveatTxt = document.getElementById("vhCaveatText");
  if (caveat && caveatTxt && priceSeries.length && ivPts.length) {
    const ivVals = ivPts.map(p => p.iv).filter(v => v > 0);
    const pxVals = priceSeries.filter(v => v > 0);
    if (ivVals.length && pxVals.length) {
      const ivMedian = ivVals.slice().sort((a,b) => a - b)[Math.floor(ivVals.length / 2)];
      const pxMedian = pxVals.slice().sort((a,b) => a - b)[Math.floor(pxVals.length / 2)];
      const gap = pxMedian > 0 ? (pxMedian - ivMedian) / pxMedian : 0;
      if (gap > 0.55) {
        caveatTxt.textContent =
          "Cyclical / inflection-point pattern detected. Pure-DCF replay underestimates value when current FCF is at a trough, the scenario analysis below captures the bull case more honestly.";
        caveat.classList.remove("hidden");
      } else {
        caveat.classList.add("hidden");
      }
    } else {
      caveat.classList.add("hidden");
    }
  }

  // Headline stats: latest IV vs latest price → over/undervalued %.
  const stats = $("vhStats");
  if (stats) {
    const latestIv    = ivPts[ivPts.length - 1]?.iv;
    const latestPrice = priceSeries.length ? priceSeries[priceSeries.length - 1] : null;
    if (latestIv && latestPrice) {
      const diffPct = ((latestIv - latestPrice) / latestPrice) * 100;
      const cls = diffPct >= 10 ? "vh-pill vh-pill--good"
                : diffPct <= -10 ? "vh-pill vh-pill--bad"
                : "vh-pill vh-pill--neutral";
      const verdict = diffPct >= 10 ? "Undervalued"
                    : diffPct <= -10 ? "Overvalued"
                    : "Fair value";
      stats.innerHTML =
        `<span class="${cls}">${verdict} · ${diffPct >= 0 ? "+" : ""}${fmt(diffPct,1)}%</span>` +
        `<span class="vh-stat">IV $${fmt(latestIv,2)} · Px $${fmt(latestPrice,2)}</span>`;
    } else {
      stats.innerHTML = "";
    }
  }
}

// Floating tooltip, appended to body so it can escape any ancestor's
// `overflow: hidden`. Positions itself above the trigger with viewport
// clamping so it never clips the screen edge.
(function _setupFloatingTip() {
  let tip;
  function getTip() {
    if (!tip) {
      tip = document.createElement("div");
      tip.className = "floating-tip";
      tip.setAttribute("role", "tooltip");
      document.body.appendChild(tip);
    }
    return tip;
  }
  function show(target) {
    const text = target.getAttribute("data-tip");
    if (!text) return;
    const el = getTip();
    el.textContent = text;
    el.dataset.pos = "top";
    el.classList.add("is-visible");
    position(target, el);
  }
  function hide() {
    if (tip) tip.classList.remove("is-visible");
  }
  function position(target, el) {
    const r = target.getBoundingClientRect();
    const pad = 8;
    el.style.left = "0px"; el.style.top = "0px";  // measure
    const tw = el.offsetWidth, th = el.offsetHeight;
    const vw = window.innerWidth, vh = window.innerHeight;
    let top = r.top - th - pad;
    let pos = "top";
    if (top < 8) {
      top = r.bottom + pad;
      pos = "bottom";
    }
    let left = r.left + r.width / 2 - tw / 2;
    left = Math.max(8, Math.min(left, vw - tw - 8));
    el.style.left = `${Math.round(left)}px`;
    el.style.top  = `${Math.round(Math.min(top, vh - th - 8))}px`;
    el.dataset.pos = pos;
    // Arrow position: center on trigger (clamped to tooltip bounds)
    const arrowX = Math.max(12, Math.min(r.left + r.width / 2 - left, tw - 12));
    el.style.setProperty("--tip-arrow-x", `${Math.round(arrowX)}px`);
  }
  // Track the element a tap opened, so a second tap on the same trigger
  // closes it and a tap anywhere else dismisses it.
  let openedByTouch = null;

  document.addEventListener("mouseover", (e) => {
    const t = e.target.closest("[data-tip]");
    if (t) show(t);
  });
  document.addEventListener("mouseout", (e) => {
    const t = e.target.closest("[data-tip]");
    if (t && (!e.relatedTarget || !t.contains(e.relatedTarget))) hide();
  });
  document.addEventListener("focusin", (e) => {
    const t = e.target.closest("[data-tip]");
    if (t) show(t);
  });
  // A tap that opened a tooltip also moves focus; don't let the resulting
  // focusout immediately close what the tap just opened.
  document.addEventListener("focusout", () => { if (!openedByTouch) hide(); });

  // Touch / pointer support.  Without this the entire glossary is unreachable
  // on a phone: there is no hover, and these spans are not focusable either.
  document.addEventListener("click", (e) => {
    const t = e.target.closest("[data-tip]");
    if (!t) { openedByTouch = null; hide(); return; }
    // Don't hijack a real control (a link or button that also carries a tip).
    if (t.matches("a[href], button, input, select, textarea")) { show(t); return; }
    e.preventDefault();
    if (openedByTouch === t) { openedByTouch = null; hide(); }
    else { openedByTouch = t; show(t); }
  });
  document.addEventListener("keydown", (e) => {
    if (e.key === "Escape") { openedByTouch = null; hide(); }
  });
  window.addEventListener("scroll", () => { openedByTouch = null; hide(); }, true);

  // Make every tip trigger keyboard- and screen-reader-reachable, including
  // ones rendered later (the assumptions grid, notes, verdict chips).
  function _augment(root) {
    (root.querySelectorAll ? root.querySelectorAll("[data-tip]") : []).forEach(el => {
      if (el.dataset.tipA11y) return;
      el.dataset.tipA11y = "1";
      if (el.matches("a[href], button, input, select, textarea")) return;
      if (!el.hasAttribute("tabindex")) el.setAttribute("tabindex", "0");
      if (!el.hasAttribute("role"))     el.setAttribute("role", "button");
      const txt = el.getAttribute("data-tip");
      if (txt && !el.hasAttribute("aria-label")) {
        el.setAttribute("aria-label", `${(el.textContent || "").trim()}: ${txt}`);
      }
    });
  }
  document.addEventListener("DOMContentLoaded", () => _augment(document));
  new MutationObserver(() => _augment(document)).observe(
    document.documentElement, { childList: true, subtree: true });
  // Space/Enter on a focused span behaves like the tap path.
  document.addEventListener("keydown", (e) => {
    if (e.key !== "Enter" && e.key !== " ") return;
    const t = e.target.closest && e.target.closest('[data-tip][role="button"]');
    if (!t) return;
    e.preventDefault();
    if (openedByTouch === t) { openedByTouch = null; hide(); }
    else { openedByTouch = t; show(t); }
  });
})();
function _alignAssumptionTooltips() { /* legacy no-op, floating-tip handles clamping */ }

let _PRICE_HISTORY_FULL = [];
let _PRICE_RANGE = "1Y";

function _filterPriceRange(history, range) {
  if (!history || history.length === 0) return [];
  const last = new Date(history[history.length - 1].date);
  let cutoff;
  if (range === "YTD") {
    cutoff = new Date(last.getFullYear(), 0, 1);
  } else {
    const months = { "3M": 3, "6M": 6, "1Y": 12, "2Y": 24, "5Y": 60 }[range] || 12;
    cutoff = new Date(last); cutoff.setMonth(cutoff.getMonth() - months);
  }
  const cutoffStr = cutoff.toISOString().slice(0, 10);
  return history.filter(h => h.date >= cutoffStr);
}

function _renderPriceStats(slice) {
  const el = $("priceChartStats");
  if (!el || !slice || slice.length < 2) { if (el) el.innerHTML = ""; return; }
  const first = slice[0].close, last = slice[slice.length - 1].close;
  const chg = last - first, pct = (chg / first) * 100;
  let athVal = -Infinity, athDate = "";
  for (const p of slice) if (p.close > athVal) { athVal = p.close; athDate = p.date; }
  const up = chg >= 0;
  const cls = up ? "pc-up" : "pc-down";
  const sign = up ? "+" : "";
  el.innerHTML =
    `<span class="pc-stat ${cls}">${sign}$${fmt(chg, 2)} (${sign}${fmt(pct, 2)}%)</span>` +
    `<span class="pc-stat pc-muted">High $${fmt(athVal, 2)} · ${athDate}</span>`;
}

function renderPriceChart(history) {
  const canvas = $("priceChart");
  if (!canvas || !history || history.length === 0) { teardownPriceChart(); return; }
  $("priceChartCard")?.classList.remove("hidden");
  _PRICE_HISTORY_FULL = history;

  // Wire range tabs once
  const tabs = $("priceRangeTabs");
  if (tabs && !tabs.dataset.bound) {
    tabs.addEventListener("click", (e) => {
      const btn = e.target.closest("button[data-range]");
      if (!btn) return;
      _PRICE_RANGE = btn.dataset.range;
      tabs.querySelectorAll("button").forEach(b => b.classList.toggle("is-active", b === btn));
      _drawPriceChart();
    });
    tabs.dataset.bound = "1";
  }
  // Default range: pick widest available that has data
  const tabsEl = $("priceRangeTabs");
  if (tabsEl) {
    const active = tabsEl.querySelector("button.is-active");
    _PRICE_RANGE = active ? active.dataset.range : "1Y";
  }
  _drawPriceChart();
}

function _drawPriceChart() {
  const canvas = $("priceChart");
  if (!canvas) return;
  const slice = _filterPriceRange(_PRICE_HISTORY_FULL, _PRICE_RANGE);
  if (slice.length === 0) return;
  _renderPriceStats(slice);

  const ctx = canvas.getContext("2d");
  if (priceChartInstance) priceChartInstance.destroy();

  const labels = slice.map(h => h.date);
  const prices = slice.map(h => h.close);

  // ATH point in slice
  let athIdx = 0, athVal = prices[0];
  for (let i = 1; i < prices.length; i++) if (prices[i] > athVal) { athVal = prices[i]; athIdx = i; }

  const up = prices[prices.length - 1] >= prices[0];
  const color = up ? "#5fd99a" : "#ff9288";

  // ATH highlight overlay (single visible point)
  const athPointRadius = prices.map((_, i) => i === athIdx ? 5 : 0);
  const athPointColor  = prices.map((_, i) => i === athIdx ? "#f3c969" : "rgba(0,0,0,0)");
  const athPointBorder = prices.map((_, i) => i === athIdx ? "#15282c" : "rgba(0,0,0,0)");

  priceChartInstance = new Chart(ctx, {
    type: "line",
    data: {
      labels,
      datasets: [{
        data: prices, borderColor: color, borderWidth: 2,
        backgroundColor: up ? "rgba(95,217,154,0.10)" : "rgba(255,146,136,0.10)",
        fill: true, tension: 0.25,
        pointRadius: athPointRadius,
        pointBackgroundColor: athPointColor,
        pointBorderColor: athPointBorder,
        pointBorderWidth: 2,
        pointHoverRadius: 5,
        pointHoverBackgroundColor: color,
        pointHoverBorderColor: "#15282c",
        pointHoverBorderWidth: 2,
      }]
    },
    options: {
      responsive: true, maintainAspectRatio: false,
      interaction: { mode: "index", intersect: false },
      plugins: { legend: { display: false }, tooltip: {
        backgroundColor: "#15282c", borderColor: "rgba(255,255,255,0.08)",
        borderWidth: 1, titleColor: "#f5f9f7", bodyColor: "#cbd8d5",
        padding: 10, displayColors: false,
        callbacks: {
          title: (items) => items.length ? items[0].label : "",
          label: (c) => {
            const isAth = c.dataIndex === athIdx;
            return `$${fmt(c.parsed.y, 2)}${isAth ? "  · all-time high" : ""}`;
          }
        }
      } },
      scales: {
        x: { ticks: { color: "#a3b5b2", maxRotation: 0, autoSkip: true, maxTicksLimit: 6 }, grid: { display: false } },
        y: { ticks: { color: "#a3b5b2", callback: v => `$${fmt(v, 0)}` }, grid: { color: "rgba(255,255,255,0.07)" } }
      }
    }
  });
}

// Compute a 10-year projection client-side for any scenario.
// Uses base_fcf, scenario s1 + wacc, global s2/yrs.
// Returns values in $B to match the server-shipped base shape.
function projectScenario(d, scenario) {
  const sc = (d.scenarios || {})[scenario] || {};
  const baseFcfRaw = d.base_fcf || 0;
  if (!baseFcfRaw) return null;

  const yrs = d.projection_years || 10;
  const s1Pct   = sc.s1   != null ? sc.s1   : (d.stage1_growth || 0);
  const waccPct = sc.wacc != null ? sc.wacc : (d.wacc || 9);
  const s1 = s1Pct / 100;
  const s2Pct = d.stage2_growth != null ? d.stage2_growth : Math.max(s1Pct * 0.55, 2);
  const s2 = s2Pct / 100;
  const wacc = waccPct / 100;

  const stage1Years = Math.ceil(yrs / 2);
  const labels = [], projected = [], discounted = [];
  let fcf = baseFcfRaw;   // raw $ for math
  for (let y = 1; y <= yrs; y++) {
    const g = y <= stage1Years ? s1 : s2;
    fcf = fcf * (1 + g);
    const pv = fcf / Math.pow(1 + wacc, y);
    labels.push(`Y${y}`);
    projected.push(fcf / 1e9);    // convert to $B for display
    discounted.push(pv / 1e9);
  }
  const totalFcf = projected.reduce((a, b) => a + b, 0);
  const totalPv  = discounted.reduce((a, b) => a + b, 0);
  return { labels, projected, discounted, s1Pct, waccPct, s2Pct, totalFcf, totalPv };
}

let _DCF_CHART_SCENARIO = "base";

// Destroy-and-hide for the two result charts.  renderResults() calls these
// whenever the new ticker has no data for a chart; without them the previous
// company's canvas, footer (g1/WACC) and cached price history stayed visible
// under the new company's name — analyse AAPL, then JPM, and AAPL's ten-year
// projection sat above a table correctly reading "No projection data."
function teardownDcfChart() {
  if (dcfChartInstance) { try { dcfChartInstance.destroy(); } catch (e) {} dcfChartInstance = null; }
  const f = $("dcfChartFooter"); if (f) f.innerHTML = "";
  const c = $("dcfChartCard");   if (c) c.classList.add("hidden");
}

function teardownPriceChart() {
  if (priceChartInstance) { try { priceChartInstance.destroy(); } catch (e) {} priceChartInstance = null; }
  _PRICE_HISTORY_FULL = [];
  const s = $("priceChartStats"); if (s) s.innerHTML = "";
  const c = $("priceChartCard");  if (c) c.classList.add("hidden");
}

function renderDcfChart(fcfData) {
  // fcfData is the server-shipped { projected: { labels, values, pvs } } for base.
  // We override with per-scenario client-computed data when toggled.
  const canvas = $("dcfChart");
  if (!canvas || !_LAST_DATA) return;
  $("dcfChartCard")?.classList.remove("hidden");
  const ctx = canvas.getContext("2d");
  if (dcfChartInstance) dcfChartInstance.destroy();

  const which = _DCF_CHART_SCENARIO;
  let labels, projected, discounted, footerLine;

  if (which === "base" && fcfData && fcfData.projected && fcfData.projected.values) {
    // Backend already ships these in $B, do NOT divide again.
    labels     = fcfData.projected.labels || [];
    projected  = (fcfData.projected.values || []).slice();
    discounted = (fcfData.projected.pvs    || []).slice();
    const tot = projected.reduce((a, b) => a + b, 0);
    const pv  = discounted.reduce((a, b) => a + b, 0);
    footerLine = `<span><strong>g₁</strong> ${fmt(_LAST_DATA.stage1_growth || 0, 1)}%</span>` +
                 `<span><strong>WACC</strong> ${fmt(_LAST_DATA.wacc || 0, 1)}%</span>` +
                 `<span><strong>Total FCF (10y)</strong> $${fmt(tot, 1)}B</span>` +
                 `<span><strong>Total PV</strong> $${fmt(pv, 1)}B</span>`;
  } else {
    // Compute client-side for bear or bull
    const sim = projectScenario(_LAST_DATA, which);
    if (!sim) { teardownDcfChart(); return; }
    labels = sim.labels;
    projected = sim.projected;
    discounted = sim.discounted;
    footerLine = `<span><strong>g₁</strong> ${fmt(sim.s1Pct, 1)}%</span>` +
                 `<span><strong>WACC</strong> ${fmt(sim.waccPct, 1)}%</span>` +
                 `<span><strong>Total FCF (10y)</strong> $${fmt(sim.totalFcf, 1)}B</span>` +
                 `<span><strong>Total PV</strong> $${fmt(sim.totalPv, 1)}B</span>`;
  }

  if (!labels || labels.length === 0 || projected.length === 0) { teardownDcfChart(); return; }

  // Color theme per scenario
  const themes = {
    base: { proj: "#5eead4", projBg: "rgba(94,234,212,0.20)", disc: "#8fc1ee", discBg: "rgba(96,165,250,0.20)" },
    bull: { proj: "#5fd99a", projBg: "rgba(95,217,154,0.20)",  disc: "#5eead4", discBg: "rgba(94,234,212,0.20)" },
    bear: { proj: "#ff9288", projBg: "rgba(255,146,136,0.20)", disc: "#f3c969", discBg: "rgba(251,191,36,0.20)" },
  };
  const t = themes[which];

  $("dcfChartFooter").innerHTML = footerLine;

  // ── Wire up the year scrubber ─────────────────────────────────────────
  const slider     = $("dcfSlider");
  const ticksEl    = $("dcfSliderTicks");
  const yearCard   = $("dcfYearCard");
  const dyYear     = $("dyYearN");
  const dyFcf      = $("dyFcf");
  const dyPv       = $("dyPv");
  const dyGrowth   = $("dyGrowth");
  const dyDiscNote = $("dyDiscNote");

  if (slider && yearCard) {
    slider.max = labels.length;
    if (parseInt(slider.value, 10) > labels.length) slider.value = "1";

    // Apply scenario color class
    yearCard.classList.remove("bear", "base", "bull");
    yearCard.classList.add(which);
    slider.classList.remove("bear", "base", "bull");
    slider.classList.add(which);

    // Build tick labels Y1..Y10
    if (ticksEl && ticksEl.children.length !== labels.length) {
      ticksEl.innerHTML = labels.map((l, i) =>
        `<span data-tick="${i+1}">${escHtml(l)}</span>`).join("");
    }

    // Compute per-year growth from successive values (or use base growth)
    const baseFcf = (_LAST_DATA?.base_fcf || 0) / 1e9;  // base in $B
    function growthFor(idx) {
      if (idx === 0) {
        const g = baseFcf > 0 ? (projected[0] - baseFcf) / baseFcf : null;
        return g;
      }
      const prev = projected[idx - 1];
      return prev > 0 ? (projected[idx] - prev) / prev : null;
    }

    function update(yearIdx) {
      const y = yearIdx;  // 1..N
      const i = y - 1;
      const fcf = projected[i];
      const pv  = discounted[i];
      const g   = growthFor(i);
      const wacc = (which === "base" && fcfData?.projected)
        ? (_LAST_DATA?.wacc || 0)
        : ((_LAST_DATA?.scenarios?.[which]?.wacc) ?? (_LAST_DATA?.wacc || 0));
      const discFactor = wacc > 0 ? Math.pow(1 + wacc / 100, y) : 1;

      dyYear.textContent = y;
      dyFcf.textContent  = `$${fmt(fcf, 2)}B`;
      dyPv.textContent   = `$${fmt(pv,  2)}B`;
      dyGrowth.textContent = g != null
        ? `${(g >= 0 ? "+" : "")}${fmt(g * 100, 1)}% growth`
        : "N/A";
      dyDiscNote.textContent =
        `Discount factor: 1 / (1 + ${fmt(wacc, 1)}%)^${y} = ${fmt(1 / discFactor, 4)} · ` +
        `Year-${y} growth applied: ${g != null ? fmt(g * 100, 1) + "%" : NA}`;

      // Slider-fill % for the colored runnable track
      const pct = ((y - 1) / Math.max(labels.length - 1, 1)) * 100;
      slider.style.setProperty("--slider-pct", `${pct}%`);

      // Highlight tick label
      ticksEl?.querySelectorAll("span").forEach(s =>
        s.classList.toggle("active", parseInt(s.dataset.tick, 10) === y));
    }

    // Initial render + bind input event (replaces any prior handler)
    slider.oninput = (e) => update(parseInt(e.target.value, 10));
    update(parseInt(slider.value, 10) || 1);
  }

  // Compute the other two scenarios as reference overlay lines so users
  // see the bull/bear range without having to toggle.
  const refScenarios = ["bear", "base", "bull"].filter(k => k !== which);
  const refDatasets = refScenarios.map(k => {
    const sim = projectScenario(_LAST_DATA, k);
    if (!sim) return null;
    const c = k === "bull" ? "#5fd99a" : k === "bear" ? "#ff9288" : "#94a3b8";
    return {
      type: "line",
      label: `${k === "bull" ? "Bull" : k === "bear" ? "Bear" : "Base"} (FCF, reference)`,
      data: sim.projected,
      borderColor: c,
      backgroundColor: "rgba(0,0,0,0)",
      borderWidth: 1.5,
      borderDash: [5, 4],
      pointRadius: 0,
      pointHoverRadius: 4,
      tension: 0.25,
      order: 0,
    };
  }).filter(Boolean);

  dcfChartInstance = new Chart(ctx, {
    type: "bar",
    data: {
      labels,
      datasets: [
        { label: "Projected FCF",      data: projected,
          backgroundColor: t.projBg, borderColor: t.proj,
          borderWidth: 1, borderRadius: 4, order: 2 },
        { label: "Discounted FCF (PV)", data: discounted,
          backgroundColor: t.discBg, borderColor: t.disc,
          borderWidth: 1, borderRadius: 4, order: 2 },
        ...refDatasets,
      ]
    },
    options: {
      responsive: true, maintainAspectRatio: false,
      animation: { duration: 600, easing: "easeOutQuart" },
      plugins: {
        legend: { labels: { color: "#cbd8d5", font: { size: 13 }, usePointStyle: true, boxWidth: 8, boxHeight: 8, padding: 16 } },
        tooltip: {
          backgroundColor: "#15282c", borderColor: "rgba(255,255,255,0.08)",
          borderWidth: 1, padding: 12,
          titleColor: "#f5f9f7", bodyColor: "#cbd8d5",
          callbacks: { label: c => `${c.dataset.label}: $${fmt(c.parsed.y, 2)}B` }
        }
      },
      scales: {
        x: { ticks: { color: "#a3b5b2" }, grid: { display: false } },
        y: { ticks: { color: "#a3b5b2",
                      callback: v => v >= 1000 ? `$${fmt(v/1000, 1)}T`
                                              : v >= 1    ? `$${fmt(v, 0)}B`
                                              : `$${fmt(v * 1000, 0)}M` },
             grid: { color: "rgba(255,255,255,0.07)" } }
      }
    }
  });

  // Bind scenario toggle (idempotent, replaces existing handlers)
  document.querySelectorAll("[data-dcf-sc]").forEach(btn => {
    btn.onclick = () => {
      _DCF_CHART_SCENARIO = btn.dataset.dcfSc;
      document.querySelectorAll("[data-dcf-sc]").forEach(b =>
        b.classList.toggle("active", b === btn)
      );
      renderDcfChart(_LAST_DATA?.fcf_chart);
    };
  });
}

/* ════════════════════════════════════════════════════════════════════════
   Projection table
   ════════════════════════════════════════════════════════════════════════ */

function renderProjectionTable(d) {
  const body = $("projBody");
  const foot = $("projFoot");
  const proj = d.projected_fcf || [];

  if (proj.length === 0) {
    body.innerHTML = `<tr><td colspan="4" class="text-muted">No projection data.</td></tr>`;
    foot.innerHTML = "";
    return;
  }

  body.innerHTML = proj.map(r =>
    `<tr>
      <td>Year ${r.year}</td>
      <td>${fmtBig(r.fcf)}</td>
      <td>${r.growth != null ? `${fmt(r.growth * 100, 1)}%` : ', '}</td>
      <td>${fmtBig(r.pv)}</td>
    </tr>`
  ).join("");

  if (d.total_pv_fcf || d.pv_terminal) {
    foot.innerHTML = `
      <tr><td colspan="3">PV of explicit period</td><td>${fmtBig(d.total_pv_fcf)}</td></tr>
      <tr><td colspan="3">PV of terminal value</td><td>${fmtBig(d.pv_terminal)}</td></tr>
      <tr><td colspan="3">Enterprise value</td><td>${fmtBig(d.enterprise_value)}</td></tr>
      <tr><td colspan="3">Less: net debt</td><td>${fmtBig(-(d.net_debt || 0))}</td></tr>
      <tr><td colspan="3"><strong>Equity value</strong></td><td><strong>${fmtBig(d.equity_value)}</strong></td></tr>
    `;
  }
}

/* ════════════════════════════════════════════════════════════════════════
   Financial statements (income / balance / cashflow)
   ════════════════════════════════════════════════════════════════════════ */

// Financial statements are loaded lazily from /api/statements on first
// drawer open.  Cached on the data dict to avoid re-fetching.
let _STATEMENTS_CACHE = {};

async function renderFinancialsTabs(d) {
  const body = $("finBody");
  if (!body) return;
  body.innerHTML = `<tr><td class="text-muted">Loading financial statements…</td></tr>`;

  let statements = _STATEMENTS_CACHE[d.ticker];
  if (!statements) {
    try {
      const res = await fetch(`/api/statements?ticker=${encodeURIComponent(d.ticker)}`);
      statements = await res.json();
      if (statements && !statements.error) _STATEMENTS_CACHE[d.ticker] = statements;
    } catch (e) {
      body.innerHTML = `<tr><td class="text-muted">Could not load statements.</td></tr>`;
      return;
    }
  }
  if (!statements || statements.error) {
    body.innerHTML = `<tr><td class="text-muted">No statement data available.</td></tr>`;
    return;
  }

  const ccy = statements.financialCurrency || "USD";

  function pickTab(key) {
    const stmt = statements[key] || {};
    const rows = stmt.rows || [];
    const cols = stmt.columns || [];
    if (rows.length === 0) {
      body.innerHTML = `<tr><td class="text-muted">No ${key} statement available.</td></tr>`;
      return;
    }
    // Format column headers, keep just YYYY-MM-DD or year for compactness
    const headers = cols.map(c => {
      const s = String(c);
      // If it looks like a date, show "FY 2025" style
      const m = s.match(/^(\d{4})/);
      return m ? `FY ${m[1]}` : s;
    });

    const headerRow = `<tr><th style="text-align:left">Item (${escHtml(ccy)})</th>${headers.map(h => `<th>${escHtml(h)}</th>`).join("")}</tr>`;
    const bodyRows = rows.map(r => {
      if (r.section) {
        // Section header row, visually distinct
        return `<tr class="fin-section-row"><td colspan="${1 + headers.length}" style="text-align:left; padding-top: 22px; color: var(--ink-primary); font-weight: 600;">${escHtml(r.label)}</td></tr>`;
      }
      return `<tr><td style="text-align:left">${escHtml(r.label)}</td>${(r.values || []).map(v => `<td>${v == null ? NA : fmtBig(v)}</td>`).join("")}</tr>`;
    }).join("");
    body.innerHTML = headerRow + bodyRows;
  }

  document.querySelectorAll("[data-fin-tab]").forEach(btn => {
    btn.onclick = () => {
      document.querySelectorAll("[data-fin-tab]").forEach(b => b.classList.toggle("active", b === btn));
      pickTab(btn.dataset.finTab);
    };
  });
  pickTab("income");
}

/* ════════════════════════════════════════════════════════════════════════
   Search + suggestions
   ════════════════════════════════════════════════════════════════════════ */

function setupSearch() {
  const input = $("tickerInput");
  const form  = $("searchForm");
  const dd    = $("searchDropdown");
  let timer = null;
  let active = -1;               // index of the arrow-key-highlighted option

  // The container already declared role="listbox" but its children were plain
  // divs with no role="option" and no keyboard path, so suggestions were
  // mouse-only and screen readers announced an empty list.
  input.setAttribute("role", "combobox");
  input.setAttribute("aria-autocomplete", "list");
  input.setAttribute("aria-controls", "searchDropdown");
  input.setAttribute("aria-expanded", "false");

  function closeDropdown() {
    dd.classList.add("hidden");
    input.setAttribute("aria-expanded", "false");
    input.removeAttribute("aria-activedescendant");
    active = -1;
  }

  function setActive(i) {
    const opts = Array.from(dd.querySelectorAll(".search-result"));
    if (!opts.length) return;
    active = (i + opts.length) % opts.length;
    opts.forEach((el, n) => {
      const on = n === active;
      el.classList.toggle("is-active", on);
      el.setAttribute("aria-selected", on ? "true" : "false");
      if (on) {
        input.setAttribute("aria-activedescendant", el.id);
        el.scrollIntoView({ block: "nearest" });
      }
    });
  }

  input.addEventListener("input", () => {
    clearTimeout(timer);
    const q = input.value.trim();
    if (!q) { closeDropdown(); return; }
    timer = setTimeout(async () => {
      const results = await searchSuggestions(q);
      if (results.length === 0) { closeDropdown(); return; }
      dd.innerHTML = results.slice(0, 8).map((r, i) =>
        `<div class="search-result" role="option" aria-selected="false"
              id="searchOpt${i}" data-ticker="${escHtml(r.symbol || r.ticker)}">
          <span class="search-result__ticker">${escHtml(r.symbol || r.ticker)}</span>
          <span class="search-result__name">${escHtml(r.name || r.shortname || '')}</span>
        </div>`
      ).join("");
      dd.classList.remove("hidden");
      input.setAttribute("aria-expanded", "true");
      active = -1;
      dd.querySelectorAll(".search-result").forEach(el => {
        el.onclick = () => {
          input.value = el.dataset.ticker;
          closeDropdown();
          submit();
        };
      });
    }, 180);
  });

  input.addEventListener("keydown", (e) => {
    const open = !dd.classList.contains("hidden");
    if (e.key === "Escape") { closeDropdown(); return; }
    if (!open) return;
    if (e.key === "ArrowDown")    { e.preventDefault(); setActive(active + 1); }
    else if (e.key === "ArrowUp") { e.preventDefault(); setActive(active - 1); }
    else if (e.key === "Enter" && active >= 0) {
      const el = dd.querySelectorAll(".search-result")[active];
      if (el) { e.preventDefault(); input.value = el.dataset.ticker; closeDropdown(); submit(); }
    }
  });

  input.addEventListener("blur", () => setTimeout(closeDropdown, 200));

  form.addEventListener("submit", (e) => {
    e.preventDefault();
    submit();
  });

  function submit() {
    const t = input.value.trim().toUpperCase();
    if (!t) return;
    // Cancel any pending debounced suggestion fetch, without this, a
    // setTimeout fired ~180ms after Enter would re-open the dropdown
    // on top of the freshly-loaded analysis.
    if (timer) { clearTimeout(timer); timer = null; }
    closeDropdown();
    input.blur();
    // Assumptions live in the drawer on the ticker page, not in the search box.
    analyze(t);
  }
}


function setupCopyButton() {
  const btn = $("copyBtn");
  const txt = $("copyBtnTxt");
  btn.onclick = () => {
    if (!_LAST_DATA) return;
    const d = _LAST_DATA;
    const summary = [
      `${d.company_name} (${d.ticker})`,
      `Price: ${fmtPrice(d.current_price)}  ·  VALUS Fair Value: ${fmtPrice(d.intrinsic_value)}`,
      `Margin of Safety: ${fmtPct(d.margin_of_safety)}`,
      `Verdict: ${d.priced_for?.label || ""}`,
      d.verdict_summary?.verdict || "",
    ].filter(Boolean).join("\n");
    navigator.clipboard.writeText(summary).then(() => {
      btn.classList.add("success");
      txt.textContent = "✓ Copied";
      setTimeout(() => { btn.classList.remove("success"); txt.textContent = "Copy summary"; }, 1500);
    });
  };
}

/* ════════════════════════════════════════════════════════════════════════
   Portfolio (localStorage-backed watchlist)
   ════════════════════════════════════════════════════════════════════════ */

// ── Multi-portfolio state (localStorage v2) ──────────────────────────
// v1 was a single array of items at "valus.portfolio.v1".  v2 wraps that
// into a collection of named portfolios so the user can keep "Long Term",
// "Speculative", etc. side-by-side:
//
//   {
//     schema: 2,
//     active_pid: "<12-hex>",
//     portfolios: {
//       "<12-hex>": { name, items, created_at, updated_at }
//     }
//   }
//
// On first read, any v1 data is migrated into a default "My Portfolio"
// entry so users with cached state lose nothing.  pfRead/pfWrite/pfHas/
// pfAdd/pfRemove all operate on the CURRENTLY ACTIVE portfolio, so the
// existing call sites (the ⭐ button, the portfolio page) keep working
// unchanged; switching active just changes what they read.

const PF_KEY_V1     = "valus.portfolio.v1";    // legacy: bare array
const PF_KEY_V2     = "valus.portfolios.v2";   // current: full state dict
const PF_ACTIVE_KEY = "valus.active_pid";      // mirror, for fast active-id reads

let _PF_CAP     = 3;       // refreshed from /api/portfolios on sign-in
let _PF_IS_PLUS = false;
// Debounced server writes are keyed BY portfolio id.  A pending write for
// portfolio A must survive a switch to B (B gets its own timer) so A's edit
// is never dropped, and the timer body sends the items SNAPSHOT captured at
// schedule time, never pfRead() at fire time, so a switch can't retarget the
// write at the wrong portfolio.
let _PF_SYNC_TIMERS = new Map();   // pid -> timeout handle

function _pfNewLocalId() {
  // 12 hex chars, matches the server format so server-assigned ids can
  // be swapped in transparently on sign-in.
  const hex = "0123456789abcdef";
  let s = "";
  for (let i = 0; i < 12; i++) s += hex[Math.floor(Math.random() * 16)];
  return s;
}

function _pfNewEmptyState() {
  const pid = _pfNewLocalId();
  const ts  = Date.now() / 1000;
  return {
    schema: 2,
    active_pid: pid,
    portfolios: {
      [pid]: { name: "My Portfolio", items: [], created_at: ts, updated_at: ts },
    },
  };
}

function _pfMigrateV1IfNeeded() {
  // No-op if v2 already exists.
  try { if (localStorage.getItem(PF_KEY_V2)) return; } catch { return; }
  let items = [];
  try {
    const raw = localStorage.getItem(PF_KEY_V1);
    if (raw) {
      const parsed = JSON.parse(raw);
      if (Array.isArray(parsed)) items = parsed;
    }
  } catch {}
  const pid = _pfNewLocalId();
  const ts  = Date.now() / 1000;
  const state = {
    schema: 2,
    active_pid: pid,
    portfolios: {
      [pid]: { name: "My Portfolio", items, created_at: ts, updated_at: ts },
    },
  };
  try {
    localStorage.setItem(PF_KEY_V2, JSON.stringify(state));
    localStorage.setItem(PF_ACTIVE_KEY, pid);
  } catch {}
}

function pfState() {
  _pfMigrateV1IfNeeded();
  let s = null;
  try { s = JSON.parse(localStorage.getItem(PF_KEY_V2) || "null"); } catch {}
  if (!s || typeof s !== "object" || !s.portfolios || !Object.keys(s.portfolios).length) {
    s = _pfNewEmptyState();
    try { localStorage.setItem(PF_KEY_V2, JSON.stringify(s)); } catch {}
  }
  // Self-heal: if active_pid points at a deleted portfolio, fall back.
  if (!(s.active_pid in s.portfolios)) {
    s.active_pid = Object.keys(s.portfolios)[0];
  }
  return s;
}

function pfWriteState(state) {
  try { localStorage.setItem(PF_KEY_V2, JSON.stringify(state)); } catch {}
  try { localStorage.setItem(PF_ACTIVE_KEY, state.active_pid); } catch {}
  pfUpdateBadge();
  pfUpdateSwitcher();
}

function pfActive() {
  const s = pfState();
  const p = s.portfolios[s.active_pid] || {};
  return { pid: s.active_pid, name: p.name || "My Portfolio",
           items: p.items || [], updated_at: p.updated_at };
}

// ── Per-portfolio API (operates on the ACTIVE portfolio) ────────────
function pfRead() {
  return pfActive().items;
}

function pfWrite(items) {
  const s = pfState();
  const pid = s.active_pid;
  if (!s.portfolios[pid]) return;
  s.portfolios[pid].items      = items;
  s.portfolios[pid].updated_at = Date.now() / 1000;
  pfWriteState(s);
  // Mirror to the server (debounced) when signed in.
  pfSyncToServer();
}

function pfHas(ticker) {
  return pfRead().some(it => it.ticker === ticker);
}

function pfAdd(snap) {
  const items = pfRead();
  if (items.some(it => it.ticker === snap.ticker)) return;
  items.push({ ...snap, addedAt: Date.now() });
  pfWrite(items);
}

function pfRemove(ticker) {
  pfWrite(pfRead().filter(it => it.ticker !== ticker));
}

function pfUpdateBadge() {
  const n = pfRead().length;
  const el = $("portfolioCount");
  if (!el) return;
  if (n > 0) { el.textContent = n; el.hidden = false; }
  else       { el.hidden = true; }
}

// ── Server sync ─────────────────────────────────────────────────────
// Immediately POST one portfolio's items.  Both the (pid, items) pair are
// fixed by the caller, so this can never write the wrong portfolio's items.
// Portfolios whose latest local state has not been confirmed by the server.
// pfPullFromServer must not overwrite these, or an unsaved add is silently
// reverted the next time identity refreshes.
const _PF_DIRTY = new Map();
const _PF_RETRY_TIMERS = new Map();
const _PF_RETRY_ATTEMPTS = new Map();

function _pfScheduleRetry(pid, items) {
  if (_PF_RETRY_TIMERS.has(pid)) return;      // one chain per portfolio
  const n = (_PF_RETRY_ATTEMPTS.get(pid) || 0) + 1;
  if (n > 5) { _PF_RETRY_ATTEMPTS.delete(pid); return; }
  _PF_RETRY_ATTEMPTS.set(pid, n);
  const delay = Math.min(30000, 1000 * Math.pow(2, n));   // 2s, 4s … 30s
  _PF_RETRY_TIMERS.set(pid, setTimeout(() => {
    _PF_RETRY_TIMERS.delete(pid);
    // Re-read: the user may have changed the portfolio since the failed write.
    const s = pfState();
    const p = s.portfolios[pid];
    pfFlushSync(pid, p ? (p.items || []) : items);
  }, delay));
}

async function pfFlushSync(pid, items) {
  if (!_ME || !pid) return;
  _PF_SYNC_TIMERS.delete(pid);
  try {
    const res = await fetch(`/api/portfolio?pid=${encodeURIComponent(pid)}`, {
      method: "POST",
      credentials: "same-origin",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ items }),
    });
    if (res.ok) { _PF_DIRTY.delete(pid); return; }
    // 404: this pid no longer exists server-side (deleted on another device).
    // Re-pull rather than retrying a write that can never land.
    if (res.status === 404) {
      _PF_DIRTY.delete(pid);
      try { await pfPullFromServer(); } catch (e) {}
      return;
    }
    // 5xx (KV unavailable): the write did NOT persist.  Mark the portfolio
    // dirty so pfPullFromServer refuses to overwrite it, tell the user, and
    // retry with backoff instead of reporting a save that never happened.
    _PF_DIRTY.set(pid, items);
    _pfScheduleRetry(pid, items);
    showToast("Could not save to your account. Retrying…", "error");
  } catch (e) {
    // Offline / transient: local copy is authoritative, but it is still
    // unflushed, so it must not be clobbered by a server pull.
    _PF_DIRTY.set(pid, items);
    _pfScheduleRetry(pid, items);
  }
}

function pfSyncToServer(pid) {
  if (!_ME) return;                              // anon → localStorage-only
  // Snapshot BOTH the target pid and a deep copy of its items NOW, so a
  // switch within the 600ms debounce window can neither retarget the write
  // (cross-portfolio corruption) nor drop it (per-pid timers, not one global).
  const s = pfState();
  pid = pid || s.active_pid;
  const p = s.portfolios[pid];
  if (!p) return;
  const snapshot = JSON.parse(JSON.stringify(p.items || []));
  if (_PF_SYNC_TIMERS.has(pid)) clearTimeout(_PF_SYNC_TIMERS.get(pid));
  _PF_SYNC_TIMERS.set(pid, setTimeout(() => pfFlushSync(pid, snapshot), 600));
}

// On sign-in, pull the full server collection and reconcile with local
// state.  Any local-only items in the user's current active portfolio get
// unioned into the server's default (one-time, for users who built a
// portfolio while signed-out).  Server is canonical after this.
async function pfPullFromServer() {
  if (!_ME) return;
  try {
    const r = await fetch("/api/portfolios", { credentials: "same-origin" });
    if (!r.ok) return;
    const meta = await r.json();
    _PF_CAP     = (meta.cap === null || typeof meta.cap === "number") ? meta.cap : 3;
    _PF_IS_PLUS = !!(meta.is_plus || meta.unlimited_access);

    // Fetch items for each server portfolio in parallel.
    const serverPortfolios = {};
    const results = await Promise.all(
      (meta.portfolios || []).map(async p => {
        const ri = await fetch(`/api/portfolio?pid=${encodeURIComponent(p.id)}`,
                               { credentials: "same-origin" });
        const data = ri.ok ? await ri.json() : { items: [] };
        return [p.id, {
          name: p.name,
          items: data.items || [],
          created_at: p.created_at,
          updated_at: p.updated_at,
        }];
      })
    );
    for (const [pid, p] of results) serverPortfolios[pid] = p;

    // One-time merge: if the user had items locally before signing in,
    // union them into the server's default portfolio.
    const localState  = pfState();
    const localActive = localState.portfolios[localState.active_pid];
    const defaultPid  = meta.default_pid;
    if (localActive && Array.isArray(localActive.items) && localActive.items.length
        && defaultPid in serverPortfolios) {
      const serverDefault = serverPortfolios[defaultPid];
      const byTicker = new Map();
      for (const it of localActive.items)   byTicker.set(it.ticker, it);  // local wins on conflict
      for (const it of serverDefault.items) if (!byTicker.has(it.ticker)) byTicker.set(it.ticker, it);
      const merged = Array.from(byTicker.values());
      if (merged.length !== serverDefault.items.length) {
        try {
          await fetch(`/api/portfolio?pid=${encodeURIComponent(defaultPid)}`, {
            method: "POST",
            credentials: "same-origin",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ items: merged }),
          });
          serverDefault.items = merged;
        } catch (e) { /* network blip, leave server as-is */ }
      }
    }

    // Data-loss guard for deploys without durable storage (Vercel KV
    // unset).  On every cold Lambda the server returns an EMPTY default
    // portfolio.  If we naively replaced local state with that, every
    // sign-in would silently nuke the user's holdings, exactly the
    // "portfolios don't actually save" complaint.  When storage is not
    // durable AND the server has zero items across every portfolio,
    // keep the local copy and skip the canonical-replace.
    const serverHasAnyItems = Object.values(serverPortfolios)
      .some(p => Array.isArray(p.items) && p.items.length > 0);
    const localHasAnyItems  = Object.values(localState.portfolios || {})
      .some(p => Array.isArray(p.items) && p.items.length > 0);
    if (!_STORAGE_DURABLE && !serverHasAnyItems && localHasAnyItems) {
      console.warn(
        "[valus] Server returned empty portfolios but storage_durable=false " +
        "and local has items, keeping local copy to avoid cold-start data loss. " +
        "Configure Vercel KV to enable durable cross-device sync."
      );
      return;
    }

    // Replace local state with server state, server is canonical now.
    // Preserve the user's current active selection if it still exists on the
    // server, so a dropped "set default" POST (offline/transient) doesn't
    // silently revert which portfolio is showing on the next pull.
    const localActivePid = localState.active_pid;
    const nextActive = (localActivePid && localActivePid in serverPortfolios)
      ? localActivePid : defaultPid;
    // A portfolio with an unflushed write is newer than whatever the server
    // has.  Replacing it here is exactly how an "added, then gone on reload"
    // holding disappears, so keep the local items for those pids only.
    for (const [pid, items] of _PF_DIRTY.entries()) {
      if (pid in serverPortfolios) serverPortfolios[pid].items = items;
    }
    pfWriteState({ schema: 2, active_pid: nextActive, portfolios: serverPortfolios });

    // Repaint an already-open portfolio page so a pull (sign-in / refreshMe /
    // cross-device edit) reflects the canonical holdings without a manual
    // re-open.  Matches the guard idiom used by create/rename/delete.
    if (!$("portfolioPage")?.classList.contains("hidden")) renderPortfolioPage();

    // Discard the legacy v1 key, its contents are either on the server
    // or have just been merged in.
    try { localStorage.removeItem(PF_KEY_V1); } catch {}
  } catch (e) { /* network blip, local copy still serves */ }
}

// ── Multi-portfolio operations (signed-in only) ──────────────────────
// These hit the server first, then mirror the result locally so the
// switcher reflects the authoritative state.  Errors surface to the
// caller as an Error so the modal/prompt can display them.

async function pfCreatePortfolio(name) {
  if (!_ME) throw new Error("Sign in to create more portfolios.");
  const r = await fetch("/api/portfolios", {
    method: "POST",
    credentials: "same-origin",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ name }),
  });
  const data = await r.json().catch(() => ({}));
  if (!r.ok) {
    const err = new Error(data.message || data.error || "Could not create portfolio.");
    err.status = r.status;
    err.body   = data;
    throw err;
  }
  // Mirror locally and switch to the new one.
  const s = pfState();
  s.portfolios[data.id] = {
    name: data.name, items: [],
    created_at: data.created_at, updated_at: data.updated_at,
  };
  s.active_pid = data.id;
  pfWriteState(s);
  // Server's default doesn't change automatically on create, we leave
  // default as-is and let active follow the user's just-made choice.
  return data;
}

async function pfRenamePortfolio(pid, name) {
  if (!_ME) throw new Error("Sign in to rename portfolios.");
  const r = await fetch(`/api/portfolios/${encodeURIComponent(pid)}`, {
    method: "PATCH",
    credentials: "same-origin",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ name }),
  });
  const data = await r.json().catch(() => ({}));
  if (!r.ok) {
    const err = new Error(data.message || data.error || "Could not rename portfolio.");
    err.status = r.status;
    throw err;
  }
  const s = pfState();
  if (s.portfolios[pid]) {
    s.portfolios[pid].name       = data.name;
    s.portfolios[pid].updated_at = data.updated_at;
    pfWriteState(s);
  }
  return data;
}

async function pfDeletePortfolio(pid) {
  if (!_ME) throw new Error("Sign in to delete portfolios.");
  const r = await fetch(`/api/portfolios/${encodeURIComponent(pid)}`, {
    method: "DELETE",
    credentials: "same-origin",
  });
  const data = await r.json().catch(() => ({}));
  if (!r.ok) {
    const err = new Error(data.message || data.error || "Could not delete portfolio.");
    err.status = r.status;
    throw err;
  }
  const s = pfState();
  if (s.portfolios[pid]) delete s.portfolios[pid];
  // If we just deleted the active one, follow the server's new default.
  if (s.active_pid === pid) {
    s.active_pid = (data.default_pid && data.default_pid in s.portfolios)
      ? data.default_pid
      : Object.keys(s.portfolios)[0];
  }
  pfWriteState(s);
  return data;
}

async function pfSetActive(pid) {
  const s = pfState();
  if (!(pid in s.portfolios)) return;
  s.active_pid = pid;
  pfWriteState(s);
  // Tell the server which portfolio is now the default for this user so
  // other endpoints (movers, etc.) follow.  Fire-and-forget, local
  // active is the source of truth for the UI.
  if (_ME) {
    try {
      await fetch("/api/portfolios/default", {
        method: "POST",
        credentials: "same-origin",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ pid }),
      });
    } catch (e) { /* tolerated, next pfPullFromServer reconciles */ }
  }
}

// ── Switcher UI ──────────────────────────────────────────────────────
// The dropdown is rendered only when signed in.  Anonymous users keep
// the legacy one-portfolio UX (no nav noise for a feature they can't
// meaningfully use without sync).

// The PORTFOLIO button is now the switcher, there's only one nav element
// for portfolios.  When signed in it shows the active portfolio's name
// and a caret; clicking opens the dropdown of all portfolios + actions.
// When signed out it shows the static "Portfolio" label and the caret +
// menu stay hidden; clicking falls through to openPortfolioPage() which
// triggers the sign-in gate.
function pfUpdateSwitcher() {
  const root    = $("pfNav");
  if (!root) return;
  const btn     = $("portfolioBtn");
  const labelEl = $("pfNavLabel");
  const caretEl = $("pfNavCaret");
  const menuEl  = $("pfNavMenu");

  if (!_ME) {
    if (labelEl) {
      labelEl.textContent = "Portfolio";
      labelEl.classList.remove("header-btn__label--name");
    }
    if (caretEl) caretEl.hidden = true;
    if (menuEl)  menuEl.classList.add("hidden");
    if (btn) {
      btn.setAttribute("aria-expanded", "false");
      btn.removeAttribute("aria-haspopup");
    }
    return;
  }

  // Signed-in: show active portfolio name + caret, populate menu.
  const s = pfState();
  const active = s.portfolios[s.active_pid] || {};
  if (btn) btn.setAttribute("aria-haspopup", "menu");
  if (labelEl) {
    labelEl.textContent = active.name || "My Portfolio";
    labelEl.classList.add("header-btn__label--name");
  }
  if (caretEl) caretEl.hidden = false;

  const ordered = Object.entries(s.portfolios).sort(
    (a, b) => (a[1].created_at || 0) - (b[1].created_at || 0) || a[0].localeCompare(b[0])
  );
  const list = $("pfSwitcherList");
  if (list) {
    list.innerHTML = ordered.map(([pid, p]) => {
      const isActive = pid === s.active_pid;
      return `
        <li>
          <button class="pf-switcher__item" type="button" role="menuitem"
                  aria-current="${isActive}" data-pf-pick="${pid}">
            <span class="pf-switcher__check" aria-hidden="true">${isActive ? "✓" : ""}</span>
            <span class="pf-switcher__item-name">${escHtml(p.name || "(unnamed)")}</span>
            <span class="pf-switcher__item-count">${(p.items || []).length}</span>
          </button>
        </li>`;
    }).join("");
  }

  // Action availability, delete is blocked when only one remains; cap
  // hint surfaces when at limit so the user understands why "New" is off.
  const total = ordered.length;
  const atCap = (typeof _PF_CAP === "number") && total >= _PF_CAP;
  const newBtn    = $("pfSwitcherNew");
  const renameBtn = $("pfSwitcherRename");
  const deleteBtn = $("pfSwitcherDelete");
  const capHint   = $("pfSwitcherCapHint");
  if (newBtn)    newBtn.disabled    = atCap;
  if (renameBtn) renameBtn.disabled = !active.name;
  if (deleteBtn) deleteBtn.disabled = total <= 1;
  if (capHint) {
    if (atCap) {
      capHint.textContent = "At cap";
      capHint.hidden = false;
      newBtn.title = `Free plan is limited to ${_PF_CAP} portfolios. VALUS+ unlocks unlimited.`;
    } else {
      capHint.hidden = true;
      newBtn.title = "";
    }
  }
}

function _pfMenuOpen() {
  const menu = $("pfNavMenu");
  const btn  = $("portfolioBtn");
  if (!menu || !btn) return;
  menu.classList.remove("hidden");
  btn.setAttribute("aria-expanded", "true");
}
function _pfMenuClose() {
  const menu = $("pfNavMenu");
  const btn  = $("portfolioBtn");
  if (!menu || !btn) return;
  menu.classList.add("hidden");
  btn.setAttribute("aria-expanded", "false");
}
function _pfMenuToggle() {
  const menu = $("pfNavMenu");
  if (!menu) return;
  if (menu.classList.contains("hidden")) _pfMenuOpen(); else _pfMenuClose();
}

async function _pfPromptCreate() {
  _pfMenuClose();
  if ((typeof _PF_CAP === "number") && Object.keys(pfState().portfolios).length >= _PF_CAP) {
    alert(`Free plan is limited to ${_PF_CAP} portfolios.\n\nVALUS+ unlocks unlimited portfolios for $2/month.`);
    return;
  }
  const raw = window.prompt("Name your new portfolio (e.g. Speculative, Dividend Picks):", "");
  if (raw === null) return;
  const name = raw.trim();
  if (!name) return;
  try {
    await pfCreatePortfolio(name);
    // Repaint the portfolio page if it's currently open so the title
    // updates and the list shows the (empty) new portfolio.
    if (!$("portfolioPage")?.classList.contains("hidden")) renderPortfolioPage();
  } catch (e) {
    if (e.status === 402) {
      alert(`Free plan is limited to ${e.body?.cap || _PF_CAP} portfolios.\n\nVALUS+ unlocks unlimited portfolios for $2/month.`);
    } else {
      alert(e.message || "Could not create portfolio.");
    }
  }
}

async function _pfPromptRename() {
  _pfMenuClose();
  const active = pfActive();
  if (!active.pid) return;
  const raw = window.prompt("Rename portfolio:", active.name || "");
  if (raw === null) return;
  const name = raw.trim();
  if (!name || name === active.name) return;
  try {
    await pfRenamePortfolio(active.pid, name);
    if (!$("portfolioPage")?.classList.contains("hidden")) renderPortfolioPage();
  } catch (e) {
    alert(e.message || "Could not rename portfolio.");
  }
}

async function _pfPromptDelete() {
  _pfMenuClose();
  const active = pfActive();
  if (!active.pid) return;
  if (Object.keys(pfState().portfolios).length <= 1) {
    alert("You must keep at least one portfolio.");
    return;
  }
  const n = (active.items || []).length;
  const tail = n ? `\n\nThis portfolio has ${n} holding${n === 1 ? "" : "s"}, they will be permanently removed.` : "";
  if (!window.confirm(`Delete "${active.name}"?${tail}`)) return;
  try {
    await pfDeletePortfolio(active.pid);
    if (!$("portfolioPage")?.classList.contains("hidden")) renderPortfolioPage();
  } catch (e) {
    alert(e.message || "Could not delete portfolio.");
  }
}

function setupPfSwitcher() {
  const btn = $("portfolioBtn");
  if (!btn) return;

  // Single click handler for the PORTFOLIO button.  Signed-out → open the
  // portfolio page (which gates on sign-in).  Signed-in → toggle the
  // dropdown of all portfolios + actions.  Picking a portfolio in the
  // dropdown switches active + opens its page.
  btn.addEventListener("click", (e) => {
    if (!_ME) { openPortfolioPage(); return; }
    e.stopPropagation();
    _pfMenuToggle();
  });

  // Picking a portfolio in the list: switch active (if not already) AND
  // open the page.  Picking the active one is also valid, opens its page.
  const list = $("pfSwitcherList");
  if (list) {
    list.addEventListener("click", async (e) => {
      const item = e.target.closest("[data-pf-pick]");
      if (!item) return;
      const pid = item.getAttribute("data-pf-pick");
      _pfMenuClose();
      if (pid !== pfState().active_pid) {
        await pfSetActive(pid);
        pfUpdateBadge();
        syncAddPortfolioButtonForCurrent?.();
        loadWatchlistMovers?.();
      }
      openPortfolioPage();
    });
  }

  $("pfSwitcherNew")?.addEventListener("click", _pfPromptCreate);
  $("pfSwitcherRename")?.addEventListener("click", _pfPromptRename);
  $("pfSwitcherDelete")?.addEventListener("click", _pfPromptDelete);

  // Outside-click + Escape close the menu.
  document.addEventListener("click", (e) => {
    const root = $("pfNav");
    if (!root) return;
    if (root.contains(e.target)) return;
    _pfMenuClose();
  });
  document.addEventListener("keydown", (e) => {
    if (e.key === "Escape") _pfMenuClose();
  });

  pfUpdateSwitcher();
}

// ════════════════════════════════════════════════════════════════════════
// Watchlist (Phase 2), separate from portfolios.
//
// Conceptually: portfolios are what you OWN, watchlists are what you're
// WATCHING.  We keep them as separate localStorage keys + separate KV
// records so the two surfaces never interfere (the watchlist's 50 tickers
// don't pollute the portfolio allocation chart or movers feed).
//
// One watchlist per user.  Free for everyone, no plan gating.
// Storage shape on disk and in localStorage: array of
//   {ticker, name, sector, price, iv, mos, tier, addedAt}
//, same snapshot shape the portfolio uses, so the add button on the
// analysis page can fill the same fields.
// ════════════════════════════════════════════════════════════════════════
const WL_KEY = "valus.watchlist.v1";
let _WL_SYNC_TIMER = null;

function wlRead() {
  try { return JSON.parse(localStorage.getItem(WL_KEY) || "[]"); }
  catch { return []; }
}
function wlWrite(items) {
  // Guard storage failures (quota exceeded / Storage disabled) so the click
  // handlers' UI flip and the server sync still run, mirroring pfWriteState.
  try { localStorage.setItem(WL_KEY, JSON.stringify(items)); } catch {}
  wlUpdateBadge();
  wlSyncToServer();
}
function wlHas(ticker)  { return wlRead().some(it => it.ticker === ticker); }
function wlAdd(snap) {
  const items = wlRead();
  if (items.some(it => it.ticker === snap.ticker)) return;
  items.push({ ...snap, addedAt: Date.now() });
  wlWrite(items);
}
function wlRemove(ticker) { wlWrite(wlRead().filter(it => it.ticker !== ticker)); }

function wlUpdateBadge() {
  const n = wlRead().length;
  const el = $("watchlistCount");
  if (!el) return;
  if (n > 0) { el.textContent = n; el.hidden = false; }
  else       { el.hidden = true; }
}

function wlSyncToServer() {
  if (!_ME) return;
  clearTimeout(_WL_SYNC_TIMER);
  _WL_SYNC_TIMER = setTimeout(async () => {
    try {
      await fetch("/api/watchlist", {
        method: "POST", credentials: "same-origin",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ items: wlRead() }),
      });
    } catch (e) { /* offline / transient, local copy stays authoritative */ }
  }, 600);
}

async function wlPullFromServer() {
  if (!_ME) return;
  try {
    const r = await fetch("/api/watchlist", { credentials: "same-origin" });
    if (!r.ok) return;
    const data = await r.json();
    const remote = data.items || [];
    const local  = wlRead();
    const byTicker = new Map();
    // Local wins on conflict (its snapshot is fresher, was computed at add time
    // on this device).  Remote-only entries get unioned in.
    for (const it of local)  byTicker.set(it.ticker, it);
    for (const it of remote) if (!byTicker.has(it.ticker)) byTicker.set(it.ticker, it);
    const merged = Array.from(byTicker.values());
    localStorage.setItem(WL_KEY, JSON.stringify(merged));
    wlUpdateBadge();
    if (merged.length !== remote.length || merged.length !== local.length) {
      wlSyncToServer();
    }
  } catch (e) { /* network blip, keep local */ }
}

// ── Add-to-watchlist button (lives next to the ⭐ on the analysis page) ──
function setupAddWatchlistButton() {
  const btn = $("addWatchlistBtn");
  const txt = $("addWatchlistTxt");
  if (!btn) return;
  btn.onclick = async () => {
    if (!_LAST_DATA) return;
    const t = _LAST_DATA.ticker;
    if (wlHas(t)) {
      wlRemove(t);
      btn.classList.remove("starred");
      txt.textContent = "Add to Watchlist";
      return;
    }
    if (!(await requireAuthWithRedirectIntent("watchlist"))) return;
    wlAdd({
      ticker: t,
      name:   _LAST_DATA.company_name || t,
      sector: _LAST_DATA.sector || "",
      price:  _LAST_DATA.current_price,
      iv:     _LAST_DATA.intrinsic_value,
      mos:    _LAST_DATA.margin_of_safety,
      tier:   _LAST_DATA.priced_for?.tier || "",
      // Snapshot reconciled grade, see pfAdd for rationale.
      grade:  _LAST_DATA.valus_grade?.grade || null,
    });
    btn.classList.add("starred");
    txt.textContent = "In Watchlist";
  };
}

function syncAddWatchlistButtonForCurrent() {
  const btn = $("addWatchlistBtn");
  const txt = $("addWatchlistTxt");
  if (!btn || !_LAST_DATA) return;
  if (wlHas(_LAST_DATA.ticker)) {
    btn.classList.add("starred");
    txt.textContent = "In Watchlist";
  } else {
    btn.classList.remove("starred");
    txt.textContent = "Add to Watchlist";
  }
}

// ── Watchlist page ────────────────────────────────────────────────────
// Mirrors the portfolio page layout but stripped to a single read-only
// list, no allocation chart, no sort modes (just "added desc"), no
// templates.  Same .card / .pf-item visual chrome so the two pages feel
// like siblings without duplicating CSS.
async function openWatchlistPage() {
  if (!_ME) {
    const ok = await requireAuthWithRedirectIntent("watchlist");
    if (!ok) return;
  }
  hideAllViews?.();
  $("results")?.classList.add("hidden");
  $("btcHero")?.classList.add("hidden");
  $("etfHero")?.classList.add("hidden");
  $("portfolioPage")?.classList.add("hidden");
  document.querySelector(".hero")?.classList.add("hidden");
  $("loading")?.classList.add("hidden");
  $("error")?.classList.add("hidden");
  $("watchlistPage")?.classList.remove("hidden");
  renderWatchlistPage();
  // Repaint immediately from the stored snapshot, then re-price in the
  // background and repaint again when the live numbers land.
  refreshWatchlistPrices();
  setViewHash("watchlist");
  window.scrollTo({ top: 0, behavior: "instant" });
}

function closeWatchlistPage() {
  $("watchlistPage")?.classList.add("hidden");
  document.querySelector(".hero")?.classList.remove("hidden");
  if (_LAST_DATA && isBTCTicker(_LAST_DATA.ticker)) {
    $("btcHero")?.classList.remove("hidden");
  } else if (_LAST_DATA && _LAST_DATA.is_etf) {
    $("etfHero")?.classList.remove("hidden");
  } else if (_LAST_DATA) {
    $("results")?.classList.remove("hidden");
  }
  setViewHash("");
}

// Re-price every watchlist holding through the same batch endpoint the
// portfolio uses, so a name added months ago stops showing its add-day price
// and margin of safety as if they were current.  Mirrors
// refreshPortfolioPrices(); unreliable valuations come back mos=null and are
// never persisted as a number.
let _WL_REFRESHING = false;

async function refreshWatchlistPrices() {
  if (_WL_REFRESHING) return;
  const items = wlRead();
  if (!items.length) return;
  _WL_REFRESHING = true;
  try {
    const r = await fetch("/api/valuations", {
      method: "POST", credentials: "same-origin",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ tickers: items.map(i => i.ticker) }),
    });
    if (!r.ok) return;
    const d = await r.json().catch(() => ({}));
    const vals = d.valuations || {};
    if (!Object.keys(vals).length) return;
    // Re-read rather than reusing the pre-fetch snapshot, so an add/remove
    // made while the request was in flight is not reverted.
    const current = wlRead();
    const updated = current.map(it => {
      const v = vals[it.ticker];
      if (!v) return it;
      return {
        ...it,
        price:    (v.price != null ? v.price : it.price),
        iv:       (v.iv    != null ? v.iv    : it.iv),
        mos:      v.reliable ? v.mos : null,
        reliable: v.reliable,
        tier:     v.tier  || it.tier,
        grade:    v.reliable ? (v.grade || null) : null,
        pricedAt: Date.now(),
      };
    });
    wlWrite(updated);
    if (!$("watchlistPage")?.classList.contains("hidden")) renderWatchlistPage();
  } catch (e) {
    /* offline: rows keep rendering their "as of" date, which is the point */
  } finally {
    _WL_REFRESHING = false;
  }
}

// "as of" stamp for a row whose numbers have not been re-priced this session.
// Anything older than an hour is labelled rather than shown bare.
function _wlAsOf(it) {
  const ts = it.pricedAt || it.addedAt;
  if (!ts) return "";
  if (Date.now() - ts < 3600 * 1000) return "";
  const d = new Date(ts);
  return `as of ${d.toLocaleDateString(undefined, { month: "short", day: "numeric" })}`;
}

function renderWatchlistPage() {
  const items = wlRead().slice().sort((a, b) => (b.addedAt || 0) - (a.addedAt || 0));
  const list  = $("watchlistList");
  const empty = $("watchlistEmpty");
  if (!list) return;
  if (!items.length) {
    list.innerHTML = "";
    if (empty) empty.classList.remove("hidden");
    return;
  }
  if (empty) empty.classList.add("hidden");
  list.innerHTML = items.map(it => {
    const mos      = (typeof it.mos === "number") ? it.mos : null;
    const priceTxt = (typeof it.price === "number") ? fmtPrice(it.price) : "N/A";
    const ivTxt    = (typeof it.iv    === "number") ? fmtPrice(it.iv)    : "N/A";
    const asOf     = _wlAsOf(it);
    return `
      <div class="pf-item" data-wl-row="${escHtml(it.ticker)}">
        <button class="pf-item__ticker" data-wl-open="${escHtml(it.ticker)}" type="button">
          ${escHtml(it.ticker)}
        </button>
        <span class="pf-item__name">${escHtml(it.name || "")}</span>
        <span class="pf-item__price"><small data-i18n="tp.price">${t("tp.price", "Price")}</small>${priceTxt}${asOf ? `<em class="pf-item__asof">${asOf}</em>` : ""}</span>
        <span class="pf-item__price"><small data-i18n="tp.est">${t("tp.est", "Estimate")}</small>${ivTxt}</span>
        <span class="pf-item__grade-cell">${itemGradeChip(it)}</span>
        <button class="pf-item__remove" data-wl-remove="${escHtml(it.ticker)}"
                type="button" aria-label="Remove ${escHtml(it.ticker)}">×</button>
      </div>`;
  }).join("");

  // Click handlers: ticker → analyze; × → remove.
  list.querySelectorAll("[data-wl-open]").forEach(b => {
    b.onclick = () => {
      const t = b.getAttribute("data-wl-open");
      closeWatchlistPage();
      $("tickerInput").value = t;
      $("analyzeBtn")?.click();
    };
  });
  list.querySelectorAll("[data-wl-remove]").forEach(b => {
    b.onclick = (e) => {
      e.stopPropagation();
      const t = b.getAttribute("data-wl-remove");
      wlRemove(t);
      renderWatchlistPage();
    };
  });
  // Update count in the page header summary.
  const cEl = $("watchlistCountInline");
  if (cEl) cEl.textContent = items.length;
}

function setupWatchlistPage() {
  // Watchlist no longer has a dedicated header button (the Investor Hub took
  // that slot); it now opens from the Portfolio dropdown's Watchlist item.
  const wlItem = $("pfSwitcherWatchlist");
  if (wlItem) wlItem.addEventListener("click", () => { _pfMenuClose(); openWatchlistPage(); });
  const back = $("wlBackBtn");
  if (back) back.onclick = closeWatchlistPage;
  const csv = $("wlExportCsvBtn");
  if (csv) csv.onclick = () => exportItemsToCsv(wlRead(), "valus-watchlist");
}

// ── CSV export (Phase 8a) ────────────────────────────────────────────
// Shared by the portfolio + watchlist export buttons.  Builds a CSV
// from the in-memory items array and triggers a browser download.  No
// server round-trip, the data already lives in localStorage.
//
// Fields:   ticker, name, sector, price, fair_value, mos_pct, grade,
//           verdict, added_at_iso
function _csvEscape(v) {
  if (v == null) return "";
  let s = String(v);
  // Neutralize CSV/formula injection: a cell beginning with a formula
  // trigger (= + - @, tab, CR) is executed by Excel/Sheets on open. Names
  // and sectors come from upstream (yfinance) data, not us, so prefix a
  // single-quote to force spreadsheets to treat the cell as text.
  if (/^[=+\-@\t\r]/.test(s)) {
    s = "'" + s;
  }
  // RFC 4180: wrap in quotes if it contains comma, quote, newline (or tab).
  // Escape internal quotes by doubling.
  if (/[,"\r\n\t]/.test(s)) {
    return `"${s.replace(/"/g, '""')}"`;
  }
  return s;
}

function _itemsToCsv(items) {
  const header = ["ticker","name","sector","price","fair_value","mos_pct","grade","verdict","added_at_iso"];
  const rows = (items || []).map(it => {
    const grade = it.grade || mosToGrade(it.mos) || "";
    const added = (typeof it.addedAt === "number")
      ? new Date(it.addedAt).toISOString()
      : "";
    return [
      it.ticker || "",
      it.name   || "",
      it.sector || "",
      (typeof it.price === "number") ? it.price.toFixed(2) : "",
      (typeof it.iv    === "number") ? it.iv.toFixed(2)    : "",
      (typeof it.mos   === "number") ? it.mos.toFixed(2)   : "",
      grade,
      tierLabelFor(it.tier),
      added,
    ].map(_csvEscape).join(",");
  });
  return [header.join(","), ...rows].join("\r\n") + "\r\n";
}

function exportItemsToCsv(items, basename) {
  if (!items || items.length === 0) {
    alert("Nothing to export yet, add a stock first.");
    return;
  }
  const csv = _itemsToCsv(items);
  // Datestamp the filename so multiple exports don't clobber each other
  // in Downloads/.  YYYY-MM-DD is unambiguous and sorts naturally.
  const today = new Date().toISOString().slice(0, 10);
  const filename = `${basename}-${today}.csv`;
  // BOM prefix makes Excel pick up UTF-8 correctly when the file is
  // double-clicked.  Standard practice for "export to CSV" features.
  const blob = new Blob(["﻿" + csv], { type: "text/csv;charset=utf-8;" });
  const url  = URL.createObjectURL(blob);
  const a    = document.createElement("a");
  a.href = url;
  a.download = filename;
  document.body.appendChild(a);
  a.click();
  document.body.removeChild(a);
  // Free the blob URL on the next tick.
  setTimeout(() => URL.revokeObjectURL(url), 0);
}

// ── Onboarding callout (Phase 8d) ────────────────────────────────────
// First-visit explainer above the hero.  Shown only when the user has
// never dismissed it; after dismissal the localStorage flag persists
// so it never returns.
const ONBOARD_KEY = "valus.onboarded.v1";

function setupOnboardingCallout() {
  const el    = document.getElementById("onboardingCallout");
  const close = document.getElementById("onboardingCalloutClose");
  if (!el) return;
  let seen = false;
  try { seen = !!localStorage.getItem(ONBOARD_KEY); } catch {}
  if (seen) {
    // Stay hidden, already dismissed on a previous visit.
    el.classList.add("hidden");
    return;
  }
  el.classList.remove("hidden");
  if (close) {
    close.onclick = () => {
      el.classList.add("hidden");
      try { localStorage.setItem(ONBOARD_KEY, "1"); } catch {}
    };
  }
}

function setupAddPortfolioButton() {
  const btn = $("addPortfolioBtn");
  const txt = $("addPortfolioTxt");
  if (!btn) return;
  btn.onclick = async () => {
    if (!_LAST_DATA) return;
    const t = _LAST_DATA.ticker;
    // Removing is allowed without auth (the user already added it pre-auth);
    // adding requires sign-in to associate the entry with an identity.
    if (pfHas(t)) {
      pfRemove(t);
      btn.classList.remove("starred");
      txt.textContent = "Add to Portfolio";
      return;
    }
    if (!(await requireAuthWithRedirectIntent("portfolio"))) return;
    pfAdd({
      ticker: t,
      name: _LAST_DATA.company_name || t,
      sector: _LAST_DATA.sector || "",
      price: _LAST_DATA.current_price,
      iv: _LAST_DATA.intrinsic_value,
      mos: _LAST_DATA.margin_of_safety,
      tier: _LAST_DATA.priced_for?.tier || "",
      // Snapshot the server-reconciled letter grade so the portfolio row
      // shows the same grade the user saw on the detail page, important
      // when a tier override (e.g. Strategic Discount) bumped the grade
      // away from what raw MOS-math would derive.
      grade: _LAST_DATA.valus_grade?.grade || null,
    });
    btn.classList.add("starred");
    txt.textContent = "In Portfolio";
  };
}

function syncAddPortfolioButtonForCurrent() {
  const btn = $("addPortfolioBtn");
  const txt = $("addPortfolioTxt");
  if (!btn || !_LAST_DATA) return;
  if (pfHas(_LAST_DATA.ticker)) {
    btn.classList.add("starred");
    txt.textContent = "In Portfolio";
  } else {
    btn.classList.remove("starred");
    txt.textContent = "Add to Portfolio";
  }
}

// ── Portfolio page (full-screen view, replaces modal) ─────────────────
let _PF_SORT = "added";   // ticker | mos | added

async function openPortfolioPage() {
  // Sign-in gate, portfolio is for authenticated users only
  if (!_ME) {
    const ok = await requireAuthWithRedirectIntent("portfolio");
    if (!ok) return;
  }
  // Hide ALL other views, portfolio is its own dedicated page
  hideAllViews?.();
  $("results").classList.add("hidden");
  $("btcHero")?.classList.add("hidden");
  $("etfHero")?.classList.add("hidden");
  document.querySelector(".hero")?.classList.add("hidden");
  $("loading")?.classList.add("hidden");
  $("error")?.classList.add("hidden");
  $("portfolioPage").classList.remove("hidden");
  // Restore the user's own-portfolio chrome (in case the page is currently
  // showing a shared view from a /?p=... deep link)
  _IS_SHARED_VIEW = false;
  $("pfSharedBanner")?.classList.add("hidden");
  syncStorageWarnVisibility();
  $("pfPageTitle").textContent = pfActive().name || "My Portfolio";
  $("pfPageTagline").textContent = t("pf.tagline", "Real-time DCF tracking across your watchlist.");
  $("pfRefreshBtn").style.display = "";
  $("pfShareBtn").style.display = "";
  $("pfAllocationCard").style.display = "";
  renderPortfolioPage();
  // Auto-refresh from the shared valuation source so holdings show LIVE,
  // consistent numbers (same ticker = same MOS in every portfolio) instead
  // of stale add-time snapshots. Fire-and-forget; re-renders when done.
  refreshPortfolioPrices();
  setViewHash("portfolio");
  window.scrollTo({ top: 0, behavior: "instant" });
}
function closePortfolioPage() {
  $("portfolioPage").classList.add("hidden");
  // Restore the hero (search) and the last view, if any
  document.querySelector(".hero")?.classList.remove("hidden");
  if (_LAST_DATA && isBTCTicker(_LAST_DATA.ticker)) {
    $("btcHero").classList.remove("hidden");
  } else if (_LAST_DATA && _LAST_DATA.is_etf) {
    $("etfHero")?.classList.remove("hidden");
  } else if (_LAST_DATA) {
    $("results").classList.remove("hidden");
  }
  setViewHash("");
}

const SECTOR_PALETTE = [
  "#5eead4", "#5fd99a", "#8fc1ee", "#a78bfa",
  "#f3c969", "#f472b6", "#ff9288", "#fb923c",
];

function getSectorColor(idx) { return SECTOR_PALETTE[idx % SECTOR_PALETTE.length]; }

function renderPortfolioPage() {
  // Reflect the currently-active portfolio's name in the page title (the
  // user might have switched via the header dropdown while the page is
  // open).  Shared-portfolio views set their own title and are skipped.
  if (!_IS_SHARED_VIEW) {
    const titleEl = $("pfPageTitle");
    if (titleEl) titleEl.textContent = pfActive().name || "My Portfolio";
  }
  const itemsRaw = pfRead();
  const list  = $("portfolioList");
  const empty = $("portfolioEmpty");

  // Apply sort
  const items = [...itemsRaw];
  if (_PF_SORT === "ticker") {
    items.sort((a, b) => (a.ticker || "").localeCompare(b.ticker || ""));
  } else if (_PF_SORT === "mos") {
    // Guard the NaN that -Infinity − (−Infinity) yields for two null-MOS
    // holdings; tie-break alphabetically so the order is deterministic.
    items.sort((a, b) => {
      const am = a.mos ?? -Infinity, bm = b.mos ?? -Infinity;
      return (am === bm ? 0 : bm - am) || (a.ticker || "").localeCompare(b.ticker || "");
    });
  } else {
    // 'added', most recent first
    items.sort((a, b) => (b.addedAt || 0) - (a.addedAt || 0));
  }

  // Empty state
  if (items.length === 0) {
    empty.classList.remove("hidden");
    list.innerHTML = "";
    $("pfAllocationCard").style.display = "none";
    $("pfLynchCard")?.classList.add("hidden");   // #11
    $("pfCount").textContent = "0";
    $("pfAvgMos").textContent = "N/A";
    $("pfUnderCount").textContent = "0 / 0";
    $("pfBest").textContent = "N/A";
    // Tear down the pies so their Chart.js instances don't leak while the
    // cards are hidden (both destroyers are idempotent).
    destroyAllocationPie();
    destroyLynchPie();
    return;
  }
  empty.classList.add("hidden");
  $("pfAllocationCard").style.display = "";

  // Render holdings, grade chip replaces the old plain MOS pill so users
  // can scan A/B/C/D/F across their portfolio in one glance.  The chip
  // still surfaces the MOS percent next to the letter.
  list.innerHTML = items.map(it => {
    return `
      <div class="pf-item" data-pf-ticker="${escHtml(it.ticker)}">
        <button type="button" class="pf-item__ticker" data-pf-open="${escHtml(it.ticker)}">${escHtml(it.ticker)}</button>
        <span class="pf-item__name">${escHtml(it.name || "")}</span>
        <span class="pf-item__price"><small data-i18n="tp.price">${t("tp.price", "Price")}</small>${it.price != null ? fmtPrice(it.price) : NA}</span>
        <span class="pf-item__grade-cell">${itemGradeChip(it)}</span>
        <button class="pf-item__remove" data-pf-remove="${escHtml(it.ticker)}" aria-label="Remove">✕</button>
      </div>
    `;
  }).join("");

  const _pfOpen = (t) => {
    if (!t) return;
    closePortfolioPage();
    $("tickerInput").value = t;
    analyze(t);
  };
  list.querySelectorAll(".pf-item").forEach(row => {
    row.onclick = (e) => {
      if (e.target.closest("[data-pf-remove]")) return;
      _pfOpen(row.dataset.pfTicker);
    };
  });
  // The ticker is a real button now, so Enter/Space reach it.  Stop its click
  // from also bubbling to the row handler and analysing twice.
  list.querySelectorAll("[data-pf-open]").forEach(b => {
    b.onclick = (e) => { e.stopPropagation(); _pfOpen(b.dataset.pfOpen); };
  });
  list.querySelectorAll("[data-pf-remove]").forEach(btn => {
    btn.onclick = (e) => {
      e.stopPropagation();
      pfRemove(btn.dataset.pfRemove);
      renderPortfolioPage();
      syncAddPortfolioButtonForCurrent();
    };
  });

  // Summary metrics
  $("pfCount").textContent = items.length;
  const mosVals = items.filter(it => it.mos != null).map(it => it.mos);
  const avgMos = mosVals.length ? mosVals.reduce((a, b) => a + b, 0) / mosVals.length : null;
  const avgEl = $("pfAvgMos");
  avgEl.textContent = avgMos != null ? fmtPct(avgMos) : "N/A";
  avgEl.classList.toggle("text-positive", avgMos != null && avgMos > 5);
  avgEl.classList.toggle("text-negative", avgMos != null && avgMos < -5);

  const underCount = items.filter(it => it.mos != null && it.mos > 5).length;
  $("pfUnderCount").textContent = `${underCount} / ${items.length}`;

  const best = items.filter(it => it.mos != null).sort((a, b) => b.mos - a.mos)[0];
  $("pfBest").textContent = best ? `${best.ticker} ${fmtPct(best.mos)}` : "N/A";

  // Sector allocation, doughnut + side legend.  Same aggregation as
  // before; just a clearer read than a horizontal stacked bar at 12
  // holdings spread across 6+ sectors.
  const bySector = {};
  items.forEach(it => {
    const s = it.sector || "Other";
    bySector[s] = (bySector[s] || 0) + 1;
  });
  // Sort largest-first so colors line up between pie wedges (which
  // Chart.js paints clockwise from the top) and the legend list.
  const sectors = Object.entries(bySector).sort((a, b) => b[1] - a[1]);
  const total   = items.length;
  const card    = $("pfAllocationCard");
  const legend  = $("pfAllocationLegend");
  const canvas  = $("pfAllocationPie");
  const totalEl = $("pfAllocationTotal");

  if (!total || !sectors.length) {
    if (card) card.classList.add("hidden");
    destroyAllocationPie();
    return;
  }
  if (card) card.classList.remove("hidden");

  const colors = sectors.map((_, idx) => getSectorColor(idx));
  if (totalEl) totalEl.innerHTML =
    `<div class="pf-alloc-total__num">${total}</div>` +
    `<div class="pf-alloc-total__lbl">holding${total === 1 ? "" : "s"}</div>`;

  legend.innerHTML = sectors.map(([s, n], idx) => {
    const pct = (n / total) * 100;
    return `<span class="pf-legend-item">` +
           `<span class="pf-legend-dot" style="background:${colors[idx]};"></span>` +
           `<span class="pf-legend-name">${escHtml(s)}</span>` +
           `<span class="pf-legend-meta">${n} (${pct.toFixed(0)}%)</span>` +
           `</span>`;
  }).join("");

  if (canvas && typeof Chart !== "undefined") {
    destroyAllocationPie();
    _pfAllocPieInstance = new Chart(canvas.getContext("2d"), {
      type: "doughnut",
      data: {
        labels: sectors.map(([s]) => s),
        datasets: [{
          data:            sectors.map(([, n]) => n),
          backgroundColor: colors,
          borderWidth:     0,
          borderRadius:    5,
          spacing:         3,
          hoverOffset:     4,
        }],
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        cutout: "70%",
        plugins: {
          legend: { display: false },
          tooltip: {
            backgroundColor: "#15282c",
            borderColor: "rgba(255,255,255,0.08)",
            borderWidth: 1,
            titleColor: "#f5f9f7",
            bodyColor:  "#cbd8d5",
            callbacks: {
              label: (c) => {
                const n   = c.parsed;
                const pct = total ? (n / total * 100).toFixed(0) : "0";
                return `${c.label}: ${n} (${pct}%)`;
              },
            },
          },
        },
      },
    });
  }
  renderLynchAllocation(items);   // #11: Peter Lynch classification pie
}

// Single instance, destroy on re-render to avoid the Chart.js
// "Canvas is already in use" warning when the portfolio page is
// re-entered.
let _pfAllocPieInstance = null;
function destroyAllocationPie() {
  if (_pfAllocPieInstance) {
    try { _pfAllocPieInstance.destroy(); } catch {}
    _pfAllocPieInstance = null;
  }
}

// #11: Peter Lynch classification allocation — same doughnut + legend style
// as the Sector pie, aggregated by each holding's Lynch category (from the
// AI verdict). Hidden until at least one holding is classified.
const LYNCH_LABELS = {
  fastGrower: "Fast Growers", stalwart: "Stalwarts", slowGrower: "Slow Growers",
  cyclical: "Cyclicals", turnaround: "Turnarounds", assetPlay: "Asset Plays",
};
// Ring colours per verdict tier, cheapest first.
const TIER_COLORS = {
  deep_discount: "#3fbf86", discount: "#8fe3b8", fair_value: "#8fc1ee",
  growth: "#f3c969", excellence: "#f5a05f", miracle: "#ff9288",
};
let _pfLynchPieInstance = null;
function destroyLynchPie() {
  if (_pfLynchPieInstance) {
    try { _pfLynchPieInstance.destroy(); } catch {}
    _pfLynchPieInstance = null;
  }
}
// The portfolio pie groups by Lynch category when Lynch is enabled, and by
// verdict tier when it is not -- same pie, same legend, real data either way.
// tierLabelFor reads TIER_META, the frontend mirror of app.py's _TIER_LABELS
// (identical strings for all six tiers), and /api/valuations already returns
// the stable tier key on every holding, so nothing new has to be fetched.
// Grouping by tier rather than dropping the card is what keeps this from
// becoming an empty panel.
function renderLynchAllocation(items) {
  const card    = $("pfLynchCard");
  const legend  = $("pfLynchLegend");
  const canvas  = $("pfLynchPie");
  const totalEl = $("pfLynchTotal");
  const byCat = {};
  let classified = 0;
  (items || []).forEach(it => {
    const c = _LYNCH_ENABLED ? it.lynchCategory : it.tier;
    if (!c) return;   // skip holdings not classified yet
    const label = _LYNCH_ENABLED ? (LYNCH_LABELS[c] || c) : tierLabelFor(c);
    byCat[label] = (byCat[label] || 0) + 1;
    classified++;
  });
  // Lynch groups go largest first; verdicts run from cheap to expensive.
  const order = Object.keys(TIER_COLORS).map(tierLabelFor);
  const cats = Object.entries(byCat).sort((a, b) =>
    _LYNCH_ENABLED ? b[1] - a[1] : order.indexOf(a[0]) - order.indexOf(b[0]));
  if (!classified || !cats.length) {
    if (card) card.classList.add("hidden");
    destroyLynchPie();
    return;
  }
  if (card) card.classList.remove("hidden");
  const colors = cats.map(([label], idx) =>
    (!_LYNCH_ENABLED && Object.values(TIER_COLORS)[order.indexOf(label)]) || getSectorColor(idx));
  if (totalEl) totalEl.innerHTML =
    `<div class="pf-alloc-total__num">${classified}</div>` +
    `<div class="pf-alloc-total__lbl">classified</div>`;
  legend.innerHTML = cats.map(([s, n], idx) => {
    const pct = (n / classified) * 100;
    return `<span class="pf-legend-item">` +
           `<span class="pf-legend-dot" style="background:${colors[idx]};"></span>` +
           `<span class="pf-legend-name">${escHtml(s)}</span>` +
           `<span class="pf-legend-meta">${n} (${pct.toFixed(0)}%)</span>` +
           `</span>`;
  }).join("");
  if (canvas && typeof Chart !== "undefined") {
    destroyLynchPie();
    _pfLynchPieInstance = new Chart(canvas.getContext("2d"), {
      type: "doughnut",
      data: {
        labels: cats.map(([s]) => s),
        datasets: [{
          data:            cats.map(([, n]) => n),
          backgroundColor: colors,
          borderWidth:     0,
          borderRadius:    5,
          spacing:         3,
          hoverOffset:     4,
        }],
      },
      options: {
        responsive: true, maintainAspectRatio: false, cutout: "70%",
        plugins: {
          legend: { display: false },
          tooltip: {
            backgroundColor: "#15282c", borderColor: "rgba(255,255,255,0.08)", borderWidth: 1,
            titleColor: "#f5f9f7", bodyColor: "#cbd8d5",
            callbacks: {
              label: (c) => {
                const n = c.parsed;
                const pct = classified ? (n / classified * 100).toFixed(0) : "0";
                return `${c.label}: ${n} (${pct}%)`;
              },
            },
          },
        },
      },
    });
  }
}

async function refreshPortfolioPrices() {
  // Remember which portfolio we're refreshing so a mid-flight switch can't
  // write portfolio A's prices into portfolio B.
  const startPid = pfState().active_pid;
  const items = pfRead();
  if (items.length === 0) return;
  // Don't write live values back onto a shared/read-only portfolio view.
  if (_IS_SHARED_VIEW) return;
  const refreshBtn = $("pfRefreshBtn");
  if (refreshBtn) refreshBtn.textContent = "↻ Refreshing…";

  try {
    // ONE batch call to the shared valuation source. Same ticker → same
    // cached analyze → identical MOS in every portfolio (fixes the
    // "ORCL shows different MOS in two portfolios" bug). Unreliable/extreme
    // valuations come back with mos=null so we never persist a bad number.
    const r = await fetch("/api/valuations", {
      method: "POST", credentials: "same-origin",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ tickers: items.map(i => i.ticker) }),
    });
    const d = await r.json().catch(() => ({}));
    const vals = d.valuations || {};
    // Bail out if the user switched portfolios during the fetch.
    if (pfState().active_pid !== startPid) return;
    // Merge onto the CURRENT holdings (re-read), not the pre-fetch snapshot,
    // so an add/remove the user made while the request was in flight is not
    // reverted: iterating `current` excludes removed tickers and preserves
    // freshly added ones.
    const current = pfRead();
    const updated = current.map(it => {
      const v = vals[it.ticker];
      if (!v) return it;   // not resolvable right now, keep prior snapshot
      return {
        ...it,
        price: (v.price != null ? v.price : it.price),
        iv:    (v.iv != null ? v.iv : it.iv),
        mos:   v.reliable ? v.mos : null,     // suppress extreme/unreliable
        reliable: v.reliable,
        tier:  v.tier || it.tier,
        grade: v.reliable ? (v.grade || null) : null,
        lynchCategory: v.lynch_category || it.lynchCategory || null,  // #11
      };
    });
    pfWrite(updated);
    renderPortfolioPage();
  } catch { /* keep existing snapshots on failure */ }
  finally { if (refreshBtn) refreshBtn.textContent = "↻ Refresh prices"; }
}

function setupPortfolioPage() {
  // #portfolioBtn's click handler lives in setupPfSwitcher(), it routes
  // between "open menu" (signed in) and "open page" (signed out) via a
  // single dispatcher so the two handlers don't double-fire.

  const back = $("pfBackBtn");
  if (back) back.onclick = closePortfolioPage;

  const refresh = $("pfRefreshBtn");
  if (refresh) refresh.onclick = refreshPortfolioPrices;

  const tpl = $("pfTemplatesBtn");
  if (tpl) tpl.onclick = openTemplatesModal;
  // Investor Hub is also reachable from the header (old Watchlist slot).
  const hubNav = $("investorHubBtn");
  if (hubNav) hubNav.onclick = openTemplatesModal;

  // CSV export, pull the active portfolio's items + a slug-safe filename
  // segment based on its name (e.g. "Long Term" → "long-term") so a user
  // with multiple portfolios doesn't clobber yesterday's export.
  const csv = $("pfExportCsvBtn");
  if (csv) csv.onclick = () => {
    const a = pfActive();
    const slug = (a.name || "portfolio").toLowerCase()
      .replace(/[^a-z0-9]+/g, "-").replace(/^-|-$/g, "") || "portfolio";
    exportItemsToCsv(pfRead(), `valus-${slug}`);
  };

  const start = $("pfStartBtn");
  if (start) start.onclick = () => {
    closePortfolioPage();
    $("tickerInput").focus();
  };

  // Sort toggle
  document.querySelectorAll("[data-pf-sort]").forEach(btn => {
    btn.onclick = () => {
      _PF_SORT = btn.dataset.pfSort;
      document.querySelectorAll("[data-pf-sort]").forEach(b =>
        b.classList.toggle("active", b === btn)
      );
      renderPortfolioPage();
    };
  });
}

/* ════════════════════════════════════════════════════════════════════════
   Investor Hub — Investor 13F portfolios + allocation Strategies
   ════════════════════════════════════════════════════════════════════════ */

const PF_STRATEGIES = [
  {
    id: "60-40",
    name: "Classic 60/40",
    blurb: "The textbook balanced portfolio. Equity growth + bond ballast for drawdown protection. Suits long horizons with moderate risk tolerance.",
    allocation: [
      { label: "US Equities", pct: 60, ticker: "VTI" },
      { label: "US Bonds",    pct: 40, ticker: "BND" },
    ],
  },
  {
    id: "70-30",
    name: "Equities-heavy 70/30",
    blurb: "Tilt toward equities for higher expected return, smaller bond sleeve for ballast. Common for investors with a 20+ year horizon.",
    allocation: [
      { label: "US Equities", pct: 70, ticker: "VTI" },
      { label: "US Bonds",    pct: 30, ticker: "BND" },
    ],
  },
  {
    id: "buffett-90-10",
    name: "Buffett 90/10",
    blurb: "From Warren Buffett's 2013 shareholder letter / instructions for his estate: 90% S&P 500 index, 10% short-term Treasuries.",
    allocation: [
      { label: "S&P 500",            pct: 90, ticker: "VOO" },
      { label: "Short-term Treasuries", pct: 10, ticker: "SHV" },
    ],
  },
  {
    id: "barbell",
    name: "Taleb Barbell",
    blurb: "Pair safety with asymmetric upside, most of the portfolio in T-bills, a small sleeve in high-volatility growth.",
    allocation: [
      { label: "Short-term Treasuries", pct: 90, ticker: "BIL" },
      { label: "Aggressive growth",     pct: 10, ticker: "QQQ" },
    ],
  },
  {
    id: "all-weather",
    name: "Ray Dalio All-Weather",
    blurb: "Risk-balanced across regimes (growth, recession, inflation, deflation). Heavier in long bonds than typical balanced funds.",
    allocation: [
      { label: "Long-term Treasuries",  pct: 40, ticker: "TLT" },
      { label: "US Equities",           pct: 30, ticker: "VTI" },
      { label: "Intermediate Treasuries", pct: 15, ticker: "IEF" },
      { label: "Commodities",           pct: 7.5, ticker: "DBC" },
      { label: "Gold",                  pct: 7.5, ticker: "GLD" },
    ],
  },
  {
    id: "permanent",
    name: "Browne Permanent Portfolio",
    blurb: "Equal weights across four asset buckets to perform across any economic environment.",
    allocation: [
      { label: "US Equities",          pct: 25, ticker: "VTI" },
      { label: "Long-term Treasuries", pct: 25, ticker: "TLT" },
      { label: "Cash / T-bills",       pct: 25, ticker: "BIL" },
      { label: "Gold",                 pct: 25, ticker: "GLD" },
    ],
  },
  {
    id: "three-fund",
    name: "Bogleheads 3-Fund",
    blurb: "Total US market + international equities + bonds. Cheap, diversified, hands-off.",
    allocation: [
      { label: "US Equities",            pct: 60, ticker: "VTI" },
      { label: "International Equities", pct: 30, ticker: "VXUS" },
      { label: "US Bonds",               pct: 10, ticker: "BND" },
    ],
  },
];

let _PF_TPL_INVESTORS = null;       // cached registry
let _PF_TPL_HOLDINGS  = {};         // cik -> payload

function openTemplatesModal() {
  const modal = $("pfTemplatesModal");
  if (!modal) return;
  renderStrategiesGrid();                 // cheap + guarded; ready for the Strategies tab
  switchTemplatesTab("investors");        // Investor Hub leads with the 13F investors
  // Reset the investor pane to the grid view so we don't reopen on a stale
  // single-fund detail from a previous session.
  _setInvestorPaneFocused(false);
  modal.classList.remove("hidden");
}

function switchTemplatesTab(name) {
  document.querySelectorAll("[data-tpl-tab]").forEach(t =>
    t.classList.toggle("active", t.dataset.tplTab === name)
  );
  document.querySelectorAll("[data-tpl-pane]").forEach(p =>
    p.classList.toggle("hidden", p.dataset.tplPane !== name)
  );
  if (name === "investors" && !_PF_TPL_INVESTORS) {
    loadInvestorRegistry();
  }
  // Strategy pies need a laid-out (visible) canvas to size against, so build
  // them only once the Strategies pane is actually shown.  rAF lets the
  // pane's layout settle after the `hidden` class is removed above.
  if (name === "strategies") {
    requestAnimationFrame(buildStrategyPies);
  }
}

function renderStrategiesGrid() {
  const grid = $("pfTplStrategiesGrid");
  if (!grid || grid.dataset.rendered === "1") return;
  grid.innerHTML = PF_STRATEGIES.map(s => {
    const legend = s.allocation.map((a, i) => {
      const color = getSectorColor(i);
      return `<span class="pf-tpl__legend-item"><span class="pf-tpl__legend-dot" style="background:${color};"></span>${escHtml(a.label)} · <strong>${a.pct}%</strong> <span class="pf-tpl__legend-tkr">(${escHtml(a.ticker)})</span></span>`;
    }).join("");
    return `
      <div class="pf-tpl__card" data-strategy="${escHtml(s.id)}">
        <div class="pf-tpl__card-head">
          <div class="pf-tpl__card-name">${escHtml(s.name)}</div>
        </div>
        <p class="pf-tpl__card-blurb">${escHtml(s.blurb)}</p>
        <div class="pf-tpl__pie-wrap"><canvas id="pfStratPie-${escHtml(s.id)}" aria-label="${escHtml(s.name)} allocation pie chart"></canvas></div>
        <div class="pf-tpl__legend">${legend}</div>
        <button class="copy-btn pf-tpl__apply" data-apply-strategy="${escHtml(s.id)}" type="button">Apply as ETFs</button>
      </div>
    `;
  }).join("");
  grid.querySelectorAll("[data-apply-strategy]").forEach(btn => {
    btn.onclick = () => applyStrategy(btn.dataset.applyStrategy, btn);
  });
  grid.dataset.rendered = "1";
}

// One doughnut per strategy card, same look as the portfolio sector pie.
// Built lazily on first reveal of the Strategies tab (canvas must be visible
// to size correctly); on re-reveal we just resize the existing instances.
let _pfStrategyPies = [];
function buildStrategyPies() {
  if (typeof Chart === "undefined") return;
  if (_pfStrategyPies.length) {
    _pfStrategyPies.forEach(c => { try { c.resize(); } catch {} });
    return;
  }
  PF_STRATEGIES.forEach(s => {
    const canvas = document.getElementById(`pfStratPie-${s.id}`);
    if (!canvas) return;
    const colors = s.allocation.map((_, i) => getSectorColor(i));
    const chart = new Chart(canvas.getContext("2d"), {
      type: "doughnut",
      data: {
        labels: s.allocation.map(a => a.label),
        datasets: [{
          data:            s.allocation.map(a => a.pct),
          backgroundColor: colors,
          borderWidth:     0,
          borderRadius:    5,
          spacing:         3,
          hoverOffset:     4,
        }],
      },
      options: {
        responsive: true, maintainAspectRatio: false, cutout: "70%",
        plugins: {
          legend: { display: false },
          tooltip: {
            backgroundColor: "#15282c", borderColor: "rgba(255,255,255,0.08)", borderWidth: 1,
            titleColor: "#f5f9f7", bodyColor: "#cbd8d5",
            callbacks: { label: (c) => `${c.label}: ${c.parsed}%` },
          },
        },
      },
    });
    _pfStrategyPies.push(chart);
  });
}

async function applyStrategy(id, btn) {
  const strat = PF_STRATEGIES.find(s => s.id === id);
  if (!strat) return;
  if (!_ME) {
    if (!(await requireAuthWithRedirectIntent("portfolio"))) return;
  }
  const tickers = strat.allocation.map(a => a.ticker);
  await addTickersToPortfolio(tickers, btn, "Apply as ETFs");
}

async function loadInvestorRegistry() {
  const grid = $("pfTplInvestorsGrid");
  if (!grid) return;
  grid.innerHTML = `<div class="pf-tpl__loading">Loading investors…</div>`;
  try {
    const r = await fetch("/api/templates/investors");
    const d = await r.json();
    _PF_TPL_INVESTORS = d.investors || [];
  } catch {
    grid.innerHTML = `<div class="pf-tpl__error">Couldn't load investor list. Try again.</div>`;
    return;
  }
  grid.innerHTML = _PF_TPL_INVESTORS.map(inv => `
    <div class="pf-tpl__inv-card" data-cik="${inv.cik}">
      <div class="pf-tpl__inv-name">${escHtml(inv.name)}</div>
      <div class="pf-tpl__inv-mgr">${escHtml(inv.manager)}</div>
      <p class="pf-tpl__inv-blurb">${escHtml(inv.blurb)}</p>
      <button class="copy-btn pf-tpl__inv-view" data-view-cik="${inv.cik}" type="button">View latest 13F →</button>
    </div>
  `).join("");
  grid.querySelectorAll("[data-view-cik]").forEach(b => {
    b.onclick = () => loadInvestor13F(parseInt(b.dataset.viewCik, 10));
  });
}

// Toggles between the investor grid view and the focused single-fund view.
// On focus: hide grid + intro paragraph, show only the detail pane (which
// includes its own "Back to investors" button).  Avoids the 'I don't know
// to scroll' problem.
function _setInvestorPaneFocused(focused) {
  const grid   = $("pfTplInvestorsGrid");
  const intro  = document.querySelector('[data-tpl-pane="investors"] .pf-tpl__intro');
  const detail = $("pfTplInvestorDetail");
  if (grid)   grid.classList.toggle("hidden",   focused);
  if (intro)  intro.classList.toggle("hidden",  focused);
  if (detail) detail.classList.toggle("hidden", !focused);
}

async function loadInvestor13F(cik) {
  const detail = $("pfTplInvestorDetail");
  if (!detail) return;
  _setInvestorPaneFocused(true);
  detail.innerHTML = `
    <button class="copy-btn pf-tpl__back" id="pfTplInvBack" type="button">← Back to investors</button>
    <div class="pf-tpl__loading">Fetching 13F-HR from EDGAR…</div>
  `;
  document.getElementById("pfTplInvBack").onclick = () => _setInvestorPaneFocused(false);

  let data = _PF_TPL_HOLDINGS[cik];
  if (!data) {
    try {
      const r = await fetch(`/api/templates/13f/${cik}`);
      data = await r.json();
      if (data.error) {
        detail.innerHTML = `
          <button class="copy-btn pf-tpl__back" id="pfTplInvBack" type="button">← Back to investors</button>
          <div class="pf-tpl__error">${escHtml(data.error)}</div>
        `;
        document.getElementById("pfTplInvBack").onclick = () => _setInvestorPaneFocused(false);
        return;
      }
      _PF_TPL_HOLDINGS[cik] = data;
    } catch {
      detail.innerHTML = `
        <button class="copy-btn pf-tpl__back" id="pfTplInvBack" type="button">← Back to investors</button>
        <div class="pf-tpl__error">Network error fetching 13F.</div>
      `;
      document.getElementById("pfTplInvBack").onclick = () => _setInvestorPaneFocused(false);
      return;
    }
  }
  renderInvestor13F(data);
}

// #10/#14: fill the VALUS MOS column on a 13F holdings table from the shared
// valuation source (cached + shared, so the same ticker reads identically to
// the rest of the app). Coloured by sign like the hero MOS.
let _PF_MOS_RUN = 0;   // bumps per render so stale in-flight batches don't write
async function populateInvestor13FMos(holdings) {
  const tickers = [...new Set((holdings || []).filter(h => h.ticker).map(h => h.ticker.toUpperCase()))].slice(0, 30);
  if (!tickers.length) return;
  const myRun = ++_PF_MOS_RUN;

  // ticker -> { text, cls }; absent means "still computing" (keeps the "…").
  const results = {};
  const applyResults = () => {
    if (myRun !== _PF_MOS_RUN) return;   // a newer fund view took over
    document.querySelectorAll("[data-mos-cell]").forEach(cell => {
      const r = results[cell.getAttribute("data-mos-cell")];
      if (!r) return;
      cell.textContent = r.text;
      cell.classList.remove("mos-up", "mos-down", "mos-muted");
      if (r.cls) cell.classList.add(r.cls);
    });
  };

  // Fill the column in small batches run a couple at a time, rather than one
  // big request.  A single 25-ticker POST can trigger up to a dozen synchronous
  // DCF + AI computes server-side and blow past the function timeout, which
  // left every cell stuck at N/A.  Small batches stay well under the limit and
  // the column fills progressively as each returns.
  const CHUNK = 5, CONCURRENCY = 2;
  const batches = [];
  for (let i = 0; i < tickers.length; i += CHUNK) batches.push(tickers.slice(i, i + CHUNK));

  // Exponential backoff with jitter, honoring an explicit Retry-After floor.
  const backoff = (attempt, floorMs = 0) => new Promise(res => {
    const wait = Math.max(floorMs, 500 * Math.pow(2, attempt) + Math.random() * 250);
    setTimeout(res, wait);
  });

  // Fetch one batch with bounded retries.  A 429 (rate-limit), 5xx, or a
  // Vercel timeout returns a *resolved* Response — without checking resp.ok we
  // used to treat those as "no valuation" and burn every cell to a permanent
  // N/A with no recovery (the very symptom this whole change targets).  Now we
  // retry transient failures; only after retries are exhausted do we fall back
  // to N/A (so a cell never hangs on the "…" placeholder either).
  const fetchBatch = async (batch) => {
    const MAX_TRIES = 3;
    for (let attempt = 0; attempt < MAX_TRIES; attempt++) {
      if (myRun !== _PF_MOS_RUN) return null;   // a newer fund view took over
      let resp;
      try {
        resp = await fetch("/api/valuations", {
          method: "POST", credentials: "same-origin",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ tickers: batch }),
        });
      } catch (err) {
        if (attempt < MAX_TRIES - 1) { await backoff(attempt); continue; }
        throw err;
      }
      if (resp.ok) return (await resp.json().catch(() => ({}))).valuations || {};
      if ((resp.status === 429 || resp.status >= 500) && attempt < MAX_TRIES - 1) {
        const ra = Number(resp.headers.get("Retry-After"));
        await backoff(attempt, Number.isFinite(ra) && ra > 0 ? ra * 1000 : 0);
        continue;
      }
      throw new Error("http " + resp.status);   // non-retryable
    }
    throw new Error("retries exhausted");
  };

  let next = 0;
  const worker = async () => {
    while (next < batches.length) {
      if (myRun !== _PF_MOS_RUN) return;
      const batch = batches[next++];
      let vals;
      try {
        vals = await fetchBatch(batch);
        if (vals === null) return;   // cancelled mid-flight
      } catch (err) {
        console.warn("[mos] valuation batch failed:", (err && err.message) || err);
        vals = {};   // exhausted retries → N/A, never leave the cell hanging
      }
      if (myRun !== _PF_MOS_RUN) return;
      batch.forEach(tk => {
        const v = vals[tk];
        results[tk] = (!v || !v.reliable || v.mos == null)
          ? { text: "N/A", cls: "mos-muted" }
          : { text: fmtPct(v.mos), cls: v.mos > 0 ? "mos-up" : (v.mos < 0 ? "mos-down" : "") };
      });
      applyResults();
    }
  };
  await Promise.all(Array.from({ length: Math.min(CONCURRENCY, batches.length) }, worker));
}

function renderInvestor13F(data) {
  const detail = $("pfTplInvestorDetail");
  if (!detail) return;
  const inv = data.investor || {};
  const rows = (data.holdings || []).map((h, i) => {
    const tkr = h.ticker || `<span class="pf-tpl__no-ticker">N/A</span>`;
    const mosCell = h.ticker
      ? `<td class="pf-tpl__hold-mos numeric" data-mos-cell="${escHtml(h.ticker.toUpperCase())}">…</td>`
      : `<td class="pf-tpl__hold-mos numeric mos-muted">N/A</td>`;
    return `
      <tr class="pf-tpl__hold-row" ${h.ticker ? `data-hold-ticker="${escHtml(h.ticker)}"` : ""}>
        <td class="pf-tpl__hold-rank">${i + 1}</td>
        <td class="pf-tpl__hold-tkr">${tkr}</td>
        <td class="pf-tpl__hold-name">${escHtml(h.name || "")}</td>
        <td class="pf-tpl__hold-pct numeric">${(h.weight_pct ?? 0).toFixed(2)}%</td>
        ${mosCell}
      </tr>
    `;
  }).join("");
  const filed = data.filed ? `Filed ${escHtml(data.filed)}` : "";
  detail.innerHTML = `
    <button class="copy-btn pf-tpl__back" id="pfTplInvBack" type="button">← Back to investors</button>
    <div class="pf-tpl__detail-head">
      <div>
        <div class="pf-tpl__detail-name">${escHtml(inv.name || "")}, top holdings</div>
        <div class="pf-tpl__detail-meta">${escHtml(inv.manager || "")} · ${filed}</div>
      </div>
      <div class="pf-tpl__detail-actions">
        <button class="copy-btn" data-copy-top="10" type="button">Copy top 10</button>
        <button class="copy-btn" data-copy-top="25" type="button">Copy top 25</button>
      </div>
    </div>
    <div class="pf-tpl__hold-tablewrap">
      <table class="pf-tpl__hold-table">
        <thead><tr><th>#</th><th>Ticker</th><th>Company</th><th class="numeric">Weight</th><th class="numeric">VALUS MOS</th></tr></thead>
        <tbody>${rows}</tbody>
      </table>
    </div>
  `;
  populateInvestor13FMos(data.holdings || []);   // #10/#14
  const backEl = document.getElementById("pfTplInvBack");
  if (backEl) backEl.onclick = () => _setInvestorPaneFocused(false);
  detail.querySelectorAll("[data-copy-top]").forEach(btn => {
    btn.onclick = async () => {
      const n = parseInt(btn.dataset.copyTop, 10);
      const tickers = (data.holdings || [])
        .filter(h => h.ticker)
        .slice(0, n)
        .map(h => h.ticker);
      if (tickers.length === 0) {
        alert("No resolvable tickers in this filing.");
        return;
      }
      if (!_ME) {
        if (!(await requireAuthWithRedirectIntent("portfolio"))) return;
      }
      await addTickersToPortfolio(tickers, btn, btn.textContent);
    };
  });
}

/**
 * Resolve each ticker via /api/analyze (so the holding gets price/iv/mos/tier
 * just like a hand-added one) and call pfAdd. Skips already-present tickers.
 */
async function addTickersToPortfolio(tickers, btn, restoreLabel) {
  const before = pfRead().length;
  const toAdd = tickers.filter(t => !pfHas(t));
  if (toAdd.length === 0) {
    if (btn) {
      btn.textContent = "Already in portfolio ✓";
      setTimeout(() => { btn.textContent = restoreLabel; }, 1800);
    }
    return;
  }
  let i = 0;
  for (const t of toAdd) {
    i++;
    if (btn) btn.textContent = `Adding ${i}/${toAdd.length}…`;
    try {
      const r = await fetch(`/api/analyze?ticker=${encodeURIComponent(t)}`);
      const d = await r.json();
      if (d.error) continue;
      pfAdd({
        ticker: t,
        name:   d.company_name || t,
        sector: d.sector || (d.is_etf ? "ETF" : ""),
        price:  d.current_price ?? null,
        iv:     d.intrinsic_value ?? null,
        mos:    d.margin_of_safety ?? null,
        tier:   d.priced_for?.tier || (d.is_etf ? "ETF" : ""),
        grade:  d.valus_grade?.grade || null,
      });
    } catch {
      // keep going, partial success is better than aborting
    }
  }
  const added = pfRead().length - before;
  if (btn) {
    btn.textContent = added > 0 ? `Added ${added} ✓` : "No changes";
    setTimeout(() => { btn.textContent = restoreLabel; }, 1800);
  }
  // If portfolio page is visible, re-render
  if (!$("portfolioPage").classList.contains("hidden")) {
    renderPortfolioPage();
  }
}

function setupTemplatesTabs() {
  document.querySelectorAll("[data-tpl-tab]").forEach(tab => {
    tab.onclick = () => switchTemplatesTab(tab.dataset.tplTab);
  });
}

// Tier metadata for the focused glossary modal, single source of truth
const TIER_META = {
  // No `distress` entry: _priced_for_verdict never returns it — deep_discount
  // is an open-ended `mos >= 40` band, so nothing can land above it.
  deep_discount: { label: "Deeply Undervalued",  mos: "MOS +40% or more",      color: "tier-positive",
                   desc: "Significantly undervalued, strong signal if VALUS's growth assumptions hold. Worth a quality check to avoid value traps." },
  discount:      { label: "Undervalued",         mos: "MOS +15% to +40%",      color: "tier-positive",
                   desc: "Trading below fundamental value. Modest opportunity zone, model and analysts both see room above current price." },
  fair_value:    { label: "Fairly Valued",       mos: "MOS −10% to +15%",      color: "tier-info",
                   desc: "Market and VALUS aligned. The price reflects fundamentals as the model sees them, no clear edge in either direction." },
  growth:        { label: "Modestly Overvalued", mos: "MOS −10% to −25%",      color: "tier-warning",
                   desc: "Market is paying a growth premium, modestly overvalued by VALUS. Acceptable if you believe execution will deliver above-base growth." },
  excellence:    { label: "Overvalued",          mos: "MOS −25% to −50%",      color: "tier-warning",
                   desc: "Market expects flawless execution. Premium pricing requires growth, margins, and capital discipline to all work together, limited margin of error if any leg slips." },
  miracle:       { label: "Speculative",         mos: "MOS < −50% or speculative growth", color: "tier-negative",
                   desc: "Market is pricing in extraordinary outcomes that fewer than 1% of public companies achieve over a decade. Speculative, driven by momentum, not fundamentals." },
};

function setupTierGlossary() {
  const tierBtn = $("vTierBadge");
  const modal   = $("tierGlossaryModal");
  if (tierBtn && modal) {
    tierBtn.onclick = () => openTierModal();
  }
  // Expand/collapse "see all 6 tiers" (must match the .tg-row count in index.html)
  const expandBtn = $("tgExpandBtn");
  const fullList  = $("tgFullList");
  if (expandBtn && fullList) {
    expandBtn.onclick = () => {
      const expanded = expandBtn.getAttribute("aria-expanded") === "true";
      const next = !expanded;
      expandBtn.setAttribute("aria-expanded", String(next));
      fullList.classList.toggle("hidden", !next);
      expandBtn.querySelector("span").textContent =
        next ? "Hide other tiers" : "See all 6 verdict tiers";
    };
  }
}

function openTierModal() {
  if (!_LAST_DATA) return;
  const pf = _LAST_DATA.priced_for || {};
  const tier = pf.tier;
  // Fallback meta for any tier we don't recognise, modal must always open.
  const meta = TIER_META[tier] || {
    label: (pf.label || "Verdict"),
    mos: "N/A",
    color: "tier-info",
    desc:  (pf.narrative || "VALUS verdict for this stock. Detail metadata not available."),
  };
  const currentEl = $("tgCurrent");
  const fullList  = $("tgFullList");
  const expandBtn = $("tgExpandBtn");

  if (!currentEl) return;

  // Reset full list to hidden each time
  fullList.classList.add("hidden");
  if (expandBtn) {
    expandBtn.setAttribute("aria-expanded", "false");
    expandBtn.querySelector("span").textContent = "See all 6 verdict tiers";
  }

  const mos = _LAST_DATA.margin_of_safety;
  const iv  = _LAST_DATA.intrinsic_value;
  const px  = _LAST_DATA.current_price;
  const ig  = _LAST_DATA.implied_growth_pct;
  const ceil = _LAST_DATA.sector_growth_ceiling_pct;
  const ceilLbl = _LAST_DATA.sector_growth_ceiling_label;

  // Inline numbers tailored to this stock
  const numsHtml = `
    <div class="tg-current__numbers">
      <div class="tg-num">
        <span class="tg-num__label">Margin of safety</span>
        <span class="tg-num__value">${mos != null ? fmtPct(mos) : NA}</span>
      </div>
      <div class="tg-num">
        <span class="tg-num__label">Fair value</span>
        <span class="tg-num__value">${iv != null ? fmtPrice(iv) : NA}</span>
      </div>
      <div class="tg-num">
        <span class="tg-num__label">Sector ceiling</span>
        <span class="tg-num__value">${ceil != null ? `${ceil}% (${escHtml(ceilLbl || "N/A")})` : NA}</span>
      </div>
    </div>
  `;

  // Mark up the focused current-tier card with the right tier color class
  currentEl.className = `tg-current ${meta.color}`;
  currentEl.innerHTML = `
    <div class="tg-current__header">
      <span class="tg-current__dot"></span>
      <span class="tg-current__label">${escHtml(meta.label)}</span>
      <span class="tg-current__mos">${escHtml(meta.mos)}</span>
    </div>
    <div class="tg-current__desc">${escHtml(meta.desc)}</div>
    ${numsHtml}
  `;

  // Highlight the matching row in the full list
  fullList.querySelectorAll(".tg-row").forEach(row => {
    row.classList.toggle("is-current", row.dataset.tier === tier);
  });

  $("tierGlossaryModal").classList.remove("hidden");
}

function closeAllModals() {
  // If the contact dialog was open, return focus to a visible control on close.
  // Its trigger lives in the now-hidden account menu (display:none), so fall
  // back to the avatar rather than stranding focus on an invisible element.
  const contactWasOpen = !$("contactModal")?.classList.contains("hidden");
  document.querySelectorAll(".modal").forEach(m => m.classList.add("hidden"));
  if (contactWasOpen) {
    const av = $("authAvatar");
    if (av && !av.classList.contains("hidden")) { try { av.focus(); } catch {} }
  }
}

function openContactModal() {
  const m = $("contactModal");
  if (!m) return;
  m.classList.remove("hidden");
  // Move focus into the dialog (role=dialog / aria-modal).  The trigger is
  // about to be hidden along with the account menu, so don't leave focus on it.
  const f = $("contactCopyBtn") || m.querySelector(".modal__close");
  if (f) { try { f.focus(); } catch {} }
}

function setupModalDismiss() {
  // Universal close handler, works for any modal with [data-modal-close]
  document.addEventListener("click", (e) => {
    if (e.target.matches("[data-modal-close]")) {
      closeAllModals();
    }
  });
  document.addEventListener("keydown", (e) => {
    if (e.key === "Escape") closeAllModals();
  });
}

/* ════════════════════════════════════════════════════════════════════════
   Boot
   ════════════════════════════════════════════════════════════════════════ */

// ── Custom DCF, live recompute via the server's actual DCF model ─────
// Slider input is debounced into a POST to /api/dcf/recompute, which
// runs the same run_dcf_single() that produced the displayed base case.
// Replaces an in-JS simplified DCF that couldn't replicate the server's
// normalized FCF base / sector overlays, so moving any slider used to
// snap "Your IV" to a wildly different number.

function updateSliderFill(slider) {
  const min = parseFloat(slider.min);
  const max = parseFloat(slider.max);
  const val = parseFloat(slider.value);
  const pct = ((val - min) / (max - min)) * 100;
  slider.style.setProperty("--slider-pct", `${pct}%`);
}

// Token-guarded async recompute, if the user wiggles a slider faster
// than the server responds, we throw away any reply that isn't from the
// latest request so a slow earlier response can't overwrite a newer one.
async function _cdServerRecompute(basis, override, price, token, applyResult) {
  try {
    const r = await fetch("/api/dcf/recompute", {
      method: "POST",
      credentials: "same-origin",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ basis, override, price }),
    });
    const data = await r.json().catch(() => ({}));
    applyResult(token, r.ok ? data : { error: data.error || "recompute_failed" });
  } catch (e) {
    applyResult(token, { error: "network" });
  }
}

function setupCustomDCFSliders() {
  const ids = ["cdS1", "cdS2", "cdWacc", "cdTg"];
  const sliders = ids.map($).filter(Boolean);
  if (sliders.length !== 4) return;

  // "Discount rate" is this slider's label; WACC is what the model calls the
  // same number, and that entry's copy opens "the blended discount rate VALUS
  // uses", so it reads correctly against either name.
  wireTipIcons([
    ["tipCdS1",   "Stage 1 growth"],
    ["tipCdS2",   "Stage 2 growth"],
    ["tipCdWacc", "WACC"],
    ["tipCdTg",   "Terminal growth"],
  ]);

  // While true, the sliders haven't been moved since the last reset.
  // Pristine state mirrors VALUS's headline IV exactly (with the
  // assumptions VALUS actually used pre-filled on the sliders).  When
  // the user moves a slider, applyResult() scales the pure-DCF recompute
  // by (valus_iv / base_iv) so movements perturb that headline anchor
  // proportionally instead of jumping to a different baseline.
  let pristine = true;
  let reqToken = 0;            // increments per slider tick
  let debounceTimer = null;

  const reset = () => {
    if (!_LAST_DATA) return;
    const d = _LAST_DATA;
    const basis = d.dcf_recompute_basis || null;
    const base = (d.scenarios && d.scenarios.base) || {};
    // Prefer the basis values (raw decimals stored as percent) so reset
    // lands on the same assumptions the recompute endpoint will use.
    $("cdS1").value   = basis?.base_s1   ?? base.s1   ?? d.stage1_growth   ?? 10;
    $("cdS2").value   = basis?.base_s2   ?? d.stage2_growth   ?? 6;
    $("cdWacc").value = basis?.base_wacc ?? base.wacc ?? d.wacc            ?? 9;
    $("cdTg").value   = basis?.base_tg   ?? d.terminal_growth ?? 2.5;
    sliders.forEach(updateSliderFill);
    pristine = true;
    reqToken += 1;             // invalidate any in-flight server reply
    update();
  };

  const applyResult = (token, data) => {
    if (token !== reqToken) return;          // stale response, discard
    const yourEl  = $("cdYourIV");
    const deltaEl = $("cdYourDelta");
    if (!yourEl || !deltaEl) return;
    if (data.error || data.iv == null || !isFinite(data.iv) || data.iv <= 0) {
      yourEl.textContent = "N/A";
      deltaEl.textContent = data.error === "network" ? "Offline" : "";
      deltaEl.classList.remove("positive", "negative");
      return;
    }
    // Scale the pure-DCF result so its baseline matches VALUS's headline
    // fair value.  The headline includes scenario weighting, sector
    // overlays, and the consensus anchor, none of which the pure-DCF
    // recompute can replicate.  Without this scale, the very first
    // slider tick would jump from VALUS's displayed IV to a different
    // pure-DCF number, which is exactly the discontinuity users
    // complained about.  With the scale: at base assumptions the
    // displayed value equals VALUS, and any slider movement perturbs
    // that anchor proportionally.
    const d       = _LAST_DATA || {};
    const valusIv = d.intrinsic_value;
    const baseIv  = d.dcf_recompute_basis?.base_iv;
    const scale   = (valusIv && baseIv && baseIv > 0) ? (valusIv / baseIv) : 1;
    const scaledIv = data.iv * scale;
    yourEl.textContent = fmtPrice(scaledIv);
    // Recompute MOS against the scaled IV, the server-returned `data.mos`
    // is based on the raw pure-DCF iv, so it'd skew the delta.
    if (d.current_price && d.current_price > 0) {
      const mos = (scaledIv - d.current_price) / d.current_price * 100;
      deltaEl.textContent = `${fmtPct(mos)} vs current price`;
      deltaEl.classList.toggle("positive", mos > 0);
      deltaEl.classList.toggle("negative", mos < 0);
    } else {
      deltaEl.textContent = "";
      deltaEl.classList.remove("positive", "negative");
    }
  };

  const update = () => {
    if (!_LAST_DATA) return;
    const d = _LAST_DATA;
    const s1   = parseFloat($("cdS1").value);
    const s2   = parseFloat($("cdS2").value);
    const wacc = parseFloat($("cdWacc").value);
    const tg   = parseFloat($("cdTg").value);

    $("cdS1Val").textContent   = `${fmt(s1, 1)}%`;
    $("cdS2Val").textContent   = `${fmt(s2, 1)}%`;
    $("cdWaccVal").textContent = `${fmt(wacc, 1)}%`;
    $("cdTgVal").textContent   = `${fmt(tg, 1)}%`;

    const valusIv = d.intrinsic_value;
    $("cdValusIV").textContent = valusIv != null ? fmtPrice(valusIv) : "N/A";

    const basis = d.dcf_recompute_basis;
    const yourEl  = $("cdYourIV");
    const deltaEl = $("cdYourDelta");

    // No DCF basis means this ticker uses a non-DCF model (banking, biotech,
    // FCF-negative), the slider can't produce a comparable number.
    if (!basis) {
      yourEl.textContent = "N/A";
      deltaEl.textContent = "DCF not available for this ticker";
      deltaEl.classList.remove("positive", "negative");
      return;
    }

    // Pristine: mirror VALUS's headline fair value exactly, same number,
    // same MOS, so the user sees "I'm starting from what VALUS thinks,
    // with the assumptions VALUS used" before they touch anything.  Any
    // slider tick triggers a server recompute that scales relative to
    // this anchor (see applyResult), so first movement is smooth, not
    // a jump.  No network hop in pristine state.
    if (pristine) {
      reqToken += 1;
      const iv = valusIv;
      if (iv != null && isFinite(iv) && iv > 0) {
        yourEl.textContent = fmtPrice(iv);
        const mos = d.margin_of_safety;
        if (mos != null && isFinite(mos)) {
          deltaEl.textContent = `${fmtPct(mos)} vs current price`;
          deltaEl.classList.toggle("positive", mos > 0);
          deltaEl.classList.toggle("negative", mos < 0);
        } else if (d.current_price && d.current_price > 0) {
          const m = (iv - d.current_price) / d.current_price * 100;
          deltaEl.textContent = `${fmtPct(m)} vs current price`;
          deltaEl.classList.toggle("positive", m > 0);
          deltaEl.classList.toggle("negative", m < 0);
        } else {
          deltaEl.textContent = "";
        }
      } else {
        yourEl.textContent = "N/A";
        deltaEl.textContent = "";
      }
      return;
    }

    // Slider moved, debounce ~120ms so dragging doesn't fire a request
    // per pointer event, then hit the server.  Token guards against
    // out-of-order replies.
    reqToken += 1;
    const token = reqToken;
    yourEl.textContent = "…";
    deltaEl.textContent = "";
    deltaEl.classList.remove("positive", "negative");
    clearTimeout(debounceTimer);
    debounceTimer = setTimeout(() => {
      _cdServerRecompute(
        basis,
        { s1, s2, wacc, tg },
        d.current_price,
        token,
        applyResult,
      );
    }, 120);
  };

  sliders.forEach(s => {
    s.oninput = () => { pristine = false; updateSliderFill(s); update(); };
  });
  const resetBtn = $("cdResetBtn");
  if (resetBtn) resetBtn.onclick = reset;

  window._cdReset = reset;
}

// ── Comparables-based profitability card ──────────────────────────────
function renderComparablesCard(d) {
  const card = $("comparablesCard");
  if (!card) return;
  const cmp = d.comparables_model;
  if (!cmp || !cmp.used) {
    card.classList.add("hidden");
    return;
  }
  card.classList.remove("hidden");

  $("cmpProb").textContent = cmp.p_attain != null ? `P=${fmt(cmp.p_attain, 0)}%` : "N/A";
  $("cmpReason").textContent = cmp.reason || "";

  $("cmpAge").textContent       = cmp.age_years != null ? `${fmt(cmp.age_years, 1)} yr` : "N/A";
  $("cmpCurMargin").textContent = cmp.current_margin != null ? `${fmt(cmp.current_margin, 1)}%` : "N/A";
  $("cmpPeerAvg").textContent   = cmp.peer_avg_margin != null ? `${fmt(cmp.peer_avg_margin, 1)}%` : "N/A";
  $("cmpPAttain").textContent   = cmp.p_attain != null ? `${fmt(cmp.p_attain, 0)}%` : "N/A";

  const peers = cmp.peer_margins || {};
  $("cmpPeers").innerHTML = Object.keys(peers).length === 0
    ? `<span style="color:var(--ink-muted);font-size:12px;">no peer data</span>`
    : Object.entries(peers).map(([t, m]) => `
        <span class="cmp-peer">
          <span class="cmp-peer__ticker">${escHtml(t)}</span>
          <span class="cmp-peer__margin">${fmt(m, 1)}%</span>
        </span>`).join("");

  $("cmpFcfNow").textContent      = cmp.current_base_fcf != null ? fmtBig(cmp.current_base_fcf) : "N/A";
  $("cmpFcfPeer").textContent     = cmp.peer_implied_fcf != null ? fmtBig(cmp.peer_implied_fcf) : "N/A";
  $("cmpFcfWeighted").textContent = cmp.weighted_base_fcf != null ? fmtBig(cmp.weighted_base_fcf) : "N/A";
}

// ── Low confidence explainer ───────────────────────────────────────────
function setupLowConfExplainer() {
  // Delegated click, the chip is rendered dynamically inside the MOS pill
  document.addEventListener("click", (e) => {
    if (e.target.closest(".mos-confidence-chip")) {
      $("lowConfModal").classList.remove("hidden");
    }
  });
}

// ── Auth state machine ─────────────────────────────────────────────────
// _ME holds the OAuth-derived identity ({sub, name, picture, email})
// or null when signed out.  _AUTH_CONFIGURED is false when the deploy
// has no GOOGLE_CLIENT_ID, in that case the sign-in flow is disabled
// gracefully (modal explains, no broken redirect).
const VALUS_USER_KEY = "valus.user.v1";   // legacy soft-token, kept for claim flow
let _ME = null;
let _AUTH_CONFIGURED = false;
let _STRIPE_CONFIGURED = false;
let _IS_PLUS = false;          // VALUS+ subscriber flag, refreshed from /api/me
let _UNLIMITED_ACCESS = false; // redeemed team access code (stakeholder)
let _PLUS_RENEWS_AT = null;    // unix-seconds when current period ends (if plus)
// True only when the deployment has a working KV/Redis connection, i.e.
// portfolio writes actually persist across cold starts AND across devices
// for the same Google account.  When false, signing in elsewhere won't
// surface this device's portfolios.  Treated defensively by pfPullFromServer
// (won't overwrite local with an empty server response) and by the
// portfolio page (shows a one-time banner so the deploy owner notices).
let _STORAGE_DURABLE = true;   // optimistic default, refreshMe overrides
let _PENDING_INTENT = null;   // string set when an action prompted sign-in;
                              // re-fired on auth_ok=1 redirect.

// Convenience: is the user a guest, free signed-in, or VALUS+?
function userTier() {
  if (_IS_PLUS) return "plus";
  if (_ME) return "free";
  return "guest";
}

function getValusUser() {
  try {
    const raw = localStorage.getItem(VALUS_USER_KEY);
    if (raw) return JSON.parse(raw);
  } catch {}
  return null;
}
function ensureValusUser(name) {
  let u = getValusUser();
  if (!u) {
    const tok = "u_" + Array.from(crypto.getRandomValues(new Uint8Array(12)))
      .map(b => b.toString(16).padStart(2, "0")).join("");
    u = { token: tok, name: name || "" };
  }
  if (name) u.name = name;
  localStorage.setItem(VALUS_USER_KEY, JSON.stringify(u));
  return u;
}

async function refreshMe() {
  try {
    const r = await fetch("/api/me", { credentials: "same-origin" });
    const data = await r.json();
    _ME = data.user || null;
    _AUTH_CONFIGURED = !!data.auth_configured;
    _STRIPE_CONFIGURED = !!data.stripe_configured;
    // Treat a redeemed team access code as full access for UI gating, so
    // stakeholders see everything unlocked instead of upgrade prompts.
    _IS_PLUS = !!(data.is_plus || data.unlimited_access);
    _UNLIMITED_ACCESS = !!data.unlimited_access;
    _PLUS_RENEWS_AT = data.plus_renews_at || null;
    // Server-side default is true; treat a missing field as durable so
    // older clients/responses don't trigger the warning erroneously.
    _STORAGE_DURABLE = data.storage_durable !== false;
  } catch {
    _ME = null;
    _AUTH_CONFIGURED = false;
    _STRIPE_CONFIGURED = false;
    _IS_PLUS = false;
    _UNLIMITED_ACCESS = false;
    _PLUS_RENEWS_AT = null;
    _STORAGE_DURABLE = true;
  }
  updateAuthControl();
  // Show/hide the portfolio switcher to match the current auth state.
  // (pfPullFromServer below will also refresh it once the server data
  // arrives, this call covers the visibility flip ahead of that.)
  pfUpdateSwitcher();
  // Pick up storage_durable change, banner appears immediately if needed
  // even when the portfolio page is already open.
  syncStorageWarnVisibility();
  // First-time sign-in: claim any legacy soft-token entries
  if (_ME && !sessionStorage.getItem("valus.claimed")) {
    const legacy = getValusUser();
    if (legacy?.token) {
      try {
        await fetch("/api/leaderboard/claim", {
          method: "POST",
          credentials: "same-origin",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ user_token: legacy.token }),
        });
      } catch {}
    }
    sessionStorage.setItem("valus.claimed", "1");
  }
  // When signed in, sync the saved portfolio so it follows the user
  // across devices/browsers.
  if (_ME) { pfPullFromServer(); wlPullFromServer(); }
  // Refresh the home-page chip rows now that we know the user's tier.
  loadRecentTickers();
  loadWatchlistMovers();
}

function updateAuthControl() {
  const signInBtn = $("signInBtn");
  const avatar    = $("authAvatar");
  const avatarImg = $("authAvatarImg");
  const avatarTxt = $("authAvatarName");
  const plusBadge = $("authPlusBadge");
  const menu      = $("authMenu");
  const email     = $("authMenuEmail");
  const tier      = $("authMenuTier");
  const premLabel = $("authPremiumLabel");
  const premHint  = $("authPremiumHint");
  // Standalone access badge, shows for code-holders (even when signed out)
  // and VALUS+ subscribers. "Team" = redeemed access code, "VALUS+" = paid.
  const accessBadge = $("accessBadge");
  if (accessBadge) {
    if (_UNLIMITED_ACCESS || _IS_PLUS) {
      accessBadge.textContent = _UNLIMITED_ACCESS ? "Team" : "VALUS+";
      accessBadge.classList.remove("hidden");
    } else {
      accessBadge.classList.add("hidden");
    }
  }
  if (!signInBtn || !avatar) return;
  if (_ME) {
    signInBtn.classList.add("hidden");
    avatar.classList.remove("hidden");
    if (_ME.picture) {
      avatarImg.src = _ME.picture;
      avatarImg.style.display = "";
    } else {
      avatarImg.style.display = "none";
    }
    avatarTxt.textContent = _ME.name || "Account";
    if (email) email.textContent = _ME.email || "";
    // VALUS+ visual treatment: gold border, badge in avatar, tier line in menu.
    if (_IS_PLUS) {
      avatar.classList.add("auth-avatar--plus");
      if (plusBadge) plusBadge.classList.remove("hidden");
      if (tier) {
        const renews = _PLUS_RENEWS_AT
          ? new Date(_PLUS_RENEWS_AT * 1000).toLocaleDateString(undefined, {
              year: "numeric", month: "short", day: "numeric"
            })
          : null;
        tier.innerHTML = renews
          ? `<span class="valus-plus-badge">VALUS+</span><span class="auth-menu__tier-detail">Renews ${renews}</span>`
          : `<span class="valus-plus-badge">VALUS+</span><span class="auth-menu__tier-detail">Active</span>`;
        tier.classList.remove("hidden");
      }
      if (premLabel) premLabel.textContent = "Manage subscription";
      if (premHint)  premHint.textContent  = "Active";
    } else {
      avatar.classList.remove("auth-avatar--plus");
      if (plusBadge) plusBadge.classList.add("hidden");
      if (tier) tier.classList.add("hidden");
      if (premLabel) premLabel.textContent = "VALUS+, Unlimited for $2/month";
      if (premHint)  premHint.textContent  = "";
    }
  } else {
    signInBtn.classList.remove("hidden");
    avatar.classList.add("hidden");
    avatar.classList.remove("auth-avatar--plus");
    if (plusBadge) plusBadge.classList.add("hidden");
    if (menu) menu.classList.add("hidden");
  }
}

// ── Stripe Checkout / VALUS+ upgrade flow ──────────────────────────────
function showPlusModal() {
  const m = $("plusModal");
  if (!m) return;
  const btn   = $("plusCheckoutBtn");
  const notCfg = $("plusNotConfigured");
  // If checkout isn't configured on this deploy, disable the CTA and
  // show the developer-facing hint (mirrors how showSignInModal handles
  // missing OAuth config).
  if (_STRIPE_CONFIGURED) {
    if (notCfg) notCfg.classList.add("hidden");
    if (btn) { btn.disabled = false; btn.style.opacity = "1"; }
  } else {
    if (notCfg) notCfg.classList.remove("hidden");
    if (btn) { btn.disabled = true; btn.style.opacity = "0.4"; }
  }
  m.classList.remove("hidden");
}

function startCheckout() {
  // If not signed in, bounce through OAuth first.  /subscribe enforces
  // sign-in server-side; this is just nicer UX for the typical path.
  if (!_ME) {
    sessionStorage.setItem("valus.pending_intent", "subscribe");
    const next = encodeURIComponent("/subscribe");
    window.location.href = `/auth/login?next=${next}`;
    return;
  }
  if (!_STRIPE_CONFIGURED) {
    showPlusModal();
    return;
  }
  // Already plus: open manage-subscription path instead.
  if (_IS_PLUS) {
    showManageSubscription();
    return;
  }
  window.location.href = "/subscribe";
}

async function showManageSubscription() {
  // Lightweight: tell the user their renewal date and offer to cancel
  // at period end. A full Stripe Customer Portal would be nicer, but
  // requires an extra Stripe endpoint config, phase this in later.
  const renews = _PLUS_RENEWS_AT
    ? new Date(_PLUS_RENEWS_AT * 1000).toLocaleDateString(undefined, {
        year: "numeric", month: "short", day: "numeric"
      })
    : "the end of the current billing period";
  const ok = window.confirm(
    `You're on VALUS+. Your subscription renews on ${renews}.\n\n` +
    `Cancel at period end? You'll keep access until ${renews}.`
  );
  if (!ok) return;
  try {
    const r = await fetch("/api/subscription/cancel", {
      method: "POST", credentials: "same-origin"
    });
    const j = await r.json();
    if (r.ok && j.ok) {
      alert(`Cancelled. You'll keep VALUS+ access until ${renews}.`);
      refreshMe();
    } else {
      alert(`Could not cancel: ${j.error || "unknown error"}`);
    }
  } catch (e) {
    alert("Network error while cancelling. Try again.");
  }
}

// Surface the Stripe redirect outcome as a non-intrusive toast on landing.
function handleStripeRedirect() {
  const url = new URL(window.location.href);
  const subbed = url.searchParams.get("subscribed");
  const stripeErr = url.searchParams.get("stripe_error");
  if (!subbed && !stripeErr) return;
  url.searchParams.delete("subscribed");
  url.searchParams.delete("stripe_error");
  window.history.replaceState({}, "", url);

  if (subbed === "1") {
    // Stripe webhooks are usually delivered within a few seconds, but
    // poll /api/me for up to ~12s so the badge appears reliably.
    let attempts = 0;
    const poll = async () => {
      attempts++;
      await refreshMe();
      if (_IS_PLUS) {
        showToast("Welcome to VALUS+, unlimited searches unlocked.", "success");
        return;
      }
      if (attempts < 6) setTimeout(poll, 2000);
      else showToast("Payment received, refresh in a moment if VALUS+ doesn't appear.", "info");
    };
    poll();
  } else if (subbed === "0") {
    showToast("Checkout cancelled, you can upgrade anytime.", "info");
  } else if (stripeErr) {
    showToast(`Checkout error: ${stripeErr.replace(/_/g, " ")}.`, "error");
  }
}

function showToast(msg, kind) {
  let toast = document.getElementById("valusToast");
  if (!toast) {
    toast = document.createElement("div");
    toast.id = "valusToast";
    toast.className = "valus-toast";
    document.body.appendChild(toast);
  }
  toast.textContent = msg;
  toast.dataset.kind = kind || "info";
  toast.classList.add("show");
  clearTimeout(toast._hide);
  toast._hide = setTimeout(() => toast.classList.remove("show"), 5000);
}

// Gate a protected action on auth.  If signed in, returns true; else
// opens the sign-in modal with an intent-specific explainer and stores
// the intent so it can fire after the OAuth roundtrip.
async function requireAuth(intent) {
  if (_ME) return true;
  _PENDING_INTENT = intent;
  showSignInModal(intent);
  return false;
}

const INTENT_COPY = {
  portfolio: "Sign in to track your portfolio across devices. Free account also unlocks unlimited searches and watchlist sync.",
  watchlist: "Sign in to sync your watchlist across devices. Free account also unlocks unlimited searches and portfolio tracking.",
  publish:   "Sign in to publish your portfolio to the public leaderboard.",
  default:   "Sign in for unlimited searches, portfolio tracking, and watchlist sync.",
};

function showSignInModal(intent) {
  const modal = $("signInModal");
  if (!modal) return;
  $("signInIntent").textContent = INTENT_COPY[intent] || INTENT_COPY.default;
  // If OAuth isn't configured on this deploy, dim the Google button and
  // surface a clear explainer instead of a confusing redirect.
  const notConfigured = $("signInNotConfigured");
  const googleBtn = $("googleSignInBtn");
  if (_AUTH_CONFIGURED) {
    notConfigured.classList.add("hidden");
    googleBtn.disabled = false;
    googleBtn.style.opacity = "1";
  } else {
    notConfigured.classList.remove("hidden");
    googleBtn.disabled = true;
    googleBtn.style.opacity = "0.4";
  }
  modal.classList.remove("hidden");
}

// ── User settings (accessibility + theme) ──────────────────────────────────
// Persisted to localStorage, applied to <html> via data attributes that map
// to CSS custom properties + utility classes.  No backend dependency.
const SETTINGS_KEY = "valus.settings.v1";
const ACCENT_PALETTE = {
  mint:   { accent: "#5eead4", soft: "rgba(94,234,212,0.12)",  glow: "rgba(94,234,212,0.25)",  strong: "rgba(94,234,212,0.55)" },
  blue:   { accent: "#60a5fa", soft: "rgba(96,165,250,0.12)",  glow: "rgba(96,165,250,0.25)",  strong: "rgba(96,165,250,0.55)" },
  purple: { accent: "#a78bfa", soft: "rgba(167,139,250,0.12)", glow: "rgba(167,139,250,0.25)", strong: "rgba(167,139,250,0.55)" },
  amber:  { accent: "#fbbf24", soft: "rgba(251,191,36,0.12)",  glow: "rgba(251,191,36,0.25)",  strong: "rgba(251,191,36,0.55)" },
  rose:   { accent: "#fb7185", soft: "rgba(251,113,133,0.12)", glow: "rgba(251,113,133,0.25)", strong: "rgba(251,113,133,0.55)" },
};
const SETTINGS_DEFAULTS = {
  accent: "mint", textsize: "medium", lang: "en",
  contrast: false, motion: false,
  dyslexia: false, underline: false, touch: false, focusRing: false,
};

/* ════════════════════════════════════════════════════════════════════════
   Internationalisation (i18n) — Phase 1
   ────────────────────────────────────────────────────────────────────────
   English is the in-DOM source of truth; the es/zh dictionaries below
   override the persistent UI chrome (header, account menu, settings,
   portfolio action bar, modal titles, footer).  Translation is keyed by a
   stable string set as data-i18n="key" on an element (textContent) or
   data-i18n-ph="key" (placeholder).  Live AI-generated verdict/notes text is
   intentionally NOT translated here (that needs per-request model calls and
   is the costly part deferred to a later phase). ──────────────────────── */
const I18N = {
  es: {
    "nav.signin": "Iniciar sesión",
    "nav.watchlist": "Lista de seguimiento",
    "menu.settings": "Ajustes",
    "menu.about": "Acerca de VALUS",
    "menu.privacy": "Política de privacidad",
    "menu.terms": "Términos del servicio",
    "menu.contact": "Contacto y soporte",
    "menu.code": "Introducir código de acceso",
    "contact.title": "Contacto y soporte",
    "contact.intro": "¿Preguntas, comentarios o un problema con VALUS? Escribe a nuestro equipo: leemos todos los mensajes y respondemos lo antes posible.",
    "contact.copy": "Copiar correo",
    "contact.copied": "¡Copiado!",
    "contact.openMail": "Abrir en la app de correo",
    "menu.signout": "Cerrar sesión",
    "menu.deleteAccount": "Eliminar cuenta",
    "switcher.new": "Nueva cartera…",
    "switcher.rename": "Renombrar actual…",
    "switcher.delete": "Eliminar actual…",
    "pill.disclaimer": "No es asesoramiento financiero",
    "pf.tagline": "Seguimiento DCF en tiempo real de tu lista.",
    "pf.investorHub": "Centro de inversores",
    "pf.publish": "Publicar",
    "pf.share": "Compartir",
    "pf.refresh": "Actualizar",
    "pf.exportCsv": "Exportar CSV",
    "pf.leaderboard": "Clasificación",
    "pf.addFirst": "Añade acciones primero",
    "pf.linkCopied": "Enlace copiado",
    "set.title": "Ajustes",
    "set.accent": "Color de acento",
    "set.textsize": "Tamaño del texto",
    "set.small": "Pequeño",
    "set.medium": "Mediano",
    "set.large": "Grande",
    "set.language": "Idioma",
    "set.contrast": "Alto contraste",
    "set.contrast.hint": "Aumenta el contraste de texto y bordes para mejor lectura.",
    "set.motion": "Reducir movimiento",
    "set.motion.hint": "Desactiva las animaciones por sensibilidad vestibular.",
    "set.dyslexia": "Fuente para dislexia",
    "set.dyslexia.hint": "Mayor espaciado entre letras y tipografía legible.",
    "set.underline": "Subrayar siempre los enlaces",
    "set.underline.hint": "No depender solo del color para marcar enlaces.",
    "set.touch": "Áreas táctiles más grandes",
    "set.touch.hint": "Botones mínimos de 44×44px (WCAG 2.2).",
    "set.focus": "Anillos de enfoque visibles",
    "set.focus.hint": "Contorno más grueso al navegar con teclado.",
    "set.reset": "Restablecer valores",
    "set.done": "Listo",
    "modal.compare": "Comparar lado a lado",
    "modal.grades": "Cómo funcionan las calificaciones VALUS",
    "modal.signin": "Iniciar sesión en VALUS",
    "modal.investorHub": "Centro de inversores",
    "modal.whyVerdict": "¿Por qué este veredicto?",
    "res.currentPrice": "Precio actual",
    "res.mos": "Margen de seguridad",
    "res.fairValue": "Valor justo",
    "vg.sanity": "Comprobación frente a Wall Street",
    "vg.flip": "Qué cambiaría este veredicto",
    "tab.investors": "Inversores",
    "tab.strategies": "Estrategias",
    "common.maybeLater": "Quizás más tarde",
    "common.addPortfolio": "Añadir a la cartera",
    "nav.back": "Volver a la investigación",
    "nav.backSearch": "Volver a la búsqueda",
    "nav.backStocks": "Volver a las acciones",
    "onb.title": "¿Primera vez aquí? Léelo en 20 segundos.",
    "onb.text": "VALUS estima el <strong>valor justo</strong> de cada acción con un modelo de <strong>flujo de caja descontado (DCF)</strong> a 10 años, proyectando los flujos futuros al presente y dividiéndolos entre el número de acciones. Compáralo con el precio de mercado y obtienes un <strong>margen de seguridad</strong> (MOS). Cuanto mayor sea el descuento, mejor será la <strong>calificación A-F</strong>.",
    "onb.gotit": "Entendido",
    "hero.title": "¿Cuánto vale realmente esta&nbsp;acción?",
    "hero.subtitle": "Escribe un ticker. VALUS estima un rango de valor justo a partir del flujo de caja de la empresa, lo compara con el precio de hoy y muestra cada supuesto que hay detrás.",
    "home.compare": "Comparar dos o tres acciones",
    "spec.name": "Empresa de ejemplo",
    "spec.tag": "Cómo leer un resultado",
    "spec.read": "<strong>El cristal es lo que parece valer el negocio. La línea es el precio.</strong> Aquí el precio ha caído por debajo de todo nuestro rango estimado.",
    "tp.price": "Precio",
    "tp.est": "Estimación",
    "tp.above": "Nuestra estimación está un {n}% por encima del precio",
    "home.topPicks": "Mejores selecciones",
    "home.topPicksSub": "VALUS cree que estas son las más infravaloradas ahora mismo",
    "home.trending": "Tendencia de hoy",
    "search.ph": "Ticker o empresa, como AAPL",
    "search.analyze": "Analizar",
    "sort.ticker": "Ticker",
    "sort.mos": "MOS",
    "sort.added": "Añadidas recientemente",
    "pf.emptyTitle": "Aún no tienes acciones en tu cartera",
    "pf.emptySub": "Busca cualquier ticker y pulsa \"Añadir a la cartera\" para empezar a seguirlo.",
    "pf.startAdding": "Empieza a añadir acciones",
    "wl.emptyTitle": "Aún no tienes acciones en tu lista de seguimiento",
    "wl.emptySub": "Busca cualquier ticker y pulsa \"Añadir a la lista\" para empezar a seguirlo.",
    "compare.detail": "Elige 2 o 3 acciones. Ejecutaremos VALUS en cada una y mostraremos las diferencias en precio, valor justo, capitalización, objetivo de analistas, calidad, foso y momento. Lo mejor de cada fila se resalta.",
    "compare.run": "Comparar",
    "compare.loading": "Ejecutando VALUS en ambas…",
    "compare.phA": "Ticker 1, p. ej. AAPL",
    "compare.phB": "Ticker 2, p. ej. MSFT",
    "compare.phC": "Ticker 3 (opcional)",
    "grade.intro": "Cada acción recibe una sola letra A-F que compara su <strong>precio de mercado actual</strong> con el <strong>valor justo de VALUS</strong>. El porcentaje junto a la letra es el <em>margen de seguridad</em>: cuánto por debajo (positivo) o por encima (negativo) del valor justo cotiza la acción.",
    "grade.fineprint": "La letra se deriva únicamente del modelo DCF y del precio actual. <strong>No</strong> es una señal de compra/venta; lee el veredicto completo y la metodología subyacente antes de actuar. <a href=\"/methodology\" style=\"color: var(--accent);\">Lee la metodología →</a>",
    "plus.intro": "Desbloquea el kit institucional por <strong>$2 / mes</strong>.",
    "plus.perk1": "<strong>Búsquedas ilimitadas.</strong> Sin límite diario en ningún ticker.",
    "plus.perk2": "<strong>Análisis de escenarios</strong>: valor justo ponderado bajista / base / alcista.",
    "plus.perk3": "<strong>Operaciones de insiders</strong>: informes Form 4 para cada ticker.",
    "plus.perk4": "<strong>Historial de valoración de 5 años</strong>: repaso del VI del modelo vs precio de mercado.",
    "plus.perk5": "<strong>Publicar en la clasificación</strong>: presume de tus selecciones infravaloradas.",
    "plus.perk6": "<strong>Actualización prioritaria de datos</strong>: cachés más frescas en cada análisis.",
    "plus.cta": "VALUS+, Ilimitado por $2/mes",
    "plus.fineprint": "Pago seguro vía Stripe. Cancela cuando quieras; tu acceso continúa hasta el final del período de facturación actual.",
    "signin.detail": "VALUS es gratis sin necesidad de cuenta: busca cualquier acción, mueve los controles del DCF y explora la clasificación, todo sin iniciar sesión. Inicia sesión solo cuando quieras guardar una cartera entre dispositivos o publicar en la clasificación pública.",
    "signin.google": "Continuar con Google",
    "etf.52wHigh": "Máx. 52 sem.",
    "etf.52wLow": "Mín. 52 sem.",
    "etf.ytd": "Rentab. YTD",
    "etf.expense": "Ratio de gastos",
    "btc.tagline": "El mayor activo de la historia de la humanidad.<br/><span>Indestructible. Inevitable. Inviolable.</span>",
    "lb.title": "Clasificación",
    "lb.emptyTitle": "Nadie ha enviado todavía",
    "lb.emptySub": "Sé el primero: crea una cartera y pulsa \"Enviar a la clasificación\".",
    "insight.confidence": "Confianza en esta estimación",
    "insight.implied": "Crecimiento implícito",
    "insight.range": "Rango de 52 semanas",
    "footer.desc": "Herramienta educativa de investigación · Datos vía Yahoo Finance · No es asesoramiento financiero",
    "footer.howItWorks": "Cómo funciona",
    "footer.methodology": "Metodología",
    "footer.terms": "Términos",
    "footer.privacy": "Privacidad",
    "footer.contact": "Contacto",
    "common.back": "Volver",
    "lb.subtitle": "Mira quién ha encontrado las mejores oportunidades de valor. Ordenado por margen de seguridad.",
    "lb.sortLabel": "Ordenar:",
    "lb.avgMos": "MOS medio",
    "lb.recent": "Más recientes",
    "lb.size": "Más posiciones",
    "lb.loading": "Cargando clasificación…",
    "btc.spot": "Contado · BTC/USD",
    "btc.mcap": "Capitalización",
  },
  zh: {
    "nav.signin": "登录",
    "nav.watchlist": "关注列表",
    "menu.settings": "设置",
    "menu.about": "关于 VALUS",
    "menu.privacy": "隐私政策",
    "menu.terms": "服务条款",
    "menu.contact": "联系与支持",
    "menu.code": "输入访问码",
    "contact.title": "联系与支持",
    "contact.intro": "对 VALUS 有疑问、反馈或遇到问题？给我们团队发邮件，我们会阅读每一条消息并尽快回复。",
    "contact.copy": "复制邮箱",
    "contact.copied": "已复制！",
    "contact.openMail": "在邮件应用中打开",
    "menu.signout": "退出登录",
    "menu.deleteAccount": "删除账户",
    "switcher.new": "新建组合…",
    "switcher.rename": "重命名当前…",
    "switcher.delete": "删除当前…",
    "pill.disclaimer": "非投资建议",
    "pf.tagline": "对你的关注列表进行实时 DCF 跟踪。",
    "pf.investorHub": "投资者中心",
    "pf.publish": "发布",
    "pf.share": "分享",
    "pf.refresh": "刷新",
    "pf.exportCsv": "导出 CSV",
    "pf.leaderboard": "排行榜",
    "pf.addFirst": "请先添加股票",
    "pf.linkCopied": "链接已复制",
    "set.title": "设置",
    "set.accent": "强调色",
    "set.textsize": "文字大小",
    "set.small": "小",
    "set.medium": "中",
    "set.large": "大",
    "set.language": "语言",
    "set.contrast": "高对比度",
    "set.contrast.hint": "增强文字和边框对比度以便阅读。",
    "set.motion": "减少动态效果",
    "set.motion.hint": "为前庭敏感者关闭动画。",
    "set.dyslexia": "易读字体（适合阅读障碍）",
    "set.dyslexia.hint": "更宽的字距与高可读性字体。",
    "set.underline": "始终为链接加下划线",
    "set.underline.hint": "不仅依赖颜色来标识链接。",
    "set.touch": "更大的触控区域",
    "set.touch.hint": "按钮最小 44×44 像素（WCAG 2.2）。",
    "set.focus": "明显的焦点框",
    "set.focus.hint": "使用键盘导航时显示更粗的轮廓。",
    "set.reset": "恢复默认",
    "set.done": "完成",
    "modal.compare": "并排比较",
    "modal.grades": "VALUS 评级如何运作",
    "modal.signin": "登录 VALUS",
    "modal.investorHub": "投资者中心",
    "modal.whyVerdict": "为何是此评级？",
    "res.currentPrice": "当前价格",
    "res.mos": "安全边际",
    "res.fairValue": "合理价值",
    "vg.sanity": "对比华尔街的合理性检查",
    "vg.flip": "什么会改变此评级",
    "tab.investors": "投资者",
    "tab.strategies": "策略",
    "common.maybeLater": "以后再说",
    "common.addPortfolio": "加入组合",
    "nav.back": "返回研究",
    "nav.backSearch": "返回搜索",
    "nav.backStocks": "返回股票",
    "onb.title": "第一次来？20 秒读懂。",
    "onb.text": "VALUS 用 10 年期<strong>现金流折现（DCF）</strong>模型估算每只股票的<strong>合理价值</strong>，把未来现金折算到今天再除以股本。将其与市场价格比较，就得到<strong>安全边际</strong>（MOS）。折价越大，<strong>A-F 评级</strong>越高。",
    "onb.gotit": "知道了",
    "hero.title": "这只股票到&#8288;底值多少钱？",
    "hero.subtitle": "输入股票代码。VALUS 会根据公司的现金流估算一个合理价值区间，与今天的价格对比，并展示背后的每一个假设。",
    "home.compare": "对比两到三只股票",
    "spec.name": "示例公司",
    "spec.tag": "如何解读结果",
    "spec.read": "<strong>玻璃区域是这家公司看起来值多少，线条是股价。</strong>在这个例子里，股价已跌到我们整个估算区间之下。",
    "tp.price": "价格",
    "tp.est": "估算",
    "tp.above": "我们的估算比价格高 {n}%",
    "home.topPicks": "精选推荐",
    "home.topPicksSub": "VALUS 认为这些目前最被低估",
    "home.trending": "今日热门",
    "search.ph": "股票代码或公司，如 AAPL",
    "search.analyze": "分析",
    "sort.ticker": "代码",
    "sort.mos": "安全边际",
    "sort.added": "最近添加",
    "pf.emptyTitle": "你的组合中还没有股票",
    "pf.emptySub": "搜索任意代码并点击“加入组合”即可开始跟踪。",
    "pf.startAdding": "开始添加股票",
    "wl.emptyTitle": "你的关注列表中还没有股票",
    "wl.emptySub": "搜索任意代码并点击“加入关注列表”即可开始跟踪。",
    "compare.detail": "选择 2 到 3 只股票。我们会对每只运行 VALUS，并展示价格、合理价值、市值、分析师目标、质量、护城河与动能上的差异。每行最优者会高亮。",
    "compare.run": "比较",
    "compare.loading": "正在对两者运行 VALUS…",
    "compare.phA": "代码 1，如 AAPL",
    "compare.phB": "代码 2，如 MSFT",
    "compare.phC": "代码 3（可选）",
    "grade.intro": "每只股票获得一个 A-F 字母，用以比较其<strong>当前市场价格</strong>与 <strong>VALUS 合理价值</strong>。字母旁的百分比是<em>安全边际</em>，即股价低于（正）或高于（负）合理价值的幅度。",
    "grade.fineprint": "该字母完全由 DCF 模型和当前价格得出。它<strong>不是</strong>买卖信号；行动前请阅读完整评级与底层方法论。<a href=\"/methodology\" style=\"color: var(--accent);\">阅读方法论 →</a>",
    "plus.intro": "以 <strong>$2 / 月</strong> 解锁机构级工具箱。",
    "plus.perk1": "<strong>无限搜索。</strong> 任何代码均无每日上限。",
    "plus.perk2": "<strong>情景分析</strong>：看跌 / 基准 / 看涨加权合理价值。",
    "plus.perk3": "<strong>内部人交易</strong>：每只代码的 Form 4 申报。",
    "plus.perk4": "<strong>5 年估值历史</strong>：模型内在价值 vs 市场价格回放。",
    "plus.perk5": "<strong>发布到排行榜</strong>：秀出你低估的选股。",
    "plus.perk6": "<strong>数据优先刷新</strong>：每次分析都有更新的缓存。",
    "plus.cta": "VALUS+，每月 $2 无限使用",
    "plus.fineprint": "通过 Stripe 安全付款。随时取消；你的权限会持续到当前计费周期结束。",
    "signin.detail": "VALUS 无需账户即可免费使用：搜索任意股票、拖动 DCF 滑块、浏览排行榜，全部无需登录。仅当你想跨设备保存组合或发布到公开排行榜时才需登录。",
    "signin.google": "使用 Google 继续",
    "etf.52wHigh": "52 周最高",
    "etf.52wLow": "52 周最低",
    "etf.ytd": "年初至今",
    "etf.expense": "费用率",
    "btc.tagline": "人类历史上最伟大的资产。<br/><span>坚不可摧。势不可挡。不可侵犯。</span>",
    "lb.title": "排行榜",
    "lb.emptyTitle": "还没有人提交",
    "lb.emptySub": "成为第一人：建立组合并点击“提交到排行榜”。",
    "insight.confidence": "本估值的置信度",
    "insight.implied": "隐含增长",
    "insight.range": "52 周区间",
    "footer.desc": "教育性研究工具 · 数据来自 Yahoo Finance · 非投资建议",
    "footer.howItWorks": "工作原理",
    "footer.methodology": "方法论",
    "footer.terms": "条款",
    "footer.privacy": "隐私",
    "footer.contact": "联系",
    "common.back": "返回",
    "lb.subtitle": "看看谁发现了最好的价值标的。按安全边际排序。",
    "lb.sortLabel": "排序：",
    "lb.avgMos": "平均安全边际",
    "lb.recent": "最新",
    "lb.size": "持仓最多",
    "lb.loading": "正在加载排行榜…",
    "btc.spot": "现价 · BTC/USD",
    "btc.mcap": "市值",
  },
};
const _i18nOrig = new WeakMap();   // captured English source, for round-tripping back to en
function applyI18n(lang) {
  const dict = I18N[lang] || null;
  document.documentElement.lang = lang || "en";
  document.querySelectorAll("[data-i18n]").forEach(el => {
    if (el.dataset.copied) return;   // don't clobber a transient JS-owned label (e.g. "Copied!")
    if (!_i18nOrig.has(el)) _i18nOrig.set(el, el.textContent);
    el.textContent = (dict && dict[el.dataset.i18n]) || _i18nOrig.get(el);
  });
  document.querySelectorAll("[data-i18n-ph]").forEach(el => {
    if (!_i18nOrig.has(el)) _i18nOrig.set(el, el.getAttribute("placeholder") || "");
    el.setAttribute("placeholder", (dict && dict[el.dataset.i18nPh]) || _i18nOrig.get(el));
  });
  // Rich text (contains <br>/<strong> etc.).  The dictionary is fully
  // author-controlled static content, so innerHTML here is safe.
  document.querySelectorAll("[data-i18n-html]").forEach(el => {
    if (!_i18nOrig.has(el)) _i18nOrig.set(el, el.innerHTML);
    el.innerHTML = (dict && dict[el.dataset.i18nHtml]) || _i18nOrig.get(el);
  });
}
// Translate a dynamic string from JS-generated markup; falls back to English.
function t(key, fallback) {
  let lang = "en";
  try { lang = (loadUserSettings().lang) || "en"; } catch {}
  const dict = I18N[lang];
  return (dict && dict[key]) || fallback || key;
}

function loadUserSettings() {
  try {
    const raw = localStorage.getItem(SETTINGS_KEY);
    if (!raw) return { ...SETTINGS_DEFAULTS };
    return { ...SETTINGS_DEFAULTS, ...(JSON.parse(raw) || {}) };
  } catch { return { ...SETTINGS_DEFAULTS }; }
}
function saveUserSettings(s) {
  try { localStorage.setItem(SETTINGS_KEY, JSON.stringify(s)); } catch {}
}
function applyUserSettings(s) {
  const root = document.documentElement;
  // Accent color → override the four --accent-* tokens at runtime.
  const palette = ACCENT_PALETTE[s.accent] || ACCENT_PALETTE.mint;
  root.style.setProperty("--accent",        palette.accent);
  root.style.setProperty("--accent-soft",   palette.soft);
  root.style.setProperty("--accent-glow",   palette.glow);
  root.style.setProperty("--accent-strong", palette.strong);
  // Text size → class-based body zoom (CSS zoom: 0.90 / 1.0 / 1.15).
  // The codebase has zero rem/em font-sizes, so root font-size has no
  // effect; zoom on body rescales the entire UI like browser zoom.
  root.style.removeProperty("font-size");
  root.classList.toggle("text-small", s.textsize === "small");
  root.classList.toggle("text-large", s.textsize === "large");
  // Toggle classes for accessibility modes.
  root.classList.toggle("hc-on",    !!s.contrast);
  root.classList.toggle("rm-on",    !!s.motion);
  root.classList.toggle("dys-on",   !!s.dyslexia);
  root.classList.toggle("ul-on",    !!s.underline);
  root.classList.toggle("touch-on", !!s.touch);
  root.classList.toggle("focus-on", !!s.focusRing);
  // Language → translate the persistent UI chrome (Phase 1 i18n).
  applyI18n(s.lang || "en");
}

function openSettingsModal() {
  const modal = $("settingsModal");
  if (!modal) return;
  const s = loadUserSettings();

  // Reflect current state in the controls.
  document.querySelectorAll("#settingsAccent .settings-swatch").forEach(b => {
    b.classList.toggle("active", b.dataset.accent === s.accent);
  });
  document.querySelectorAll("#settingsTextSize .settings-segment").forEach(b => {
    b.classList.toggle("active", b.dataset.textsize === s.textsize);
  });
  document.querySelectorAll("#settingsLanguage .settings-segment").forEach(b => {
    b.classList.toggle("active", b.dataset.lang === (s.lang || "en"));
  });
  $("settingsContrast").checked = !!s.contrast;
  $("settingsMotion").checked   = !!s.motion;
  const setIfPresent = (id, v) => { const el = $(id); if (el) el.checked = !!v; };
  setIfPresent("settingsDyslexia",  s.dyslexia);
  setIfPresent("settingsUnderline", s.underline);
  setIfPresent("settingsTouch",     s.touch);
  setIfPresent("settingsFocus",     s.focusRing);
  modal.classList.remove("hidden");
}

function setupSettings() {
  // Apply persisted settings on page load (before paint where possible).
  applyUserSettings(loadUserSettings());

  document.querySelectorAll("#settingsAccent .settings-swatch").forEach(b => {
    b.onclick = () => {
      const s = loadUserSettings();
      s.accent = b.dataset.accent;
      saveUserSettings(s); applyUserSettings(s);
      document.querySelectorAll("#settingsAccent .settings-swatch").forEach(x =>
        x.classList.toggle("active", x === b));
    };
  });
  document.querySelectorAll("#settingsTextSize .settings-segment").forEach(b => {
    b.onclick = () => {
      const s = loadUserSettings();
      s.textsize = b.dataset.textsize;
      saveUserSettings(s); applyUserSettings(s);
      document.querySelectorAll("#settingsTextSize .settings-segment").forEach(x =>
        x.classList.toggle("active", x === b));
    };
  });
  document.querySelectorAll("#settingsLanguage .settings-segment").forEach(b => {
    b.onclick = () => {
      const s = loadUserSettings();
      s.lang = b.dataset.lang;
      saveUserSettings(s); applyUserSettings(s);
      document.querySelectorAll("#settingsLanguage .settings-segment").forEach(x =>
        x.classList.toggle("active", x === b));
    };
  });
  const contrastEl = $("settingsContrast");
  if (contrastEl) contrastEl.onchange = () => {
    const s = loadUserSettings(); s.contrast = !!contrastEl.checked;
    saveUserSettings(s); applyUserSettings(s);
  };
  const motionEl = $("settingsMotion");
  if (motionEl) motionEl.onchange = () => {
    const s = loadUserSettings(); s.motion = !!motionEl.checked;
    saveUserSettings(s); applyUserSettings(s);
  };
  // Wire the four additional a11y toggles (dyslexia / underline / touch / focus).
  const a11yToggles = [
    ["settingsDyslexia",  "dyslexia"],
    ["settingsUnderline", "underline"],
    ["settingsTouch",     "touch"],
    ["settingsFocus",     "focusRing"],
  ];
  a11yToggles.forEach(([id, key]) => {
    const el = $(id);
    if (!el) return;
    el.onchange = () => {
      const s = loadUserSettings(); s[key] = !!el.checked;
      saveUserSettings(s); applyUserSettings(s);
    };
  });
  const resetBtn = $("settingsResetBtn");
  if (resetBtn) resetBtn.onclick = () => {
    saveUserSettings({ ...SETTINGS_DEFAULTS });
    applyUserSettings({ ...SETTINGS_DEFAULTS });
    openSettingsModal();  // re-render controls in default state
  };
}

// ── Trending today ────────────────────────────────────────────────────────
// Fetches the public /api/trending endpoint and renders a clickable chip
// row under the home search bar.  Hidden until ≥3 tickers are tracked so
// we never show an empty state on cold start.
async function loadTrending() {
  const row = document.getElementById("trendingRow");
  const chipsEl = document.getElementById("trendingChips");
  if (!row || !chipsEl) return;
  try {
    const r = await fetch("/api/trending?days=1&limit=7");
    if (!r.ok) return;
    const j = await r.json();
    if (!Array.isArray(j.items) || j.items.length < 3) return;
    chipsEl.innerHTML = j.items.map(it =>
      `<button class="trending-chip" type="button" data-ticker="${escHtml(it.ticker)}">${escHtml(it.ticker)}</button>`
    ).join("");
    chipsEl.querySelectorAll(".trending-chip").forEach(b => {
      b.onclick = () => {
        const t = b.dataset.ticker;
        $("tickerInput").value = t;
        analyze(t);
      };
    });
    row.classList.remove("hidden");
  } catch {}
}

// ── Recently searched tickers (per-user when signed in; localStorage anon) ──
const RECENT_LS_KEY = "valus.recent.v1";
function pushRecentLocal(ticker) {
  if (!ticker) return;
  try {
    const raw = localStorage.getItem(RECENT_LS_KEY);
    let cur = raw ? JSON.parse(raw) : [];
    cur = cur.filter(t => t !== ticker);
    cur.unshift(ticker);
    localStorage.setItem(RECENT_LS_KEY, JSON.stringify(cur.slice(0, 10)));
  } catch {}
}
function readRecentLocal() {
  try {
    const raw = localStorage.getItem(RECENT_LS_KEY);
    return raw ? (JSON.parse(raw) || []) : [];
  } catch { return []; }
}

async function loadRecentTickers() {
  const row = document.getElementById("recentRow");
  const chipsEl = document.getElementById("recentChips");
  if (!row || !chipsEl) return;
  let items = [];
  if (_ME) {
    try {
      const r = await fetch("/api/recent", { credentials: "same-origin" });
      if (r.ok) {
        const j = await r.json();
        items = Array.isArray(j.items) ? j.items : [];
      }
    } catch {}
  } else {
    items = readRecentLocal();
  }
  if (!items.length) { row.classList.add("hidden"); return; }
  chipsEl.innerHTML = items.slice(0, 10).map(t =>
    `<button class="trending-chip" type="button" data-ticker="${escHtml(t)}">${escHtml(t)}</button>`
  ).join("");
  chipsEl.querySelectorAll(".trending-chip").forEach(b => {
    b.onclick = () => {
      const t = b.dataset.ticker;
      $("tickerInput").value = t;
      analyze(t);
    };
  });
  row.classList.remove("hidden");
}

// ── Watchlist movers (signed-in only, when portfolio non-empty) ─────────
async function loadWatchlistMovers() {
  const row = document.getElementById("moversRow");
  const chipsEl = document.getElementById("moversChips");
  if (!row || !chipsEl) return;
  if (!_ME) { row.classList.add("hidden"); return; }
  if (pfRead().length === 0) { row.classList.add("hidden"); return; }
  try {
    const r = await fetch("/api/watchlist/movers?limit=5", { credentials: "same-origin" });
    if (!r.ok) { row.classList.add("hidden"); return; }
    const j = await r.json();
    const items = Array.isArray(j.items) ? j.items : [];
    if (items.length === 0) { row.classList.add("hidden"); return; }
    chipsEl.innerHTML = items.map(it => {
      const tone = (it.daily_change_pct || 0) >= 0 ? "positive" : "negative";
      const sign = (it.daily_change_pct || 0) >= 0 ? "+" : "";
      return `<button class="movers-chip" type="button" data-ticker="${escHtml(it.ticker)}">
                <span>${escHtml(it.ticker)}</span>
                <span class="movers-chip__delta ${tone}">${sign}${fmt(it.daily_change_pct, 2)}%</span>
              </button>`;
    }).join("");
    chipsEl.querySelectorAll(".movers-chip").forEach(b => {
      b.onclick = () => {
        const t = b.dataset.ticker;
        $("tickerInput").value = t;
        analyze(t);
      };
    });
    row.classList.remove("hidden");
  } catch { row.classList.add("hidden"); }
}

// ── Compare modal ──────────────────────────────────────────────────────
function setupCompareModal() {
  const toggle  = document.getElementById("compareToggle");
  const modal   = document.getElementById("compareModal");
  const runBtn  = document.getElementById("cmpRunBtn");
  const a       = document.getElementById("cmpInputA");
  const b       = document.getElementById("cmpInputB");
  const c       = document.getElementById("cmpInputC");
  const loading = document.getElementById("cmpLoading");
  const errEl   = document.getElementById("cmpError");
  const results = document.getElementById("cmpResults");
  if (!toggle || !modal || !runBtn) return;

  toggle.onclick = () => {
    modal.classList.remove("hidden");
    setTimeout(() => a?.focus(), 50);
  };

  // Format a market-cap number into a compact $1.23T / $456B / $7.8B / $123M.
  // Falls back to plain dollars under $1M (rare in this app, but defensive).
  function fmtMktCap(v) {
    if (v == null || !Number.isFinite(v)) return NA;
    const abs = Math.abs(v);
    if (abs >= 1e12) return `$${fmt(v / 1e12, 2)}T`;
    if (abs >= 1e9)  return `$${fmt(v / 1e9,  2)}B`;
    if (abs >= 1e6)  return `$${fmt(v / 1e6,  1)}M`;
    return `$${fmt(v, 0)}`;
  }

  // Per-ticker rows.  Order is high-signal → low-signal so the most
  // important deltas (fair value, MOS, market cap, analyst target) sit
  // at the top of the table.
  const COMPARE_FIELDS = [
    ["price",          "Price",           v => v != null ? fmtPrice(v) : "N/A", "higher_better:false"],
    ["iv",             "VALUS fair value",v => v != null ? fmtPrice(v) : "N/A", "higher_better:true"],
    ["mos",            "Margin of safety",v => v != null ? fmtPct(v)  : "N/A",  "higher_better:true"],
    ["tier_label",     "Verdict",         v => v || "N/A",                       "neutral"],
    ["valus_grade",    "VALUS grade",     v => v ? renderGradeBadge(v, {showLabel:false}) : "N/A", "neutral"],
    ["market_cap",     "Market cap",      fmtMktCap,                           "neutral"],
    ["analyst_target", "Analyst target",  v => v != null ? fmtPrice(v) : "N/A", "higher_better:true"],
    ["quality_score",  "Quality (0-100)", v => v && v.score != null ? `${v.score} (${v.grade})` : "N/A", "higher_better:true_quality"],
    ["roe",            "ROE",             v => v != null ? `${fmt(v, 1)}%` : "N/A", "higher_better:true"],
    ["rev_growth",     "Revenue growth",  v => v != null ? `${fmt(v, 1)}%` : "N/A", "higher_better:true"],
    ["forward_pe",     "Forward P/E",     v => v != null ? `${fmt(v, 1)}×` : "N/A", "higher_better:false"],
    ["peg",            "PEG ratio",       v => v != null ? `${fmt(v, 2)}×` : "N/A", "higher_better:false"],
    ["dividend_yield", "Dividend yield",  v => v != null ? `${fmt(v, 2)}%` : "N/A", "higher_better:true"],
    ["fcf_yield",      "FCF yield",       v => v != null ? `${fmt(v, 2)}%` : "N/A", "higher_better:true"],
    ["wacc",           "Discount (WACC)", v => v != null ? `${fmt(v, 2)}%` : "N/A", "higher_better:false"],
    ["implied_growth", "Market-implied growth", v => v != null ? `${fmt(v, 1)}%` : "N/A", "neutral"],
    ["iv_confidence",  "DCF confidence",  v => v || "N/A", "neutral"],
  ];

  // For an N-ticker row of values, return a Set of column indices that
  // tied for "best" given a higher_better:* hint.  Multiple ties all get
  // highlighted; non-numeric / all-missing rows highlight nothing.
  function _bestIndices(values, hint) {
    const nums = values.map(v => Number.isFinite(v) ? v : null);
    const valid = nums.filter(n => n != null);
    if (valid.length < 2) return new Set();
    const want = hint === "higher_better:true" ? Math.max(...valid) : Math.min(...valid);
    if (valid.every(v => v === want)) return new Set();   // all tied
    const winners = new Set();
    nums.forEach((n, i) => { if (n === want) winners.add(i); });
    return winners;
  }
  function _bestIndicesQuality(values) {
    const scores = values.map(v => (v && Number.isFinite(v.score)) ? v.score : null);
    const valid = scores.filter(n => n != null);
    if (valid.length < 2) return new Set();
    const want = Math.max(...valid);
    if (valid.every(v => v === want)) return new Set();
    const winners = new Set();
    scores.forEach((n, i) => { if (n === want) winners.add(i); });
    return winners;
  }

  runBtn.onclick = async () => {
    const inputs = [a, b, c].map(el => (el?.value || "").trim().toUpperCase()).filter(Boolean);
    // Dedupe while preserving order.
    const tickers = [...new Set(inputs)];
    if (tickers.length < 2) {
      errEl.textContent = "Enter at least two tickers.";
      errEl.classList.remove("hidden");
      return;
    }
    if (tickers.length !== inputs.length) {
      errEl.textContent = "Pick distinct tickers.";
      errEl.classList.remove("hidden");
      return;
    }
    if (tickers.length > 3) {
      // Defensive, the UI only exposes 3 inputs, but guard anyway.
      errEl.textContent = "Compare up to 3 tickers at a time.";
      errEl.classList.remove("hidden");
      return;
    }
    errEl.classList.add("hidden");
    results.classList.add("hidden");
    loading.classList.remove("hidden");
    runBtn.disabled = true;
    try {
      const r = await fetch(`/api/compare?tickers=${tickers.map(encodeURIComponent).join(",")}`);
      const j = await r.json();
      if (!r.ok || j.error) {
        errEl.textContent = j.error || `Compare failed (HTTP ${r.status}).`;
        errEl.classList.remove("hidden");
        return;
      }
      const datas = tickers.map(t => j.analyses[t] || { ticker: t, error: "missing" });
      const failed = datas.find(d => d.error);
      if (failed) {
        errEl.textContent = `Couldn't analyze ${failed.ticker}. Try a different symbol.`;
        errEl.classList.remove("hidden");
        return;
      }
      const headerCells = datas.map(d => `
        <th>
          <div class="cmp-ticker-cell">${escHtml(d.ticker)}
            <span class="cmp-ticker-cell__sub">${escHtml(d.name || "")}</span>
          </div>
        </th>`).join("");
      const head = `<thead><tr><th></th>${headerCells}</tr></thead>`;

      const rows = COMPARE_FIELDS.map(([key, label, fmtFn, hint]) => {
        const values = datas.map(d => d[key]);
        let winners = new Set();
        if (hint === "higher_better:true" || hint === "higher_better:false") {
          winners = _bestIndices(values, hint);
        } else if (hint === "higher_better:true_quality") {
          winners = _bestIndicesQuality(values);
        }
        const cells = values.map((v, i) =>
          `<td class="${winners.has(i) ? "cmp-winner" : ""}">${fmtFn(v)}</td>`
        ).join("");
        return `<tr><td>${escHtml(label)}</td>${cells}</tr>`;
      }).join("");

      results.innerHTML = `<table class="cmp-table cmp-table--cols-${datas.length}">${head}<tbody>${rows}</tbody></table>`;
      results.classList.remove("hidden");
    } catch (e) {
      errEl.textContent = "Network error, try again.";
      errEl.classList.remove("hidden");
    } finally {
      loading.classList.add("hidden");
      runBtn.disabled = false;
    }
  };
}

function setupAuthControl() {
  const signInBtn  = $("signInBtn");
  const avatar     = $("authAvatar");
  const menu       = $("authMenu");
  const signOutBtn = $("authSignOutBtn");
  const googleBtn  = $("googleSignInBtn");

  if (signInBtn) signInBtn.onclick = () => showSignInModal("default");
  if (googleBtn) googleBtn.onclick = () => {
    if (!_AUTH_CONFIGURED) return;
    // Preserve the current URL, including the hash, so the user lands
    // back on the same page after the Google round-trip.  Without the
    // hash, signing in from the Leaderboard or another non-search view would dump
    // the user on the search hero.
    const next = encodeURIComponent(
      window.location.pathname + window.location.search + window.location.hash
    );
    window.location.href = `/auth/login?next=${next}`;
  };
  if (avatar && menu) {
    avatar.onclick = (e) => {
      e.stopPropagation();
      menu.classList.toggle("hidden");
    };
    document.addEventListener("click", (e) => {
      if (!menu.contains(e.target) && !avatar.contains(e.target)) {
        menu.classList.add("hidden");
      }
    });
  }
  const premiumBtn = $("authPremiumBtn");
  const aboutBtn   = $("authAboutBtn");
  if (premiumBtn) premiumBtn.onclick = () => {
    if (menu) menu.classList.add("hidden");
    if (_IS_PLUS) {
      showManageSubscription();
    } else {
      showPlusModal();
    }
  };
  const plusCheckoutBtn = $("plusCheckoutBtn");
  if (plusCheckoutBtn) plusCheckoutBtn.onclick = () => {
    const m = $("plusModal");
    if (m) m.classList.add("hidden");
    startCheckout();
  };
  if (aboutBtn) aboutBtn.onclick = () => {
    if (menu) menu.classList.add("hidden");
    window.location.href = "/docs";
  };
  const privacyBtn = $("authPrivacyBtn");
  if (privacyBtn) privacyBtn.onclick = () => {
    if (menu) menu.classList.add("hidden");
    window.location.href = "/privacy";
  };
  const settingsBtn = $("authSettingsBtn");
  if (settingsBtn) settingsBtn.onclick = () => {
    if (menu) menu.classList.add("hidden");
    openSettingsModal();
  };
  const contactBtn = $("authContactBtn");
  if (contactBtn) contactBtn.onclick = () => {
    if (menu) menu.classList.add("hidden");
    openContactModal();
  };
  const contactCopyBtn = $("contactCopyBtn");
  if (contactCopyBtn) contactCopyBtn.onclick = async () => {
    const email = "contact@valusfinancial.com";
    try {
      await navigator.clipboard.writeText(email);
    } catch {
      // Fallback for non-secure contexts / browsers without the async clipboard API.
      const ta = document.createElement("textarea");
      ta.value = email;
      ta.style.position = "fixed";
      ta.style.opacity = "0";
      document.body.appendChild(ta);
      ta.select();
      try { document.execCommand("copy"); } catch {}
      ta.remove();
    }
    // Flag the transient state so a language switch (applyI18n) within the
    // window doesn't prematurely overwrite "Copied!", and clear any prior
    // timer so rapid re-clicks don't restore the label early.
    if (contactCopyBtn._copyTimer) clearTimeout(contactCopyBtn._copyTimer);
    contactCopyBtn.dataset.copied = "1";
    contactCopyBtn.textContent = t("contact.copied", "Copied!");
    contactCopyBtn._copyTimer = setTimeout(() => {
      delete contactCopyBtn.dataset.copied;
      contactCopyBtn.textContent = t("contact.copy", "Copy email");
    }, 1500);
  };
  if (signOutBtn) signOutBtn.onclick = async () => {
    try {
      await fetch("/auth/logout", { method: "POST", credentials: "same-origin" });
    } catch {}
    sessionStorage.removeItem("valus.claimed");
    _ME = null;
    // Clear the local portfolio mirror, it's tied to the signed-in
    // identity.  The server copy is preserved (keyed to the user's sub)
    // and will be pulled back on next sign-in.  We clear both the v2
    // multi-portfolio state and the long-retired v1 single-array key.
    try { localStorage.removeItem(PF_KEY_V2); } catch {}
    try { localStorage.removeItem(PF_KEY_V1); } catch {}
    try { localStorage.removeItem(PF_ACTIVE_KEY); } catch {}
    try { localStorage.removeItem(WL_KEY); } catch {}
    pfUpdateBadge();
    wlUpdateBadge();
    pfUpdateSwitcher();        // hides the dropdown again
    if (typeof renderPortfolioPage === "function") {
      try { renderPortfolioPage(); } catch {}
    }
    if (typeof renderWatchlistPage === "function") {
      try { renderWatchlistPage(); } catch {}
    }
    updateAuthControl();
  };

  // Delete account, permanent erasure of all server-side data for the user.
  const deleteBtn = $("authDeleteBtn");
  if (deleteBtn) deleteBtn.onclick = async () => {
    const ok = window.confirm(
      "Delete your account?\n\n" +
      "This permanently removes your portfolios, watchlist, recent activity, " +
      "and any leaderboard entries from our servers, and cancels any active " +
      "VALUS+ subscription so billing stops. This cannot be undone."
    );
    if (!ok) return;
    try {
      const r = await fetch("/api/account/delete", {
        method: "POST", credentials: "same-origin",
      });
      if (!r.ok) {
        alert("Could not delete your account right now. Please try again or email contact@valusfinancial.com.");
        return;
      }
    } catch {
      alert("Could not delete your account right now. Please try again or email contact@valusfinancial.com.");
      return;
    }
    // Mirror the sign-out cleanup, then reload into a clean signed-out state.
    sessionStorage.removeItem("valus.claimed");
    _ME = null;
    try { localStorage.removeItem(PF_KEY_V2); } catch {}
    try { localStorage.removeItem(PF_KEY_V1); } catch {}
    try { localStorage.removeItem(PF_ACTIVE_KEY); } catch {}
    try { localStorage.removeItem(WL_KEY); } catch {}
    alert("Your account and data have been deleted.");
    window.location.href = "/";
  };

  // Team access code → unlimited searches. Shared helper used by both the
  // menu button and the ?code=… auto-redeem below.
  async function redeemAccessCode(code, { silent = false } = {}) {
    code = (code || "").trim();
    if (!code) return false;
    try {
      const r = await fetch("/api/redeem-code", {
        method: "POST",
        credentials: "same-origin",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ code }),
      });
      const d = await r.json().catch(() => ({}));
      if (r.ok && d.ok) {
        _ME = null;                       // force /api/me refresh
        if (typeof updateAuthControl === "function") { try { await updateAuthControl(); } catch {} }
        if (!silent) alert("Access code accepted, you now have unlimited searches.");
        return true;
      }
      if (!silent) alert(d.error === "invalid_code"
        ? "That access code isn't valid."
        : "Access codes aren't enabled on this deployment.");
      return false;
    } catch {
      if (!silent) alert("Couldn't redeem the code right now. Please try again.");
      return false;
    }
  }

  const codeBtn = $("authCodeBtn");
  if (codeBtn) codeBtn.onclick = () => {
    const code = window.prompt("Enter your VALUS access code:");
    if (code) redeemAccessCode(code);
  };

  // Auto-redeem from a shareable link: valusfinancial.com/?code=XXXX
  {
    const _p = new URLSearchParams(window.location.search);
    const _code = _p.get("code");
    if (_code) {
      redeemAccessCode(_code, { silent: false }).finally(() => {
        const url = new URL(window.location.href);
        url.searchParams.delete("code");      // don't leave the code in the URL/history
        window.history.replaceState({}, "", url);
      });
    }
  }

  // After OAuth roundtrip, URL has ?auth_ok=1, replay any pending intent
  if (window.location.search.includes("auth_ok=1")) {
    // Strip the marker from the URL but keep the rest
    const url = new URL(window.location.href);
    url.searchParams.delete("auth_ok");
    window.history.replaceState({}, "", url);
    // The intent (if any) was preserved in sessionStorage by the modal flow
    const pendingIntent = sessionStorage.getItem("valus.pending_intent");
    sessionStorage.removeItem("valus.pending_intent");
    setTimeout(() => {
      if (pendingIntent === "publish") {
        // Open the publish modal automatically
        $("pfPublishBtn")?.click();
      } else if (pendingIntent === "portfolio") {
        // Re-trigger the add-to-portfolio click from where they were
        $("addPortfolioBtn")?.click();
      }
    }, 400);
  }

  // Surface OAuth failures so the user understands why they're back on
  // the home page without being signed in. Common reasons: misconfigured
  // SECRET_KEY (state mismatch), Google Console redirect URI mismatch.
  const _authErr = new URLSearchParams(window.location.search).get("auth_error");
  if (_authErr) {
    const url = new URL(window.location.href);
    url.searchParams.delete("auth_error");
    window.history.replaceState({}, "", url);
    const map = {
      not_configured:        "Google sign-in isn't configured on this deployment.",
      no_userinfo:           "Google didn't return your profile. Try again.",
      mismatchingstateerror: "Sign-in session expired mid-flow. Please try again.",
    };
    const msg = map[_authErr] || `Sign-in failed (${_authErr}). Please try again.`;
    const banner = document.createElement("div");
    banner.className = "auth-error-banner";
    banner.innerHTML = ic("alert") + " " + escHtml(msg);
    document.body.appendChild(banner);
    setTimeout(() => banner.classList.add("is-fading"), 6000);
    setTimeout(() => banner.remove(), 7000);
  }
}

// Wrap requireAuth to also persist intent across the OAuth redirect
async function requireAuthWithRedirectIntent(intent) {
  if (_ME) return true;
  sessionStorage.setItem("valus.pending_intent", intent);
  return requireAuth(intent);
}

// ── Submit-to-leaderboard modal ────────────────────────────────────────
function setupSubmitToLeaderboard() {
  const publishBtn = $("pfPublishBtn");
  const submitBtn  = $("lbSubmitBtn");
  const modal      = $("submitLbModal");
  const nameEl     = $("lbName");
  const noteEl     = $("lbNote");
  if (!publishBtn || !modal) return;

  publishBtn.onclick = async () => {
    const items = pfRead();
    if (items.length === 0) {
      publishBtn.textContent = t("pf.addFirst", "Add stocks first");
      setTimeout(() => { publishBtn.innerHTML = ic("trophy") + " " + escHtml(t("pf.publish", "Publish")); }, 1500);
      return;
    }
    // Gate on real auth, sign-in modal is shown if not signed in.
    if (!(await requireAuthWithRedirectIntent("publish"))) return;
    // Pre-populate display name from the OAuth identity
    if (_ME?.name) nameEl.value = _ME.name;
    modal.classList.remove("hidden");
    setTimeout(() => nameEl.focus(), 50);
  };

  submitBtn.onclick = async () => {
    const name = nameEl.value.trim();
    if (!name) {
      nameEl.style.borderColor = "var(--negative)";
      setTimeout(() => { nameEl.style.borderColor = ""; }, 1200);
      return;
    }
    const items = pfRead();
    const tickers = items.map(it => it.ticker);
    const note = noteEl.value.trim();
    // Pass pid + portfolio_name so this publish is keyed to the SPECIFIC
    // portfolio (each one gets its own leaderboard row instead of
    // overwriting earlier publishes).
    const active = pfActive();
    // Pass the legacy soft-token so the backend can dedupe a user who
    // had a pre-auth submission under that token.
    const legacy = getValusUser();

    submitBtn.textContent = "Publishing…";
    submitBtn.disabled = true;
    try {
      const res = await fetch("/api/leaderboard/submit", {
        method: "POST",
        credentials: "same-origin",   // send the auth cookie
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          name, tickers, note,
          pid:            active?.pid  || null,
          portfolio_name: active?.name || null,
          legacy_user_token: legacy?.token || null,
        }),
      });
      const data = await res.json();
      if (res.status === 401) {
        // Session expired between modal-open and submit; re-prompt.
        modal.classList.add("hidden");
        submitBtn.textContent = "Publish";
        submitBtn.disabled = false;
        showSignInModal("publish");
        return;
      }
      if (data.error) throw new Error(data.error);
      submitBtn.textContent = "✓ Published";
      setTimeout(() => {
        modal.classList.add("hidden");
        submitBtn.textContent = "Publish";
        submitBtn.disabled = false;
        openLeaderboardPage();
      }, 700);
    } catch (e) {
      submitBtn.textContent = "Try again";
      submitBtn.disabled = false;
      setTimeout(() => { submitBtn.textContent = "Publish"; }, 1200);
    }
  };
}

// ── Leaderboard page ───────────────────────────────────────────────────
let _LB_SORT = "avg_mos";
let _LB_POLL_TIMER = null;

async function openLeaderboardPage() {
  hideAllViews();
  $("leaderboardPage").classList.remove("hidden");
  setViewHash("leaderboard");
  window.scrollTo({ top: 0, behavior: "instant" });
  // Reset seen-IDs and fingerprint so first render shows everything
  _LB_SEEN_IDS = new Set();
  _LB_LAST_FINGERPRINT = "";
  await loadLeaderboard();
  // Light polling: refresh every 20s while on the leaderboard page so
  // new submissions from other users automatically appear.
  if (_LB_POLL_TIMER) clearInterval(_LB_POLL_TIMER);
  _LB_POLL_TIMER = setInterval(() => {
    if (!$("leaderboardPage").classList.contains("hidden")) {
      loadLeaderboard(false);   // silent, no spinner flash
    } else {
      clearInterval(_LB_POLL_TIMER);
      _LB_POLL_TIMER = null;
    }
  }, 20000);
}
function closeLeaderboardPage() {
  $("leaderboardPage").classList.add("hidden");
  document.querySelector(".hero")?.classList.remove("hidden");
  if (_LB_POLL_TIMER) {
    clearInterval(_LB_POLL_TIMER);
    _LB_POLL_TIMER = null;
  }
  setViewHash("");
}

let _LB_LAST_FINGERPRINT = "";

async function loadLeaderboard(showSpinner = true) {
  if (showSpinner) {
    $("lbLoading").classList.remove("hidden");
    $("lbEmpty").classList.add("hidden");
    $("lbList").innerHTML = "";
  }
  try {
    const res = await fetch(`/api/leaderboard?sort=${encodeURIComponent(_LB_SORT)}`);
    const data = await res.json();
    const items = data.items || [];
    // Skip re-render if nothing changed (preserves scroll position on polls).
    // Sort key must be part of the fingerprint, without it, switching from
    // "Avg MOS" to "Most Recent" produces the same id+avg+count tuple in a
    // different order, the early-return fires, but lbList was already
    // cleared by the spinner branch above → user sees an empty leaderboard.
    const fp = JSON.stringify({
      sort: _LB_SORT,
      items: items.map(e => [e.id, e.avg_mos, e.ticker_count]),
    });
    // `showSpinner` means the user explicitly asked for a refresh and the
    // list was already cleared above; skipping the render there leaves an
    // empty leaderboard on screen.  Only poll-driven calls may early-return.
    if (fp === _LB_LAST_FINGERPRINT && !showSpinner) return;
    _LB_LAST_FINGERPRINT = fp;
    renderLeaderboard(items);
  } catch {
    renderLeaderboard([]);
  } finally {
    $("lbLoading").classList.add("hidden");
  }
}

// Track which entries have been seen so newly-arrived submissions
// can briefly highlight when they show up via polling.
let _LB_SEEN_IDS = new Set();

function renderLeaderboard(items) {
  const list  = $("lbList");
  const empty = $("lbEmpty");
  if (items.length === 0) {
    list.innerHTML = "";
    empty.classList.remove("hidden");
    return;
  }
  empty.classList.add("hidden");

  // Track current user, prefer the OAuth `sub` (rock-solid identity);
  // fall back to a name match for legacy entries that haven't been claimed.
  const mySub  = _ME?.sub || null;
  const myName = (_ME?.name || "").trim().toLowerCase();

  // Diff: which IDs are NEW since last render?
  const newIds = new Set();
  items.forEach(it => {
    if (!_LB_SEEN_IDS.has(it.id)) newIds.add(it.id);
  });
  // Don't flash brand-new on first ever render
  const isFirstRender = _LB_SEEN_IDS.size === 0;
  items.forEach(it => _LB_SEEN_IDS.add(it.id));

  list.innerHTML = items.map((entry, idx) => {
    const avg = entry.avg_mos;
    const avgClass = avg == null ? "" : (avg > 5 ? "positive" : (avg < -5 ? "negative" : ""));
    const tk = entry.tickers || [];
    const tickersStr = tk.slice(0, 6).join(" · ") +
                       (tk.length > 6 ? ` +${tk.length - 6} more` : "");
    const isMine = (mySub && entry.user_sub === mySub) ||
                   (myName && entry.name && entry.name.trim().toLowerCase() === myName);
    const isFresh = !isFirstRender && newIds.has(entry.id);
    const pfName = (entry.portfolio_name || "").trim();
    return `
      <div class="lb-row ${isMine ? 'is-mine' : ''} ${isFresh ? 'is-fresh' : ''}"
           data-lb-id="${escHtml(entry.id)}"
           data-lb-tickers="${escHtml((entry.tickers || []).join(','))}">
        <span class="lb-rank">${idx + 1}</span>
        <div class="lb-info">
          <div class="lb-name">${escHtml(entry.name)}${isMine ? '<span class="lb-name__mine">MINE</span>' : ''}${pfName ? `<span class="lb-name__pf">${escHtml(pfName)}</span>` : ""}</div>
          <div class="lb-tickers">${escHtml(tickersStr)}</div>
          ${entry.note ? `<div class="lb-note">"${escHtml(entry.note)}"</div>` : ""}
        </div>
        <div class="lb-stat">
          <span class="lb-stat__label">Avg MOS</span>
          <span class="lb-stat__value ${avgClass}">${avg != null ? fmtPct(avg) : NA}</span>
        </div>
        <div class="lb-stat">
          <span class="lb-stat__label">Underv.</span>
          <span class="lb-stat__value">${entry.undervalued_count}/${entry.ticker_count}</span>
        </div>
        <div class="lb-stat">
          <span class="lb-stat__label">Picks</span>
          <span class="lb-stat__value">${entry.ticker_count}</span>
        </div>
      </div>
    `;
  }).join("");

  list.querySelectorAll(".lb-row").forEach(row => {
    row.onclick = () => {
      const tickers = row.dataset.lbTickers.split(",").filter(Boolean);
      if (tickers.length === 0) return;
      closeLeaderboardPage();
      openSharedPortfolio(tickers);
    };
  });

  // Scroll to user's own row if it's not in viewport
  const mine = list.querySelector(".lb-row.is-mine");
  if (mine && !isFirstRender) {
    // Only scroll on first render or after publish, not on every poll
  } else if (mine && isFirstRender) {
    setTimeout(() => mine.scrollIntoView({ behavior: "smooth", block: "center" }), 400);
  }
}

function setupLeaderboard() {
  // Header Leaderboard button removed; the entry point is now the
  // 🏆 Leaderboard → button on the Portfolio page.  Keep null-safe wiring
  // in case the header button gets restored later.
  const btn = $("leaderboardBtn");
  if (btn) btn.onclick = openLeaderboardPage;
  $("pfViewLeaderboardBtn")?.addEventListener("click", openLeaderboardPage);
  // Leaderboard "Back" returns to the Portfolio page (not the search hero)
  // so the user lands where they entered.
  $("lbBackBtn")?.addEventListener("click", () => {
    closeLeaderboardPage();
    openPortfolioPage();
  });
  // Wrap: addEventListener passes the click Event as arg 0, which arrived as
  // `showSpinner` and made the truthiness accidental rather than intended.
  $("lbRefreshBtn")?.addEventListener("click", () => loadLeaderboard(true));
  // Restore the persisted sort (sessionStorage) so refresh keeps the user's
  // current filter, defaults to avg_mos otherwise.
  try {
    const saved = sessionStorage.getItem("valus.lb.sort");
    if (saved && ["avg_mos", "recent", "size"].includes(saved)) {
      _LB_SORT = saved;
      document.querySelectorAll("[data-lb-sort]").forEach(x =>
        x.classList.toggle("active", x.dataset.lbSort === saved));
    }
  } catch (e) {}
  document.querySelectorAll("[data-lb-sort]").forEach(b => {
    b.onclick = () => {
      _LB_SORT = b.dataset.lbSort;
      try { sessionStorage.setItem("valus.lb.sort", _LB_SORT); } catch (e) {}
      document.querySelectorAll("[data-lb-sort]").forEach(x =>
        x.classList.toggle("active", x === b));
      loadLeaderboard();
    };
  });
}

// ── Homepage Top Picks (replaces the former Discover heatmap) ─────────
// A compact card row above the search hero showing the 5 most-
// undervalued names from a curated /api/top_picks universe.  Anon-
// accessible so visitors get an "explore" entry point without sign-in.
//
// The fetch is cheap (one round-trip to a cached endpoint) and non-
// blocking.  We render an optimistic local snapshot first if we have
// one, then swap in fresh data.

const _HOME_TP_LS_KEY    = "valus.top_picks.snapshot.v1";
const _HOME_TP_LS_TTL_MS = 6 * 60 * 60 * 1000;

function _saveHomeTopPicksLocal(items) {
  try {
    localStorage.setItem(_HOME_TP_LS_KEY,
      JSON.stringify({ ts: Date.now(), items }));
  } catch {}
}
function _loadHomeTopPicksLocal() {
  try {
    const raw = localStorage.getItem(_HOME_TP_LS_KEY);
    if (!raw) return null;
    const obj = JSON.parse(raw);
    if (!obj || !obj.ts || !Array.isArray(obj.items)) return null;
    if (Date.now() - obj.ts > _HOME_TP_LS_TTL_MS) return null;
    return obj.items;
  } catch { return null; }
}

function renderHomepageTopPicks(items) {
  const root = document.getElementById("homeTopPicks");
  const row  = document.getElementById("homeTopPicksRow");
  if (!root || !row) return;
  // A/B-grade names sorted by descending MOS, capped at 5.  Hidden when
  // fewer than 3, a 1-card row looks anemic and a 2-card row breaks
  // the grid visually.
  const picks = (items || [])
    .filter(it => !it.extreme && typeof it.mos === "number" && it.mos > 0)
    .filter(it => {
      const g = mosToGrade(it.mos);
      return g === "A" || g === "B";
    })
    .sort((a, b) => b.mos - a.mos)
    .slice(0, 5);
  if (picks.length < 3) { root.classList.add("hidden"); return; }
  root.classList.remove("hidden");
  row.innerHTML = picks.map(it => {
    // The pane is the estimate; the solid part is how much of it the price
    // covers.  mos is the gap as a share of the price.
    const covered = it.iv > 0 && it.price > 0 ? Math.min(100, it.price / it.iv * 100) : null;
    const above = t("tp.above", "Our estimate is {n}% above the price").replace("{n}", fmt(it.mos, 0));
    return `
      <button class="home-toppick" type="button" data-home-pick="${escHtml(it.ticker)}" title="${escHtml(above)}">
        <span class="home-toppick__top">
          <span class="home-toppick__ticker">${escHtml(it.ticker)}</span>
          <span class="home-toppick__gap">+${fmt(it.mos, 0)}%</span>
        </span>
        <span class="home-toppick__name">${escHtml(it.name || "")}</span>
        ${covered == null ? "" : `
        <span class="home-toppick__bar" aria-hidden="true"><i style="--w:${fmt(covered, 1)}%"></i></span>
        <span class="home-toppick__nums">
          <span><b>${fmtPrice(it.price)}</b> <span data-i18n="tp.price">${t("tp.price", "Price")}</span></span>
          <span><b>${fmtPrice(it.iv)}</b> <span data-i18n="tp.est">${t("tp.est", "Estimate")}</span></span>
        </span>`}
      </button>`;
  }).join("");
  row.querySelectorAll("[data-home-pick]").forEach(btn => {
    btn.onclick = () => {
      const t = btn.getAttribute("data-home-pick");
      const input = $("tickerInput");
      if (input) input.value = t;
      $("analyzeBtn")?.click();
    };
  });
}

async function loadHomepageTopPicks() {
  const cached = _loadHomeTopPicksLocal();
  if (cached) renderHomepageTopPicks(cached);   // optimistic instant paint
  try {
    const r = await fetch("/api/top_picks");
    if (!r.ok) return;
    const data = await r.json();
    const items = data.items || [];
    if (items.length) {
      _saveHomeTopPicksLocal(items);
      renderHomepageTopPicks(items);
    }
  } catch { /* offline / transient, local snapshot already rendered */ }
}

async function refreshAnalyzeTick(ticker) {
  if (!ticker || !_LAST_DATA) return;
  // ETF / BTC hero cards have a different rendering path and no IV;
  // skip the live tick so we don't blank their hero or re-render incorrectly.
  if (_LAST_DATA.is_etf || _LAST_DATA.is_btc) return;
  try {
    const res = await fetch(`/api/quote?ticker=${encodeURIComponent(ticker)}`);
    if (!res.ok) return;
    const data = await res.json();
    const q = (data.quotes || {})[ticker];
    if (!q || q.price == null) return;
    const iv = _LAST_DATA.intrinsic_value;
    if (iv == null) return;
    const newMos = Math.max(Math.min((iv - q.price) / q.price * 100, 200), -99);
    _LAST_DATA.current_price = q.price;
    _LAST_DATA.margin_of_safety = newMos;
    // Patch the visible header in place.  No animateNumber call, the
    // periodic update should be subtle, not draw the eye every tick.
    const priceEl = document.getElementById("vPrice");
    if (priceEl) priceEl.textContent = fmtPrice(q.price);
    renderPriceLens(_LAST_DATA);
    const pctEl = document.getElementById("vMosPct");
    if (pctEl && !_LAST_DATA.extreme_mos_flag) {
      // Mirror renderHeroVerdict: low/medium-confidence IVs keep their chip
      // (don't let the tick silently strip the data-provenance warning), and
      // the sign-colour classes follow the live MOS across a zero-crossing.
      if (_LAST_DATA.iv_confidence === "low" || _LAST_DATA.iv_confidence === "medium") {
        const conf = _LAST_DATA.iv_confidence === "low" ? "Low Conf" : "Medium";
        const tip  = _LAST_DATA.iv_source_label
          ? `Source: ${_LAST_DATA.iv_source_label}. DCF was unavailable or low-confidence, IV anchored to a fallback method.`
          : "IV from a fallback method (multiples, analyst target, distressed P/B, etc.).";
        pctEl.innerHTML = `${fmtPct(newMos)}<span class="mos-confidence-chip" title="${escHtml(tip)}">${conf}</span>`;
      } else {
        pctEl.textContent = fmtPct(newMos);
      }
      pctEl.classList.toggle("mos-pct--up", newMos > 0);
      pctEl.classList.toggle("mos-pct--down", newMos < 0);
    }
    const fillEl = document.getElementById("vMosFill");
    if (fillEl) {
      const cap = Math.min(Math.abs(newMos), 100);
      fillEl.style.width = `${cap / 2}%`;
      if (newMos >= 0) {
        fillEl.style.left = "50%"; fillEl.style.right = "auto";
        fillEl.classList.add("positive"); fillEl.classList.remove("negative");
      } else {
        fillEl.style.right = "50%"; fillEl.style.left = "auto";
        fillEl.classList.add("negative"); fillEl.classList.remove("positive");
      }
    }
  } catch { /* silent, next tick retries */ }
}

// ── Shared portfolio (read-only via URL) ───────────────────────────────
let _IS_SHARED_VIEW = false;

async function openSharedPortfolio(tickers) {
  hideAllViews();
  document.querySelector(".hero")?.classList.add("hidden");
  $("portfolioPage").classList.remove("hidden");
  $("pfSharedBanner").classList.remove("hidden");
  $("pfPageTitle").textContent = "Shared Portfolio";
  $("pfPageTagline").textContent = `${tickers.length} stock${tickers.length === 1 ? "" : "s"} · live VALUS verdict on each`;

  // Hide refresh + share buttons (this view is read-only)
  $("pfRefreshBtn").style.display = "none";
  $("pfShareBtn").style.display   = "none";

  _IS_SHARED_VIEW = true;
  $("portfolioList").innerHTML = `<div class="text-muted" style="padding:24px; text-align:center;">Loading ${tickers.length} stocks…</div>`;

  // Fetch each in parallel via the cached endpoint (snappy)
  const data = await Promise.all(tickers.map(async t => {
    try {
      const res = await fetch(`/api/analyze?ticker=${encodeURIComponent(t)}`);
      const d = await res.json();
      if (d.error) return null;
      return {
        ticker: d.ticker || t,
        name:   d.company_name || t,
        sector: d.sector || "N/A",
        price:  d.current_price,
        iv:     d.intrinsic_value,
        mos:    d.margin_of_safety,
        tier:   d.priced_for?.tier || "",
        grade:  d.valus_grade?.grade || null,
      };
    } catch { return null; }
  }));
  const items = data.filter(Boolean);

  // Render the shared list (no remove buttons)
  renderSharedList(items);
}

function renderSharedList(items) {
  const list = $("portfolioList");
  const empty = $("portfolioEmpty");
  if (!items.length) {
    empty.classList.remove("hidden");
    list.innerHTML = "";
    return;
  }
  empty.classList.add("hidden");

  list.innerHTML = items.map(it => {
    const mosClass = it.mos == null ? "neutral" : (it.mos > 5 ? "positive" : (it.mos < -5 ? "negative" : "neutral"));
    return `
      <div class="pf-item" data-pf-ticker="${escHtml(it.ticker)}">
        <button type="button" class="pf-item__ticker" data-pf-open="${escHtml(it.ticker)}">${escHtml(it.ticker)}</button>
        <span class="pf-item__name">${escHtml(it.name || "")}</span>
        <span class="pf-item__price"><small data-i18n="tp.price">${t("tp.price", "Price")}</small>${it.price != null ? fmtPrice(it.price) : NA}</span>
        <span class="pf-item__mos ${mosClass}">${it.mos != null ? fmtPct(it.mos) : NA}</span>
      </div>
    `;
  }).join("");
  const _sharedOpen = (t) => {
    if (!t) return;
    // Leave shared view; analyze the picked stock
    _IS_SHARED_VIEW = false;
    $("pfSharedBanner").classList.add("hidden");
    $("portfolioPage").classList.add("hidden");
    document.querySelector(".hero")?.classList.remove("hidden");
    $("tickerInput").value = t;
    analyze(t);
  };
  list.querySelectorAll(".pf-item").forEach(row => {
    row.onclick = () => _sharedOpen(row.dataset.pfTicker);
  });
  list.querySelectorAll("[data-pf-open]").forEach(b => {
    b.onclick = (e) => { e.stopPropagation(); _sharedOpen(b.dataset.pfOpen); };
  });

  // Summary: count + avg MOS + undervalued + best
  const mosVals = items.filter(it => it.mos != null).map(it => it.mos);
  const avg = mosVals.length ? mosVals.reduce((a, b) => a + b, 0) / mosVals.length : null;
  const under = items.filter(it => it.mos != null && it.mos > 5).length;
  const best = items.filter(it => it.mos != null).sort((a, b) => b.mos - a.mos)[0];
  $("pfCount").textContent = items.length;
  $("pfAvgMos").textContent = avg != null ? fmtPct(avg) : "N/A";
  $("pfUnderCount").textContent = `${under} / ${items.length}`;
  $("pfBest").textContent = best ? `${best.ticker} ${fmtPct(best.mos)}` : "N/A";
  $("pfAllocationCard").style.display = "none";   // simpler shared view
}

function setupSharePortfolio() {
  const shareBtn = $("pfShareBtn");
  if (!shareBtn) return;
  shareBtn.onclick = () => {
    const items = pfRead();
    if (items.length === 0) {
      shareBtn.textContent = t("pf.addFirst", "Add stocks first");
      setTimeout(() => { shareBtn.textContent = "↗ " + t("pf.share", "Share"); }, 1500);
      return;
    }
    const tickers = items.map(it => it.ticker).join(",");
    const url = `${window.location.origin}/?p=${encodeURIComponent(tickers)}`;
    navigator.clipboard.writeText(url).then(() => {
      shareBtn.classList.add("starred");
      shareBtn.textContent = "✓ " + t("pf.linkCopied", "Link copied");
      setTimeout(() => {
        shareBtn.classList.remove("starred");
        shareBtn.textContent = "↗ " + t("pf.share", "Share");
      }, 1800);
    });
  };
}

// Helper to hide every top-level view at once.  Each top-level <main>
// must be listed here or the app will end up showing two pages stacked.
// Reset the app to its landing state: every overlay/result view collapses,
// the hero (search + recent tickers) re-appears, the hash clears.  Used by
// the VALUS logo in the header so users always have an obvious escape hatch
// back to home from anywhere in the SPA.
function goHome() {
  hideAllViews();
  document.querySelector(".hero")?.classList.remove("hidden");
  setViewHash("");
  // Best-effort: pulling the input back to the top so the user can search
  // again right away.  Smooth scroll keeps it from feeling jarring.
  window.scrollTo({ top: 0, behavior: "smooth" });
}

function setupBrandHome() {
  const btn = $("brandHomeBtn");
  if (btn) btn.addEventListener("click", goHome);
}

// Show/hide the "cross-device sync isn't enabled" banner on the portfolio
// page.  Triggered every time we open the page; reads _STORAGE_DURABLE
// (refreshed by /api/me) and a localStorage dismissal flag so we don't
// nag the user after they've acknowledged it once.
const PF_STORAGE_WARN_DISMISSED_KEY = "valus.storageWarn.dismissed.v1";
function syncStorageWarnVisibility() {
  const el = $("pfStorageWarn");
  if (!el) return;
  let dismissed = false;
  try { dismissed = !!localStorage.getItem(PF_STORAGE_WARN_DISMISSED_KEY); } catch {}
  // Only nag signed-in users, guests are already localStorage-only by design.
  const shouldShow = !!_ME && !_STORAGE_DURABLE && !dismissed;
  el.classList.toggle("hidden", !shouldShow);
}
function setupStorageWarnBanner() {
  const btn = $("pfStorageWarnDismiss");
  if (btn) btn.addEventListener("click", () => {
    try { localStorage.setItem(PF_STORAGE_WARN_DISMISSED_KEY, "1"); } catch {}
    syncStorageWarnVisibility();
  });
}

function hideAllViews() {
  $("results")?.classList.add("hidden");
  $("btcHero")?.classList.add("hidden");
  $("etfHero")?.classList.add("hidden");
  $("portfolioPage")?.classList.add("hidden");
  $("leaderboardPage")?.classList.add("hidden");   // was missing, caused
                                                   // leaderboard
                                                   // to stack visually
  $("loading")?.classList.add("hidden");
  // Stop any live polling tied to the analyze hero, it's no longer visible.
  if (typeof _ANALYZE_TICK_TIMER !== "undefined" && _ANALYZE_TICK_TIMER) {
    clearInterval(_ANALYZE_TICK_TIMER);
    _ANALYZE_TICK_TIMER = null;
  }
  $("error")?.classList.add("hidden");
  document.querySelector(".hero")?.classList.add("hidden");
}

// ── URL deep-linking ──────────────────────────────────────────────────
// Supports:
//   /?t=AAPL          → auto-analyze that ticker on load
//   /?p=AAPL,MSFT     → open shared (read-only) portfolio view
function readURLParams() {
  const params = new URLSearchParams(window.location.search);
  // Hash drives view routing (#portfolio, #watchlist, #leaderboard) so it
  // survives browser refresh without conflicting with the existing ?t=
  // and ?p= ticker/shared-portfolio query params.
  const hash = (window.location.hash || "").replace(/^#/, "").toLowerCase();
  return {
    ticker:    (params.get("t") || params.get("ticker") || "").trim().toUpperCase(),
    portfolio: (params.get("p") || params.get("portfolio") || "").trim().toUpperCase(),
    view:      ["portfolio", "watchlist", "leaderboard"].includes(hash) ? hash : "",
  };
}

// Resolves once the first /api/me round-trip has settled.  Anything that
// branches on _ME must await this or it reads null on a cold load.
let _ME_READY = null;

async function bootFromURL() {
  const { ticker, portfolio, view } = readURLParams();
  if (portfolio) {
    const tickers = portfolio.split(",").map(t => t.trim()).filter(Boolean);
    if (tickers.length > 0) {
      openSharedPortfolio(tickers);
      return;
    }
  }
  if (ticker) {
    // Deliberately not awaiting _ME_READY: analysing a ticker works signed-out,
    // so blocking here would only delay the first paint.
    $("tickerInput").value = ticker;
    analyze(ticker);
    return;
  }
  // Every branch below reads _ME.  Wait for identity before deciding whether
  // the user is signed in, otherwise a refresh on Portfolio shows the
  // "Sign in to track your portfolio across devices" prompt to a signed-in user.
  if (_ME_READY) { try { await _ME_READY; } catch (e) {} }
  // No ticker / no shared portfolio, restore the hash-encoded view so
  // browser refresh on Portfolio / Watchlist / Leaderboard stays put
  // instead of bouncing back to the search hero.
  if (view === "portfolio")       { openPortfolioPage();   return; }
  if (view === "watchlist")       { openWatchlistPage();   return; }
  if (view === "leaderboard")     { openLeaderboardPage(); return; }

  // Homepage Top Picks: fire-and-forget fetch so the card row populates
  // for visitors who never navigate away from the hero.
  setTimeout(() => { try { loadHomepageTopPicks(); } catch (e) {} }, 200);
}

// Hash-driven view routing.  Set when a non-search view opens, cleared on
// close.  Doesn't touch query params (?t= / ?p= continue to coexist).
function setViewHash(name) {
  const url = new URL(window.location.href);
  url.hash = name || "";
  window.history.replaceState({}, "", url);
}

// Update the URL bar when analyzing (without page reload)
function pushTickerToURL(ticker) {
  if (!ticker) return;
  const url = new URL(window.location.href);
  url.searchParams.set("t", ticker);
  url.searchParams.delete("p");
  // Analyzing a ticker exits any view (#portfolio / #watchlist / #leaderboard)
  // but must preserve a #tab= deep link, which addresses the ticker page
  // itself and is re-applied once the analysis paints.
  if (!/^#tab=/i.test(window.location.hash || "")) url.hash = "";
  window.history.replaceState({}, "", url);
}

document.addEventListener("DOMContentLoaded", () => {
  setupBrandHome();
  setupStorageWarnBanner();
  setupSearch();
  setupCopyButton();
  setupAddPortfolioButton();
  setupAddWatchlistButton();
  setupPortfolioPage();
  setupWatchlistPage();
  setupTemplatesTabs();
  setupTickerTabs();
  setupTierGlossary();
  setupModalDismiss();
  setupOnboardingCallout();
  setupCustomDCFSliders();
  setupSharePortfolio();
  setupLowConfExplainer();
  setupSubmitToLeaderboard();
  setupLeaderboard();
  setupAuthControl();
  setupSettings();
  setupCompareModal();
  setupPfSwitcher();
  loadTrending();
  loadRecentTickers();
  loadWatchlistMovers();
  pfUpdateBadge();
  wlUpdateBadge();
  pfUpdateSwitcher();
  // Fetch identity in parallel with bootFromURL.  Kept non-blocking here, but
  // the promise is retained so bootFromURL can await it before any branch
  // that reads _ME (Portfolio / Watchlist / Leaderboard all gate on auth).
  _ME_READY = refreshMe();
  handleStripeRedirect();
  bootFromURL();
  // Browser back/forward should navigate between views.  Only react to
  // hash changes that didn't come from our own setViewHash() (those use
  // replaceState, which doesn't fire popstate).
  window.addEventListener("popstate", () => {
    const { ticker, portfolio, view } = readURLParams();
    if (ticker || portfolio) { bootFromURL(); return; }
    // Hash-only navigation, close everything and re-route to the view.
    closePortfolioPage();
    closeWatchlistPage();
    closeLeaderboardPage();
    if      (view === "portfolio")  openPortfolioPage();
    else if (view === "watchlist")  openWatchlistPage();
    else if (view === "leaderboard") openLeaderboardPage();
  });
});
