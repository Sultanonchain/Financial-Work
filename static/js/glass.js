/* ══════════════════════════════════════════════════════════════════════════
   glass.js: the parts of the VALUS glass that CSS cannot do alone

   1. Refraction   the header and the search bar bend what is behind them at
                   the rim, like a real pane.  Chromium only (it is the one
                   engine that accepts an SVG filter in backdrop-filter);
                   everyone else keeps the plain blur from style.css.
   2. Rim light    the edge of a panel brightens where the pointer is.
   3. View state   body.is-viewing while a result, an error or the loading
                   skeleton is open, so the home hero folds to its search bar.
   4. The lens     ValusGlass.lens(): a price line with the fair-value range
                   laid over it as a pane of glass.

   Loaded on every page, before main.js.  Nothing here is needed to read a
   page: with this file missing you lose polish and the chart, not content.
   ══════════════════════════════════════════════════════════════════════════ */
(function () {
  "use strict";

  var NS = "http://www.w3.org/2000/svg";
  var mq = function (q) { return !!(window.matchMedia && window.matchMedia(q).matches); };

  /* ── 1. Refraction ─────────────────────────────────────────────────────── */

  var canRefract =
    !!(window.CSS && CSS.supports && CSS.supports("backdrop-filter", "url(#a)")) &&
    !!window.chrome &&
    !mq("(prefers-reduced-transparency: reduce)") &&
    !mq("(max-width: 820px)");          // phones keep the cheaper blur

  var defs = null, uid = 0;

  // A displacement map for a rounded rectangle.  Red shifts x, green shifts y;
  // mid-grey is "leave alone".  Only the bezel moves, and it moves toward the
  // middle of the pane, which is what a convex edge does to light.
  function bezelMap(w, h, radius, bezel) {
    var c = document.createElement("canvas");
    c.width = w; c.height = h;
    var g = c.getContext("2d"), img = g.createImageData(w, h), d = img.data;
    var hw = w / 2, hh = h / 2, r = Math.min(radius, hw, hh);
    for (var y = 0; y < h; y++) {
      for (var x = 0; x < w; x++) {
        var px = x + 0.5 - hw, py = y + 0.5 - hh;
        var qx = Math.abs(px) - (hw - r), qy = Math.abs(py) - (hh - r);
        var ox = Math.max(qx, 0), oy = Math.max(qy, 0), len = Math.hypot(ox, oy);
        var inside = -(len + Math.min(Math.max(qx, qy), 0) - r);   // px from the rim
        var nx = 0, ny = 0;
        if (len > 0) { nx = ox / len; ny = oy / len; }
        else if (qx > qy) { nx = 1; } else { ny = 1; }
        var t = Math.max(0, Math.min(1, 1 - inside / bezel));
        var k = t * t * (3 - 2 * t);
        var i = (y * w + x) * 4;
        d[i]     = 128 - Math.sign(px) * nx * k * 127;
        d[i + 1] = 128 - Math.sign(py) * ny * k * 127;
        d[i + 2] = 128; d[i + 3] = 255;
      }
    }
    g.putImageData(img, 0, 0);
    return c.toDataURL();
  }

  function el(name, attrs, parent) {
    var e = document.createElementNS(NS, name);
    for (var k in attrs) e.setAttribute(k, attrs[k]);
    if (parent) parent.appendChild(e);
    return e;
  }

  function refract(pane) {
    var w = Math.round(pane.offsetWidth), h = Math.round(pane.offsetHeight);
    if (w < 40 || h < 24 || (pane._w === w && pane._h === h)) return;
    pane._w = w; pane._h = h;
    if (!defs) {
      var svg = el("svg", { width: 0, height: 0, "aria-hidden": "true", style: "position:absolute" }, document.body);
      defs = el("defs", {}, svg);
    }
    var id = "glass-" + (++uid);
    var f = el("filter", { id: id, x: 0, y: 0, width: w, height: h, filterUnits: "userSpaceOnUse",
                           primitiveUnits: "userSpaceOnUse", "color-interpolation-filters": "sRGB" }, defs);
    el("feImage", { href: bezelMap(w, h, parseFloat(getComputedStyle(pane).borderTopLeftRadius) || 20, 18),
                    x: 0, y: 0, width: w, height: h, result: "map", preserveAspectRatio: "none" }, f);
    el("feGaussianBlur", { "in": "SourceGraphic", stdDeviation: 5, result: "soft" }, f);
    el("feDisplacementMap", { "in": "soft", in2: "map", scale: 46, xChannelSelector: "R", yChannelSelector: "G" }, f);
    pane.style.backdropFilter = "url(#" + id + ") saturate(1.6)";
    if (pane._f) pane._f.remove();
    pane._f = f;
  }

  function setupRefraction() {
    if (!canRefract || document.documentElement.classList.contains("hc-on")) return;
    var timer = null;
    var ro = new ResizeObserver(function (entries) {
      clearTimeout(timer);
      timer = setTimeout(function () { entries.forEach(function (e) { refract(e.target); }); }, 90);
    });
    document.querySelectorAll(".glass-lens").forEach(function (p) { refract(p); ro.observe(p); });
  }

  /* ── 2. Rim light ──────────────────────────────────────────────────────── */

  function setupRim() {
    if (!mq("(hover: hover)")) return;
    var queued = false, last = null;
    document.addEventListener("pointermove", function (e) {
      last = e;
      if (queued) return;
      queued = true;
      requestAnimationFrame(function () {
        queued = false;
        var p = last.target.closest && last.target.closest(".card, .verdict-card, .panel, .specimen");
        if (!p) return;
        var r = p.getBoundingClientRect();
        p.style.setProperty("--mx", (last.clientX - r.left) + "px");
        p.style.setProperty("--my", (last.clientY - r.top) + "px");
      });
    }, { passive: true });
  }

  /* ── 3. View state ─────────────────────────────────────────────────────── */

  function setupViewState() {
    var open = ["results", "loading", "error", "etfHero", "btcHero"]
      .map(function (id) { return document.getElementById(id); }).filter(Boolean);
    if (!open.length) { document.body.classList.add("is-page"); return; }
    var pages = ["portfolioPage", "watchlistPage", "leaderboardPage"]
      .map(function (id) { return document.getElementById(id); }).filter(Boolean);
    var shown = function (e) { return !e.classList.contains("hidden"); };
    var sync = function () {
      document.body.classList.toggle("is-viewing", open.some(shown));
      document.body.classList.toggle("is-page", pages.some(shown));
    };
    var mo = new MutationObserver(sync);
    open.concat(pages).forEach(function (e) { mo.observe(e, { attributes: true, attributeFilter: ["class"] }); });
    sync();
  }

  /* ── 4. The lens ───────────────────────────────────────────────────────── */

  function money(v) {
    return "$" + v.toLocaleString("en-US", v >= 1000
      ? { maximumFractionDigits: 0 } : { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  }
  function whole(v) {
    return "$" + v.toLocaleString("en-US", { maximumFractionDigits: v < 10 ? 2 : 0 });
  }
  function shortDate(iso) {
    var d = new Date(iso + "T12:00:00Z");
    return isNaN(d) ? "" : d.toLocaleDateString(undefined, { month: "short", year: "numeric", timeZone: "UTC" });
  }
  function longDate(iso) {
    var d = new Date(iso + "T12:00:00Z");
    return isNaN(d) ? "" : d.toLocaleDateString(undefined, { month: "short", day: "numeric", year: "numeric", timeZone: "UTC" });
  }
  function node(cls, tag) { var e = document.createElement(tag || "div"); e.className = cls; return e; }

  // opts: { points: [{date, close}], lo, hi, mid, price, labels: {today, aria} }
  // With no range but a single estimate, `mid` is drawn as a thin glass bar.
  // Draws nothing and returns false when there is no line to draw.
  function lens(host, opts) {
    if (!host) return false;
    host.textContent = "";
    var pts = (opts.points || []).filter(function (p) { return p && isFinite(p.close) && p.close > 0; });
    if (pts.length < 2) return false;
    if (pts.length > 170) {                      // a line this size holds ~170 points
      var step = (pts.length - 1) / 169, thin = [];
      for (var i = 0; i < 170; i++) thin.push(pts[Math.round(i * step)]);
      pts = thin;
    }
    var price = opts.price > 0 ? opts.price : pts[pts.length - 1].close;
    pts = pts.slice(0, -1).concat({ date: pts[pts.length - 1].date, close: price });
    var band = opts.lo > 0 && opts.hi > opts.lo, mark = !band && opts.mid > 0;
    var vals = pts.map(function (p) { return p.close; }).concat(band ? [opts.lo, opts.hi] : mark ? [opts.mid] : []);
    var min = Math.min.apply(null, vals), max = Math.max.apply(null, vals), pad = (max - min) * 0.09 || max * 0.05;
    min = Math.max(0, min - pad); max += pad;
    var Y = function (v) { return (max - v) / (max - min) * 100; };
    var X = function (i) { return i / (pts.length - 1) * 100; };
    var path = "M" + pts.map(function (p, i) { return X(i).toFixed(2) + " " + Y(p.close).toFixed(2); }).join("L");

    var plot = node("lens__plot");
    var svg = function (cls) {
      var s = el("svg", { "class": "lens__svg", viewBox: "0 0 100 100", preserveAspectRatio: "none", "aria-hidden": "true" });
      el("path", { d: path, "class": cls }, s);
      return s;
    };
    if (band) {
      // Under the glass: the same line, wide and soft, so the pane has light
      // to catch.  Over it: the crisp line you actually read.
      var glow = svg("lens__glow");
      glow.style.filter = "blur(5px)";
      glow.style.clipPath = "inset(" + Y(opts.hi) + "% 0 " + (100 - Y(opts.lo)) + "% 0)";
      plot.appendChild(glow);
      var b = node("lens__band");
      b.style.top = Y(opts.hi) + "%";
      b.style.height = (Y(opts.lo) - Y(opts.hi)) + "%";
      plot.appendChild(b);
      [["hi", opts.hi], ["lo", opts.lo]].forEach(function (e) {
        var n = node("lens__end lens__end--" + e[0]);
        n.style.top = Y(e[1]) + "%"; n.textContent = whole(e[1]);
        plot.appendChild(n);
      });
    }
    if (mark) {
      var m = node("lens__mark"), mt = node("lens__end lens__end--mid");
      m.style.top = mt.style.top = Y(opts.mid) + "%"; mt.textContent = whole(opts.mid);
      plot.appendChild(m); plot.appendChild(mt);
    }
    plot.appendChild(svg("lens__line"));
    var dot = node("lens__dot"); dot.style.top = Y(price) + "%"; plot.appendChild(dot);
    var now = node("lens__now"); now.style.top = Y(price) + "%"; now.textContent = money(price);
    var small = node("", "small"); small.textContent = (opts.labels && opts.labels.today) || "today"; now.appendChild(small);
    plot.appendChild(now);
    var x = node("lens__x"), from = node("", "span"), to = node("", "span");
    from.textContent = shortDate(pts[0].date); to.textContent = shortDate(pts[pts.length - 1].date);
    x.appendChild(from); x.appendChild(to); plot.appendChild(x);

    var cur = node("lens__cursor"), pip = node("", "i"), tip = node("lens__tip");
    cur.hidden = tip.hidden = true; cur.appendChild(pip); plot.appendChild(cur); plot.appendChild(tip);
    var leave = function () { cur.hidden = tip.hidden = true; };
    plot.addEventListener("pointermove", function (e) {
      var r = plot.getBoundingClientRect();
      var i = Math.round((e.clientX - r.left) / r.width * (pts.length - 1));
      if (i < 0 || i >= pts.length) return leave();
      cur.hidden = tip.hidden = false;
      cur.style.left = X(i) + "%"; pip.style.top = Y(pts[i].close) + "%";
      tip.style.left = Math.max(16, Math.min(84, X(i))) + "%";
      tip.textContent = "";
      var s = node("", "span"); s.textContent = longDate(pts[i].date);
      tip.appendChild(s); tip.appendChild(document.createTextNode(money(pts[i].close)));
    });
    plot.addEventListener("pointerleave", leave);

    host.setAttribute("role", "img");
    host.setAttribute("aria-label", (opts.labels && opts.labels.aria) ||
      (money(price) + (band ? ", estimated range " + whole(opts.lo) + " to " + whole(opts.hi) : "")));
    host.appendChild(plot);
    return true;
  }

  // The home page example: an invented company, labelled as an example.
  function setupSpecimen() {
    var host = document.getElementById("specimenLens");
    if (!host) return;
    var y = [118,121,119,124,128,126,131,135,133,138,136,140,137,141,139,134,136,131,127,129,124,126,121,117,119,
             114,110,112,107,103,105,100,96,99,94,91,93,88,90,86,83,85,81,84,80,82,79,83,81,85,82,86,84];
    var end = Date.now(), week = 6048e5;
    lens(host, {
      points: y.map(function (v, i) { return { date: new Date(end - (y.length - 1 - i) * week).toISOString().slice(0, 10), close: v }; }),
      lo: 96, hi: 128, price: 84,
      labels: { today: "today", aria: "Example chart: the price falls from $118 to $84 over a year and ends below an estimated range of $96 to $128." }
    });
  }

  window.ValusGlass = { lens: lens };

  function boot() { setupViewState(); setupSpecimen(); setupRefraction(); setupRim(); }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", boot); else boot();
})();
