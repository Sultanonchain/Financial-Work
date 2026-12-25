/* ══════════════════════════════════════════════════════════════════════════
   glass.js: the parts of the VALUS glass that CSS cannot do alone

   1. Refraction   the header bends what scrolls behind its lower edge, like a
                   real pane.  Chromium only (it is the one engine that accepts
                   an SVG filter in backdrop-filter); everyone else keeps the
                   plain blur from style.css.
   2. View state   body.is-viewing while a result, an error or the loading
                   skeleton is open, so the home page folds to its search box.
   3. The lens     ValusGlass.lens(): a year of prices printed on a ruled
                   scale, with the fair-value range laid over it as a pane of
                   clear acrylic.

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
    el("feImage", { href: bezelMap(w, h, parseFloat(getComputedStyle(pane).borderTopLeftRadius) || 0, 14),
                    x: 0, y: 0, width: w, height: h, result: "map", preserveAspectRatio: "none" }, f);
    el("feGaussianBlur", { "in": "SourceGraphic", stdDeviation: 9, result: "soft" }, f);
    el("feDisplacementMap", { "in": "soft", in2: "map", scale: 34, xChannelSelector: "R", yChannelSelector: "G" }, f);
    pane.style.backdropFilter = "url(#" + id + ") saturate(1.3)";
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

  /* ── 2. View state ─────────────────────────────────────────────────────── */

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

  /* ── 3. The lens ───────────────────────────────────────────────────────── */

  function money(v) {
    return "$" + v.toLocaleString("en-US", v >= 1000
      ? { maximumFractionDigits: 0 } : { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  }
  function whole(v) {
    return "$" + v.toLocaleString("en-US", { maximumFractionDigits: v < 10 ? 2 : 0 });
  }
  function dateText(iso, opts) {
    var d = new Date(iso + "T12:00:00Z");
    opts.timeZone = "UTC";
    return isNaN(d) ? "" : d.toLocaleDateString(document.documentElement.lang || undefined, opts);
  }
  function node(cls, tag) { var e = document.createElement(tag || "div"); e.className = cls; return e; }
  // Round steps for the printed scale: 1, 2, 2.5 or 5 times a power of ten.
  function niceStep(span, count) {
    var raw = span / count, p = Math.pow(10, Math.floor(Math.log(raw) / Math.LN10)), f = raw / p;
    return (f < 1.5 ? 1 : f < 2.2 ? 2 : f < 3.5 ? 2.5 : f < 7.5 ? 5 : 10) * p;
  }

  // opts: { points: [{date, close}], lo, hi, mid, price, labels: {worth, today, aria} }
  // With no range but a single estimate, `mid` is drawn as a thin glass bar.
  // Draws nothing and returns false when there is no line to draw.
  function lens(host, opts) {
    if (!host) return false;
    if (host._ro) { host._ro.disconnect(); host._ro = null; }
    host.textContent = "";
    var pts = (opts.points || []).filter(function (p) { return p && isFinite(p.close) && p.close > 0; });
    if (pts.length < 2) return false;
    if (pts.length > 260) {                      // a line this size holds ~260 points
      var step = (pts.length - 1) / 259, thin = [];
      for (var i = 0; i < 260; i++) thin.push(pts[Math.round(i * step)]);
      pts = thin;
    }
    var price = opts.price > 0 ? opts.price : pts[pts.length - 1].close;
    pts = pts.slice(0, -1).concat({ date: pts[pts.length - 1].date, close: price });
    var labels = opts.labels || {};
    var band = opts.lo > 0 && opts.hi > opts.lo, mark = !band && opts.mid > 0;

    host.setAttribute("role", "img");
    host.setAttribute("aria-label", labels.aria ||
      (money(price) + (band ? ", estimated range " + whole(opts.lo) + " to " + whole(opts.hi) : "")));

    var drawnW = 0, drawnH = 0;
    var draw = function () {
      var w = host.clientWidth, h = host.clientHeight;
      if (w < 120 || h < 80 || (w === drawnW && h === drawnH)) return;
      drawnW = w; drawnH = h;
      paint(host, w, h, { pts: pts, price: price, band: band, mark: mark, lo: opts.lo, hi: opts.hi, mid: opts.mid, labels: labels });
    };
    host._ro = new ResizeObserver(draw);
    host._ro.observe(host);
    draw();
    return true;
  }

  function paint(host, W, H, o) {
    host.textContent = "";
    var small = W < 600, id = "lens" + (++uid), pts = o.pts;
    // The price tag needs room for its own digits; the pane gets the rest.
    var tagW = o.price != null ? money(o.price).length * (small ? 7.4 : 8.7) + (small ? 12 : 18) : 0;
    var L = 64, R = Math.max(small ? 74 : 96, tagW + 28), T = 14, B = 30;
    var pw = W - L - R, ph = H - T - B;
    var vals = pts.map(function (p) { return p.close; }).concat(o.band ? [o.lo, o.hi] : o.mark ? [o.mid] : []);
    var min = Math.min.apply(null, vals), max = Math.max.apply(null, vals), pad = (max - min) * 0.14 || max * 0.05;
    min = Math.max(0, min - pad); max += pad;
    var Y = function (v) { return T + (max - v) / (max - min) * ph; };
    var X = function (i) { return L + i / (pts.length - 1) * pw; };
    var r1 = function (n) { return Math.round(n * 10) / 10; };

    var svg = el("svg", { "class": "lens__svg", width: W, height: H, viewBox: "0 0 " + W + " " + H, "aria-hidden": "true" }, host);
    var defs = el("defs", {}, svg);
    var text = function (x, y, cls, str, anchor) {
      var t = el("text", { x: r1(x), y: r1(y), "class": cls, "text-anchor": anchor || "start" }, svg);
      t.textContent = str; return t;
    };

    // What is printed on the paper: a ruled scale and the price line.
    var paper = el("g", { id: id + "p" }, defs);
    var major = niceStep(max - min, small ? 4 : 5), ends = o.band ? [Y(o.hi), Y(o.lo)] : o.mark ? [Y(o.mid)] : [];
    var axis = [], rules = [];
    for (var v = Math.ceil(min / major) * major; v <= max; v += major) { axis.push(v); rules.push([Y(v), pw + 28, "lens__rule"]); }
    for (var m = Math.ceil(min / (major / 5)) * (major / 5); m <= max; m += major / 5) rules.push([Y(m), 7, "lens__tick"]);
    rules.forEach(function (q) { el("path", { d: "M" + (L - 14) + " " + r1(q[0]) + "h" + q[1], "class": q[2] }, paper); });
    el("path", { d: "M" + pts.map(function (p, i) { return r1(X(i)) + " " + r1(Y(p.close)); }).join("L"), "class": "lens__line" }, paper);

    if (o.band || o.mark) {
      var x = L - 22, w = pw + 44, y, h;
      if (o.band) { y = Y(o.hi); h = Math.max(10, Y(o.lo) - y); }
      else { h = small ? 14 : 18; y = Y(o.mid) - h / 2; }
      var rx = Math.min(small ? 8 : 10, h / 2), bz = Math.min(small ? 12 : 18, h / 3);
      var thick = small ? 3 : 5;               // the sheet's own edge, seen from above

      var out = el("clipPath", { id: id + "o" }, defs);
      el("path", { d: "M0 0H" + W + "V" + H + "H0ZM" + x + " " + y + "v" + h + "h" + w + "v" + (-h) + "Z", "clip-rule": "evenodd" }, out);
      el("use", { href: "#" + id + "p" }, el("g", { "clip-path": "url(#" + id + "o)" }, svg));
      var grad = function (name, stops, dir) {
        var g = el("linearGradient", { id: id + name, x1: 0, y1: 0, x2: dir ? 1 : 0, y2: dir ? 0 : 1 }, defs);
        stops.forEach(function (q) { el("stop", { offset: q[0], "stop-color": q[1], "stop-opacity": q[2] }, g); });
        return "url(#" + id + name + ")";
      };
      // The sheet rests on the paper: a soft shadow, then its lower edge,
      // green like the edge of any clear sheet.
      var under = el("g", { "class": "lens__under" }, svg);
      el("rect", { x: x + 5, y: y + h - 8, width: w - 10, height: 18 + thick, rx: 8, "class": "lens__shadow" }, under);
      el("path", { d: "M" + x + " " + (y + h - rx) + "v" + thick + "a" + rx + " " + rx + " 0 0 0 " + rx + " " + rx + "h" + (w - 2 * rx) +
                      "a" + rx + " " + rx + " 0 0 0 " + rx + " " + (-rx) + "v" + (-thick) + "a" + rx + " " + rx + " 0 0 1 " + (-rx) + " " + rx +
                      "h" + (2 * rx - w) + "a" + rx + " " + rx + " 0 0 1 " + (-rx) + " " + (-rx) + "z",
                   fill: grad("s", [[0, "#2f6a60", 1], [0.03, "#8fc0b4", 1], [0.3, "#4c8a7e", 1], [0.62, "#a5cfc5", 1], [0.97, "#3f7a6f", 1], [1, "#2a5f56", 1]], true) }, svg);

      var clip = el("clipPath", { id: id + "c" }, defs);
      el("rect", { x: x, y: y, width: w, height: h, rx: rx }, clip);
      var pane = el("g", { "clip-path": "url(#" + id + "c)" }, svg);
      el("rect", { x: x, y: y, width: w, height: h, "class": "lens__fill" }, pane);

      // The rounded rim bends what is under it toward the middle.  `e` is where
      // something `d` px inside the edge appears; null means the rim hides it.
      // Away from the rim nothing moves, so the line reads true.
      var b = bz * 0.42;
      var seen = function (d) {
        if (d >= bz) return d;
        if (d < b) return null;
        var A = b / (bz * bz), B = 1 - 2 * b / bz;
        return (-B + Math.sqrt(B * B + 4 * A * (d - b))) / (2 * A);
      };
      var bend = function (py) {
        var top = py - y, foot = y + h - py;
        if (top < 0 || foot < 0) return null;
        var e = top < foot ? seen(top) : seen(foot);
        return e == null ? null : top < foot ? y + e : y + h - e;
      };
      rules.forEach(function (q) {
        var ry = bend(q[0]);
        if (ry != null) el("path", { d: "M" + (L - 14) + " " + r1(ry) + "h" + q[1], "class": q[2] }, pane);
      });
      var d = "", pen = false;
      for (var i = 0; i < pts.length - 1; i++) {
        var x0 = X(i), y0 = Y(pts[i].close), dx = X(i + 1) - x0, dy = Y(pts[i + 1].close) - y0;
        var n = Math.max(1, Math.ceil(Math.hypot(dx, dy) / 0.8));
        // Only a segment that touches the rim needs the fine steps.
        if (Math.min(y0, y0 + dy) > y + bz && Math.max(y0, y0 + dy) < y + h - bz) n = 1;
        for (var k = i ? 1 : 0; k <= n; k++) {
          var by = bend(y0 + dy * k / n);
          if (by == null) { pen = false; continue; }
          d += (pen ? "L" : "M") + r1(x0 + dx * k / n) + " " + by.toFixed(2); pen = true;
        }
      }
      el("path", { d: d || "M0 0", "class": "lens__line lens__in" }, pane);
      // Light: the green gathers toward the rim, two window reflections cross
      // the face, and the top edge catches the lamp.
      var depth = el("g", { "class": "lens__depth" }, pane);
      el("rect", { x: x, y: y, width: w, height: h, rx: rx }, depth);
      var rake = Math.min(h * 0.55, 150), sx0 = x + w * 0.60;
      [[0, small ? 34 : 90], [small ? 44 : 108, small ? 7 : 16]].forEach(function (b) {
        el("path", { d: "M" + (sx0 + b[0] + rake) + " " + y + "h" + b[1] + "l" + (-rake) + " " + h + "h" + (-b[1]) + "z",
                     fill: grad("r" + b[0], [[0, "#ffffff", 0.50], [1, "#ffffff", 0.05]]) }, pane);
      });
      el("rect", { x: x + 1.25, y: y + 1.25, width: w - 2.5, height: h - 2.5, rx: Math.max(0, rx - 1.25), "class": "lens__rim",
                   stroke: grad("m", [[0, "#ffffff", 1], [0.35, "#ffffff", 0.7], [1, "#ffffff", 0.95]]) }, svg);
      el("rect", { x: x + 0.5, y: y + 0.5, width: w - 1, height: h - 1, rx: rx, "class": "lens__edge" }, svg);

      if (o.band) {
        text(x - 10, y + 5, "lens__end", whole(o.hi), "end");
        text(x - 10, y + h + (h < 22 ? 9 : 4), "lens__end", whole(o.lo), "end");
        // Etch a name on the pane in whichever corner the line leaves free.
        if (o.labels.worth && h > 44) {
          var tw = o.labels.worth.length * (small ? 6.6 : 7.4) + 30;
          var spots = [[x + 18, y + h - 16, "start"], [x + 18, y + 27, "start"], [x + w - 18, y + h - 16, "end"], [x + w - 18, y + 27, "end"]];
          for (var q = 0; q < spots.length; q++) {
            var sx = spots[q][2] === "end" ? spots[q][0] - tw : spots[q][0], sy = spots[q][1];
            var hit = pts.some(function (p, i) { return X(i) > sx - 14 && X(i) < sx + tw + 8 && Math.abs(Y(p.close) - (sy - 5)) < 20; });
            if (!hit) { text(spots[q][0], sy, "lens__etch", o.labels.worth, spots[q][2]); break; }
          }
        }
      } else {
        text(x - 10, y + h / 2 + 5, "lens__end", whole(o.mid), "end");
      }
    } else {
      el("use", { href: "#" + id + "p" }, svg);
    }

    // The printed scale's own figures, wherever they do not collide.
    axis.forEach(function (v) {
      if (ends.some(function (e) { return Math.abs(e - Y(v)) < 19; })) return;
      text(L - 32, Y(v) + 4.5, "lens__scale", whole(v), "end");
    });

    // Today's price: a pointer in the one signal colour.
    var py = Y(o.price), px = X(pts.length - 1), tx = L + pw + 26, th = small ? 24 : 28;
    var label = money(o.price), lw = tagW;
    el("path", { d: "M" + px + " " + r1(py) + "H" + (tx - 8), "class": "lens__lead" }, svg);
    el("circle", { cx: px, cy: r1(py), r: 4.5, "class": "lens__dot" }, svg);
    el("path", { d: "M" + (tx - 9) + " " + r1(py) + "l9 " + (-th / 2) + "h" + lw + "v" + th + "h" + (-lw) + "z", "class": "lens__tag" }, svg);
    text(tx + lw / 2 - 1, py + 5, "lens__price", label, "middle");

    // Dates along the foot.
    var slots = small ? 3 : 5;
    for (var c = 0; c < slots; c++) {
      var ix = Math.round(c / (slots - 1) * (pts.length - 1)), last = c === slots - 1;
      text(X(ix), H - 6, "lens__scale", last ? (o.labels.today || "Today") : dateText(pts[ix].date, { month: "short", year: c ? undefined : "numeric" }),
           last ? "end" : c ? "middle" : "start");
    }

    var cur = node("lens__cursor"), pip = node("", "i"), tip = node("lens__tip");
    cur.hidden = tip.hidden = true; cur.appendChild(pip); host.appendChild(cur); host.appendChild(tip);
    var leave = function () { cur.hidden = tip.hidden = true; };
    host.onpointermove = function (e) {
      var r = host.getBoundingClientRect(), zoom = r.width / W || 1;
      var i = Math.round(((e.clientX - r.left) / zoom - L) / pw * (pts.length - 1));
      if (i < 0 || i >= pts.length) return leave();
      cur.hidden = tip.hidden = false;
      cur.style.left = X(i) + "px"; cur.style.top = T + "px"; cur.style.height = ph + "px";
      pip.style.top = (Y(pts[i].close) - T) + "px";
      tip.style.left = Math.max(80, Math.min(W - 80, X(i))) + "px";
      tip.textContent = "";
      var s = node("", "span"); s.textContent = dateText(pts[i].date, { month: "short", day: "numeric", year: "numeric" });
      tip.appendChild(s); tip.appendChild(document.createTextNode(money(pts[i].close)));
    };
    host.onpointerleave = leave;
  }

  // The home page example: an invented company, labelled as an example.
  function setupSpecimen() {
    var host = document.getElementById("specimenLens");
    if (!host) return;
    // Weekly closes, then filled in to daily ones with a small fixed wobble.
    var wk = [117,119,116,121,125,123,129,134,131,138,142,139,145,141,148,144,149,143,137,140,132,128,131,124,119,122,
              114,109,113,106,101,104,97,92,96,89,93,86,82,87,80,84,78,81,76,80,83,79,85,82,86,84];
    var y = [], seed = 7;
    for (var i = 0; i < wk.length - 1; i++) for (var j = 0; j < 5; j++) {
      seed = (seed * 16807) % 2147483647;
      y.push(wk[i] + (wk[i + 1] - wk[i]) * j / 5 + (seed / 2147483647 - 0.5) * 3.2);
    }
    y.push(84);
    var end = Date.now(), gap = 364 * 864e5 / (y.length - 1), lab = host.dataset;
    lens(host, {
      points: y.map(function (v, i) { return { date: new Date(end - (y.length - 1 - i) * gap).toISOString().slice(0, 10), close: v }; }),
      lo: 96, hi: 128, price: 84,
      labels: { worth: lab.worth, today: lab.today, aria: "Example chart: the price rises from $117 to about $149, then falls to $84, below an estimated range of $96 to $128." }
    });
  }

  window.ValusGlass = { lens: lens, specimen: setupSpecimen };

  function boot() { setupViewState(); setupSpecimen(); setupRefraction(); }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", boot); else boot();
})();
