/* ══════════════════════════════════════════════════════════════════════════
   model.js: the valuation sheet on the stock page.

   run() is the same calculation as run() in valuation.py, so a slider answers
   the moment it moves.  The server sends the facts and the starting
   assumptions; _valuation_test.py checks that both versions give the same
   number.  Change one and you must change the other.
   ══════════════════════════════════════════════════════════════════════════ */
(function (root) {
  "use strict";

  /* ── 1. The model ──────────────────────────────────────────────────────── */

  var YEARS = 10, HOLD = 5, ROE_YEARS = 3, MIN_SPREAD = 0.025;
  var KEYS = ["growth", "margin", "discount_rate", "terminal_growth"];
  var LIMITS = {
    cash_flow:  { growth: [-0.30, 0.80], margin: [0, 0.80], discount_rate: [0.05, 0.25], terminal_growth: [0, 0.045] },
    book_value: { growth: [-0.10, 0.30], margin: [0, 0.50], discount_rate: [0.05, 0.25], terminal_growth: [0, 0.045] }
  };

  function clampAll(method, a) {
    var out = {};
    KEYS.forEach(function (k) {
      var l = LIMITS[method][k];
      out[k] = Math.max(l[0], Math.min(l[1], a[k]));
    });
    out.terminal_growth = Math.min(out.terminal_growth, out.discount_rate - MIN_SPREAD);
    return out;
  }

  function fade(from, to, y) {
    return y <= HOLD ? from : from + (to - from) * (y - HOLD) / (YEARS + 1 - HOLD);
  }

  function cashFlow(f, a) {
    var g = a.growth, m = a.margin, r = a.discount_rate, tg = a.terminal_growth;
    var rLong = r > f.market_rate ? (r + f.market_rate) / 2 : r;
    var rev = f.revenue, losses = 0, factor = 1, pvSum = 0, years = [];
    for (var y = 1; y <= YEARS; y++) {
      var gy = fade(g, tg, y);
      var ry = y <= 5 ? r : r + (rLong - r) * (y - 5) / 5;
      var prev = rev; rev = rev * (1 + gy);
      var my = f.margin_now + (m - f.margin_now) * Math.min(y / f.margin_years, 1);
      var profit = rev * my;
      var taxRate = f.tax_now + (f.tax_long - f.tax_now) * y / YEARS;
      var used = Math.min(losses, Math.max(profit, 0));
      losses = losses - used + Math.max(-profit, 0);
      var tax = Math.max(profit - used, 0) * taxRate;
      var reinvest = Math.max(rev - prev, 0) / f.sales_to_capital;
      var cash = profit - tax - reinvest;
      var pv = cash * factor / Math.sqrt(1 + ry);
      factor = factor / (1 + ry);
      pvSum += pv;
      years.push({ year: y, growth: gy, sales: rev, margin: my, profit: profit, tax: tax, reinvested: reinvest, cash: cash, pv: pv });
    }
    var after = rev * (1 + tg) * m * (1 - f.tax_long) * (1 - Math.min(tg / (rLong + f.edge), 0.8));
    var pvTerminal = after / (rLong - tg) * factor * Math.sqrt(1 + rLong);
    var ev = pvSum + pvTerminal;
    var equity = ev * f.survival + f.cash - f.debt - f.other_claims;
    return { ev: ev, equity: equity, pvCash: pvSum, pvTerminal: pvTerminal, years: years };
  }

  function bookValue(f, a) {
    var ke = a.discount_rate, tg = a.terminal_growth, book = f.book, longRun = ke + f.edge, pvSum = 0, years = [];
    for (var y = 1; y <= YEARS; y++) {
      var ry = fade(f.margin_now + (a.margin - f.margin_now) * Math.min(y / ROE_YEARS, 1), longRun, y);
      var earned = book * ry, pv = (earned - book * ke) / Math.pow(1 + ke, y), gy = fade(a.growth, tg, y);
      pvSum += pv;
      years.push({ year: y, growth: gy, sales: book, margin: ry, profit: earned, tax: 0, reinvested: book * gy, cash: earned - book * gy, pv: pv });
      book *= 1 + gy;
    }
    var pvTerminal = book * (longRun - ke) / (ke - tg) / Math.pow(1 + ke, YEARS);
    var equity = f.book + pvSum + pvTerminal;
    return { ev: equity, equity: equity, pvCash: pvSum, pvTerminal: pvTerminal, years: years };
  }

  function run(facts, assumptions) {
    var a = clampAll(facts.method, assumptions);
    var out = (facts.method === "book_value" ? bookValue : cashFlow)(facts, a);
    out.assumptions = a;
    out.value = Math.max(out.equity / facts.shares, 0);
    return out;
  }

  if (typeof module !== "undefined" && module.exports) { module.exports = { run: run }; return; }

  /* ── 2. The sheet ──────────────────────────────────────────────────────── */

  var S = null;     // what is on screen: {d, model, facts, base, now}
  var id = function (x) { return document.getElementById(x); };
  var pct = function (v, dp) { return (Math.round(v * 1000) / 10).toFixed(dp == null ? 1 : dp) + "%"; };
  // Three figures are plenty for a forecast: $906B, not $905.90B.
  var big = function (v) {
    var a = Math.abs(v), u = a >= 1e12 ? [1e12, "T"] : a >= 1e9 ? [1e9, "B"] : a >= 1e6 ? [1e6, "M"] : [1, ""], n = a / u[0];
    return "$" + n.toFixed(n >= 100 ? 0 : n >= 10 ? 1 : 2) + u[1];
  };
  var money = function (v) { return (v < 0 ? "\u2212" : "") + big(v); };
  var tr = function (key, text) { return typeof t === "function" ? t(key, text) : text; };
  var fromPct = function (o) { var r = {}; KEYS.forEach(function (k) { r[k] = o[k] / 100; }); return r; };
  var lever = function (k) { return S.model.levers.filter(function (l) { return l.key === k; })[0]; };

  function caseOf(which) {
    if (which === "base") return Object.assign({}, S.base);
    if (which === "price") {
      if (S.model.price_needs) return fromPct(S.model.price_needs.assumptions);
      return S.model.implied_growth_pct == null ? null
        : Object.assign({}, S.base, { growth: S.model.implied_growth_pct / 100 });
    }
    var out = {};
    KEYS.forEach(function (k) { out[k] = lever(k)[which === "low" ? "low_case" : "high_case"] / 100; });
    return out;
  }

  function render(d) {
    var ready = !!(d.model && d.dcf_recompute_basis && d.dcf_recompute_basis.facts && !d.extreme_mos_flag);
    ["sheet", "sumsCard"].forEach(function (x) { if (id(x)) id(x).classList.toggle("hidden", !ready); });
    var none = id("sheetNone");
    if (none) {
      none.classList.toggle("hidden", ready);
      id("sheetNoneText").textContent = ready ? "" : noneText(d);
    }
    S = null;
    renderChecks(d, ready);
    if (!ready) { id("sanity").classList.add("hidden"); return; }
    var basis = d.dcf_recompute_basis;
    S = { d: d, model: d.model, facts: basis.facts, base: fromPct(basis.base), now: fromPct(basis.base) };
    renderLevers();
    renderCases();
    document.querySelectorAll("[data-start]").forEach(function (b) {
      b.onclick = function () { start(b.dataset.start); };
    });
    renderNeeds();
    renderSanity();
    update();
  }

  function noneText(d) {
    if (d.extreme_mos_flag) return "The figures for this company do not fit together, so VALUS does not show a value it cannot stand behind.";
    var text = (d.dcf_warning || "There is not enough sales or profit yet to value this company.") + " VALUS does not guess a fair value.";
    if (d.multiples_val != null) text += " As a rough guide only, similar companies' prices would put it near " + fmtPrice(d.multiples_val) + ".";
    return text;
  }

  /* Slide everything to a starting point together: the handles, the glass and
     the number all move as one. */
  var moving = 0;
  function start(which) {
    var to = caseOf(which), from = S.now, my = ++moving, t0 = null;
    if (!to) return;
    var still = document.documentElement.classList.contains("rm-on") ||
      (root.matchMedia && root.matchMedia("(prefers-reduced-motion: reduce)").matches);
    var place = function (part) {
      S.now = {};
      KEYS.forEach(function (k) { S.now[k] = part >= 1 ? to[k] : from[k] + (to[k] - from[k]) * part; syncLever(k); });
      update();
    };
    if (still) return place(1);
    root.requestAnimationFrame(function step(ts) {
      if (my !== moving || !S) return;
      t0 = t0 || ts;
      var x = Math.min(1, (ts - t0) / 420);
      place(1 - Math.pow(1 - x, 3));
      if (x < 1) root.requestAnimationFrame(step);
    });
  }

  /* The sanity check: what has to come true for today's price to be right, set
     next to what VALUS expects and where the company is now. */
  function renderSanity() {
    var d = S.d, m = S.model, need = m.price_needs, host = id("sanity"), price = d.current_price;
    var over = price > d.iv_range_high, under = price < d.iv_range_low;
    var show = m.method === "cash_flow" && (need ? true : over);
    host.classList.toggle("hidden", !show);
    if (!show) return;
    var b = function (s) { return "<strong>" + escHtml(s) + "</strong>"; };
    var cents = function (v) { return (v < 0 ? "\u2212" : "") + Math.abs(Math.round(v)) + "\u00a2"; };
    var name = escHtml(String(d.company_name || d.ticker).replace(/,? (Inc|Corp|Corporation|Company|Ltd|Limited|plc|PLC|N\.V|S\.A)\.?$/, ""));
    // Someone who opened a link with their own numbers is compared with those.
    var words = function (g) { return (g < 0 ? "a fall of " : "growth of ") + b(pct(Math.abs(g))); };
    var mine = S.base, own = (m.changed || []).length > 0, expects = own ? "Your numbers say " : "VALUS expects ", lead;
    if (!need) {
      lead = "Nothing in the model gets " + name + " to " + b(fmtPrice(price)) + ", not even sales growing 80% a year.";
    } else {
      var a = fromPct(need.assumptions), g = pct(a.growth), grew = need.moved.indexOf("growth") >= 0, keeps = need.moved.indexOf("margin") >= 0;
      if (over || keeps) {
        lead = "For " + name + " to be worth " + b(fmtPrice(price)) + ", " +
          (grew ? "sales would have to grow " + b(g + " a year") + " for five years" : "") + (grew && keeps ? ", and " : "") +
          (keeps ? "it would have to make " + b(cents(a.margin * 100)) + " of profit on every $1 it sells. Today it " +
            (need.margin_now_pct < 0 ? "loses " : "makes ") + b(cents(Math.abs(need.margin_now_pct))) + "."
            : ". " + expects + words(mine.growth) + ".");
      } else if (a.growth < 0) {
        lead = "Today's price makes sense even if sales shrink " + b(pct(-a.growth) + " a year") + " for five years. " + expects + words(mine.growth) + ".";
      } else {
        lead = "Today's price " + (under ? "only needs" : "needs") + " sales to grow " + b(g + " a year") + " for five years. " + expects + words(mine.growth) + ".";
      }
    }
    var times = need ? need.sales_year_ten_needed / need.sales_now : 0;
    if (over && times >= 3) lead += " In ten years it would be selling about " + b(Math.round(times) + " times") + " what it sells now.";
    id("sanityLead").innerHTML = lead;

    id("sanitySide").classList.toggle("hidden", !need);
    if (need) {
      var last = (m.growth_sources || []).filter(function (s) { return /latest year/.test(s.name); })[0];
      var row = function (label, small, cells, bold) {
        return '<tr><th scope="row">' + label + (small ? "<small>" + small + "</small>" : "") + "</th>" + cells.map(function (c, i) {
          return "<td>" + (bold && i === 2 ? "<strong>" + c + "</strong>" : c) + "</td>";
        }).join("") + "</tr>";
      };
      id("sanityTable").innerHTML = "<thead><tr><td></td>" + [tr("sanity.now", "Now"), own ? "Your numbers" : tr("sanity.valus", "VALUS expects"), tr("sanity.price", "The price needs")]
        .map(function (h) { return '<th scope="col">' + escHtml(h) + "</th>"; }).join("") + "</tr></thead><tbody>" +
        row("Sales growth", "a year, for five years", [last ? last.growth_pct.toFixed(1) + "%" : "&ndash;", pct(mine.growth), pct(a.growth)], grew) +
        row("Profit", "on each $1 of sales", [cents(need.margin_now_pct), cents(mine.margin * 100), cents(a.margin * 100)], keeps) +
        row("Yearly sales", "now, and in ten years", [big(need.sales_now), big(need.sales_year_ten), big(need.sales_year_ten_needed)], grew) + "</tbody>";
      id("sanityBtn").addEventListener("click", showSheet);
    }

    var why = d.dcf_confidence !== "high" ? (d.dcf_confidence_reasons || []).slice(0, 3) : [];
    id("sanityWhy").classList.toggle("hidden", !why.length);
    id("sanityWhyTitle").textContent = "Why confidence is " + (d.dcf_confidence || "low");
    id("sanityWhyList").innerHTML = why.map(function (w) { return "<li>" + escHtml(w) + "</li>"; }).join("");
    id("sanityMissing").classList.toggle("hidden", !d.not_counted);
    id("sanityMissingText").textContent = d.not_counted || "";
  }

  // The sliders live on the first tab, so open it before going there.
  function showSheet() {
    if (typeof switchTickerTab === "function") switchTickerTab("dcf");
    id("sheet").scrollIntoView({ block: "start", behavior: root.matchMedia && root.matchMedia("(prefers-reduced-motion: reduce)").matches ? "auto" : "smooth" });
  }

  function renderNeeds() {
    var g = S.model.implied_growth_pct, l = lever("growth"), btn = id("shNeedsBtn"), need = S.model.price_needs;
    if (need && need.moved.join() !== "growth") {
      btn.classList.remove("hidden");
      id("shNeedsText").textContent = need.text;
      btn.textContent = tr("sanity.try", "Try these numbers");
      return;
    }
    var what = S.model.method === "book_value" ? "book value" : "sales";
    btn.classList.toggle("hidden", g == null);
    if (g == null) {
      id("shNeedsText").textContent = "No growth rate gets to today's price by itself. It would also take higher margins or less risk.";
      return;
    }
    id("shNeedsText").textContent = "Today's price needs " + what + " to grow " + g.toFixed(1) + "% a year. VALUS expects " + l["default"].toFixed(1) + "%.";
    btn.textContent = "Try " + g.toFixed(1) + "%";
  }

  /* The four assumptions.  The track is plain; the dark part shows how far the
     reader has moved away from VALUS. */
  function renderLevers() {
    var host = id("shLevers");
    host.innerHTML = S.model.levers.map(function (l) {
      var name = escHtml(tr("lever." + S.model.method + "." + l.key, l.label));
      return '<div class="lever" data-lever="' + l.key + '">' +
        '<label class="lever__name" for="lv-' + l.key + '">' + name + " <small>" + escHtml(l.meaning) + "</small></label>" +
        '<span class="lever__box"><input id="lv-' + l.key + '" type="number" inputmode="decimal" step="0.1" min="' + l.min + '" max="' + l.max + '"/><span aria-hidden="true">%</span></span>' +
        '<div class="lever__track"><i class="lever__moved" aria-hidden="true"></i><i class="lever__start" aria-hidden="true"></i>' +
        '<input type="range" class="lever__range" aria-label="' + name + ', percent" min="' + l.min + '" max="' + l.max + '" step="0.1"/></div>' +
        '<p class="lever__why">' + "VALUS uses " + l["default"].toFixed(1) + "%: " + escHtml(l.why) + '</p><span class="lever__effect"></span></div>';
    }).join("");
    host.querySelectorAll(".lever").forEach(function (row) {
      var k = row.dataset.lever, range = row.querySelector('[type="range"]'), box = row.querySelector('[type="number"]');
      range.oninput = function () { moving++; S.now[k] = snap(k, +range.value / 100); syncLever(k); update(); };
      box.onchange = function () {
        var l = lever(k), v = parseFloat(box.value);
        moving++;
        S.now[k] = isFinite(v) ? snap(k, Math.max(l.min, Math.min(l.max, v)) / 100) : S.base[k];
        syncLever(k); update();
      };
      box.onkeydown = function (e) { if (e.key === "Enter") box.blur(); };
      syncLever(k);
    });
  }

  // The starting figure has more decimals than the slider's steps, so landing
  // on it by hand has to count as being back at the start.
  function snap(k, v) { return Math.abs(v - S.base[k]) < 0.0005 ? S.base[k] : v; }

  function syncLever(k) {
    var row = document.querySelector('.lever[data-lever="' + k + '"]');
    if (!row) return;
    var range = row.querySelector('[type="range"]'), box = row.querySelector('[type="number"]'), l = lever(k);
    var at = function (v) { return Math.max(0, Math.min(1, (v * 100 - l.min) / (l.max - l.min))); };
    var a = at(S.base[k]), b = at(S.now[k]);
    range.value = S.now[k] * 100;
    box.value = (S.now[k] * 100).toFixed(1);
    row.style.setProperty("--start", a);
    // Too close to the handle to see: drop the mark, not half of it.
    row.classList.toggle("is-near", Math.abs(a - b) < 0.07);
    row.style.setProperty("--from", Math.min(a, b));
    row.style.setProperty("--to", Math.max(a, b));
  }

  // What each change is worth on its own, in dollars a share
  function effects() {
    var base = run(S.facts, S.base).value;
    KEYS.forEach(function (k) {
      var el = document.querySelector('.lever[data-lever="' + k + '"] .lever__effect');
      if (!el) return;
      var moved = Math.abs(S.now[k] - S.base[k]) >= 0.0005, a = Object.assign({}, S.base);
      a[k] = S.now[k];
      var diff = moved ? run(S.facts, a).value - base : 0;
      // Whole dollars next to a whole-dollar headline, cents next to cents.
      var size = Math.abs(diff), text = base >= 100 ? Math.round(size).toLocaleString("en-US") : size.toFixed(2);
      el.textContent = size < 0.005 ? "" : +text === 0 ? "Under $1 a share"
        : (diff > 0 ? "+$" : "\u2212$") + text + " a share";
      el.className = "lever__effect" + (diff > 0 ? " is-up" : " is-down");
    });
  }

  function sameAs(a) {
    return a && KEYS.every(function (k) { return Math.abs(a[k] - S.now[k]) < 0.0006; });
  }

  // The server's rule (valuation.verdict), so the word follows the reader's
  // numbers too.
  function verdictOf(value, lo, hi, price) {
    if (!price) return null;
    if (lo <= price && price <= hi) return "fair_value";
    var up = value / price - 1, low = S.d.dcf_confidence === "low";
    if (up > 0) return up >= 0.4 && !low ? "deep_discount" : "discount";
    return up >= -0.25 ? "growth" : up >= -0.5 || low ? "excellence" : "miracle";
  }

  function gapText(value, price) {
    if (!price) return "";
    var g = (value / price - 1) * 100;
    return Math.abs(g) < 0.5 ? "The same as today's price" : Math.abs(g).toFixed(0) + "% " + (g > 0 ? "above" : "below") + " today's price";
  }

  function update() {
    if (!S) return;
    var out = run(S.facts, S.now), price = S.d.current_price, atBase = sameAs(S.base);
    // The headline and its range are rounded once, on the server.  Show those
    // same figures until the reader changes something.
    var value = atBase ? S.d.intrinsic_value : out.value;
    var side = function (which) {
      if (atBase) return which === "low_case" ? S.d.iv_range_low : S.d.iv_range_high;
      var a = {};
      KEYS.forEach(function (k) { a[k] = S.now[k] + (lever(k)[which] - lever(k)["default"]) / 100; });
      return run(S.facts, a).value;
    };
    var lo = side("low_case"), hi = side("high_case");
    var tier = verdictOf(value, lo, hi, price);
    id("shValue").textContent = fmtPriceCompact(value);
    id("shLabel").textContent = atBase ? tr("sheet.valus", "VALUS says it is worth")
      : sameAs(caseOf("low")) ? tr("sheet.low", "In the cautious case it is worth")
      : sameAs(caseOf("high")) ? tr("sheet.high", "In the hopeful case it is worth")
      : tr("sheet.yours", "On your numbers it is worth");
    var word = id("shVerdict");
    word.textContent = tier ? tr("tier." + tier + ".label", TIERS[tier][0]) : "";
    word.className = "sheet__verdict" + (tier ? " is-" + TIERS[tier][1] : "");
    id("shGap").textContent = gapText(value, price);
    document.querySelectorAll("[data-start]").forEach(function (b) {
      b.setAttribute("aria-pressed", String(!!sameAs(caseOf(b.dataset.start))));
    });
    gauge(lo, hi, price);
    effects();
    sums(out, value);
  }

  var TIERS = {
    deep_discount: ["Deeply Undervalued", "up"], discount: ["Undervalued", "up"], fair_value: ["Fairly Valued", "even"],
    growth: ["Modestly Overvalued", "over"], excellence: ["Overvalued", "over"], miracle: ["Deeply Overvalued", "down"]
  };

  // One line from zero.  The glass is the range and slides as the reader
  // drags; the orange mark is today's price and stays where it is.
  function gauge(lo, hi, price) {
    var top = Math.max(S.d.iv_range_high * 1.3, (price || 0) * 1.3, hi * 1.04);
    var at = function (v) { return Math.max(0, Math.min(100, v / top * 100)) + "%"; };
    var g = id("shGauge");
    g.style.setProperty("--lo", at(lo));
    g.style.setProperty("--hi", at(hi));
    g.style.setProperty("--p", at(price || 0));
    id("shRange").textContent = fmtBand(lo, hi);
    id("shPrice").textContent = fmtPrice(price);
  }

  /* The same model, four ways */
  function renderCases() {
    var cols = [["low", tr("case.low", "Cautious")], ["base", "VALUS"], ["high", tr("case.high", "Hopeful")],
                ["price", tr("case.price", "What the price needs")]];
    var runs = cols.map(function (c) { var a = caseOf(c[0]); return a ? run(S.facts, a) : null; });
    var price = S.d.current_price, moved = (S.model.price_needs || {}).moved || ["growth"];
    var row = function (label, cell, cls) {
      return "<tr" + (cls ? ' class="' + cls + '"' : "") + '><th scope="row">' + escHtml(label) + "</th>" +
        runs.map(function (r, i) { return "<td>" + (r ? cell(r, cols[i][0]) : "&ndash;") + "</td>"; }).join("") + "</tr>";
    };
    // The two ends are the range at the top of the page, rounded the same way.
    var known = { low: S.d.iv_range_low, base: S.d.intrinsic_value, high: S.d.iv_range_high, price: price };
    var worth = function (r, c) { return known[c] == null ? r.value : known[c]; };
    id("casesTable").innerHTML = "<thead><tr><td></td>" + cols.map(function (c) { return '<th scope="col">' + escHtml(c[1]) + "</th>"; }).join("") + "</tr></thead><tbody>" +
      S.model.levers.map(function (l) {
        return row(tr("lever." + S.model.method + "." + l.key, l.label), function (r, c) {
          var v = pct(r.assumptions[l.key]);
          return c === "price" && moved.indexOf(l.key) >= 0 ? "<strong>" + v + "</strong>" : v;
        });
      }).join("") +
      row(tr("case.worth", "Worth per share"), function (r, c) { return fmtPriceCompact(worth(r, c)); }, "is-total") +
      row(tr("case.gap", "Against today's price"), function (r, c) {
        var g = (worth(r, c) / price - 1) * 100;
        return c === "price" ? "0%" : (g > 0 ? "+" : "\u2212") + Math.abs(g).toFixed(0) + "%";
      }) + "</tbody>";
    id("casesNote").textContent = runs[3] && moved.indexOf("margin") >= 0
      ? (moved.length > 1 ? "No growth rate gets to today's price by itself. So the last column also gives the company a 30% profit margin, close to what Apple makes."
        : "No growth rate gets to today's price by itself. The last column shows how much more profitable it would have to be instead.")
      : runs[3]
      ? "The last column keeps VALUS's other three assumptions and asks how fast growth would have to be for today's price to be right."
      : "No growth rate in the model gets to today's price by itself. It would also take higher margins or lower risk.";
  }

  /* How it adds up: ten years of cash, then the sum down to one share */
  function sums(out, value) {
    var book = S.facts.method === "book_value", f = S.facts;
    var bars = out.years.map(function (y) { return { a: book ? y.profit : y.cash, b: y.pv }; });
    var max = Math.max.apply(null, bars.map(function (b) { return Math.max(b.a, b.b, 0); })) || 1;
    var h = function (v) { return Math.max(0, v) / max * 100; };
    id("sumsChart").innerHTML = bars.map(function (b, i) {
      return '<div class="bar"><span class="bar__val">' + big(b.a) + '</span><div class="bar__pair"><i style="height:' + h(b.a) + '%"></i><i class="bar__now" style="height:' + h(b.b) + '%"></i></div><span class="bar__yr">' + (i + 1) + "</span></div>";
    }).join("");
    id("sumsKey").innerHTML = book
      ? '<span><i></i>Profit that year</span><span><i class="is-now"></i>The part above the discount rate, in today\'s money</span>'
      : '<span><i></i>Cash left over that year</span><span><i class="is-now"></i>The same cash in today\'s money</span>';

    var lines = book ? [
      ["Book value today", "What shareholders own after every debt is paid", f.book],
      ["Extra profit, years 1 to 10", "Profit above the discount rate, in today's money", out.pvCash],
      ["Extra profit after year 10", "Everything later, in today's money", out.pvTerminal]
    ] : [
      ["Cash from years 1 to 10", "In today's money", out.pvCash],
      ["Cash after year 10", "Everything later, in today's money", out.pvTerminal],
      f.survival < 1 ? ["Risk that it fails", "It is losing money today, so " + pct(1 - f.survival, 0) + " is taken off", -out.ev * (1 - f.survival)] : null,
      ["Add its cash", "", f.cash],
      ["Take away its debt", f.other_claims > 0 ? "And what other owners are due" : "", -(f.debt + f.other_claims)]
    ].filter(Boolean);
    id("sumsList").innerHTML = lines.map(function (l) {
      return "<div><dt>" + l[0] + (l[1] ? "<small>" + l[1] + "</small>" : "") + "</dt><dd>" + money(l[2]) + "</dd></div>";
    }).join("") +
      '<div class="is-total"><dt>Worth of the whole company</dt><dd>' + money(out.equity) + "</dd></div>" +
      '<div class="is-total"><dt>Per share<small>Divided by ' + big(f.shares).replace("$", "") + " shares</small></dt><dd>" + fmtPrice(value) + "</dd></div>";

    var heads = book ? ["Year", "Book value", "Growth", "Return", "Profit", "Paid out", "Extra, today"]
      : ["Year", "Sales", "Growth", "Margin", "Profit", "Tax", "Reinvested", "Cash", "Cash, today"];
    id("yearsTable").innerHTML = "<thead><tr>" + heads.map(function (x) { return '<th scope="col">' + x + "</th>"; }).join("") + "</tr></thead><tbody>" +
      out.years.map(function (y) {
        var c = book ? [y.year, big(y.sales), pct(y.growth), pct(y.margin), big(y.profit), money(y.cash), money(y.pv)]
          : [y.year, big(y.sales), pct(y.growth), pct(y.margin), money(y.profit), money(y.tax), money(y.reinvested), money(y.cash), money(y.pv)];
        return "<tr>" + c.map(function (v) { return "<td>" + v + "</td>"; }).join("") + "</tr>";
      }).join("") + "</tbody>";
  }

  /* How well it holds up: things the reader can check the estimate against */
  function renderChecks(d, ready) {
    var host = id("checksList"), m = d.model || {}, rows = [];
    if (!host) return;
    if (ready) {
      var c = m.chance_worth_more_pct;
      if (c != null) {
        rows.push(["Chance it is worth more than the price", (c < 5 ? "Under 5%" : c > 95 ? "Over 95%" : "About " + c + "%"),
          "VALUS reruns the model " + Number(m.runs).toLocaleString("en-US") + " times with the four assumptions moved at random around its own. This is how often the answer beat today's price."]);
      }
      if (m.cash_check && m.cash_check.reported > 0) {
        var k = m.cash_check, near = Math.abs(k.model_year_one / k.reported - 1);
        rows.push(["Cash next year, against last year's", big(k.model_year_one) + " against " + big(k.reported),
          near <= 0.25 ? "The forecast starts close to what the company really reported."
            : k.model_year_one > k.reported ? "The model starts higher than the company reported. It spreads investment over time, so a year of heavy spending counts for less."
            : "The model starts lower than the company reported. It assumes more has to be put back in to grow."]);
      }
    }
    if (d.analyst_target != null) {
      rows.push(["Analysts' average target", fmtPrice(d.analyst_target),
        "From " + (d.analyst_count || "several") + " analysts, for a year from now. VALUS shows it and does not use it."]);
    }
    if (ready && d.multiples_val != null) {
      rows.push(["Valued like similar companies", fmtPrice(d.multiples_val), "From " + String(d.multiples_method || "usual price ratios").replace(/\s*\(.*/, "") + " and what its sector usually trades at. Shown and not used."]);
    }
    if (ready && m.after_year_ten_pct != null) {
      rows.push(["Value that comes after year 10", Math.round(m.after_year_ten_pct) + "%", m.after_year_ten_pct > 70
        ? "Most of it. Small changes to the discount rate or long-run growth move the estimate a lot."
        : "The lower this is, the less the estimate leans on the distant future."]);
    }
    var word = { better: "Undervalued", fair: "Fairly valued", worse: "Overvalued" };
    var flips = ((d.what_would_flip || {}).rows || []).map(function (r) {
      return word[r.key] + (r.delta_pct < 0 ? " if the price falls " : " if the price rises ") +
        (r.key === "fair" ? "to " : r.delta_pct < 0 ? "below " : "above ") + r.needs.replace(/^[^$]*/, "");
    });
    if (ready && flips.length) rows.push(["What would change the verdict", "", flips.join(". ") + "."]);
    id("checksTitle").textContent = ready ? tr("checks.title", "How well it holds up") : tr("checks.other", "What others say");
    host.innerHTML = rows.map(function (r) {
      return "<div><dt>" + escHtml(r[0]) + "</dt>" + (r[1] ? "<dd>" + escHtml(r[1]) + "</dd>" : "") + "<p>" + escHtml(r[2]) + "</p></div>";
    }).join("");
    id("checksCard").classList.toggle("hidden", !rows.length);
  }

  root.ValusModel = {
    run: run, render: render,
    // The live price tick: redraw against the new price without losing the
    // reader's own assumptions.
    refresh: function () { if (S) { renderCases(); update(); } }
  };
})(typeof window !== "undefined" ? window : globalThis);
