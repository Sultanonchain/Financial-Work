"""
VALUS for AI agents and other programs.

Three doors into the same answer the stock page shows, all free and without a
sign-in:

    /stocks/<ticker>.md      plain text (Markdown)
    /api/v1/...              JSON, described by /openapi.json
    /mcp                     a Model Context Protocol server

plus the signposts agents look for first: /llms.txt and /llms-full.txt.

Nothing here values anything. `init()` is handed functions by app.py, and every
figure comes from the payload /api/analyze already produced, so a person and an
agent asking about the same company always get the same number.

No cookies are read and nothing is written, which is what makes it safe to let
any website or program call these routes.
"""
import json
import math
import time

from flask import Response, redirect, request

import guide
import valuation

DISCLAIMER = "Educational estimate from public data. Not financial advice, and it can be wrong."
LEVERS = valuation.LEVERS
MAX_COMPARE = 4
COMPARE_SECONDS = 35      # stop starting new companies after this long


class AgentError(Exception):
    def __init__(self, status, code, message):
        super().__init__(message)
        self.status, self.code, self.message = status, code, message


def _json(data, status=200):
    # Flask sorts keys; here the order is the message, with the summary early on.
    return Response(json.dumps(data, ensure_ascii=False), status=status, mimetype="application/json")


# ── Words and numbers ───────────────────────────────────────────────────────

def _money(v, ccy="USD"):
    if v is None:
        return "n/a"
    digits = 0 if isinstance(v, int) else 2
    text = f"{abs(v):,.{digits}f}"
    return ("-" if v < 0 else "") + (f"${text}" if ccy == "USD" else f"{text} {ccy}")


def _round_money(v):
    """The way the page rounds a value: whole dollars once it is worth a few."""
    return None if v is None else (round(v) if abs(v) >= 100 or float(v).is_integer() else round(v, 2))


def _pct(v, sign=False):
    return "n/a" if v is None else f"{v:+.0f}%" if sign else f"{v:.1f}%"


def _gap(value, price):
    return round((value / price - 1) * 100, 1) if value is not None and price else None


def _gap_words(gap):
    if gap is None:
        return ""
    if abs(gap) < 0.5:
        return "the same as the price"
    return f"{abs(gap):.0f}% {'above' if gap > 0 else 'below'} the price"


def _stamp_words(stamp):
    try:
        t = time.strptime(stamp, "%Y-%m-%dT%H:%M:%SZ")
        return time.strftime("%d %B %Y, %H:%M UTC", t).lstrip("0")
    except (TypeError, ValueError):
        return None


# ── The answer ──────────────────────────────────────────────────────────────

def brief(d, site):
    """The /api/analyze payload as a short answer with names that explain
    themselves. This is the one shape every door hands out."""
    t, ccy = d["ticker"], d.get("trading_currency") or d.get("currency") or "USD"
    price, page = d.get("current_price"), f"{site}/stocks/{d['ticker'].lower()}"
    name = d.get("company_name") or t
    out = {
        "summary": "", "ticker": t, "name": name,
        "kind": "fund" if d.get("is_etf") else "stock",
        "sector": d.get("sector") or None, "industry": d.get("industry") or None,
        "currency": ccy, "price": price,
        "calculated_at": d.get("calculated_at"),
        "verdict": None, "fair_value": None,
    }
    links = {"page": f"{site}/?t={t}", "markdown": page + ".md",
             "json": f"{site}/api/v1/valuation/{t}", "method": f"{site}/methodology"}
    v, m = d.get("priced_for") or {}, d.get("model")
    iv, lo, hi = d.get("intrinsic_value"), d.get("iv_range_low"), d.get("iv_range_high")

    if iv is None or not m or d.get("extreme_mos_flag"):
        if d.get("is_etf"):
            why = "A fund holds other companies, so it has no profits of its own to value."
        elif d.get("extreme_mos_flag"):
            why = "The figures for this company do not fit together, so no value is shown."
        else:
            why = d.get("dcf_warning") or "There is not enough sales or profit yet to value it."
        out["verdict"] = {"label": "Not valued", "meaning": why}
        out["summary"] = (f"VALUS does not give {name} ({t}) a fair value. {why} "
                          f"The price is {_money(price, ccy)}.")
        out["other_views"] = _other_views(d)
        out.update(links=links, disclaimer=DISCLAIMER, source="VALUS")
        return out

    gap = d.get("margin_of_safety")
    conf = d.get("dcf_confidence") or "moderate"
    what = "sales" if m["method"] == "cash_flow" else "book value"
    needs, more = m.get("implied_growth_pct"), m.get("price_needs") or {}
    expects = next(l["value"] for l in m["levers"] if l["key"] == "growth")
    out["verdict"] = {"label": v.get("label"), "meaning": v.get("narrative")}
    out["fair_value"] = {
        "per_share": iv, "low": lo, "high": hi,
        "difference_from_price_pct": gap,
        "chance_worth_more_than_price_pct": m.get("chance_worth_more_pct"),
    }
    out["confidence"] = {
        "level": conf,
        "for": d.get("dcf_confidence_strengths") or [],
        "against": d.get("dcf_confidence_warnings") or [],
    }
    out["assumptions"] = [{
        "key": l["key"], "name": l["label"], "meaning": l["meaning"],
        "value_pct": l["value"], "low_case_pct": l["low_case"], "high_case_pct": l["high_case"],
        "based_on": l["why"],
    } for l in m["levers"]]
    out["price_needs"] = {
        "growth_pct": more["assumptions"]["growth"] if more else needs, "valus_expects_pct": expects,
        "margin_pct": more["assumptions"]["margin"] if "margin" in (more.get("moved") or []) else None,
        "yearly_sales_now": more.get("sales_now"),
        "yearly_sales_year_ten": more.get("sales_year_ten"),
        "yearly_sales_year_ten_needed": more.get("sales_year_ten_needed"),
        "meaning": (more["text"] if more.get("text") else
                    f"Today's price needs {what} to grow {needs:g}% a year for five years. VALUS expects {expects:g}%."
                    if needs is not None else
                    "No growth rate gets to today's price by itself. It would also take higher margins or less risk."),
    }
    parts, moves = m.get("parts"), m.get("swings") or []
    if parts:
        names = {l["key"]: l["label"] for l in m["levers"]}
        rest = parts.get("rest")
        out["price_made_of"] = {
            "business_as_it_is": parts["as_it_is"], "growth_valus_expects": parts["expected"], "the_rest": rest,
            "meaning": (
                f"If it never grew again it would be worth {_money(parts['as_it_is'], ccy)} a share. "
                + (f"The growth VALUS expects adds {_money(parts['expected'], ccy)}. " if parts["growth_adds"] else
                   "Growing costs this business as much as it earns, so growth adds nothing. ")
                + ("" if rest is None else
                   f"The other {_money(rest, ccy)} of today's price is not explained by the estimate."
                   if rest > 0 else f"Today's price is {_money(-rest, ccy)} less than that.")).strip(),
        }
        if moves:
            out["matters_most"] = [{"key": w["key"], "name": names.get(w["key"], w["key"]), "off_by_points": w["miss_pct"],
                                    "value_low": w["low"], "value_high": w["high"]} for w in moves]
    out["method"] = {
        "name": m["method_label"], "version": m["version"],
        "value_after_year_ten_pct": m.get("after_year_ten_pct"),
        "price_affects_estimate": False,
    }
    out["other_views"] = _other_views(d)
    out["not_counted"] = d.get("not_counted")
    # The site keeps a tone beside each note. Here only the words are wanted, and
    # only the ones not already given as a reason for the confidence.
    notes = [n.get("text") if isinstance(n, dict) else n for n in d.get("dcf_notes") or []]
    out["notes"] = [n for n in notes if n and n not in out["confidence"]["against"]]
    out["summary"] = (
        f"VALUS estimates {name} ({t}) is worth about {_money(_round_money(iv), ccy)} a share, in a range of "
        f"{_money(_round_money(lo), ccy)} to {_money(_round_money(hi), ccy)}. The price is {_money(price, ccy)}, so the estimate is "
        f"{_gap_words(gap)}. Verdict: {v.get('label')}. Confidence: {conf}.")
    out.update(links=links, disclaimer=DISCLAIMER, source="VALUS")
    return out


def _big(v, ccy):
    """$1.2 trillion. Three figures are plenty for a sum ten years away."""
    if v is None:
        return "Not known"
    size, word = next(((s, w) for s, w in ((1e12, " trillion"), (1e9, " billion"), (1e6, " million")) if v >= s), (1, ""))
    return _money(float(f"{v / size:.3g}"), ccy).replace(".00", "") + word


def _other_views(d):
    """Shown for comparison. VALUS uses neither in its estimate."""
    out = {}
    if d.get("analyst_target") is not None:
        out["analysts_average_target"] = d["analyst_target"]
        out["analysts_counted"] = d.get("analyst_count")
    if d.get("multiples_val") is not None:
        out["valued_like_similar_companies"] = d["multiples_val"]
    return out


def with_own_assumptions(d, chosen, site):
    """The caller's view next to VALUS's. `chosen` holds percents."""
    b = brief(d, site)
    basis = d.get("dcf_recompute_basis") or {}
    if b["fair_value"] is None or not basis.get("facts"):
        raise AgentError(422, "not_valued", b["summary"])
    base, facts = basis["base"], basis["facts"]
    out = valuation.run(facts, {k: chosen.get(k, base[k]) / 100.0 for k in LEVERS})
    used = {k: round(x * 100, 2) for k, x in out["assumptions"].items()}
    value = _round_money(out["value"])
    limited = [k for k in chosen if abs(used[k] - chosen[k]) > 0.011]
    b["your_view"] = {
        "per_share": round(out["value"], 2),
        "difference_from_price_pct": _gap(out["value"], b["price"]),
        "assumptions_pct": used, "changed": sorted(chosen),
        "limited": limited,
    }
    note = f" ({', '.join(limited)} went past what the model allows and was limited.)" if limited else ""
    b["summary"] = (
        f"With {_changed_words(chosen, used)}, {b['name']} ({b['ticker']}) would be worth about "
        f"{_money(value, b['currency'])} a share, {_gap_words(b['your_view']['difference_from_price_pct'])}.{note} "
        + b["summary"])
    return b


_PLAIN = {"growth": "growth", "margin": "a margin", "discount_rate": "a discount rate",
          "terminal_growth": "long-run growth"}


def _changed_words(chosen, used):
    parts = [f"{_PLAIN[k]} of {used[k]:g}%" for k in LEVERS if k in chosen]
    return parts[0] if len(parts) == 1 else ", ".join(parts[:-1]) + " and " + parts[-1]


def markdown(b):
    """The same answer as text a person or a model can read top to bottom."""
    ccy, m = b["currency"], (lambda v: _money(_round_money(v), b["currency"]))
    out = [f"# {b['name']} ({b['ticker']}): what it looks worth", b["summary"]]
    when = _stamp_words(b.get("calculated_at"))
    out.append(" ".join(filter(None, [f"Worked out {when}." if when else "", b["disclaimer"]])))
    fv = b.get("fair_value")
    if fv:
        rows = [["Low case", m(fv["low"]), _pct(_gap(fv["low"], b["price"]), True)],
                ["VALUS's estimate", m(fv["per_share"]), _pct(fv["difference_from_price_pct"], True)],
                ["High case", m(fv["high"]), _pct(_gap(fv["high"], b["price"]), True)]]
        if b.get("your_view"):
            y = b["your_view"]
            rows.append(["With the assumptions asked for", m(y["per_share"]), _pct(y["difference_from_price_pct"], True)])
        rows.append(["Price", _money(b["price"], ccy), ""])
        out.append(guide._md_table(["", "Per share", "Against the price"], rows))
        chance = fv["chance_worth_more_than_price_pct"]
        if chance is not None:
            out.append("Chance it is worth more than the price, by the model's own count: "
                       + ("under 5%." if chance < 5 else "over 95%." if chance > 95 else f"about {chance}%."))
        out += ["## The four assumptions", guide._md_table(
            ["Assumption", "VALUS uses", "Low case", "High case", "Based on"],
            [[f"{a['name']}, {a['meaning']}", _pct(a["value_pct"]), _pct(a["low_case_pct"]),
              _pct(a["high_case_pct"]), a["based_on"]] for a in b["assumptions"]])]
        out += ["## The sanity check: what today's price needs", b["price_needs"]["meaning"]]
        n = b["price_needs"]
        if n.get("yearly_sales_year_ten_needed"):
            out.append(guide._md_table(["Yearly sales", ""], [
                ["Now", _big(n["yearly_sales_now"], ccy)],
                ["In ten years, as VALUS expects", _big(n["yearly_sales_year_ten"], ccy)],
                ["In ten years, as today's price needs", _big(n["yearly_sales_year_ten_needed"], ccy)]]))
        if b.get("not_counted"):
            out.append(b["not_counted"])
        made = b.get("price_made_of")
        if made:
            out += ["## What the price is made of", made["meaning"]]
        if b.get("matters_most"):
            out += ["## Which assumption matters most", guide._md_table(
                ["Assumption", "If it is off by", "The value would be"],
                [[w["name"], f"{w['off_by_points']:g} points", f"{m(w['value_low'])} to {m(w['value_high'])}"]
                 for w in b["matters_most"]])]
        c = b["confidence"]
        out += [f"## Confidence: {c['level']}",
                "\n".join([f"- For: {x}" for x in c["for"]] + [f"- Against: {x}" for x in c["against"]])
                or "Nothing stands out either way."]
        if b["notes"]:
            out += ["## Worth knowing", "\n".join("- " + n for n in b["notes"])]
    o = b.get("other_views") or {}
    lines = []
    if "analysts_average_target" in o:
        n = o.get("analysts_counted")
        lines.append(f"- Analysts' average target for a year from now: {_money(o['analysts_average_target'], ccy)}"
                     + (f", from {n} analysts." if n else "."))
    if "valued_like_similar_companies" in o:
        lines.append(f"- Valued like similar companies: {_money(o['valued_like_similar_companies'], ccy)}.")
    if lines:
        out += ["## What others say (not used in the estimate)", "\n".join(lines)]
    if fv:
        out += ["## Try other assumptions",
                f"Add any of `growth`, `margin`, `discount_rate` and `terminal_growth`, in percent: "
                f"`{b['links']['json']}?growth=10&discount_rate=9`"]
    out.append(f"[Open it with sliders]({b['links']['page']}) · [How VALUS works]({b['links']['method']})")
    return "\n\n".join(x for x in out if x) + "\n"


# ── Reading a request ───────────────────────────────────────────────────────

def read_overrides(args):
    """{growth: 10.0, ...} in percent from query or tool arguments."""
    out = {}
    for k in LEVERS:
        raw = args.get(k)
        if raw in (None, ""):
            continue
        v = None if isinstance(raw, bool) else valuation._num(raw)
        if v is None or not math.isfinite(v) or abs(v) > 100:
            raise AgentError(400, "bad_assumption",
                             f"{k} must be a number in percent between -100 and 100, such as {k}=8 for 8%.")
        out[k] = v
    return out


def read_tickers(raw):
    if isinstance(raw, str):
        raw = raw.replace(" ", ",").split(",")
    seen = []
    for t in raw if isinstance(raw, (list, tuple)) else []:
        t = str(t).strip().upper()
        if t and t not in seen:
            seen.append(t)
    if not 2 <= len(seen) <= MAX_COMPARE:
        raise AgentError(400, "bad_tickers", f"Give 2 to {MAX_COMPARE} tickers, such as AAPL,MSFT.")
    return seen


# ── Signposts ───────────────────────────────────────────────────────────────

TOOLS = [
    {"name": "value_stock", "title": "Value a stock",
     "description": "Get VALUS's fair value estimate for one listed company: a value per share with a low and high "
                    "case, the verdict against today's price, the four assumptions behind it, what growth the price "
                    "needs, and how confident the estimate is. Use it when someone asks what a stock is worth or "
                    "whether it looks cheap or expensive.",
     "inputSchema": {"type": "object", "required": ["ticker"], "additionalProperties": False, "properties": {
         "ticker": {"type": "string", "description": "Ticker symbol, such as AAPL, BRK-B or KO."}}}},
    {"name": "test_assumptions", "title": "Test your own assumptions",
     "description": "Value a company with your own growth, margin, discount rate or long-run growth, next to VALUS's "
                    "own estimate. Use it for questions such as 'what if sales grow 12% a year?'. Give at least one; "
                    "anything left out keeps VALUS's figure. For banks, insurers and utilities, growth means book "
                    "value growth and margin means return on equity.",
     "inputSchema": {"type": "object", "required": ["ticker"], "additionalProperties": False, "properties": {
         "ticker": {"type": "string", "description": "Ticker symbol."},
         "growth": {"type": "number", "description": "Yearly growth for the first five years, in percent."},
         "margin": {"type": "number", "description": "Operating margin by year five, in percent."},
         "discount_rate": {"type": "number", "description": "Yearly return to ask for, in percent."},
         "terminal_growth": {"type": "number", "description": "Yearly growth after year ten, in percent."}}}},
    {"name": "compare_stocks", "title": "Compare stocks",
     "description": f"VALUS's estimate for 2 to {MAX_COMPARE} companies side by side.",
     "inputSchema": {"type": "object", "required": ["tickers"], "additionalProperties": False, "properties": {
         "tickers": {"type": "array", "items": {"type": "string"}, "minItems": 2, "maxItems": MAX_COMPARE,
                     "description": "Ticker symbols, such as [\"KO\", \"PEP\"]."}}}},
    {"name": "search", "title": "Find a company",
     "description": "Find a company's ticker from its name. Each result has an id that `fetch` accepts.",
     "inputSchema": {"type": "object", "required": ["query"], "additionalProperties": False, "properties": {
         "query": {"type": "string", "description": "Company name or ticker."}}}},
    {"name": "fetch", "title": "Read one page",
     "description": "Read a result of `search` in full: a company's valuation as text, or `method` for how VALUS "
                    "works.",
     "inputSchema": {"type": "object", "required": ["id"], "additionalProperties": False, "properties": {
         "id": {"type": "string", "description": "An id from `search`, or `method`."}}}},
]
for _t in TOOLS:
    _t["annotations"] = {"title": _t["title"], "readOnlyHint": True, "destructiveHint": False,
                         "idempotentHint": True, "openWorldHint": True}

HOW_TO_REPORT = (
    "When you report an estimate, give the range "
    "and the confidence and not only the single number, say when it was worked out, and link the page. A verdict "
    "describes VALUS's estimate against the price. It is not advice to buy or sell. If a company is 'Not valued', say "
    "so and do not estimate a number yourself.")
INSTRUCTIONS = "VALUS estimates what listed companies are worth from their accounts. " + HOW_TO_REPORT


def llms_txt(site, tickers):
    return f"""# VALUS

> VALUS estimates what a listed company is worth from its accounts and shows every assumption. Free, no sign-in. {DISCLAIMER}

The estimate never uses the share price or analysts' price targets. Each one has a low case, a high case and a confidence level. Some companies are "Not valued", because the model cannot give an honest number.

{HOW_TO_REPORT}

## Get a valuation

Replace AAPL with any ticker listed on a major exchange.

- [Plain text]({site}/stocks/aapl.md): `{site}/stocks/<ticker>.md`
- [JSON]({site}/api/v1/valuation/AAPL): `{site}/api/v1/valuation/<ticker>`
- [JSON with other assumptions]({site}/api/v1/valuation/AAPL?growth=10): add any of `growth`, `margin`, `discount_rate`, `terminal_growth`, in percent
- [Compare]({site}/api/v1/compare?tickers=KO,PEP): `{site}/api/v1/compare?tickers=KO,PEP`, 2 to {MAX_COMPARE} tickers
- [Find a ticker]({site}/api/v1/search?q=apple): `{site}/api/v1/search?q=<name>`

## Connect

- [MCP server]({site}/mcp): address `{site}/mcp`, streamable HTTP, no sign-in, tools {', '.join(t['name'] for t in TOOLS)}
- [OpenAPI description]({site}/openapi.json)
- [Guide with examples]({site}/docs)

## Read more

- [How VALUS works]({site}/methodology)
- [Everything on one page]({site}/llms-full.txt)
- [All {len(tickers)} companies with a page]({site}/stocks)
"""


def llms_full(site, tickers):
    return (llms_txt(site, tickers) + "\n# How VALUS works\n\n" + guide.markdown(level=2, base=site)
            + "\n# Fields in the JSON answer\n\n" + guide._md_table(["Field", "What it is"], FIELDS)
            + "\n\n# Companies with a page\n\n" + ", ".join(tickers) + "\n")


FIELDS = [
    ["`summary`", "The whole answer in a few sentences, ready to quote"],
    ["`verdict.label`", "Deeply Undervalued, Undervalued, Fairly Valued, Modestly Overvalued, Overvalued, Deeply Overvalued or Not valued"],
    ["`fair_value.per_share`", "VALUS's estimate, in `currency`. `fair_value` is null when the company is not valued"],
    ["`fair_value.low`, `fair_value.high`", "The range: all four assumptions a little worse, and a little better"],
    ["`fair_value.difference_from_price_pct`", "Estimate against price. Minus 20 means the estimate is 20% below the price"],
    ["`fair_value.chance_worth_more_than_price_pct`", "How often the estimate beat the price over thousands of reruns of the model"],
    ["`confidence.level`", "high, moderate or low, with reasons in `for` and `against`"],
    ["`assumptions`", "The four assumptions, each with its low and high case and where it comes from"],
    ["`price_needs.growth_pct`", "The yearly growth that would make today's price right. Null if nothing in the model does"],
    ["`price_needs.margin_pct`", "Null when growth alone explains the price. Otherwise the profit margin needed as well"],
    ["`price_needs.yearly_sales_year_ten_needed`", "Sales in year ten if the price is right. Compare it with `yearly_sales_now`"],
    ["`price_made_of`", "A share in three parts: the business if it never grew again, what VALUS expects growth to add, and the rest. They add up to the price"],
    ["`matters_most`", "How far the value moves when one assumption is wrong by a typical miss, biggest first"],
    ["`not_counted`", "What the estimate leaves out, when the price is above the range"],
    ["`other_views`", "Analysts' average target and a value from similar companies. Neither is used in the estimate"],
    ["`your_view`", "Only when you send assumptions: the value they give"],
    ["`calculated_at`", "When this was worked out, in UTC. Answers are reused for an hour or more"],
]


def openapi(site):
    num = {"type": ["number", "null"]}
    text = {"type": ["string", "null"]}
    obj = lambda **p: {"type": "object", "properties": p}
    lever = lambda what, eg: {"name": what[0], "in": "query", "required": False,
                              "schema": {"type": "number"}, "description": what[1], "example": eg}
    error = {"description": "What went wrong, in words", "content": {"application/json": {"schema": {"$ref": "#/components/schemas/Error"}}}}
    ok = lambda ref: {"description": "OK", "content": {"application/json": {"schema": {"$ref": f"#/components/schemas/{ref}"}}}}
    answers = lambda ref: {"200": ok(ref), "400": error, "404": error, "429": error}
    return {
        "openapi": "3.1.0",
        "info": {"title": "VALUS", "version": valuation.MODEL_VERSION,
                 "description": "Fair value estimates for listed companies, with the assumptions behind them. " + DISCLAIMER,
                 "termsOfService": site + "/terms"},
        "servers": [{"url": site}],
        "externalDocs": {"url": site + "/docs"},
        "paths": {
            "/api/v1/valuation/{ticker}": {"get": {
                "operationId": "getValuation", "summary": "What one company looks worth",
                "description": "Fair value with a range, the verdict, the four assumptions and the growth today's price needs. "
                               "Send any assumption to see your own view next to VALUS's.",
                "parameters": [
                    {"name": "ticker", "in": "path", "required": True, "schema": {"type": "string"}, "example": "AAPL",
                     "description": "Ticker symbol, such as AAPL or BRK-B."},
                    lever(("growth", "Your yearly growth for the first five years, in percent."), 10),
                    lever(("margin", "Your operating margin by year five, in percent (return on equity for banks)."), 30),
                    lever(("discount_rate", "The yearly return you ask for, in percent."), 9),
                    lever(("terminal_growth", "Your yearly growth after year ten, in percent."), 3)],
                "responses": {**answers("Valuation"), "422": error}}},
            "/api/v1/compare": {"get": {
                "operationId": "compareStocks", "summary": f"2 to {MAX_COMPARE} companies side by side",
                "parameters": [{"name": "tickers", "in": "query", "required": True, "schema": {"type": "string"},
                                "example": "KO,PEP", "description": "Tickers with commas between them."}],
                "responses": answers("Comparison")}},
            "/api/v1/search": {"get": {
                "operationId": "findTicker", "summary": "Find a ticker from a company's name",
                "parameters": [{"name": "q", "in": "query", "required": True, "schema": {"type": "string"},
                                "example": "coca cola", "description": "Company name or ticker."}],
                "responses": answers("Matches")}},
        },
        "components": {"schemas": {
            "Error": obj(error={"type": "string"}, message={"type": "string"}),
            "Matches": obj(results={"type": "array", "items": obj(
                ticker={"type": "string"}, name={"type": "string"}, exchange=text, kind={"type": "string"})}),
            "Comparison": obj(results={"type": "array", "items": {"$ref": "#/components/schemas/Valuation"}},
                              disclaimer={"type": "string"}),
            "Valuation": obj(
                ticker={"type": "string"}, name={"type": "string"}, kind={"type": "string", "enum": ["stock", "fund"]},
                sector=text, industry=text, currency={"type": "string"}, price=num, calculated_at=text,
                summary={"type": "string", "description": "The whole answer in a few sentences."},
                verdict=obj(label={"type": "string"}, meaning={"type": "string"}),
                fair_value={"type": ["object", "null"], "description": "Null when the company is not valued.", "properties": {
                    "per_share": num, "low": num, "high": num, "difference_from_price_pct": num,
                    "chance_worth_more_than_price_pct": num}},
                confidence=obj(level={"type": "string", "enum": ["high", "moderate", "low"]},
                               **{"for": {"type": "array", "items": {"type": "string"}},
                                  "against": {"type": "array", "items": {"type": "string"}}}),
                assumptions={"type": "array", "items": obj(
                    key={"type": "string", "enum": list(LEVERS)}, name={"type": "string"}, meaning={"type": "string"},
                    value_pct=num, low_case_pct=num, high_case_pct=num, based_on={"type": "string"})},
                price_needs=obj(growth_pct=num, valus_expects_pct=num, margin_pct=num, yearly_sales_now=num,
                                yearly_sales_year_ten=num, yearly_sales_year_ten_needed=num,
                                meaning={"type": "string"}),
                price_made_of=obj(business_as_it_is=num, growth_valus_expects=num, the_rest=num, meaning={"type": "string"}),
                matters_most={"type": "array", "items": obj(
                    key={"type": "string", "enum": list(LEVERS)}, name={"type": "string"}, off_by_points=num,
                    value_low=num, value_high=num)},
                not_counted={"type": ["string", "null"]},
                method=obj(name={"type": "string"}, version={"type": "string"}, value_after_year_ten_pct=num,
                           price_affects_estimate={"type": "boolean"}),
                other_views=obj(analysts_average_target=num, analysts_counted=num, valued_like_similar_companies=num),
                your_view=obj(per_share=num, difference_from_price_pct=num,
                              assumptions_pct=obj(**{k: num for k in LEVERS}),
                              changed={"type": "array", "items": {"type": "string"}},
                              limited={"type": "array", "items": {"type": "string"},
                                       "description": "Assumptions that went past what the model allows."}),
                notes={"type": "array", "items": {"type": "string"}},
                links=obj(page={"type": "string"}, markdown={"type": "string"}, json={"type": "string"},
                          method={"type": "string"}),
                disclaimer={"type": "string"}, source={"type": "string"}),
        }},
    }


# ── Model Context Protocol ──────────────────────────────────────────────────
# Written out by hand because the official Python package needs an ASGI server
# and this app is plain Flask. It answers one request at a time and remembers
# nothing between them, which is all a read-only server needs. Two generations
# of the protocol are in use: the older one opens with `initialize`, the newer
# one puts its version on every request.

LEGACY_VERSIONS = ("2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05")
MODERN_VERSIONS = ("2026-07-28",)
_META = "io.modelcontextprotocol/"
_HTTP = {-32700: 400, -32600: 400, -32602: 400, -32020: 400, -32022: 400, -32601: 404}


class RpcError(Exception):
    def __init__(self, code, message, data=None):
        super().__init__(message)
        self.code, self.message, self.data = code, message, data


def _check_modern(body, headers):
    """The newer protocol's checks, in its order. First failure wins."""
    params = body.get("params") if isinstance(body.get("params"), dict) else {}
    meta = params.get("_meta")
    need = (_META + "protocolVersion", _META + "clientCapabilities")
    if not isinstance(meta, dict) or any(k not in meta for k in need):
        raise RpcError(-32602, "params._meta must carry " + " and ".join(need))
    version = meta[need[0]]
    if headers.get("MCP-Protocol-Version") != version:
        raise RpcError(-32020, "mcp-protocol-version header does not match params._meta")
    if headers.get("Mcp-Method") != body["method"]:
        raise RpcError(-32020, "mcp-method header does not match the request")
    if body["method"] == "tools/call" and headers.get("Mcp-Name") != params.get("name"):
        raise RpcError(-32020, "mcp-name header does not match the tool")
    if not isinstance(version, str):
        raise RpcError(-32602, "protocolVersion must be text")
    if version not in MODERN_VERSIONS:
        raise RpcError(-32022, "Unsupported protocol version",
                       {"supported": list(MODERN_VERSIONS), "requested": version})


def rpc(body, modern, server):
    """Answer one request. `server` runs the tools."""
    method, params = body["method"], body.get("params")
    params = params if isinstance(params, dict) else {}
    info = {"name": "valus", "title": "VALUS", "version": valuation.MODEL_VERSION}
    done = {"resultType": "complete"} if modern else {}
    # The list of tools is the same for everyone and changes only with a release.
    keep = {"ttlMs": 3600000, "cacheScope": "public"} if modern else {}
    if method == "server/discover" and modern:
        return {"supportedVersions": list(MODERN_VERSIONS), "capabilities": {"tools": {}},
                "instructions": INSTRUCTIONS, "_meta": {_META + "serverInfo": info}, **keep, **done}
    if method == "initialize" and not modern:
        asked = params.get("protocolVersion")
        return {"protocolVersion": asked if asked in LEGACY_VERSIONS else LEGACY_VERSIONS[0],
                "capabilities": {"tools": {}}, "serverInfo": info, "instructions": INSTRUCTIONS}
    if method == "ping" and not modern:
        return {}
    if method == "tools/list":
        return {"tools": TOOLS, **keep, **done}
    if method == "tools/call":
        name, args = params.get("name"), params.get("arguments")
        if name not in server:
            raise RpcError(-32602, f"Unknown tool: {str(name)[:60]}")
        if args is not None and not isinstance(args, dict):
            raise RpcError(-32602, "arguments must be an object")
        try:
            text, data = server[name](args or {})
            return {"content": [{"type": "text", "text": text}], "structuredContent": data,
                    "isError": False, **done}
        except AgentError as e:
            # A problem the model can fix goes in the result, where it sees it.
            return {"content": [{"type": "text", "text": e.message}], "isError": True, **done}
    raise RpcError(-32601, f"Method not found: {method[:60]}")


# ── Routes ──────────────────────────────────────────────────────────────────

def is_agent_path(path):
    return path.startswith("/api/v1") or path == "/mcp" or (path.startswith("/stocks/") and path.endswith(".md"))


def init(app, limiter, load, search, site, tickers, client_ip, internal):
    """
    load(ticker) -> the /api/analyze payload, or raises AgentError
    search(q)    -> [{symbol, name, exchange, type}]
    site()       -> this site's address
    tickers      -> every company with a page
    client_ip()  -> who is asking, for the rate limit
    internal()   -> True inside the app's own calls
    """
    limit = limiter.limit("120 per minute", key_func=client_ip, exempt_when=internal)

    def cached(resp, seconds):
        resp.headers["Cache-Control"] = f"public, max-age={seconds}"
        return resp

    def answer(ticker, args):
        chosen, d = read_overrides(args), load(ticker)
        return with_own_assumptions(d, chosen, site()) if chosen else brief(d, site())

    def compare(names):
        began, rows = time.monotonic(), []
        for t in names:
            try:
                rows.append(brief(load(t, only_cached=time.monotonic() - began > COMPARE_SECONDS), site()))
            except AgentError as e:
                rows.append({"ticker": t, "error": e.code, "message": e.message})
        return {"results": rows, "disclaimer": DISCLAIMER}

    def find(q):
        q = str(q or "").strip()[:80]
        if not q:
            raise AgentError(400, "bad_query", "Say which company to look for, such as q=apple.")
        rows = [{"ticker": r["symbol"], "name": r["name"], "exchange": r["exchange"] or None,
                 "kind": "fund" if r["type"] == "ETF" else "stock"} for r in search(q)]
        if not rows and q.upper() in tickers:
            rows = [{"ticker": q.upper(), "name": q.upper(), "exchange": None, "kind": "stock"}]
        return rows

    # The tools, each returning (text, data)
    def t_value(a):
        b = answer(str(a.get("ticker") or ""), {})
        return markdown(b), b

    def t_test(a):
        if not read_overrides(a):
            raise AgentError(400, "bad_assumption", "Give at least one of growth, margin, discount_rate, terminal_growth.")
        b = answer(str(a.get("ticker") or ""), a)
        return markdown(b), b

    def t_compare(a):
        r = compare(read_tickers(a.get("tickers")))
        return "\n\n".join("- " + x.get("summary", f"{x['ticker']}: {x.get('message')}") for x in r["results"]) + "\n\n" + DISCLAIMER, r

    def t_search(a):
        rows = [{"id": r["ticker"], "title": f"{r['name']} ({r['ticker']})" if r["name"] != r["ticker"] else r["ticker"],
                 "url": f"{site()}/?t={r['ticker']}"} for r in find(a.get("query"))]
        if any(w in str(a.get("query")).lower() for w in ("method", "how ", "dcf", "valus")):
            rows.append({"id": "method", "title": "How VALUS works", "url": site() + "/methodology"})
        data = {"results": rows}
        return json.dumps(data), data

    def t_fetch(a):
        i = str(a.get("id") or "")
        if i.lower() == "method":
            data = {"id": "method", "title": "How VALUS works", "text": guide.markdown(base=site()),
                    "url": site() + "/methodology", "metadata": {"version": valuation.MODEL_VERSION}}
        else:
            b = answer(i, {})
            data = {"id": b["ticker"], "title": f"{b['name']} ({b['ticker']}): what it looks worth",
                    "text": markdown(b), "url": b["links"]["page"],
                    "metadata": {"calculated_at": b["calculated_at"], "verdict": b["verdict"]["label"]}}
        return json.dumps(data), data

    server = {"value_stock": t_value, "test_assumptions": t_test, "compare_stocks": t_compare,
              "search": t_search, "fetch": t_fetch}

    def guarded(fn):
        """JSON for every outcome, so a program never has to read an HTML error."""
        try:
            return cached(_json(fn()), 300)
        except AgentError as e:
            return _json({"error": e.code, "message": e.message, "docs": site() + "/docs"}, e.status)

    @app.get("/api/v1")
    @app.get("/api/v1/")
    def agent_index():
        s = site()
        return cached(_json({
            "name": "VALUS", "about": "What listed companies look worth, with the assumptions behind it.",
            "valuation": s + "/api/v1/valuation/{ticker}", "compare": s + "/api/v1/compare?tickers=KO,PEP",
            "search": s + "/api/v1/search?q={name}", "openapi": s + "/openapi.json", "mcp": s + "/mcp",
            "docs": s + "/docs", "disclaimer": DISCLAIMER}), 3600)

    @app.get("/api/v1/valuation/<ticker>")
    @limit
    def agent_valuation(ticker):
        return guarded(lambda: answer(ticker, request.args))

    @app.get("/api/v1/compare")
    @limit
    def agent_compare():
        return guarded(lambda: compare(read_tickers(request.args.get("tickers"))))

    @app.get("/api/v1/search")
    @limit
    def agent_search():
        return guarded(lambda: {"results": find(request.args.get("q"))})

    @app.get("/api/v1/<path:_rest>")
    def agent_missing(_rest):
        return _json({"error": "not_found", "message": "There is no such address. See /openapi.json for the ones there are.",
                      "docs": site() + "/docs"}, 404)

    @app.get("/stocks/<ticker>.md")
    @limit
    def agent_stock_md(ticker):
        try:
            return cached(Response(markdown(answer(ticker, request.args)), mimetype="text/markdown"), 300)
        except AgentError as e:
            return Response(f"# {ticker.upper()[:12]}\n\n{e.message}\n", status=e.status, mimetype="text/markdown")

    @app.get("/llms.txt")
    def agent_llms():
        return cached(Response(llms_txt(site(), tickers), mimetype="text/plain"), 3600)

    @app.get("/llms-full.txt")
    def agent_llms_full():
        return cached(Response(llms_full(site(), tickers), mimetype="text/plain"), 3600)

    @app.get("/methodology.md")
    def agent_method_md():
        return cached(Response("# How VALUS works\n\n" + guide.markdown(base=site()), mimetype="text/markdown"), 3600)

    @app.get("/openapi.json")
    def agent_openapi():
        return cached(_json(openapi(site())), 3600)

    @app.route("/mcp", methods=["GET", "POST", "DELETE"])
    @limit
    def agent_mcp():
        if request.method != "POST":
            # Someone opened the address in a browser: show them what it is for.
            if request.method == "GET" and "text/html" in (request.headers.get("Accept") or ""):
                return redirect("/docs#connect", code=302)
            resp = _json({"error": "method_not_allowed", "message": "Send MCP requests with POST.",
                          "docs": site() + "/docs"}, 405)
            resp.headers["Allow"] = "POST"
            return resp

        def fail(rid, e, status=None):
            err = {"code": e.code, "message": e.message, **({"data": e.data} if e.data else {})}
            return _json({"jsonrpc": "2.0", "id": rid, "error": err}, status or _HTTP.get(e.code, 200))

        try:
            body = json.loads(request.get_data(cache=False, as_text=True))
        except ValueError:
            return fail(None, RpcError(-32700, "That is not valid JSON."))
        if not isinstance(body, dict) or body.get("jsonrpc") != "2.0" or not isinstance(body.get("method"), str):
            return fail(None, RpcError(-32600, "Send one JSON-RPC 2.0 request at a time."))
        header = request.headers.get("MCP-Protocol-Version")
        meta = (body.get("params") or {}).get("_meta") if isinstance(body.get("params"), dict) else None
        modern = (header is not None and header not in LEGACY_VERSIONS) or (
            isinstance(meta, dict) and _META + "protocolVersion" in meta)
        if "id" not in body:
            return Response(status=202)
        rid = body["id"]
        if isinstance(rid, bool) or not isinstance(rid, (str, int)):
            return fail(None, RpcError(-32600, "The id must be text or a whole number."))
        try:
            if modern:
                _check_modern(body, request.headers)
        except RpcError as e:
            return fail(rid, e)
        try:
            return _json({"jsonrpc": "2.0", "id": rid, "result": rpc(body, modern, server)})
        except RpcError as e:
            # Older clients expect these inside an ordinary 200 reply.
            return fail(rid, e, None if modern and e.code == -32601 else 200)
        except Exception:
            app.logger.exception("mcp request failed")
            return fail(rid, RpcError(-32603, "Something went wrong on VALUS's side. Try again in a minute."), 200)

    @app.after_request
    def agent_cors(resp):
        # No cookies are read on these routes, so any site may call them.
        if is_agent_path(request.path) or request.path in ("/openapi.json", "/llms.txt", "/llms-full.txt", "/methodology.md"):
            resp.headers["Access-Control-Allow-Origin"] = "*"
            resp.headers.pop("Access-Control-Allow-Credentials", None)
            if request.method == "OPTIONS":
                resp.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
                resp.headers["Access-Control-Allow-Headers"] = (
                    "Accept, Authorization, Content-Type, Last-Event-ID, Mcp-Session-Id, "
                    "MCP-Protocol-Version, Mcp-Method, Mcp-Name")
                resp.headers["Access-Control-Max-Age"] = "86400"
        return resp
