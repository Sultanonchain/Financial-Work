"""Everything AI agents use: the JSON API, plain text pages, llms.txt, robots.txt,
OpenAPI and the MCP server (agent_access.py).

    VALUS_DEV=1 python3 _agent_test.py

No network. The company is made up, and app.analyze's cache is filled with it.
"""
import json
import os
import re

os.environ.setdefault("VALUS_DEV", "1")

import agent_access  # noqa: E402
import app as A  # noqa: E402

A.app.config["TESTING"] = True
A.limiter.enabled = False
FAILS = []


def check(name, ok, detail=""):
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}{'' if ok else ' -- ' + str(detail)[:300]}")
    if not ok:
        FAILS.append(name)


# ── A made-up company ──
def payload(ticker="DEMO", valued=True):
    """The parts of /api/analyze that the agent layer reads."""
    levers = [dict(key=k, label=n, meaning=m, value=v, default=v, yours=False, low_case=lo, high_case=hi,
                   min=0, max=40, step=0.1, why=w)
              for k, n, m, v, lo, hi, w in (
                  ("growth", "Sales growth", "a year for five years, then slowing", 6.0, 5.0, 7.0, "analysts' forecasts"),
                  ("margin", "Profit margin", "of each dollar of sales, by year five", 25.0, 23.0, 27.0, "today's margin"),
                  ("discount_rate", "Discount rate", "a year, the return the risk calls for", 9.0, 9.5, 8.5, "a Treasury yield"),
                  ("terminal_growth", "Long-run growth", "a year, after year ten", 3.0, 2.8, 3.2, "the economy"))]
    return {
        "ticker": ticker, "company_name": "Demo Company", "currency": "USD", "asset_type": "stock",
        "sector": "Technology", "industry": "Software", "current_price": 100.0, "calculated_at": "2026-12-25T10:00:00Z",
        "intrinsic_value": 150.0 if valued else None, "iv_range_low": 120.0 if valued else None,
        "iv_range_high": 190.0 if valued else None, "margin_of_safety": 50.0 if valued else None,
        "priced_for": {"tier": "deep_discount", "label": "Deeply Undervalued"} if valued else
                      {"tier": "unrated", "label": "Not valued"},
        "dcf_available": valued, "dcf_warning": None if valued else "It has no sales yet.",
        "dcf_confidence": "high" if valued else "not_applicable",
        "model": dict(version="3.0", method="cash_flow", method_label="Discounted cash flow", levers=levers, changed=[],
                      chance_worth_more_pct=91, runs=4000, wide_low=110.0, wide_high=210.0, implied_growth_pct=-1.5,
                      parts={"as_it_is": 90.0, "expected": 60.0, "growth_adds": True, "rest": -50.0},
                      swings=[{"key": "discount_rate", "miss_pct": 1.0, "low": 130.0, "high": 175.0}],
                      confidence_for=["4 years of accounts to go on."], confidence_against=[]) if valued else None,
    }


STORE = {}
_loads = []


def fake_analyze():
    from flask import jsonify, request
    t = request.args.get("ticker", "").upper()
    _loads.append(t)
    if t not in STORE:
        return jsonify({"error": f"No data for {t}"}), 404
    return jsonify(STORE[t])


def main():
    # analyze() is swapped for the made-up companies; everything after it is real.
    STORE["DEMO"], STORE["NONE"], STORE["OTHR"] = payload(), payload("NONE", False), payload("OTHR")
    STORE["FUND"] = {"ticker": "FUND", "company_name": "Demo Fund", "asset_type": "etf", "is_etf": True,
                     "currency": "USD", "current_price": 50.0, "calculated_at": "2026-12-25T10:00:00Z"}
    hype = payload("HYPE")
    hype.update(current_price=900.0, margin_of_safety=-83.3, dcf_confidence="low",
                not_counted="VALUS counts the business in the accounts today.",
                dcf_confidence_warnings=["The range is wide."],
                dcf_notes=[{"type": "warn", "text": "The range is wide."}, {"type": "warn", "text": "It is a cyclical business."}])
    hype["model"].update(implied_growth_pct=None, price_needs={
        "text": "Today's price needs sales to grow 40.0% a year for five years and a profit margin of 30.0%.",
        "moved": ["growth", "margin"], "assumptions": {"growth": 40.0, "margin": 30.0, "discount_rate": 9.0, "terminal_growth": 3.0},
        "margin_now_pct": 5.0, "sales_now": 104e9, "sales_year_ten": 279e9, "sales_year_ten_needed": 1.41e12})
    hype["model"]["parts"] = {"as_it_is": 90.0, "expected": 60.0, "growth_adds": True, "rest": 750.0}
    STORE["HYPE"] = hype
    A.app.view_functions["analyze"] = fake_analyze
    A.analyze = fake_analyze
    c = A.app.test_client()

    print("\nThe sanity check")
    j = c.get("/api/v1/valuation/HYPE").get_json()
    n = j["price_needs"]
    check("growth and margin the price needs", (n["growth_pct"], n["margin_pct"], n["valus_expects_pct"]) == (40.0, 30.0, 6.0), n)
    check("sales now and in ten years", (n["yearly_sales_now"], n["yearly_sales_year_ten_needed"]) == (104e9, 1.41e12), n)
    check("what is left out", j["not_counted"].startswith("VALUS counts"), j.get("not_counted"))
    md = c.get("/stocks/HYPE.md").get_data(as_text=True)
    check("the markdown says it too", all(x in md for x in ("sanity check", "$104 billion", "$1.41 trillion", "VALUS counts")), md[-900:])
    made = j["price_made_of"]
    check("the three parts add up to the price", made["business_as_it_is"] + made["growth_valus_expects"] + made["the_rest"] == 900.0, made)
    check("and are said in words", "$750.00 of today's price is not explained" in made["meaning"] and made["meaning"] in md, made)
    cheap = c.get("/api/v1/valuation/DEMO").get_json()["price_made_of"]["meaning"]
    check("a price below the estimate has no rest", "$50.00 less than that" in cheap and "not explained" not in cheap, cheap)
    check("what matters most is in the markdown", "| Discount rate | 1 points | $130 to $175 |" in md, md[-700:])
    check("notes are plain words, each said once", j["notes"] == ["It is a cyclical business."]
          and md.count("The range is wide.") == 1 and "{'" not in c.get("/stocks/HYPE").text, j["notes"])
    check("growth alone leaves the margin empty", c.get("/api/v1/valuation/DEMO").get_json()["price_needs"]["margin_pct"] is None)

    print("\nJSON")
    r = c.get("/api/v1/valuation/DEMO")
    b = r.get_json()
    check("answers with 200", r.status_code == 200, r.data)
    check("the summary comes first", list(b)[0] == "summary", list(b))
    check("summary has the value, range, price, verdict and confidence",
          all(x in b["summary"] for x in ("$150", "$120", "$190", "$100", "Deeply Undervalued", "high")), b["summary"])
    check("every documented field is there", _documented(b) == [], _documented(b))
    check("four assumptions, each with a reason", len(b["assumptions"]) == 4 and all(a["based_on"] for a in b["assumptions"]))
    check("says it is not advice", "Not financial advice" in b["disclaimer"])
    check("open to any site, without cookies", r.headers.get("Access-Control-Allow-Origin") == "*"
          and "Access-Control-Allow-Credentials" not in r.headers, dict(r.headers))
    check("the site's own API is not opened up",
          c.get("/api/search?q=a", headers={"Origin": "https://evil.example"}).headers.get("Access-Control-Allow-Origin") != "*")
    n = c.get("/api/v1/valuation/NONE").get_json()
    check("a company with no estimate says so and why", n["fair_value"] is None and "no sales yet" in n["summary"], n["summary"])
    f = c.get("/api/v1/valuation/FUND").get_json()
    check("a fund has no fair value and does not fail", f.get("fair_value") is None and "summary" in f, f)

    print("\nBad requests get a plain reason")
    for url, status, code in (("/api/v1/valuation/%24%24", 400, "bad_ticker"),
                              ("/api/v1/valuation/ZZZZ", 404, "unknown_ticker"),
                              ("/api/v1/valuation/DEMO?growth=abc", 400, "bad_assumption"),
                              ("/api/v1/valuation/DEMO?growth=nan", 400, "bad_assumption"),
                              ("/api/v1/compare?tickers=DEMO", 400, None), ("/api/v1/compare", 400, None),
                              ("/api/v1/search", 400, None), ("/api/v1/nope", 404, "not_found")):
        r = c.get(url)
        j = r.get_json(silent=True) or {}
        check(f"{url} -> {status}", r.status_code == status and j.get("message") and code in (None, j["error"]), (r.status_code, j))

    print("\nCompare")
    r = c.get("/api/v1/compare?tickers=DEMO,ZZZZ,OTHR").get_json()["results"]
    check("one bad ticker does not spoil the rest", [bool(x.get("fair_value")) for x in r] == [True, False, True], r)

    print("\nPlain text")
    r = c.get("/stocks/demo.md")
    check("markdown page", r.status_code == 200 and r.mimetype == "text/markdown" and "# Demo Company (DEMO)" in r.text, r.text[:200])
    r = c.get("/stocks/demo", headers={"Accept": "text/markdown"})
    check("asking for markdown is sent to it", r.status_code in (302, 303) and r.location.endswith("/stocks/demo.md"), r.location)
    r = c.get("/stocks/demo")
    check("people get the web page", r.status_code == 200 and r.mimetype == "text/html")
    for url in ("/llms.txt", "/llms-full.txt", "/methodology.md"):
        r = c.get(url)
        check(f"{url} is text and has no template leftovers", r.status_code == 200 and "{" + "site" not in r.text
              and "None" not in r.text and len(r.text) > 500, r.text[:200])
    for url in ("/docs", "/methodology", "/how-it-works"):
        r = c.get(url)
        check(f"{url} opens", r.status_code == 200 and "{{" not in r.text, r.status_code)

    print("\nA hostile company name stays text")
    evil = '</script><script>alert(1)</script>'
    A._analyze_cache_set(A._analyze_cache_key("EVIL", {}), dict(payload("EVIL"), company_name=evil))
    page = c.get("/stocks/evil").text
    check("the page does show this company", "What it looks worth" in page and "&lt;script&gt;" in page, page[:300])
    check("no raw script tag gets into the page", "<script>alert(1)" not in page)
    ld = json.loads(re.search(r'<script type="application/ld\+json">(.*?)</script>', page, re.S)[1])
    check("the data for search engines still reads correctly", evil in ld["name"], ld)

    print("\nrobots.txt")
    robots = c.get("/robots.txt").text
    check("the public API is allowed before /api/ is refused", robots.index("Allow: /api/v1/") < robots.index("Disallow: /api/"))
    check("assistants are allowed", all(x in robots for x in ("ChatGPT-User", "Claude-User", "Google-Extended", "Meta-ExternalAgent")))

    print("\nOpenAPI")
    spec = c.get("/openapi.json").get_json()
    refs = set(re.findall(r'#/components/schemas/(\w+)', json.dumps(spec)))
    check("every reference exists", refs <= set(spec["components"]["schemas"]), refs)
    check("every path answers", {"/api/v1/valuation/{ticker}", "/api/v1/compare", "/api/v1/search"} <= set(spec["paths"]), list(spec["paths"]))
    ids = [op["operationId"] for p in spec["paths"].values() for op in p.values() if isinstance(op, dict) and "operationId" in op]
    check("operation names are unique", len(ids) == len(set(ids)) and ids, ids)

    print("\nMCP")
    _mcp(c)

    print("\nLimits")
    _limits(c)

    print("\nWords")
    labels = {v if isinstance(v, str) else v[0] for v in A._TIER_LABELS.values()} if hasattr(A, "_TIER_LABELS") else set()
    text = c.get("/methodology.md").text
    check("the method page uses the site's own verdict names", labels and all(x in text for x in labels), [x for x in labels if x not in text])

    print("\n" + ("ALL PASSED" if not FAILS else f"{len(FAILS)} FAILED: {FAILS}"))
    return 1 if FAILS else 0


def _documented(b):
    """Documented fields that a valued company's answer lacks."""
    missing = []
    for names, _ in agent_access.FIELDS:
        for name in re.findall(r"[a-z_.]+", names.replace("`", "")):
            node = b
            for part in name.split("."):
                node = node.get(part, "?missing") if isinstance(node, dict) else "?missing"
            if node == "?missing" and not name.startswith("your_view"):
                missing.append(name)
    return missing


def _rpc(c, method, params=None, rid=1, headers=None, **kw):
    body = {"jsonrpc": "2.0", "method": method}
    if rid is not None:
        body["id"] = rid
    if params is not None:
        body["params"] = params
    h = {"Accept": "application/json, text/event-stream"}
    h.update(headers or {})
    return c.post("/mcp", json=body, headers=h, **kw)


def _mcp(c):
    r = _rpc(c, "initialize", {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "t", "version": "1"}})
    j = r.get_json()
    check("starts with an older client in its own version", j["result"]["protocolVersion"] == "2025-06-18", j)
    r = _rpc(c, "initialize", {"protocolVersion": "1999-01-01", "capabilities": {}, "clientInfo": {"name": "t", "version": "1"}})
    check("offers a version it knows to a client it does not", r.get_json()["result"]["protocolVersion"] in agent_access.LEGACY_VERSIONS, r.data)
    r = _rpc(c, "notifications/initialized", rid=None)
    check("a notification gets 202 and no body", r.status_code == 202 and not r.data, r.data)
    h = {"MCP-Protocol-Version": "2025-06-18"}
    tools = _rpc(c, "tools/list", headers=h).get_json()["result"]["tools"]
    check("lists five read-only tools", len(tools) == 5 and all(t["annotations"]["readOnlyHint"] for t in tools), tools)

    def call(name, args):
        return _rpc(c, "tools/call", {"name": name, "arguments": args}, headers=h).get_json()
    r = call("value_stock", {"ticker": "demo"})["result"]
    check("value_stock answers in text and data", "$150" in r["content"][0]["text"] and r["structuredContent"]["ticker"] == "DEMO", r)
    r = call("value_stock", {"ticker": "ZZZZ"})["result"]
    check("an unknown ticker is an answer the assistant can read, not a crash", r["isError"] and "ZZZZ" in r["content"][0]["text"], r)
    r = call("value_stock", {})
    check("a missing ticker is explained", "error" in r or r["result"]["isError"], r)
    r = json.loads(call("fetch", {"id": "DEMO"})["result"]["content"][0]["text"])
    check("fetch has the shape ChatGPT expects", {"id", "title", "text", "url"} <= set(r), r)
    r = json.loads(call("search", {"query": "DEMO"})["result"]["content"][0]["text"])
    check("search has the shape ChatGPT expects", isinstance(r["results"], list), r)
    r = call("nope", {})
    check("an unknown tool is an error", r["error"]["code"] in (-32602, -32601), r)
    r = _rpc(c, "nope/nope", headers=h).get_json()
    check("an unknown method is an error", r["error"]["code"] == -32601, r)
    r = c.post("/mcp", data="{not json", headers={"Content-Type": "application/json"})
    check("broken JSON is an error, not a crash", r.status_code == 400 and r.get_json()["error"]["code"] == -32700, r.data)
    for body in ("[]", "5", '"x"', "null", '{"jsonrpc":"2.0","id":1,"method":5}', '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":[1]}',
                 '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"value_stock","arguments":"x"}}',
                 '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"value_stock","arguments":{"ticker":{"a":1}}}}'):
        r = c.post("/mcp", data=body, headers={"Content-Type": "application/json"})
        check(f"odd message {body[:60]} does not crash", r.status_code < 500, (r.status_code, r.data))
    r = c.get("/mcp", headers={"Accept": "text/event-stream"})
    check("GET is refused the way clients expect", r.status_code == 405 and r.headers.get("Allow") == "POST", r.status_code)
    r = c.get("/mcp", headers={"Accept": "text/html"})
    check("a person who opens it is shown the guide", r.status_code in (302, 303) and "/docs" in r.location, r.status_code)
    r = c.options("/mcp", headers={"Origin": "https://example.com", "Access-Control-Request-Method": "POST",
                                   "Access-Control-Request-Headers": "content-type,mcp-protocol-version"})
    check("browser-based clients may connect", r.status_code < 300 and r.headers.get("Access-Control-Allow-Origin") == "*"
          and "mcp-protocol-version" in r.headers.get("Access-Control-Allow-Headers", "").lower(), dict(r.headers))


def _limits(c):
    old, A.AGENT_DAILY_TICKERS = A.AGENT_DAILY_TICKERS, 3
    try:
        for i in range(6):
            STORE[f"NEW{chr(65 + i)}"] = payload(f"NEW{chr(65 + i)}")
        env = {"REMOTE_ADDR": "203.0.113.9"}
        codes = [c.get(f"/api/v1/valuation/NEW{chr(65 + i)}", environ_base=env).status_code for i in range(5)]
        check("new companies stop at the daily limit", codes == [200, 200, 200, 429, 429], codes)
        r = c.get("/api/v1/valuation/NEWA", environ_base=env)
        check("one already looked up still answers", r.status_code == 200, r.status_code)
        r = c.get("/api/v1/valuation/NEWE", environ_base=env)
        check("the refusal says what to do", "message" in r.get_json(), r.data)
        r = c.get("/api/v1/valuation/NEWF", environ_base={"REMOTE_ADDR": "203.0.113.10"})
        check("someone else is not affected", r.status_code == 200, r.status_code)
    finally:
        A.AGENT_DAILY_TICKERS = old


if __name__ == "__main__":
    raise SystemExit(main())
