"""Valuation model tests: the promises VALUS makes about its number.

  python _valuation_test.py

Made-up companies only, so nothing here needs the network.  When Node is
installed, the same assumptions are also run through static/js/model.js, which
must agree with valuation.py to the cent.
"""
import json
import os
import random
import shutil
import subprocess
import sys

for k in list(os.environ):
    if k.startswith(("KV_", "REDIS_", "UPSTASH_")):
        os.environ.pop(k, None)
os.environ.setdefault("SECRET_KEY", "test-secret-ignore")

import valuation as V  # noqa: E402

FAILED = []


def check(label, ok, detail=""):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}" + (f": {detail}" if detail and not ok else ""))
    if not ok:
        FAILED.append(label)


def section(t):
    print(f"\n── {t} " + "─" * max(0, 60 - len(t)))


B = 1e9


def firm(**k):
    d = dict(price=100.0, shares=1 * B, revenue=40 * B, revenue_growth=.08, operating_margin=.22,
             cash=6 * B, debt=10 * B, book_equity=30 * B, beta=1.0, sector="Technology", industry="Software",
             revenue_history=[40 * B, 37 * B, 34 * B, 32 * B], margin_history=[.22, .21, .21, .20],
             analyst_revenue_growth=[.08, .07], interest_expense=.4 * B, goodwill=5 * B,
             free_cash_flow=6.5 * B, tax_rate=.2, risk_free=.042, market_cap=100 * B)
    d.update(k)
    d["market_cap"] = d["price"] * d["shares"]
    return d


FIRMS = {
    "steady":     firm(),
    "fast":       firm(price=300.0, revenue_growth=.45, operating_margin=.35, analyst_revenue_growth=[.4, .3],
                       revenue_history=[40 * B, 27 * B, 18 * B, 12 * B], margin_history=[.35, .30, .20, .10]),
    "shrinking":  firm(price=20.0, revenue_growth=-.05, analyst_revenue_growth=[-.03, -.02],
                       revenue_history=[40 * B, 42 * B, 45 * B, 47 * B]),
    "thin":       firm(price=60.0, sector="Consumer Defensive", industry="Discount Stores", operating_margin=.04,
                       revenue=200 * B, revenue_history=[200 * B, 190 * B, 181 * B, 172 * B],
                       margin_history=[.04, .04, .038, .036]),
    "losing":     firm(price=15.0, revenue=6 * B, revenue_growth=.5, operating_margin=-.25, debt=2 * B, cash=7 * B,
                       revenue_history=[6 * B, 4 * B, 2.5 * B, 1 * B], margin_history=[-.25, -.5, -.9, -2],
                       analyst_revenue_growth=[.45, .4], mature_peer_margin=.15, free_cash_flow=-1.5 * B),
    "indebted":   firm(price=30.0, debt=70 * B, interest_expense=4 * B, sector="Industrials", industry="Airlines"),
    "bank":       firm(price=80.0, sector="Financial Services", industry="Banks - Diversified", book_equity=70 * B,
                       roe=.14, roe_history=[.14, .13, .14, .12], payout_ratio=.35),
}
DONE = {name: V.value_company(d) for name, d in FIRMS.items()}
GOOD = {n: r for n, r in DONE.items() if r and r["ok"]}

section("Every company gets an answer or a reason")
for n, r in DONE.items():
    check(n, bool(r) and (r["ok"] or bool(r.get("reason"))), str(r)[:120])
check("at least six of the seven are valued", len(GOOD) >= 6, str(sorted(GOOD)))
check("the bank is valued on its book value", GOOD.get("bank", {}).get("method") == "book_value")

section("The headline is the model, with nothing added")
for n, r in GOOD.items():
    again = V.run(r["facts"], r["assumptions"])["value"]
    check(f"{n}: run(facts, assumptions) is the headline", abs(again - r["value"]) < 1e-6)
    check(f"{n}: range goes around it", r["low"] < r["value"] < r["high"], f'{r["low"]} {r["value"]} {r["high"]}')

section("The price never moves the value")
for n in ("steady", "fast", "thin"):
    up = V.value_company({**FIRMS[n], "price": FIRMS[n]["price"] * 1.5})     # same market value, dearer share
    check(n, abs(up["value"] / GOOD[n]["value"] - 1) < 0.05, f'{GOOD[n]["value"]:.2f} then {up["value"]:.2f}')

section("Assumptions push the right way")
for n, r in GOOD.items():
    f, a = r["facts"], r["assumptions"]
    v = lambda **k: V.run(f, {**a, **k})["raw_value"]
    check(f"{n}: higher margin is worth more", v(margin=a["margin"] + .02) > v())
    check(f"{n}: higher discount rate is worth less", v(discount_rate=a["discount_rate"] + .01) < v())

section("What the price needs really gives the price")
for n, r in GOOD.items():
    ig = r["implied_growth"]
    if ig is None:
        continue
    got = V.run(r["facts"], {**r["assumptions"], "growth": ig})["value"]
    check(n, abs(got - FIRMS[n]["price"]) < 0.01, f'{got:.4f} against {FIRMS[n]["price"]}')

for n, r in GOOD.items():
    need = r["price_needs"]
    if need is None:
        continue
    got = V.run(r["facts"], need["assumptions"])["value"]
    check(f"{n}: the sanity check gives the price", abs(got - FIRMS[n]["price"]) < 0.01, f'{got:.4f} against {FIRMS[n]["price"]}')
    check(f"{n}: it only moves what it says it moves",
          {k for k in V.LEVERS if abs(need["assumptions"][k] - r["assumptions"][k]) > 1e-9} <= set(need["moved"]))

section("A hyped price gets a sanity check, not a shrug")
# Tesla's filed figures, late 2026: a carmaker's accounts and a very different price.
TESLA = dict(price=393.52, shares=3.95 * B, sector="Consumer Cyclical", industry="Auto Manufacturers",
             revenue=103.57 * B, revenue_history=[x * B for x in (94.83, 97.69, 96.77, 81.46, 53.82, 31.54)],
             revenue_growth=0.0, analyst_revenue_growth=[.13, .142], operating_margin=.0335,
             margin_history=[.0459, .0724, .0919, .1676], free_cash_flow=3.3 * B, cash=45.4 * B, debt=15 * B,
             book_equity=85 * B, goodwill=.25 * B, interest_expense=.34 * B, tax_rate=.25, beta=1.71,
             risk_free=.0503, market_cap=393.52 * 3.95 * B)
t = V.value_company(TESLA)
check("the estimate itself has not moved", 20 < t["low"] < t["value"] < t["high"] < 47, f'{t["low"]} {t["high"]}')
check("confidence is low", t["confidence"] == "low", t["confidence"])
check("and it says why", len(t["confidence_reasons"]) >= 3 and "long way" in t["confidence_reasons"][0], str(t["confidence_reasons"]))
check("no growth rate alone explains the price", t["implied_growth"] is None)
check("growth and a great margin together do", t["price_needs"]["moved"] == ["growth", "margin"]
      and abs(V.run(t["facts"], t["price_needs"]["assumptions"])["value"] - TESLA["price"]) < 0.01, str(t["price_needs"]))
check("sales in year ten are the model's own", abs(t["price_needs"]["sales_year_ten_needed"]
      - V.run(t["facts"], t["price_needs"]["assumptions"])["years"][-1]["sales"]) < 1)
check("a price nothing can explain gets no made-up answer",
      V.value_company({**TESLA, "price": 90000.0, "market_cap": 90000.0 * 3.95 * B})["price_needs"] is None)
check("a steady company keeps its marks", GOOD["steady"]["confidence"] == "high", GOOD["steady"]["confidence"])
almost = V.value_company(firm(price=GOOD["steady"]["value"] * 3))
check("a dear price alone does not make a steady company low", almost["confidence"] == "moderate", almost["confidence"])
for times in (2.05, 2.2, 3, 5):
    far = V.value_company(firm(price=GOOD["steady"]["value"] * times))
    check(f"never sure of itself when the price is {times} times the estimate", far["confidence"] != "high", far["confidence"])
slim = V.price_needs(GOOD["thin"]["facts"], GOOD["thin"]["assumptions"], GOOD["thin"]["value"] * 1.5)
check("growth is tried before margins", slim["moved"] == ["growth"], str(slim["moved"]))

section("What the price is made of")
for n, r in GOOD.items():
    p, price = r["parts"], FIRMS[n]["price"]
    check(f"{n}: the three parts add up to the price", abs(p["as_it_is"] + p["expected"] + p["rest"] - price) < 1e-6, str(p))
    check(f"{n}: no part of the value is below nothing", p["as_it_is"] >= 0 and p["expected"] >= 0, str(p))
    s = r["swings"]
    check(f"{n}: all four assumptions are weighed, heaviest first", {w["key"] for w in s} == set(V.LEVERS)
          and [w["high"] - w["low"] for w in s] == sorted((w["high"] - w["low"] for w in s), reverse=True))
    check(f"{n}: each swing goes around the estimate", all(w["low"] <= r["value"] + 1e-6 and w["high"] >= r["value"] - 1e-6 for w in s), str(s))
f = GOOD["steady"]["facts"]
flat = V.run(f, V.as_it_is(f, GOOD["steady"]["assumptions"]))
check("as it is means the same sales every year", all(abs(y["sales"] - f["revenue"]) < 1 and y["reinvested"] == 0 for y in flat["years"]))
check("a company losing money is worth nothing as it is", V.price_parts(f | {"margin_now": -.2}, GOOD["steady"]["assumptions"], 50.0, 80.0)["as_it_is"] == 0)
poor = V.price_parts({**f, "sales_to_capital": .1, "edge": 0.0}, GOOD["steady"]["assumptions"],
                     V.run({**f, "sales_to_capital": .1, "edge": 0.0}, GOOD["steady"]["assumptions"])["value"], 80.0)
check("growth that costs more than it earns is not dressed up", poor["growth_adds"] is False and poor["expected"] == 0, str(poor))

section("Your own assumptions")
mine = V.value_company(FIRMS["steady"], {"growth": .02})
check("a lower growth rate lowers the value", mine["value"] < GOOD["steady"]["value"])
check("it says which one you changed", mine["changed"] == ["growth"])
check("and still knows its own", mine["default_assumptions"] == GOOD["steady"]["assumptions"])
wild = V.value_company(FIRMS["steady"], {"growth": 50, "discount_rate": 0, "terminal_growth": 9})
a = wild["assumptions"]
check("absurd ones are pulled inside the limits", a["growth"] <= .8 and a["discount_rate"] >= .05
      and a["terminal_growth"] <= a["discount_rate"] - V.MIN_SPREAD, str(a))

section("Verdicts")
for price, want in ((50, "discount"), (100, "fair_value"), (130, "growth"), (190, "excellence"), (400, "miracle")):
    got = V.verdict(100, 80, 125, price)
    check(f"value 100, range 80 to 125, price {price}", got == want or (want, got) == ("discount", "deep_discount"), got)

section("Missing or broken figures")
for label, bad in (("nothing at all", {}), ("no sales", {"revenue": None}), ("no shares", {"shares": 0}),
                   ("not a number", {"operating_margin": float("nan"), "margin_history": [None, float("nan")]}),
                   ("no history", {"revenue_history": [], "margin_history": None, "analyst_revenue_growth": None})):
    try:
        r = V.value_company({} if not bad else firm(**bad))
        check(label, r is None or not r["ok"] or r["value"] >= 0)
    except Exception as e:                                   # noqa: BLE001
        check(label, False, repr(e))

section("The browser gives the same answer (static/js/model.js)")
rnd, jobs = random.Random(4), []
for n, r in GOOD.items():
    lim = V.LIMITS[r["method"]]
    jobs.append((r["facts"], r["assumptions"]))
    jobs += [(r["facts"], {k: rnd.uniform(*lim[k]) for k in V.LEVERS}) for _ in range(40)]
if shutil.which("node"):
    js = ("const m=require('./static/js/model.js');let s='';process.stdin.on('data',d=>s+=d).on('end',()=>"
          "console.log(JSON.stringify(JSON.parse(s).map(([f,a])=>{const r=m.run(f,a);return [r.value,r.equity,r.years[9].cash]}))))")
    got = json.loads(subprocess.run(["node", "-e", js], input=json.dumps(jobs), capture_output=True, text=True,
                                    check=True, cwd=os.path.dirname(os.path.abspath(__file__))).stdout)
    far = 0
    for (f, a), (value, equity, cash) in zip(jobs, got):
        r = V.run(f, a)
        for x, y in ((r["value"], value), (r["equity_value"], equity), (r["years"][9]["cash"], cash)):
            far += abs(x - y) > 1e-6 * max(1, abs(x))
    check(f"{len(jobs)} runs match", far == 0, f"{far} differ")
    js = ("const m=require('./static/js/model.js');let s='';process.stdin.on('data',d=>s+=d).on('end',()=>"
          "console.log(JSON.stringify(JSON.parse(s).map(([f,a])=>{const p=m.parts(f,a);return [p.as_it_is,p.expected,p.growth_adds]}))))")
    got = json.loads(subprocess.run(["node", "-e", js], input=json.dumps(jobs), capture_output=True, text=True,
                                    check=True, cwd=os.path.dirname(os.path.abspath(__file__))).stdout)
    want = [V.price_parts(f, V.clamp_assumptions(f["method"], a), V.run(f, a)["value"]) for f, a in jobs]
    far = [i for i, (w, g) in enumerate(zip(want, got)) if abs(w["as_it_is"] - g[0]) > 1e-6 * max(1, w["as_it_is"])
           or abs(w["expected"] - g[1]) > 1e-6 * max(1, w["expected"]) or w["growth_adds"] != g[2]]
    check("and split the price the same way", not far, str(far[:5]))
else:
    print("  [SKIP] Node is not installed")

section("The site: /api/dcf/recompute and the request parameters")
import app as A  # noqa: E402

A.app.config["TESTING"] = True
A.limiter.enabled = False
r = GOOD["steady"]
basis = {"version": r["version"], "facts": r["facts"], "value": round(r["value"], 2),
         "base": {k: round(v * 100, 3) for k, v in r["assumptions"].items()}}
post = lambda body: A.app.test_client().post("/api/dcf/recompute", json=body)
got = post({"basis": basis, "override": {}, "price": 100})
check("no change gives the headline", got.status_code == 200 and abs(got.get_json()["iv"] - r["value"]) < .02, got.get_data(as_text=True)[:200])
lower = post({"basis": basis, "override": {"growth": 1}, "price": 100}).get_json()
check("1 means 1%, not 100%", lower["assumptions"]["growth"] == 1.0 and lower["iv"] < r["value"], str(lower))
for label, body in (("an empty body", {}), ("a text figure", {"basis": {**basis, "facts": {**r["facts"], "revenue": "lots"}}}),
                    ("an impossible figure", {"basis": {**basis, "facts": {**r["facts"], "shares": 0}}}),
                    ("a list", [1, 2]), ("a text assumption", {"basis": basis, "override": {"growth": "fast"}})):
    check(f"{label} is refused", post(body).status_code == 400)
ov = A._assumption_overrides
check("percent in the address bar", ov({"growth": "8", "discount_rate": "9.5"}) == {"growth": .08, "discount_rate": .095}, str(ov({"growth": "8", "discount_rate": "9.5"})))
check("old links still work", ov({"growth1": "12", "terminal": "2.5"}) == {"growth": .12, "terminal_growth": .025}, str(ov({"growth1": "12", "terminal": "2.5"})))
check("nonsense is ignored", not ov({"growth": "abc", "margin": "", "discount_rate": "nan"}))
low = A._verdict_for(20, 15, 25, 100, confidence="low")["tier"]
check("low confidence never says deeply", low == "excellence" and A._verdict_for(20, 15, 25, 100)["tier"] == "miracle")
check("Tesla's verdict follows its confidence", A._verdict_for(t["value"], t["low"], t["high"], TESLA["price"], confidence=t["confidence"])["tier"] == "excellence")
page = A._model_payload(t)
check("the page gets the same numbers", page["price_needs"]["text"].count("30.0%") == 1 and page["price_needs"]["moved"] == ["growth", "margin"], str(page["price_needs"]))
check("the sliders can reach what the price needs", all(l["min"] <= page["price_needs"]["assumptions"][l["key"]] <= l["max"] for l in page["levers"]))
check("what is not counted is only said above the range", "robotaxis" in (A._not_counted("TSLA", 393, 45, "low") or "")
      and "new products" in (A._not_counted("ABC", 90, 45, "low") or "") and A._not_counted("TSLA", 40, 45, "low") is None
      and A._not_counted("ABC", 90, 45, "high") is None)
shrink = A._price_needs_text(V.value_company(firm(price=GOOD["steady"]["value"] * .6)))
check("a cheap price is put in plain words", "even if sales shrink" in shrink and "-" not in shrink, shrink)
check("no value, no verdict", A._verdict_for(None, None, None, 100, "Reason.")["tier"] == "unrated")

print("\n" + ("ALL PASSED" if not FAILED else f"{len(FAILED)} FAILED: " + ", ".join(FAILED)))
sys.exit(1 if FAILED else 0)
