"""
The VALUS valuation model.

One model, used everywhere: the headline, the range, the bear and bull cases,
the sliders, the "what is priced in" figure, the valuation history and the
agent API all call `run()` below. If two numbers on the page disagree, that is
a bug here, not a blend somewhere else.

Nothing in this file touches the network or Flask, and nothing in it looks at
the share price or at analyst price targets to decide what a company is worth.
The price is used in three places: weighting debt against equity in the discount
rate, solving backwards for the growth the market is paying for, and lowering
the confidence label when the two are very far apart. It never moves the value.

Two methods:

  cash_flow   Most companies. Sales grow, a share of sales becomes profit, tax
              and reinvestment come out, and what is left is discounted.
              Reported operating profit already has stock pay taken out of it,
              so employees' shares are treated as the cost they are.

  book_value  Banks, insurers and regulated utilities, where free cash flow says
              little about worth. Worth = book value + the present value of
              whatever they earn above their cost of equity.

Four assumptions drive each one, and all four are on the page:

  growth            yearly sales growth for the first five years, fading in a
                    straight line to the long-run rate after year ten
  margin            operating margin reached by year five
                    (return on equity, for the book_value method)
  discount_rate     yearly return an investor should want for the risk
  terminal_growth   growth for ever after
"""
import math

import numpy as np

MODEL_VERSION = "3.2"

YEARS = 10
HOLD_YEARS = 5          # growth holds this long before it starts to fade
MARGIN_YEARS = 5        # margin reaches its target in this many years
ROE_YEARS = 3           # and a bank's return on equity in this many

# Long-run extra return investors ask for owning stocks instead of Treasuries.
# During 2026 the level implied by the S&P 500's own price ran from about 4.2%
# to 4.6% (Damodaran), and Kroll recommended 5.0%.
EQUITY_RISK_PREMIUM = 0.045

LEVERS = ("growth", "margin", "discount_rate", "terminal_growth")

LIMITS = {
    "cash_flow": {
        "growth": (-0.30, 0.80), "margin": (0.0, 0.80),
        "discount_rate": (0.05, 0.25), "terminal_growth": (0.0, 0.045),
    },
    "book_value": {
        "growth": (-0.10, 0.30), "margin": (0.0, 0.50),
        "discount_rate": (0.05, 0.25), "terminal_growth": (0.0, 0.045),
    },
}

# The discount rate always stays at least this far above long-run growth.
# Closer than that and the terminal value runs away.
MIN_SPREAD = 0.025

# Operating margins a settled business in each sector tends to earn. Used only
# for companies that are losing money or barely profitable today.
TYPICAL_MARGIN = {
    "technology": 0.18, "communication services": 0.16, "consumer cyclical": 0.08,
    "consumer defensive": 0.09, "healthcare": 0.13, "industrials": 0.11,
    "energy": 0.12, "basic materials": 0.12, "utilities": 0.20,
    "real estate": 0.28, "financial services": 0.20,
}
# Dollars of extra sales per dollar reinvested, when it cannot be measured.
TYPICAL_SALES_TO_CAPITAL = {
    "technology": 1.6, "communication services": 1.0, "consumer cyclical": 1.8,
    "consumer defensive": 1.6, "healthcare": 1.2, "industrials": 1.4,
    "energy": 0.8, "basic materials": 0.8, "utilities": 0.4,
    "real estate": 0.35, "financial services": 1.5,
}
# Growth ceilings where physics or regulation gets in the way.
SECTOR_GROWTH_CAP = {"utilities": 0.08, "energy": 0.12, "basic materials": 0.12,
                     "real estate": 0.12}
# When no growth rate explains a price, the fairest next question is whether a far
# more profitable business would. Thirty cents of operating profit from each dollar
# of sales is close to what Apple makes.
GREAT_MARGIN = 0.30
CYCLICAL = {"energy", "basic materials"}
CYCLICAL_INDUSTRIES = ("airline", "auto manufacturer", "steel", "shipping",
                       "homebuild", "residential construction")


# ── Small helpers ───────────────────────────────────────────────────────────

def _num(v, default=None):
    try:
        f = float(v)
    except (TypeError, ValueError):
        return default
    return f if math.isfinite(f) else default


def _clamp(v, lo, hi):
    return max(lo, min(hi, v))


def _clean(series):
    return [f for f in (_num(v) for v in (series or [])) if f is not None]


def clamp_assumptions(method, a):
    """Force the four assumptions into the range the model can handle."""
    lim = LIMITS[method]
    out = {k: _clamp(float(a[k]), *lim[k]) for k in LEVERS}
    out["terminal_growth"] = min(out["terminal_growth"],
                                 out["discount_rate"] - MIN_SPREAD)
    return out


# ── The model ───────────────────────────────────────────────────────────────
# Written with numpy so the same lines value one case or four thousand.

def _fade(start, end, year):
    """Hold `start`, then move in a straight line to `end` by the year after
    the forecast stops."""
    if year <= HOLD_YEARS:
        return start
    return start + (end - start) * (year - HOLD_YEARS) / (YEARS + 1 - HOLD_YEARS)


def _long_run_rate(f, r):
    """Risky companies calm down as they mature: half way to the rate for an
    average company, reached by year ten. Safer companies keep their own."""
    market = f["market_rate"]
    return np.where(r > market, (r + market) / 2.0, r)


def _cash_flow(f, g, m, r, tg):
    rev, margin0 = f["revenue"], f["margin_now"]
    r_long = _long_run_rate(f, r)
    ramp = f.get("margin_years", MARGIN_YEARS)
    losses, factor, pv_sum, rows = 0.0, 1.0, 0.0, []
    rev = rev + 0.0 * g
    for y in range(1, YEARS + 1):
        gy = _fade(g, tg, y)
        ry = r if y <= 5 else r + (r_long - r) * (y - 5) / 5.0
        prev, rev = rev, rev * (1 + gy)
        my = margin0 + (m - margin0) * min(y / ramp, 1.0)
        profit = rev * my
        tax_rate = f["tax_now"] + (f["tax_long"] - f["tax_now"]) * y / YEARS
        # Early losses shelter later profits from tax.
        used = np.minimum(losses, np.maximum(profit, 0.0))
        losses = losses - used + np.maximum(-profit, 0.0)
        tax = np.maximum(profit - used, 0.0) * tax_rate
        reinvest = np.maximum(rev - prev, 0.0) / f["sales_to_capital"]
        cash = profit - tax - reinvest
        mid = factor / np.sqrt(1 + ry)          # cash arrives through the year
        factor = factor / (1 + ry)
        pv = cash * mid
        pv_sum = pv_sum + pv
        rows.append((y, gy, rev, my, profit, tax, reinvest, cash, pv))
    # For ever after: growth has to be paid for, at the return the business
    # can still earn on new money.
    roic = r_long + f["edge"]
    profit_t = rev * (1 + tg) * m * (1 - f["tax_long"])
    cash_t = profit_t * (1 - np.minimum(tg / roic, 0.8))
    terminal = cash_t / (r_long - tg)
    pv_terminal = terminal * factor * np.sqrt(1 + r_long)
    ev = pv_sum + pv_terminal
    equity = (ev * f["survival"] + f["cash"] - f["debt"] - f["other_claims"])
    return equity / f["shares"], ev, equity, pv_sum, pv_terminal, rows


def _book_value(f, g, roe, ke, tg):
    book = f["book"] + 0.0 * g
    roe_long = ke + f["edge"]
    pv_sum, rows = 0.0, []
    for y in range(1, YEARS + 1):
        ry = _fade(f["margin_now"] + (roe - f["margin_now"]) * min(y / ROE_YEARS, 1.0),
                   roe_long, y)
        earned = book * ry
        charge = book * ke
        pv = (earned - charge) / (1 + ke) ** y
        pv_sum = pv_sum + pv
        gy = _fade(g, tg, y)
        rows.append((y, gy, book, ry, earned, 0.0, book * gy, earned - book * gy, pv))
        book = book * (1 + gy)
    terminal = book * (roe_long - ke) / (ke - tg)
    pv_terminal = terminal / (1 + ke) ** YEARS
    equity = f["book"] + pv_sum + pv_terminal
    return equity / f["shares"], equity, equity, pv_sum, pv_terminal, rows


_ROW_KEYS = ("year", "growth", "sales", "margin", "profit", "tax", "reinvested",
             "cash", "present_value")


def run(facts, assumptions):
    """Value one company under one set of assumptions."""
    a = clamp_assumptions(facts["method"], assumptions)
    fn = _cash_flow if facts["method"] == "cash_flow" else _book_value
    value, ev, equity, pv_cash, pv_term, rows = fn(
        facts, a["growth"], a["margin"], a["discount_rate"], a["terminal_growth"])
    return {
        "value": max(float(value), 0.0),
        "raw_value": float(value),
        "enterprise_value": float(ev),
        "equity_value": float(equity),
        "pv_cash": float(pv_cash),
        "pv_terminal": float(pv_term),
        "assumptions": a,
        "years": [dict(zip(_ROW_KEYS, (int(r[0]), *map(float, r[1:])))) for r in rows],
    }


def _values(facts, g, m, r, tg):
    lim = LIMITS[facts["method"]]
    g, m, r = (np.clip(x, *lim[k]) for x, k in
               ((g, "growth"), (m, "margin"), (r, "discount_rate")))
    tg = np.minimum(np.clip(tg, *lim["terminal_growth"]), r - MIN_SPREAD)
    fn = _cash_flow if facts["method"] == "cash_flow" else _book_value
    return np.maximum(fn(facts, g, m, r, tg)[0], 0.0)


# ── Range, odds and the market's own forecast ───────────────────────────────

# Each case moves every assumption this many "typical misses" at once. All
# four going the same way is rarer than one of them doing so, and at 0.5 the
# low and high cases bracket roughly the middle half of the simulated values.
CASE_STEP = 0.5
DRAWS = 4000


def _case(base, miss, k):
    return {
        "growth": base["growth"] + k * miss["growth"],
        "margin": base["margin"] + k * miss["margin"],
        "discount_rate": base["discount_rate"] - k * miss["discount_rate"],
        "terminal_growth": base["terminal_growth"] + k * miss["terminal_growth"],
    }


def simulate(facts, base, miss, price=None, seed=7):
    """Rerun the model with all four assumptions drawn at random around the
    base case. The seed is fixed, so the same inputs give the same answer."""
    z = np.random.default_rng(seed).standard_normal((4, DRAWS))
    v = _values(facts, *(base[k] + miss[k] * z[i] for i, k in enumerate(LEVERS)))
    p10, p25, p50, p75, p90 = np.percentile(v, (10, 25, 50, 75, 90))
    out = {"p10": float(p10), "p25": float(p25), "p50": float(p50),
           "p75": float(p75), "p90": float(p90), "runs": DRAWS}
    if price and price > 0:
        out["chance_worth_more_than_price"] = float((v > price).mean())
    return out


def implied_growth(facts, base, price):
    """The sales growth that makes the model's answer equal the price, with
    the other three assumptions left alone. None when no growth rate does."""
    if not price or price <= 0:
        return None
    lo, hi = LIMITS[facts["method"]]["growth"]
    val = lambda g: run(facts, {**base, "growth": g})["raw_value"]
    # Growth can destroy value when returns are below the cost of capital, so
    # only search where more growth is worth more.
    if val(hi) <= val(lo) or not (val(lo) <= price <= val(hi)):
        return None
    for _ in range(60):
        mid = (lo + hi) / 2
        if val(mid) < price:
            lo = mid
        else:
            hi = mid
    return (lo + hi) / 2


def price_needs(facts, base, price):
    """
    What has to come true for today's price to be right, or None when nothing in
    the model gets there.

    Growth alone is tried first. When that is not enough the company is also given
    GREAT_MARGIN, so the answer is the strongest fair case for the price and not a
    figure picked to look silly.
    """
    if not price or price <= 0:
        return None
    a, moved, g = dict(base), ["growth"], implied_growth(facts, base, price)
    if g is None:
        if facts["method"] != "cash_flow" or base["margin"] >= GREAT_MARGIN \
                or run(facts, base)["raw_value"] >= price:
            return None
        great = {**base, "margin": GREAT_MARGIN}
        if run(facts, great)["raw_value"] >= price:
            # Better margins do it with no extra growth. Find how much better.
            lo, hi = base["margin"], GREAT_MARGIN
            for _ in range(60):
                mid = (lo + hi) / 2
                if run(facts, {**base, "margin": mid})["raw_value"] < price:
                    lo = mid
                else:
                    hi = mid
            a, moved, g = {**base, "margin": hi}, ["margin"], base["growth"]
        else:
            a, moved, g = great, ["growth", "margin"], implied_growth(facts, great, price)
        if g is None:
            return None
    a["growth"] = g
    out = {"assumptions": a, "moved": moved}
    if facts["method"] == "cash_flow":
        ours, need = run(facts, base)["years"][-1], run(facts, a)["years"][-1]
        out.update(sales_now=facts["revenue"], margin_now=facts["margin_now"],
                   sales_year_ten=ours["sales"], sales_year_ten_needed=need["sales"],
                   profit_year_ten_needed=need["profit"])
    return out


# ── What the price is made of ───────────────────────────────────────────────

def as_it_is(facts, base):
    """The business exactly as it stands: today's margin, and no growth, ever."""
    return clamp_assumptions(facts["method"], {
        "growth": 0.0, "margin": facts["margin_now"],
        "discount_rate": base["discount_rate"], "terminal_growth": 0.0})


def price_parts(facts, base, value, price=None):
    """
    Split a share into what is already there, what VALUS expects next, and what
    is left over. The three always add up to the price.

      as_it_is   worth of the business if it never grew again
      expected   what the growth and margins VALUS expects add to that
      rest       price minus the estimate; negative when the price is lower

    Growth can cost more than it earns. Then `as_it_is` is held at the estimate
    and `growth_adds` is False, so no part is ever shown as less than nothing.
    """
    still = run(facts, as_it_is(facts, base))["value"]
    out = {"as_it_is": min(still, value), "expected": max(value - still, 0.0),
           "growth_adds": still < value}
    if price and price > 0:
        out["rest"] = price - value
    return out


def swings(facts, base, miss):
    """How far the value moves when one assumption is off by one typical miss
    and the other three are right. The one that matters most comes first."""
    rows = []
    for k in LEVERS:
        ends = sorted(run(facts, {**base, k: base[k] + s * miss[k]})["value"] for s in (-1, 1))
        rows.append({"key": k, "miss": miss[k], "low": ends[0], "high": ends[1]})
    return sorted(rows, key=lambda r: r["low"] - r["high"])


# ── Choosing the assumptions ────────────────────────────────────────────────

# Extra yearly interest over Treasuries, by how many times over a company's
# operating profit covers its interest bill.
_CREDIT = ((8.5, .007), (6.5, .010), (4.25, .013), (3.0, .017), (2.5, .022),
           (2.0, .030), (1.5, .042), (1.25, .055), (0.8, .075))


def credit_spread(coverage):
    if coverage is None:
        return 0.017
    for floor, spread in _CREDIT:
        if coverage >= floor:
            return spread
    return 0.100


def discount_rate(risk_free, beta, market_cap, debt, coverage, tax, equity_only=False):
    """CAPM, with beta pulled a third of the way to the market's (measured
    betas overshoot in both directions) and debt priced off interest cover."""
    raw = _num(beta, 1.0)
    adj = _clamp(2.0 / 3.0 * raw + 1.0 / 3.0, 0.55, 1.80)
    ke = risk_free + adj * EQUITY_RISK_PREMIUM
    kd = risk_free + credit_spread(coverage)
    d, e = max(_num(debt, 0.0), 0.0), max(_num(market_cap, 0.0), 0.0)
    # Without a market value the split is unknown, and guessing "all debt" would
    # make the rate far too low.
    wd = 0.0 if equity_only or e <= 0 else min(d / (d + e), 0.60)
    rate = (1 - wd) * ke + wd * kd * (1 - tax)
    return {
        "rate": _clamp(rate, 0.065, 0.140),
        "cost_of_equity": ke, "cost_of_debt": kd,
        "beta_measured": raw, "beta_used": adj,
        "debt_weight": wd, "risk_free": risk_free,
        "equity_risk_premium": EQUITY_RISK_PREMIUM,
    }


def _growth_ceiling(revenue, sector):
    """Big companies very rarely compound quickly for long."""
    b = revenue / 1e9
    cap = 0.18 if b > 150 else 0.22 if b > 50 else 0.27 if b > 10 else 0.33 if b > 1 else 0.40
    return min(cap, SECTOR_GROWTH_CAP.get(sector, 1.0))


def _estimate_growth(d, sector):
    """Half analysts' sales forecasts for the next two years, half the record."""
    hist = _clean(d.get("revenue_history"))            # newest first
    cagr = None
    if len(hist) >= 3 and hist[0] > 0 and hist[min(len(hist) - 1, 5)] > 0:
        n = min(len(hist) - 1, 5)
        cagr = (hist[0] / hist[n]) ** (1.0 / n) - 1
    parts = []
    fwd = _clean(d.get("analyst_revenue_growth"))
    if fwd:
        parts.append(("analysts' forecasts", 0.50, sum(fwd) / len(fwd)))
    if cagr is not None:
        parts.append((f"its {min(len(hist) - 1, 5)}-year record", 0.25, cagr))
    recent = _num(d.get("revenue_growth"))
    if recent is not None:
        parts.append(("its latest year", 0.25, recent))
    if not parts:
        return 0.04, [], ["No sales history or forecasts, so growth is assumed to match the economy."]
    g = sum(w * v for _, w, v in parts) / sum(w for _, w, _ in parts)
    cap = _growth_ceiling(d["revenue"], sector)
    notes = []
    if g > cap:
        notes.append(f"Growth held to {cap:.0%}: very few companies this size grow faster for long.")
    return _clamp(g, -0.12, cap), parts, notes


def _estimate_margin(d, sector, growth):
    hist = _clean(d.get("margin_history"))
    now = _num(d.get("operating_margin"))
    if now is None:
        now = hist[0] if hist else None
    if sector == "real estate" and now is not None:
        # Accounts write buildings down every year; most do not wear out that
        # fast, so three quarters of depreciation is put back.
        add = 0.75 * _num(d.get("depreciation"), 0.0) / d["revenue"]
        now, hist = now + add, [h + add for h in hist]
    typical = TYPICAL_MARGIN.get(sector, 0.12)
    ind = (d.get("industry") or "").lower()
    if now is None:
        return None, None, "", []
    peer = _num(d.get("peer_margin"))
    if now < 0.02 or (now < typical * 0.4 and growth > 0.15):
        goal = _clamp(peer if peer is not None else typical, 0.04, 0.35)
        # Credit part of the journey from today's margin, not all of it.
        target = max(now, 0.0) + 0.7 * (goal - max(now, 0.0))
        why = "part of the way to " + ("mature competitors'" if peer is not None else "its sector's") + " usual margin"
        return now, target, why, [
            "Not solidly profitable today, so the estimate depends on margins it has not reached yet."]
    if len(hist) >= 3:
        avg = sum(hist) / len(hist)
        cyc = sector in CYCLICAL or any(x in ind for x in CYCLICAL_INDUSTRIES)
        if cyc:
            return now, _clamp(avg, 0.0, 0.70), "its average through the cycle", []
        if now >= max(hist) and growth > 0.10:
            # Averaging in years when it was half the size would hold back a
            # company whose margin is rising because it is growing.
            return now, _clamp(now, 0.0, 0.70), "today's margin, which has been rising as it grows", []
        return now, _clamp(0.7 * now + 0.3 * avg, 0.0, 0.70), "mostly today's margin, partly its own average", []
    return now, _clamp(now, 0.0, 0.70), "today's margin", []


def _spread(vals):
    return float(np.std(vals)) if len(vals) >= 3 else None


def _yearly_changes(hist):
    return [hist[i] / hist[i + 1] - 1 for i in range(len(hist) - 1) if hist[i + 1] > 0]


def _misses(d, base, method):
    """How far off each assumption could reasonably be: one typical miss.
    Steady companies get a narrow range because their own record is steady."""
    g_sd = _spread(_yearly_changes(_clean(d.get("revenue_history"))))
    growth = max(0.020, 0.35 * abs(base["growth"]), 0.5 * (g_sd or 0.0))
    m_sd = _spread(_clean(d.get("margin_history") if method == "cash_flow" else d.get("roe_history")))
    margin = max(0.010, 0.12 * base["margin"], 0.7 * (m_sd or 0.0))
    if method == "cash_flow" and (_num(d.get("operating_margin"), 0.0) < 0.02):
        margin = max(margin, 0.45 * base["margin"])
    return {"growth": min(growth, 0.12), "margin": min(margin, 0.10),
            "discount_rate": 0.010, "terminal_growth": 0.005}


def _survival(d):
    """Chance the business gets through, for companies burning cash."""
    margin, cash = _num(d.get("operating_margin"), 0.0), _num(d.get("cash"), 0.0)
    if margin >= 0:
        return 1.0
    burn = max(-_num(d.get("free_cash_flow"), 0.0), -margin * d["revenue"], 1.0)
    years = cash / burn
    fail = 0.30 if years < 1.5 else 0.15 if years < 3 else 0.08
    if _num(d.get("debt"), 0.0) > cash:
        fail += 0.05
    return 1.0 - fail


def pick_method(sector, industry, debt=0.0, book=0.0):
    s, i = (sector or "").lower(), (industry or "").lower()
    if "credit service" in i or "payment" in i or "financial data" in i or "exchange" in i:
        # Card networks and data firms are software-like. A lender with the
        # same label gives itself away by its debt.
        return "book_value" if book > 0 and debt > 3 * book else "cash_flow"
    if s == "utilities" and "renewable" not in i and "independent power" not in i:
        # Regulators set what a utility may earn on its equity, and most of its
        # cash goes straight back into the grid.
        return "book_value" if book > 0 else "cash_flow"
    if "bank" in i or "insurance" in i or "mortgage finance" in i or "thrift" in i:
        return "cash_flow" if "broker" in i and "insurance" in i else "book_value"
    if "financial" in s:
        return "book_value" if book > 0 and debt > 1.5 * book else "cash_flow"
    return "cash_flow"


def _and(words):
    """a / a and b / a, b and c"""
    return words[0] if len(words) == 1 else ", ".join(words[:-1]) + " and " + words[-1] if words else ""


def build(d):
    """
    Turn raw company data into (facts, base assumptions, one typical miss,
    explanation). Money is in the trading currency. Returns None when there is
    not enough to go on, rather than guessing.
    """
    shares = _num(d.get("shares"), 0.0)
    if shares <= 0:
        return None
    sector = (d.get("sector") or "").lower()
    rf = _clamp(_num(d.get("risk_free"), 0.043), 0.005, 0.10)
    # Property trusts pay almost no company tax: it is paid by whoever receives
    # the dividend.
    trust = "reit" in (d.get("industry") or "").lower()
    tax_now = 0.02 if trust else _clamp(_num(d.get("tax_rate"), 0.21), 0.10, 0.30)
    tax_long = 0.02 if trust else max(tax_now, 0.21)
    cash, debt = _num(d.get("cash"), 0.0), _num(d.get("debt"), 0.0)
    book = _num(d.get("book_equity"), 0.0)
    mcap = _num(d.get("market_cap")) or shares * _num(d.get("price"), 0.0)
    method = d.get("method") or pick_method(d.get("sector"), d.get("industry"), debt, book)
    # The economy grows about 4% a year before inflation is taken out. A company
    # that kept up with that for ever would never lose ground to anyone.
    tg = _clamp(min(0.030 if sector not in ("energy", "basic materials", "utilities") else 0.022,
                    rf - 0.010), 0.010, 0.030)
    notes = []

    if method == "book_value":
        roe_hist = _clean(d.get("roe_history"))
        roe = _num(d.get("roe"))
        if roe is None and roe_hist:
            roe = roe_hist[0]
        if book <= 0 or roe is None or roe <= 0:
            return None
        roe_t = 0.7 * roe + 0.3 * (sum(roe_hist) / len(roe_hist)) if len(roe_hist) >= 3 else roe
        roe_t = _clamp(roe_t, 0.02, 0.35)
        rate = discount_rate(rf, d.get("beta"), mcap, 0.0, None, tax_now, equity_only=True)
        payout = _clamp(_num(d.get("payout_ratio"), 0.40) or 0.40, 0.20, 0.90)
        g = _clamp(roe_t * (1 - payout), 0.0, 0.10)
        # Competition wears a bank's extra return away; a regulator does not.
        keep = 0.60 if sector == "utilities" else 0.35
        facts = {"method": method, "book": book, "margin_now": _clamp(roe, 0.0, 0.40),
                 "shares": shares, "edge": _clamp(keep * (roe_t - rate["rate"]), 0.0, 0.06),
                 "market_rate": rf + EQUITY_RISK_PREMIUM, "revenue": _num(d.get("revenue"), 0.0),
                 "cash": 0.0, "debt": 0.0, "survival": 1.0}
        base = {"growth": g, "margin": roe_t, "discount_rate": rate["rate"], "terminal_growth": tg}
        why = {"growth": f"profit it keeps ({1 - payout:.0%}) times its return on equity",
               "margin": "mostly today's return on equity, partly its own average",
               "sources": []}
    else:
        revenue = _num(d.get("revenue"), 0.0)
        if revenue <= 0:
            return None
        d = {**d, "revenue": revenue, "sector": sector}
        g, parts, n = _estimate_growth(d, sector)
        notes += n
        now, target, mwhy, n = _estimate_margin(d, sector, g)
        if now is None:
            return None
        notes += n
        interest = abs(_num(d.get("interest_expense"), 0.0))
        cover = (now * revenue / interest) if interest > 0 else (None if debt > 0 else 99.0)
        rate = discount_rate(rf, d.get("beta"), mcap, debt, cover, tax_now)
        invested = book + debt - cash - _num(d.get("goodwill"), 0.0)
        typical = TYPICAL_SALES_TO_CAPITAL.get(sector, 1.4)
        if book > 0 or debt > 0:
            s2c = _clamp(revenue / invested, 0.35, 10.0) if invested > 0 else 10.0
            s2c = 0.7 * s2c + 0.3 * typical
        else:
            s2c = typical
        if "financial" in sector and cash > 0.25 * mcap > 0:
            notes.append("Most of its cash belongs to customers, so only part of it is counted.")
            cash = 0.10 * mcap
        # Competition wears down high returns. Assume half of today's excess
        # over an average company's cost of capital is still there for good.
        roic = target * (1 - tax_long) * s2c
        edge = _clamp(0.5 * (roic - rf - EQUITY_RISK_PREMIUM), 0.0, 0.15)
        survive = _survival(d)
        if survive < 1:
            notes.append(f"It is losing money, so the estimate allows a {1 - survive:.0%} chance the business does not make it.")
        facts = {"method": method, "revenue": revenue, "margin_now": _clamp(now, -1.0, 0.80),
                 "tax_now": tax_now, "tax_long": tax_long, "sales_to_capital": s2c,
                 "edge": edge, "market_rate": rf + EQUITY_RISK_PREMIUM,
                 "cash": cash, "debt": debt, "other_claims": max(_num(d.get("other_claims"), 0.0), 0.0),
                 "shares": shares, "survival": survive,
                 "margin_years": 8 if now < 0.02 else MARGIN_YEARS}
        base = {"growth": g, "margin": target, "discount_rate": rate["rate"], "terminal_growth": tg}
        why = {"growth": _and([p[0] for p in parts]) or "the wider economy",
               "margin": mwhy,
               "sources": [{"name": p[0], "weight": p[1], "growth": p[2]} for p in parts]}

    base = clamp_assumptions(method, base)
    why["discount_rate"] = f"a {rf:.1%} Treasury yield plus {EQUITY_RISK_PREMIUM:.1%} times a risk score of {rate['beta_used']:.2f}"
    why["terminal_growth"] = "a little less than the economy grows"
    return {"facts": facts, "base": base, "miss": _misses(d, base, method),
            "rate": rate, "why": why, "notes": notes}


# ── Putting it together ─────────────────────────────────────────────────────

def _confidence(d, built, low, high, value):
    """
    How far to trust the estimate, with the reasons twice: a full sentence each,
    and a few words each with the heaviest first.
    """
    f, notes, lost = built["facts"], [], []

    def lose(points, short, note=None):
        lost.append((points, short))
        if note:
            notes.append(note)

    now, target = f["margin_now"], built["base"]["margin"]
    years = len(_clean(d.get("revenue_history") if f["method"] == "cash_flow" else d.get("roe_history")))
    if years < 3:
        lose(20, "Fewer than three years of accounts", "Fewer than three years of accounts to go on.")
    if f["survival"] < 1 or now < 0.02:
        lose(45, "It does not make a solid profit yet")
    elif f["method"] == "cash_flow" and target >= 2 * now and target - now >= 0.03:
        # Worth 9% margins only if it gets there. Today it does not.
        lose(20, "The estimate already assumes its profit margin doubles or more",
             f"The estimate already assumes its profit margin rises from {now:.1%} to {target:.1%}.")
    if not _clean(d.get("analyst_revenue_growth")) and f["method"] == "cash_flow":
        lose(10, "No analyst sales forecasts to check against",
             "No analyst sales forecasts to check the growth rate against.")
    width = (high - low) / value if value > 0 else 9.0
    if width > 0.95:
        lose(55, "Small changes move the estimate a lot", "Small changes in the assumptions move this estimate a lot.")
    elif width > 0.60:
        lose(25, "The range is wide", "The range is wide, so lean on the range and not the single number.")
    price = _num(d.get("price"))
    if price and value > 0 and not 0.5 < value / price < 2.0:
        # The market can be wrong, but by this much it more often knows
        # something the accounts do not show yet.
        far = not 0.25 < value / price < 4.0
        lose(40 if far else 25, "The price is a long way from what the accounts show",
             "The price is far from this estimate. Investors may be counting on something "
             "that is not in the accounts yet, such as a new business.")
    score = 100 - sum(p for p, _ in lost)
    level = "high" if score >= 80 else "moderate" if score >= 50 else "low"
    return level, notes, [short for _, short in sorted(lost, key=lambda x: -x[0])]


def value_company(d, overrides=None):
    """
    The whole answer for one company, or None if it cannot be valued.
    `overrides` replaces any of the four assumptions with the caller's own.
    """
    built = build(d)
    if built is None:
        return None
    f, base, miss = built["facts"], built["base"], built["miss"]
    changed = {k: v for k, v in (overrides or {}).items() if k in LEVERS and _num(v) is not None}
    if changed:
        built["default_base"] = base
        base = clamp_assumptions(f["method"], {**base, **changed})
    price = _num(d.get("price"))
    mid = run(f, base)
    if mid["raw_value"] <= 0:
        owed = f["debt"] + f["other_claims"] - f["cash"]
        why_not = ("In this model it owes more than its future cash is worth."
                   if owed > 0 and mid["enterprise_value"] > 0 else
                   "In this model it uses up more cash than it goes on to earn.")
        return {"ok": False, "reason": why_not,
                "facts": f, "assumptions": base, "notes": built["notes"], "why": built["why"],
                "rate": built["rate"], "method": f["method"], "version": MODEL_VERSION}
    low, high = run(f, _case(base, miss, -CASE_STEP)), run(f, _case(base, miss, CASE_STEP))
    sim = simulate(f, base, miss, price)
    level, cnotes, short = _confidence(d, built, low["value"], high["value"], mid["value"])
    total = mid["pv_cash"] + mid["pv_terminal"] + (f["book"] if f["method"] == "book_value" else 0.0)
    ig = implied_growth(f, base, price)
    out = {
        "ok": True, "version": MODEL_VERSION, "method": f["method"],
        "value": mid["value"], "low": low["value"], "high": high["value"],
        "assumptions": base, "typical_miss": miss, "facts": f,
        "cases": {"low": low, "base": mid, "high": high},
        "simulation": sim, "implied_growth": ig,
        "price_needs": price_needs(f, base, price),
        "parts": price_parts(f, base, mid["value"], price),
        "swings": swings(f, base, miss),
        "confidence": level, "confidence_reasons": short, "notes": built["notes"] + cnotes,
        "why": built["why"], "rate": built["rate"], "changed": sorted(changed),
        "default_assumptions": built.get("default_base", base),
        "terminal_share": mid["pv_terminal"] / total if total > 0 else None,
    }
    if price and price > 0:
        out["price"] = price
        out["upside"] = mid["value"] / price - 1
    reported = _num(d.get("free_cash_flow"))
    if f["method"] == "cash_flow" and reported is not None:
        out["cash_check"] = {"model_year_one": mid["years"][0]["cash"], "reported": reported}
    return out


def verdict(value, low, high, price):
    """Verdict tier. A price inside the range is fairly valued, full stop:
    calling it anything else would claim more precision than the range does."""
    if not price or price <= 0 or value is None:
        return None
    if low is not None and high is not None and low <= price <= high:
        return "fair_value"
    up = value / price - 1
    if up > 0:
        return "deep_discount" if up >= 0.40 else "discount"
    return "growth" if up >= -0.25 else "excellence" if up >= -0.50 else "miracle"
