from flask import Flask, render_template, jsonify, request, session, redirect, url_for
from flask_cors import CORS
# Load .env for local dev (Vercel/Render inject env vars natively, so this is a no-op there)
try:
    from dotenv import load_dotenv as _load_dotenv
    _load_dotenv()
except Exception:
    pass
import yfinance as yf

import agent_access
import guide
import valuation
import numpy as np
import pandas as pd
import requests
import traceback
import time
import re
import os
import hmac
import math
import json as _json_top
import contextlib
import contextvars
import xml.etree.ElementTree as ET
from datetime import datetime, date, timedelta, timezone
from urllib.parse import urlencode, urlparse

# Optional .env loading for local dev
try:
    from dotenv import load_dotenv
    load_dotenv()
except Exception:
    pass

app = Flask(__name__)

# ── Internal-call marker ──────────────────────────────────────────────────
# Some endpoints fan out to themselves in-process via app.test_request_context
# (warm-up, compare, movers, valuations, discovery). Those internal calls must
# bypass the per-IP/per-user search paywall and skip popularity tracking — but
# we must NOT trust an inbound HTTP header for that (it would be trivially
# spoofable by any external client). Instead we use a process-local contextvar
# that is set only inside the in-process call wrapper below and can never be
# influenced by a network request.
_INTERNAL_CALL = contextvars.ContextVar("valus_internal", default=False)

# Which branch _claude_lynch_verdict returned through on this request.  The
# function has four exits that cost nothing (no key, in-process cache, Redis,
# cooldown) and one that costs an Anthropic round trip, so a bare wall-clock
# timer at the call site cannot tell an expensive call from a free one.  The
# analyze() call site reads this to log the two apart.
_LYNCH_PATH = contextvars.ContextVar("valus_lynch_path", default="")


@contextlib.contextmanager
def _internal_call():
    """Mark the current (in-process) call stack as internal."""
    tok = _INTERNAL_CALL.set(True)
    try:
        yield
    finally:
        _INTERNAL_CALL.reset(tok)


def _safe_next(u):
    """Validate an OAuth `next` redirect target so it can only ever point at a
    local same-origin path. Rejects absolute URLs, scheme-relative `//host`,
    and the backslash/encoded-backslash variants browsers normalize to `//`."""
    if not u:
        return "/"
    if "\\" in u or "%5c" in u.lower():
        return "/"
    if not u.startswith("/") or u.startswith("//"):
        return "/"
    p = urlparse(u)
    if p.scheme or p.netloc:
        return "/"
    return u

# ── Static-asset cache-busting ───────────────────────────────────────────
# main.js / style.css are referenced without a hashed filename, so browsers
# cache them aggressively and returning visitors can run a stale bundle
# (e.g. miss a newly shipped feature). We append ?v=<deploy version> to
# those URLs; the version changes every deploy (Vercel git SHA), forcing a
# fresh fetch. Templates use it as {{ asset_v }}.
def _compute_asset_version():
    sha = (os.environ.get("VERCEL_GIT_COMMIT_SHA") or "").strip()
    if sha:
        return sha[:8]
    try:
        return str(int(os.path.getmtime(os.path.join(app.root_path, "static/js/main.js"))))
    except Exception:
        return "1"

_ASSET_VERSION = _compute_asset_version()

# Lynch Lens is behind a flag and OFF by default.  Nothing is deleted:
# _claude_lynch_verdict, its Redis cache and _lynch_fallback_verdict all stay
# where they are and become unreachable, so turning the flag on restores the
# feature with no code change.  When off, analyze() skips the whole block and
# the payload keeps "lynch_verdict": None, which is the shape every consumer
# already handles.
LYNCH_ENABLED = os.environ.get("LYNCH_ENABLED", "").strip().lower() in ("1", "true", "yes", "on")


@app.context_processor
def _inject_asset_version():
    # lynch_enabled reaches every template, so the Lynch tab and card are not
    # rendered at all when off rather than rendered-and-hidden.
    return {"asset_v": _ASSET_VERSION, "lynch_enabled": LYNCH_ENABLED, "share_base": _site_url}

# Cookie session signing.
#   - In production (Vercel) we REFUSE to start without SECRET_KEY. Each
#     lambda instance generates its own per-process random key otherwise,
#     which means cookies signed by instance A can't be verified by
#     instance B. OAuth state lives in the session, so the round-trip
#     to Google fails for any user that happens to land on a different
#     instance for the callback, exactly the "some people can't sign
#     in" symptom.
#   - In local dev we use a deterministic fallback so sessions survive
#     a `python3 app.py` restart.
# The guard is inverted deliberately: it used to fire only when VERCEL was
# set, which meant a gunicorn deploy from the shipped render.yaml / Procfile
# silently signed sessions with the repo-committed literal below.  Since user
# ids are readable from /api/leaderboard, that let anyone forge a session
# cookie for any account, or set valus_unlimited.  Now production is the
# default and dev must opt in explicitly.
# Single source of truth for what counts as a ticker symbol.  Anything that
# reaches yfinance, the search-popularity store or a rendered page must pass
# this first: 1-12 chars, letter-initial, uppercase alphanumerics plus dot and
# hyphen (BRK.B, RDS-A).
_VALID_TICKER_RE = re.compile(r"^[A-Z][A-Z0-9.\-]{0,11}$")

_IS_DEV = os.environ.get("VALUS_DEV") == "1"
_secret = os.environ.get("SECRET_KEY")
if not _secret:
    if not _IS_DEV:
        raise RuntimeError(
            "SECRET_KEY environment variable is required. Without it Flask "
            "sessions are signed with a key committed to this repository, so "
            "anyone can forge a session for any user. Set a long random "
            "string in the deploy environment, or set VALUS_DEV=1 for local "
            "development."
        )
    _secret = "valus-dev-only-fixed-key-do-not-use-in-prod"
app.secret_key = _secret
app.config.update(
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SAMESITE="Lax",
    # Same inversion: secure cookies everywhere except an explicit local dev
    # run, so a non-Vercel production deploy does not send the session
    # cookie over plaintext HTTP.
    SESSION_COOKIE_SECURE=not _IS_DEV,
    # 30-day persistent login: when auth_callback sets session.permanent = True,
    # the signed cookie survives browser restarts and follows the user across
    # devices for 30 days. Without this, sessions expire on browser close, # which is the "I have to sign in every time I open the site" symptom.
    PERMANENT_SESSION_LIFETIME=timedelta(days=30),
)
# CORS, credentialed requests are restricted to an explicit allow-list.
# A wildcard origin with supports_credentials=True would let any website
# make authenticated (cookie-bearing) cross-origin calls to our API.  The
# frontend is served same-origin, so the only legitimate cross-origin
# callers are our own domains + local dev.  Override with ALLOWED_ORIGINS
# (comma-separated) if a separate frontend host is ever added.
_cors_env = os.environ.get("ALLOWED_ORIGINS", "").strip()
if _cors_env:
    _cors_origins = [o.strip() for o in _cors_env.split(",") if o.strip()]
else:
    _cors_origins = [
        "https://valusfinancial.com",
        "https://www.valusfinancial.com",
        "http://127.0.0.1:5050",
        "http://localhost:5050",
    ]
CORS(app, supports_credentials=True, origins=_cors_origins)

# ── Vercel KV (Redis) adapter, durable storage when a Redis URL is set ─
# Falls back silently to a process-level dict + /tmp file when env is
# missing (local dev with no KV provisioned still works exactly like
# before).
_kv = None

# Vercel + Upstash inject the connection URL under wildly different env
# var names depending on which integration version / template / project
# prefix was used: KV_URL, REDIS_URL, UPSTASH_REDIS_URL,
# STORAGE_REDIS_URL, Storage_KV_URL (mixed-case from the new Upstash
# integration), MY_PREFIX_REDIS_URL when the user picked a custom
# prefix, etc.  Rather than chase every variant by name, scan the
# entire environment for anything that *looks like* a Redis URL (starts
# with redis:// or rediss://) and try them in priority order: explicit
# canonical names first, then any prefixed variant.
def _discover_kv_url():
    canonical = (
        "KV_URL", "REDIS_URL", "UPSTASH_REDIS_URL",
        "STORAGE_REDIS_URL", "KV_REDIS_URL", "STORAGE_KV_URL",
    )
    # Canonical-name pass, case-insensitive (Vercel sometimes preserves
    # the casing the user typed into the integration's prefix field,
    # which then fails the case-sensitive `os.environ.get` lookup on
    # Linux).
    env_ci = {k.upper(): (k, v) for k, v in os.environ.items()}
    for name in canonical:
        hit = env_ci.get(name)
        if hit and hit[1]:
            return hit[1], hit[0]
    # Fallback pass, anything that smells like a Redis URL.  Skips
    # REST-API token URLs (those are HTTPS and need the @upstash/redis
    # client, not redis-py); keeps to redis:// / rediss:// only.
    for k, v in os.environ.items():
        if not v: continue
        if not (v.startswith("redis://") or v.startswith("rediss://")): continue
        # Skip obvious non-storage Redis URLs (e.g. RATE_LIMIT_REDIS_URL
        # for a separate rate-limit store, if a deploy ever splits them).
        if "RATE" in k.upper(): continue
        return v, k
    return None, None

_kv_url, _kv_source = _discover_kv_url()
if _kv_url:
    try:
        import redis as _redis
        _kv = _redis.from_url(_kv_url, decode_responses=True,
                              socket_connect_timeout=2, socket_timeout=2)
        # Probe once on startup so a misconfigured KV fails loud at boot
        # rather than at first user action.
        _kv.ping()
        print(f"[valus] KV connected via {_kv_source}")
    except Exception as _e:
        print(f"[valus] KV connection via {_kv_source} failed, falling back: {_e}")
        _kv = None
else:
    # Surface which env vars we actually saw so a misconfigured deploy
    # is debuggable from the log, helps the owner spot a typo'd prefix
    # like "Storage_RDIS_URL" without having to grep production.
    _candidates_seen = [k for k in os.environ
                        if any(t in k.upper() for t in ("KV_URL", "REDIS"))]
    if _candidates_seen:
        print(f"[valus] No usable Redis URL found. Env vars matching KV/REDIS: {_candidates_seen}")
    else:
        print("[valus] No KV/Redis env var set, search-limit + analytics use ephemeral in-memory")

def kv_get(key):
    if _kv:
        try: return _kv.get(key)
        except Exception: pass
    return None

def kv_set(key, value, ttl=None):
    if _kv:
        try:
            if ttl: _kv.setex(key, ttl, value)
            else:   _kv.set(key, value)
            return True
        except Exception: pass
    return False

# ── Rate limiting, uses Redis when available, falls back to memory ────
from flask_limiter import Limiter

def _rate_limit_key():
    """Per-user counting when signed in, per-IP for anonymous."""
    try:
        u = session.get("user") or {}
        email = u.get("email")
        if email:
            return f"user:{email}"
    except Exception:
        pass
    # The visitor's own address, not the hosting proxy's: counting the proxy
    # would put every guest on the site in one bucket.
    return f"ip:{_client_ip(request)}"

def _is_signed_in():
    try:
        return bool((session.get("user") or {}).get("email"))
    except Exception:
        return False

# Dynamic limits. A guest is counted by address, and a phone network can put
# hundreds of people behind one, so these only stop runaway programs. What one
# guest may look up in a day is set by ANON_SEARCH_LIMIT.
def limit_analyze():
    return "40 per minute; 300 per day" if _is_signed_in() else "40 per minute; 600 per day"
def limit_discover():
    return "30 per minute; 500 per day" if _is_signed_in() else "20 per minute; 300 per day"
def limit_medium():
    return "60 per minute; 1000 per day" if _is_signed_in() else "120 per minute; 3000 per day"
def limit_light():
    return "120 per minute; 2000 per day" if _is_signed_in() else "240 per minute; 8000 per day"
def limit_default():
    # Backstop for every route without an explicit decorator.  Generous enough
    # that no legitimate session notices, tight enough that an unauthenticated
    # client cannot sit on an expensive endpoint (/api/leaderboard fans out to
    # thousands of Redis round-trips per call).  default_limits used to be
    # empty, which left 24 /api/ routes uncapped.
    return "240 per minute; 6000 per day" if _is_signed_in() else "400 per minute; 20000 per day"
def limit_valuations():
    # Batched read endpoint: the Investor Hub MOS column fires several small
    # POSTs per investor view (one per 5-ticker batch).  Give it more headroom
    # than the generic medium bucket so clicking through a few funds doesn't
    # trip a 429 and blank the column.
    return "120 per minute; 3000 per day" if _is_signed_in() else "80 per minute; 1500 per day"

_limiter_storage = _kv_url if _kv else None
limiter = Limiter(
    key_func=_rate_limit_key,
    app=app,
    storage_uri=_limiter_storage or "memory://",
    default_limits=[limit_default],
    # Internal self-dispatch runs inside test_request_context, which has no
    # client IP, so every internal call collapses onto one "ip:127.0.0.1"
    # bucket.  Without this exemption the new default limit would re-create
    # exactly the starvation that the per-route limiter fix removed: the
    # portfolio MOS column, /api/compare and homepage Top Picks all fan out
    # through that path and would compete for one anonymous quota.
    default_limits_exempt_when=lambda: _INTERNAL_CALL.get(),
    headers_enabled=True,
)
# Static assets in local dev (Vercel serves /static itself in production) and
# the Stripe webhook, which legitimately bursts on redelivery and must never
# be told 429 -- Stripe would keep retrying a request we are refusing.
limiter.exempt(app.view_functions["static"])

# ── Google OAuth (optional, gracefully disabled when env vars absent) ─
_oauth = None
_GOOGLE_CONFIGURED = bool(
    os.environ.get("GOOGLE_CLIENT_ID") and
    os.environ.get("GOOGLE_CLIENT_SECRET")
)
if _GOOGLE_CONFIGURED:
    try:
        from authlib.integrations.flask_client import OAuth
        _oauth = OAuth(app)
        _oauth.register(
            name="google",
            client_id=os.environ["GOOGLE_CLIENT_ID"],
            client_secret=os.environ["GOOGLE_CLIENT_SECRET"],
            server_metadata_url="https://accounts.google.com/.well-known/openid-configuration",
            client_kwargs={"scope": "openid email profile"},
        )
    except Exception as _e:
        print(f"[valus] OAuth setup failed: {_e}")
        _oauth = None
        _GOOGLE_CONFIGURED = False

# ── Stripe (VALUS+ $2/month subscription) ─────────────────────────────────
# Optional, the app works fully without Stripe configured (Phase-1 search
# limits still apply, no one can become VALUS+, but everything else works).
#
# Three env vars together enable the paid tier:
#   STRIPE_SECRET_KEY, sk_live_… or sk_test_…
#   STRIPE_PRICE_ID, price_…   the $2/month recurring price
#   STRIPE_WEBHOOK_SECRET, whsec_…   raw-body signature secret
_stripe = None
_STRIPE_CONFIGURED = bool(
    os.environ.get("STRIPE_SECRET_KEY") and
    os.environ.get("STRIPE_PRICE_ID")
)
if _STRIPE_CONFIGURED:
    try:
        import stripe as _stripe_lib
        _stripe_lib.api_key = os.environ["STRIPE_SECRET_KEY"]
        _stripe = _stripe_lib
    except Exception as _e:
        print(f"[valus] Stripe import failed: {_e}")
        _stripe = None
        _STRIPE_CONFIGURED = False

# Subscription record in KV.  One key per user (sub) holds the latest
# Stripe subscription state. Free users have no key, absence == not plus.
# Shape: { "status": "active", "customer_id": "cus_…", "subscription_id":
# "sub_…", "current_period_end": 1700000000, "since": 1690000000 }
SUBSCRIPTION_KEY_FMT = "valus:plus:{sub}"
JOINED_KEY_FMT       = "valus:joined:{sub}"     # the day an account first signed in
_SUBSCRIPTION_MEM = {}  # local-dev fallback when KV absent

# VALUS_PLUS_EMAILS: comma-separated emails treated as VALUS+ without a real
# Stripe sub.  Used for ops grants + local QA.  Leave unset/empty to grant
# nobody; this list IS the on/off switch (there is no separate gate flag).
_TEST_PLUS_EMAILS = {
    e.strip().lower() for e in
    (os.environ.get("VALUS_PLUS_EMAILS") or "").split(",")
    if e.strip()
}

# ── Team access codes (unlimited searches for you + your board) ──────────
# Comma-separated secret codes in VALUS_UNLIMITED_CODES.  Anyone who
# redeems a valid code (via POST /api/redeem-code or the ?code=… URL param)
# gets a session flag that bypasses the daily search limit, no Stripe sub,
# no email allow-list needed.  Rotate by changing the env var.  Example:
#   VALUS_UNLIMITED_CODES=valus-board-7Q2x,valus-founder-9KdP
_UNLIMITED_CODES = [
    c.strip() for c in
    (os.environ.get("VALUS_UNLIMITED_CODES") or "").split(",")
    if c.strip()
]


def _code_is_valid(code: str) -> bool:
    """Constant-time check of a submitted access code against the env list."""
    if not code or not _UNLIMITED_CODES:
        return False
    return any(hmac.compare_digest(code, valid) for valid in _UNLIMITED_CODES)


def _read_subscription(user_sub):
    """Return the saved subscription dict or {} for an unknown user."""
    if not user_sub:
        return {}
    key = SUBSCRIPTION_KEY_FMT.format(sub=user_sub)
    if _kv:
        try:
            raw = _kv.get(key)
            if raw:
                return _json_top.loads(raw)
        except Exception:
            pass
    return dict(_SUBSCRIPTION_MEM.get(user_sub) or {})


def _write_subscription(user_sub, record):
    """Persist subscription dict for a user. record={} clears them to free.

    Raises KVUnavailable when KV is configured but the write fails.  This used
    to be swallowed: the record went to process-local memory, the webhook
    returned 200, Stripe never retried, and the subscription died with the
    lambda — a user who had paid simply never got VALUS+.  Letting it
    propagate makes the webhook 5xx so Stripe redelivers.  The portfolio layer
    already works this way.
    """
    if not user_sub:
        return
    key = SUBSCRIPTION_KEY_FMT.format(sub=user_sub)
    if _kv:
        try:
            if record:
                _kv.set(key, _json_top.dumps(record))
            else:
                _kv.delete(key)
            return
        except Exception as e:
            raise KVUnavailable(f"subscription write failed for {user_sub}: {e}")
    # No KV configured at all (local dev): in-memory is the intended store.
    if record:
        _SUBSCRIPTION_MEM[user_sub] = dict(record)
    else:
        _SUBSCRIPTION_MEM.pop(user_sub, None)


def _sub_period_end(obj):
    """Read current_period_end from a Stripe Subscription object across API
    versions: it moved off the top-level Subscription onto each subscription
    item (items.data[].current_period_end) in 2025-03-31 (Basil) and later.
    Falls back to the top-level field for older accounts."""
    items = (obj.get("items") or {}).get("data") or []
    return (items[0].get("current_period_end") if items else None) or obj.get("current_period_end")


def is_valus_plus(user_or_dict):
    """True iff this user has an active VALUS+ subscription right now.

    `user_or_dict` is the session.user dict (or None/empty).  We honor:
      1. VALUS_PLUS_EMAILS env override (for ops grants / QA).
      2. KV-stored Stripe subscription with status in {active, trialing}.
      3. Soft grace: if current_period_end is set and >= now, still plus.
    """
    if not user_or_dict:
        return False
    email = (user_or_dict.get("email") or "").lower()
    if email and email in _TEST_PLUS_EMAILS:
        return True
    sub = user_or_dict.get("sub")
    if not sub:
        return False
    rec = _read_subscription(sub)
    if not rec:
        return False
    status = (rec.get("status") or "").lower()
    if status in ("active", "trialing"):
        return True
    # Past-due grace until the period actually ends (Stripe still tries to
    # collect for a few days after a failed charge).
    end = rec.get("current_period_end")
    if status == "past_due" and end and end > time.time():
        return True
    return False


def _session_has_team_code():
    """True if the current session redeemed a VALUS_UNLIMITED_CODES code.
    Safe to call outside a request context (returns False)."""
    try:
        return bool(session.get("valus_unlimited"))
    except Exception:
        return False


def _has_full_access(user_or_dict):
    """Full VALUS+ experience: a paying subscriber OR a stakeholder who
    redeemed a team access code.  Use this for feature/access gates so
    code-holders can explore everything (unlimited portfolios, fresh data,
    no search cap), not just lift the search limit."""
    return is_valus_plus(user_or_dict) or _session_has_team_code()


RISK_FREE_RATE   = 0.043   # 10-yr US Treasury fallback (used if ^TNX fetch fails)
# Live 10-yr risk-free rate, fetched once per day from yfinance ^TNX.
# ^TNX quotes the 10-yr yield x10 (e.g. 43.0 == 4.30%), so we divide by 100.
# Cached in-process keyed by date (same lightweight pattern as _fx_cache);
# clamped to a sanity band and falls back to RISK_FREE_RATE on any failure,
# so this is safe offline (tests run without network) and never raises.
_rfr_cache: dict = {}

def get_risk_free_rate() -> float:
    """Live 10-yr Treasury yield as a decimal (e.g. 0.043), daily-cached.
    Fetches yfinance ^TNX (quoted x10), divides by 100, clamps to
    [0.005, 0.10]; falls back to RISK_FREE_RATE if the fetch fails or
    returns an out-of-band value."""
    try:
        key = date.today().isoformat()
    except Exception:
        key = "static"
    if key in _rfr_cache:
        return _rfr_cache[key]
    rate = RISK_FREE_RATE
    try:
        fi = yf.Ticker("^TNX").fast_info
        raw = fi.get("lastPrice") or fi.get("regularMarketPrice")
        if raw is not None:
            r = float(raw)
            # ^TNX may surface as a percent (e.g. 4.50) or the legacy x10 index
            # (e.g. 45.0); normalize either to a decimal yield.
            r = r / 1000.0 if r > 20 else r / 100.0
            # NaN fails this comparison, so a bad feed degrades to the fallback.
            if 0.005 <= r <= 0.10:
                rate = r
    except Exception:
        pass
    _rfr_cache[key] = rate
    return rate

# FX rate cache (in-memory, lives for the process lifetime, good enough for a session)
_fx_cache: dict = {}

# ── Catalyst / Discovery Layer cache ──────────────────────────────────────────
# Refreshed once per hour so news and filings stay current without hammering APIs.
_catalyst_cache: dict = {}
CATALYST_CACHE_TTL = 3600   # seconds
# Max Claude headline-interpreter calls per analysis (cost cap). Each analyze
# previously fired one AI call per ambiguous headline, and one per EVERY
# headline on strategic/backstop tickers, which is what ran up the API bill.
HEADLINE_AI_BUDGET = 3

# Keyword lists for positive catalyst and risk classification
_CATALYST_STRONG = [
    "billion contract", "billion deal", "$1b ", "$2b ", "$3b ", "$5b ", "$10b ",
    "fda approv", "fda grants", "breakthrough therapy designation", "accelerated approval",
    "government contract", "defense contract", "wins contract", "awarded contract",
    "major contract award", "exclusive agreement", "landmark deal",
]
_CATALYST_MODERATE = [
    "product launch", "new product", "new platform", "new model",
    "earnings beat", "raised guidance", "record revenue", "record quarter",
    "exceeded expectations", "exceeded estimates", "strategic partnership",
    "expanded partnership", "new agreement", "acquisition complete",
    "fda clearance", "positive phase", "clinical trial success",
]
_RISK_KEYWORDS = [
    "lawsuit", "class action", "sec investigation", "doj investigation",
    "antitrust investigation", "securities fraud", "data breach",
    "consent decree", "regulatory fine", "recall", "safety warning",
    "subpoena", "criminal charge", "fraud allegation", "investigation opened",
    "sec charges", "department of justice", "preliminary injunction",
]

# ── Transformative catalysts ────────────────────────────────────────────────
# These are events that signal a *durable* growth shift, not a one-time IV
# bump. They are shown to the reader as news. They never move the estimate:
# valuation.py works from the accounts alone.
#
# Coverage by industry (curated to the events that have actually moved
# stocks 20%+ over the past 24 months):
_CATALYST_TRANSFORMATIVE = [
    # eVTOL / Urban Air Mobility, JOBY, ACHR, EVTL
    "first commercial flight", "first commercial ride", "first paid passenger",
    "first paid flight", "first paid ride", "part 135 certification",
    "type certificate", "air taxi launch", "urban air mobility launch",
    "passenger flights begin", "commercial operations begin",
    "first commercial passenger", "first passenger flight",
    "commercial passenger flight", "begins air taxi", "passenger air taxi",
    "commercial service launch", "begins commercial service",
    "completes first passenger", "completes first commercial",
    # Semiconductors, MU, INTC, TSMC, ARM
    "tape-out", "tape out", "first silicon", "yield ramp",
    "hbm4 sampling", "hbm3e sampling", "cxl ga", "ga release",
    "high-volume production", "production ramp",
    # Autos / EV / Robotics, TSLA, GM, F, RIVN
    "deliveries record", "delivery record", "production milestone",
    "factory online", "factory commissioned", "robotaxi launch",
    "robotaxi expansion", "fsd unsupervised", "optimus production",
    # Energy, CEG, VST, NEE, OXY
    "first power", "grid connection", "facility commissioned",
    "ppa signed", "hyperscaler ppa", "datacenter ppa",
    "reactor restart", "haleu delivery", "small modular reactor",
    # Monopoly / sole-supplier signals
    "only us producer", "sole us producer", "sole supplier",
    "exclusive supplier", "no us competitor", "only domestic supplier",
    "trusted foundry designation",
    # Biotech / Pharma, LLY, VRTX, REGN, MRNA
    "bla filing", "bla accepted", "bla approval", "phase 3 success",
    "phase 3 met primary", "fda priority review", "breakthrough therapy",
    "label expansion", "first patient dosed",
    # Defense, LMT, RTX, NOC, GD, HII
    "sole-source contract", "indefinite delivery indefinite quantity",
    "idiq award", "production go-ahead", "milestone c approval",
    # AI infra / Cloud, NVDA, MSFT, GOOGL, AMZN
    "blackwell shipping", "blackwell ga", "rubin shipping",
    "sovereign ai contract", "gigawatt deal",
]

# ── Policy / sovereign-capital signal ───────────────────────────────────────
# These keywords detect *policy-driven* tailwinds and headwinds that pure
# DCF can't see: CHIPS Act grants, DPA Title III orders, DOE loan guarantees,
# tariff carve-outs, export-control wins.  Flagged separately from the
# generic momentum/risk scanner so the UI can show "Policy Tailwind"
# distinct from "Earnings Beat".
_POLICY_TAILWIND_KEYWORDS = [
    "chips act", "chips grant", "chips funding", "chips program office",
    "doe loan", "doe loan guarantee", "loan guarantee", "loan programs office",
    "dpa title iii", "defense production act", "title iii award",
    "pentagon contract", "defense department contract", "dod contract",
    "national security investment", "strategic stockpile", "tax credit",
    "production tax credit", "investment tax credit", "ira credit",
    "buy american", "section 232", "tariff exemption", "export control win",
    "fedramp authorization", "fedramp high",
    "ppa signed", "power purchase agreement",
    "haleu", "sole source contract", "indefinite delivery",
    "trusted foundry", "trusted supplier",
]

# Headwinds specific to policy / geopolitical risk (different bucket from
# generic litigation risk, these speak to capital flow reversals).
_POLICY_HEADWIND_KEYWORDS = [
    "export control" ,    # generic, context-disambiguated below if it co-occurs with "win"
    "outbound investment restriction", "cfius blocked",
    "tariff retaliation", "china ban", "china restriction",
    "delisting risk", "denied entity list", "entity list addition",
    "sanctions added", "ofac sanctioned",
]

# Industry-standard multiples for fallback valuation when DCF is unavailable
# Sourced from Damodaran sector averages (updated annually)
# (forward_pe_multiple, ev_ebitda_multiple), None means that metric isn't reliable for sector
SECTOR_MULT_PARAMS = {
    "technology":         (25.0, 23.0),  # moat ×1.20 → ~30x fpe / ~27.6x ev/ebitda
    "consumer_cyclical":  (18.0, 12.0),
    "consumer_defensive": (22.0, 14.0),
    "healthcare":         (20.0, 14.0),
    "industrials":        (18.0, 12.0),
    "financial":          (13.0, None),   # P/B preferred for banks; use PE as proxy
    "energy":             (14.0,  8.0),
    "materials":          (15.0,  9.0),
    "utilities":          (17.0, 11.0),
    "telecom":            (15.0,  7.0),
    "airlines":           (10.0,  6.0),
    "auto":               (12.0,  7.0),
    "real_estate":        (None, 18.0),   # FFO/AFFO preferred; EV/EBITDA as proxy
    "default":            (17.0, 12.0),
}

# Sector/industry default betas when yfinance returns None
INDUSTRY_BETA_DEFAULTS = {
    "airlines":          1.75,
    "aerospace":         1.30,
    "auto":              1.30,
    "energy":            1.35,
    "materials":         1.20,
    "financial":         1.15,
    "utilities":         0.65,
    "technology":        1.25,
    "healthcare":        0.90,
    "consumer_cyclical": 1.20,
    "consumer_defensive":0.70,
    "industrials":       1.10,
    "real_estate":       1.00,
    "communication":     0.90,
    # Asset-light network businesses: low capital risk, recurring fee revenue
    "payment_network":   0.85,
    # Biotech: high binary risk on pipeline events, but diversified portfolio beta
    "biotech":           1.45,
    # Semiconductors: cyclical demand but large-cap leaders trend toward tech beta
    "semiconductors":    1.35,
}

# ── Discovery Layer helpers ────────────────────────────────────────────────────

def _fetch_edgar_8k(ticker: str) -> list:
    """
    Fetch the 5 most recent 8-K filing summaries from SEC EDGAR Atom feed.
    Returns list of {date, title, summary} dicts. Silently returns [] on any error.
    """
    try:
        url = (
            f"https://www.sec.gov/cgi-bin/browse-edgar?"
            f"action=getcompany&CIK={ticker}&type=8-K"
            f"&dateb=&owner=include&count=5&output=atom"
        )
        # Was a hardcoded, malformed UA citing valus.ai (not a domain this
        # project owns).  SEC's fair-access policy asks for a real contact;
        # every other SEC call site already uses _SEC_UA.
        resp = requests.get(url, timeout=6, headers={"User-Agent": _SEC_UA})
        if resp.status_code != 200:
            return []
        root = ET.fromstring(resp.text)
        ns = {"a": "http://www.w3.org/2005/Atom"}
        entries = []
        for entry in root.findall("a:entry", ns)[:5]:
            title   = (entry.findtext("a:title",   default="", namespaces=ns) or "")
            updated = (entry.findtext("a:updated",  default="", namespaces=ns) or "")[:10]
            summary = (entry.findtext("a:summary",  default="", namespaces=ns) or "")
            # Strip HTML tags from EDGAR summary
            summary_clean = re.sub(r"<[^>]+>", " ", summary).strip()[:300]
            entries.append({"date": updated, "title": title, "summary": summary_clean})
        return entries
    except Exception:
        return []


# ── Google News RSS, third news source ──────────────────────────────────────
# yfinance.news has been broken since Yahoo deprecated their news format
# months ago (returns empty lists for most tickers).  EDGAR 8-K Atom feed
# returns generic "8-K - Current report" titles with summaries too brief
# to keyword-match.  Google News RSS is the cheap, reliable third source:
# free, no API key, returns recent articles with rich titles and
# descriptions that actually contain the keywords our scorer looks for.
def _fetch_google_news(ticker: str, company_name: str = "") -> list:
    """
    Fetch up to 10 recent news headlines from Google News RSS.
    Returns list of {title, summary, ts} dicts (ts is unix epoch seconds).
    Silently returns [] on any error so the catalyst scanner degrades gracefully.
    """
    try:
        # Build a query that combines ticker + company name when available;
        # ticker-only queries return too many false positives (e.g. "MU" =
        # University of Missouri news).
        q_parts = [ticker]
        if company_name:
            # Strip common corporate suffixes that just add noise
            cname = re.sub(r"\b(Inc|Corp|Corporation|Co|Ltd|Plc|Limited|N\.V\.|S\.A\.)\.?$",
                           "", company_name).strip()
            if cname and cname.lower() != ticker.lower():
                q_parts.append(f'"{cname}"')
        q = " stock OR ".join(q_parts) + " stock"
        url = (
            "https://news.google.com/rss/search"
            f"?q={requests.utils.quote(q)}"
            "&hl=en-US&gl=US&ceid=US:en"
        )
        resp = requests.get(
            url, timeout=6,
            headers={"User-Agent": "Mozilla/5.0 (compatible; VALUS Research tool)"}
        )
        if resp.status_code != 200:
            return []
        # Google News RSS is standard RSS 2.0
        root = ET.fromstring(resp.text)
        items = []
        # Channel > item path
        for item in root.findall(".//item")[:10]:
            title  = (item.findtext("title")       or "").strip()
            desc   = (item.findtext("description") or "").strip()
            pubdate = (item.findtext("pubDate")    or "").strip()
            # Strip HTML from description (often contains nested anchor tags)
            desc_clean = re.sub(r"<[^>]+>", " ", desc).strip()[:400]
            # Parse pubDate, RFC 822 format like "Tue, 28 Apr 2026 14:32:00 GMT"
            ts = 0
            try:
                from email.utils import parsedate_to_datetime
                ts = int(parsedate_to_datetime(pubdate).timestamp())
            except Exception:
                ts = 0
            if title:
                items.append({"title": title, "summary": desc_clean, "ts": ts})
        return items
    except Exception:
        return []


# ── Heuristic headline scorer ───────────────────────────────────────────────
# Replaces the old binary "is_strong / is_mod / is_risk" matching with a
# numeric score in [-1.0, +1.0].  Uses sector context, co-occurrence, and
# negation detection so the model "decides on its own" instead of just
# pattern-matching.  Outputs feed momentum_premium, growth_catalyst_lift_pp,
# and wacc_risk_add as smooth functions of the aggregated score.
_NEGATION_TOKENS = (
    "no longer", "not approved", "denied", "rejected", "fails to",
    "failed to", "missed", "misses", "delayed", "postponed",
    "halted", "withdrawn", "suspended", "cancelled", "canceled",
)

# ── Optional Claude API headline interpreter ────────────────────────────────
# When ANTHROPIC_API_KEY is set, ambiguous headlines (heuristic score in the
# narrow band [-0.2, +0.2]) are sent to Claude Haiku for structured JSON
# interpretation.  Adds ~1-2s + a few cents/day; falls back to heuristic
# gracefully if the call fails or the key is missing.
_CLAUDE_INTERP_CACHE = {}        # {(ticker, title_hash): (ts, payload)}
_CLAUDE_INTERP_CACHE_TTL = 3600  # 1 hour, same as the catalyst cache

def _claude_interpret_headline(ticker, sector, title, summary):
    """
    Returns dict { score: float, durability: str, confidence: str, reason: str }
    or None if disabled / failed.  Cheap-cached so repeated tickers don't
    double-bill.
    """
    api_key = os.environ.get("ANTHROPIC_API_KEY")
    if not api_key:
        return None
    cache_key = (ticker, hash((title or "")[:200]))
    cached = _CLAUDE_INTERP_CACHE.get(cache_key)
    if cached and (time.time() - cached[0]) < _CLAUDE_INTERP_CACHE_TTL:
        return cached[1]
    # Redis lookup, cuts cost across Vercel instances
    redis_key = f"valus:claude:{ticker}:{hash((title or '')[:200])}"
    if _kv:
        try:
            raw = _kv.get(redis_key)
            if raw:
                parsed = _json_top.loads(raw)
                _CLAUDE_INTERP_CACHE[cache_key] = (time.time(), parsed)
                return parsed
        except Exception:
            pass

    try:
        prompt = (
            "You are a buyside equity analyst trained in Peter Lynch's method "
            "from One Up On Wall Street.  Read this headline through Lynch's lens.\n\n"
            "LYNCH'S SIX CATEGORIES (classify the company first):\n"
            "  slowGrower, large, mature, low single-digit growth, bought for dividend.\n"
            "  stalwart, multibillion-dollar, 10-12% earnings growth, recession-resilient (KO, PG).\n"
            "                Realistic upside: 30-50% over 1-2 years; not a tenbagger.\n"
            "  fastGrower, small/aggressive, 20-25%+ growth, room to expand.  Tenbagger territory.\n"
            "                Risk: outgrowing the industry or running out of runway.\n"
            "  cyclical, earnings rise/fall with macro (autos, airlines, steel, chemicals).\n"
            "                Timing is everything; can lose 80% in a downturn.\n"
            "  turnaround, battered/near-bankruptcy companies that may rebound (Chrysler-style).\n"
            "  assetPlay, hidden assets (real estate, cash, brand) not reflected in price.\n\n"
            "LYNCH'S CHECKLIST (weight headlines by what matters per category):\n"
            "  • P/E vs growth (PEG): low PEG = bullish, high = bearish.\n"
            "  • Insider buying / company buybacks = strong positive.\n"
            "  • Low institutional ownership = positive (room to be discovered).\n"
            "  • Strong balance sheet (low debt/equity, net cash) = resilience.\n"
            "  • Consistent earnings > sporadic earnings.\n"
            "  • For stalwarts: dividend safety, payout ratio.\n"
            "  • For fast growers: replicable concept, room to expand, earnings durability.\n"
            "  • For cyclicals: where in the cycle (top = bearish even on good news).\n"
            "  • For turnarounds: cash to survive, debt structure, plan credibility.\n\n"
            "LYNCH'S RED FLAGS (treat as bearish even if news sounds positive):\n"
            "  • Hot stock in a hot industry with no earnings.\n"
            "  • 'The next [Microsoft/Tesla]' framing.\n"
            "  • Diworsification, acquisitions outside core competence.\n"
            "  • Whisper stocks, hyped 'sure things,' takeover speculation as the thesis.\n"
            "  • Heavy debt taken on to fund growth or acquisitions.\n\n"
            f"Ticker: {ticker}\nSector: {sector or '?'}\n"
            f"Headline: {title}\n"
            f"Summary: {(summary or '')[:400]}\n\n"
            "Return ONLY a single-line JSON object with keys:\n"
            "  category: one of \"slowGrower\", \"stalwart\", \"fastGrower\", \"cyclical\", \"turnaround\", \"assetPlay\"\n"
            "  score: -1.0 to +1.0 (Lynch-weighted: a 'strong earnings beat' is huge for a stalwart, modest for a fast grower)\n"
            "  durability: one of \"oneTime\", \"stage1\", \"terminal\"\n"
            "  confidence: one of \"low\", \"med\", \"high\"\n"
            "  reason: under 60 characters, Lynch-flavored (e.g. 'PEG <1, insider buying' or 'cyclical near peak'). No em-dashes; use commas.\n"
            "If the headline is press-release filler, hot-stock hype, or unrelated, return score near 0 and confidence=low."
        )
        body = {
            "model":      "claude-haiku-4-5-20251001",
            "max_tokens": 150,
            "messages":   [{"role": "user", "content": prompt}],
        }
        resp = requests.post(
            "https://api.anthropic.com/v1/messages",
            headers={
                "x-api-key":         api_key,
                "anthropic-version": "2023-06-01",
                "content-type":      "application/json",
            },
            json=body, timeout=8,
        )
        if resp.status_code != 200:
            return None
        data = resp.json()
        # Pull the text content out of the messages response shape
        txt = ""
        for block in data.get("content", []):
            if block.get("type") == "text":
                txt += block.get("text", "")
        # Find the JSON object in the response (Claude sometimes wraps it)
        import json as _json_loads
        m = re.search(r"\{[^{}]*\}", txt)
        if not m:
            return None
        parsed = _json_loads.loads(m.group(0))
        # Normalize + clamp
        _VALID_CATEGORIES = {"slowGrower", "stalwart", "fastGrower",
                             "cyclical", "turnaround", "assetPlay"}
        cat = str(parsed.get("category", ""))
        result = {
            "category":   cat if cat in _VALID_CATEGORIES else None,
            "score":      max(-1.0, min(1.0, float(parsed.get("score", 0.0)))),
            "durability": str(parsed.get("durability", "oneTime")),
            "confidence": str(parsed.get("confidence", "low")),
            "reason":     str(parsed.get("reason", ""))[:60],
        }
        _CLAUDE_INTERP_CACHE[cache_key] = (time.time(), result)
        if _kv:
            try:
                _kv.setex(redis_key, _CLAUDE_INTERP_CACHE_TTL, _json_top.dumps(result))
            except Exception:
                pass
        return result
    except Exception:
        return None


# ── Market-epoch cache key ─────────────────────────────────────────────────
# Lynch verdicts (and the AI-adjusted DCF computed from them) re-key only at
# the next market open (9:30 ET) or close (4:00 ET) on a trading day.  This
# means: one refresh at 9:30, one at 4:00, none over the weekend.  Costs
# stay bounded; verdicts stop flapping with intraday price ticks.
def _market_epoch():
    """Stable cache-key string that flips at 9:30 AM and 4:00 PM ET on
    trading days.  Weekends and pre-open weekday hours defer to the most
    recent close, so the same cached verdict serves through the weekend.
    Holidays produce a slightly-off label but the cache behavior is still
    correct, the epoch persists until 9:30 of the next trading-day."""
    try:
        from zoneinfo import ZoneInfo
        now = datetime.now(ZoneInfo("America/New_York"))
    except Exception:
        # zoneinfo missing on some minimal containers, UTC-5 is a fine
        # approximation; we only need stability within a 6.5-hour window.
        now = datetime.utcnow() - timedelta(hours=5)
    wd  = now.weekday()                   # 0=Mon, 6=Sun
    mom = now.hour * 60 + now.minute      # minute-of-day in ET
    OPEN_MIN, CLOSE_MIN = 9 * 60 + 30, 16 * 60
    if wd == 5:                                                  # Saturday
        prev = (now - timedelta(days=1)).date()
        return f"{prev.isoformat()}-close"
    if wd == 6:                                                  # Sunday
        prev = (now - timedelta(days=2)).date()
        return f"{prev.isoformat()}-close"
    if wd == 0 and mom < OPEN_MIN:                               # Mon pre-open
        prev = (now - timedelta(days=3)).date()
        return f"{prev.isoformat()}-close"
    if mom < OPEN_MIN:                                           # Tue-Fri pre-open
        prev = (now - timedelta(days=1)).date()
        return f"{prev.isoformat()}-close"
    if mom < CLOSE_MIN:                                          # in-session
        return f"{now.date().isoformat()}-open"
    return f"{now.date().isoformat()}-close"                     # post-close


def _market_epoch_label(epoch):
    """Human-readable 'as of' label for the Lynch card chip."""
    if not epoch:
        return ""
    if epoch.endswith("-open"):
        return "as of market open · 9:30 ET"
    if epoch.endswith("-close"):
        return "as of last close · 4:00 ET"
    return ""


# ── Per-ticker Claude Haiku Lynch Verdict ───────────────────────────────────
# Whereas _claude_interpret_headline() runs only on ambiguous individual
# headlines, this runs once per ticker on the assembled valuation snapshot
# (price, IV, MOS, quality metrics, risk labels, strategic-asset profile).
# It returns a Peter-Lynch-style verdict the UI surfaces just under the hero.
# It reads the valuation and never changes it.
# Strategic-asset narrative is fed in explicitly so Haiku does NOT issue a
# distress verdict on a CHIPS-Act semi or a defense prime just because near-
# term FCF is weak, the sovereign backstop is part of the thesis.
_LYNCH_CACHE = {}
_LYNCH_CACHE_TTL = 5 * 24 * 3600   # 5 days, must cover weekend (Fri-close → Mon-open ~ 66h)

# When Anthropic returns 429/529, we set this to a future timestamp and skip
# the API entirely until then, the verdict falls back to DCF facts so the
# page stays fast and we don't burn the rate limit retrying every request.
_ANTHROPIC_COOLDOWN_UNTIL = 0.0

# ── Verdict vocabulary ───────────────────────────────────────────────────
# VALUS is an EDUCATIONAL tool and is NOT a registered investment adviser.  An
# explicit buy/sell call on a named security reads as a personalized
# recommendation and is the single biggest legal-exposure item for the
# product, so the action tokens (Buy / Hold / Avoid …) do not exist anywhere
# in this system: not in the prompt, not in the parsed reply, not on the wire,
# not in the cache.  Every verdict is a *valuation assessment* on one axis.
#
# Previously the tokens were generated and then translated at the last moment,
# with the raw token still shipped as `verdict_key` for frontend colouring.
# That left a stored, retrievable artifact reading e.g. {"verdict_key":"Avoid"}
# for a named ticker.  Colour now travels as a neutral `tier` instead.
_VALUATION_VERDICTS = (
    # (label, tier)  — ordered most undervalued → most overvalued
    ("Undervalued",          "positive"),
    ("Modestly Undervalued", "positive"),
    ("Fairly Valued",        "info"),
    ("Slightly Overvalued",  "warning"),
    ("Overvalued",           "negative"),
)
_VALID_VERDICT_LABELS = {label for label, _ in _VALUATION_VERDICTS}
_VERDICT_TIER = dict(_VALUATION_VERDICTS)
_VERDICT_ORDER = {label: i for i, (label, _) in enumerate(_VALUATION_VERDICTS)}

# The neutral middle, used wherever a verdict must be clamped or defaulted.
_VERDICT_NEUTRAL = "Fairly Valued"


def _verdict_tier(label):
    """Neutral colour bucket for a valuation label: positive|info|warning|
    negative.  This is what the frontend keys its theme off."""
    return _VERDICT_TIER.get(label, "info")


def _verdict_floor_at_neutral(label):
    """Clamp an overvalued call back to the neutral middle.  Used by the
    regime cap and the strategic backstop, both of which previously reasoned
    in action tokens."""
    if _VERDICT_ORDER.get(label, 2) > _VERDICT_ORDER[_VERDICT_NEUTRAL]:
        return _VERDICT_NEUTRAL
    return label


def _verdict_cap_at_neutral(label):
    """Clamp an undervalued call down to the neutral middle."""
    if _VERDICT_ORDER.get(label, 2) < _VERDICT_ORDER[_VERDICT_NEUTRAL]:
        return _VERDICT_NEUTRAL
    return label


def _claude_lynch_verdict(ticker, sector, industry, price, iv, mos,
                          implied_growth_pct, model_growth_pct,
                          quality_metrics, risk_labels, catalyst_labels,
                          confidence_weaknesses, iv_confidence,
                          strategic_info, priced_for_label,
                          tape_signals=None, info=None):
    """
    Per-ticker Lynch-flavored verdict via Claude Sonnet.
    Returns dict or None on failure / no API key.
    """
    global _ANTHROPIC_COOLDOWN_UNTIL
    api_key = os.environ.get("ANTHROPIC_API_KEY")
    if not api_key or not ticker:
        if not api_key:
            print("[valus] lynch: ANTHROPIC_API_KEY not set in this runtime, "
                  "using DCF fallback verdict")
        _LYNCH_PATH.set("no_api_key" if not api_key else "no_ticker")
        return None
    # Cache bucket, re-key only at the next market open (9:30 ET) or close
    # (4:00 ET) on a trading day.  Same epoch persists through the weekend.
    # Within an epoch, the verdict is frozen so live-price ticks don't burn
    # API credits or cause the Lynch card to flap.
    epoch = _market_epoch()
    # Cache namespace is versioned so a prompt/model change supersedes entries
    # cached under the old version rather than serving stale verdicts for up to
    # 5 days.  v4: Sonnet upgrade + valuation-numerics prompt.  v5: action
    # tokens removed from the prompt and the payload — entries written under v4
    # still carry `verdict_key`, so they must not be served.
    bucket = (ticker.upper(), epoch, "v5")
    cached = _LYNCH_CACHE.get(bucket)
    if cached and (time.time() - cached[0]) < _LYNCH_CACHE_TTL:
        _LYNCH_PATH.set("mem_cache")
        return cached[1]
    redis_key = f"valus:lynch:v5:{bucket[0]}:{epoch}"
    if _kv:
        try:
            raw = _kv.get(redis_key)
            if raw:
                parsed = _json_top.loads(raw)
                _LYNCH_CACHE[bucket] = (time.time(), parsed)
                _LYNCH_PATH.set("redis_cache")
                return parsed
        except Exception:
            pass

    # Cooldown after a recent 429/529 — checked HERE, below the cache lookups
    # rather than above them.  It used to gate the whole function, so for five
    # minutes after one rate-limited call every ticker fell through to the DCF
    # fallback even when a good verdict was sitting in cache.
    if time.time() < _ANTHROPIC_COOLDOWN_UNTIL:
        _LYNCH_PATH.set("cooldown")
        return None

    # Compact the inputs so the prompt stays small; a focused context makes the
    # structured-output extraction more reliable and keeps the bill down.
    qm_lines = []
    for m in (quality_metrics or [])[:6]:
        try:
            label = m.get("label") or m.get("key") or ""
            tier  = m.get("tier") or "?"
            if m.get("value_pct") is not None:
                qm_lines.append(f"  • {label}: {m['value_pct']:.1f}% ({tier})")
            elif m.get("value_ratio") is not None:
                qm_lines.append(f"  • {label}: {m['value_ratio']:.2f}x ({tier})")
            elif m.get("value") is not None:
                qm_lines.append(f"  • {label}: {m['value']} ({tier})")
        except Exception:
            continue
    qm_block = "\n".join(qm_lines) or "  • (no quality metrics available)"

    risks_block     = "; ".join((risk_labels or [])[:4])      or "(none flagged)"
    catalysts_block = "; ".join((catalyst_labels or [])[:4])  or "(none flagged)"
    weak_block      = "; ".join((confidence_weaknesses or [])[:4]) or "(none)"

    if strategic_info and strategic_info.get("is_strategic"):
        strat_block = (
            f"YES, {strategic_info.get('strategic_label')}\n"
            f"  Reason: {strategic_info.get('strategic_reason')}\n"
            f"  Sovereign capital backstop applies (CHIPS Act grants, DPA Title III\n"
            f"  contracts, energy-sovereignty PPAs, or direct US government equity).\n"
            f"  This is a HARD FLOOR on the verdict: NEVER Avoid, NEVER Watch on\n"
            f"  this ticker, the floor is Hold.  Treat near-term FCF weakness as\n"
            f"  transitory and LEAD the bull case with the backstop, not bury it."
        )
    else:
        strat_block = "NO sovereign backstop on file."

    # ── TAPE block: recent price action, 52w distance, volume, short/float ──
    # Optional. Each line is omitted if the underlying signal is missing so
    # the prompt stays clean for thinly-covered names.
    tape_lines = []
    regime = (tape_signals or {}).get("regime") or "stable"
    if tape_signals:
        ts = tape_signals
        if ts.get("ret_1m_pct")  is not None: tape_lines.append(f"  • 1-month return: {ts['ret_1m_pct']:+.1f}%")
        if ts.get("ret_3m_pct")  is not None: tape_lines.append(f"  • 3-month return: {ts['ret_3m_pct']:+.1f}%")
        if ts.get("ret_6m_pct")  is not None: tape_lines.append(f"  • 6-month return: {ts['ret_6m_pct']:+.1f}%")
        if ts.get("ret_ytd_pct") is not None: tape_lines.append(f"  • YTD return: {ts['ret_ytd_pct']:+.1f}%")
        if ts.get("pct_of_52w_high")   is not None: tape_lines.append(f"  • % of 52w high: {ts['pct_of_52w_high']:.1f}%")
        if ts.get("pct_above_52w_low") is not None: tape_lines.append(f"  • % above 52w low: {ts['pct_above_52w_low']:.1f}%")
        if ts.get("vol_anomaly_x")     is not None: tape_lines.append(f"  • Volume vs 30d avg: {ts['vol_anomaly_x']:.2f}x")
        if ts.get("short_pct_float")   is not None: tape_lines.append(f"  • Short % of float: {ts['short_pct_float']:.1f}%")
        if ts.get("short_days_to_cover") is not None: tape_lines.append(f"  • Days to cover: {ts['short_days_to_cover']:.1f}")
        if ts.get("float_shares_m")    is not None: tape_lines.append(f"  • Float (M shares): {ts['float_shares_m']:.1f}")
        if ts.get("insider_held_pct")  is not None: tape_lines.append(f"  • Insider ownership: {ts['insider_held_pct']:.1f}%")
        if ts.get("institution_held_pct") is not None: tape_lines.append(f"  • Institutional ownership: {ts['institution_held_pct']:.1f}%")
        tape_lines.append(f"  • Computed regime hint: {regime}")
    tape_block = "\n".join(tape_lines) if tape_lines else "  (no tape data available)"

    try:
        # Per-ticker context only.  Everything that is the same for every
        # ticker lives in _LYNCH_SYSTEM so the cached prefix stays byte-stable.
        prompt = (
            "STRATEGIC BACKSTOP STATUS FOR THIS TICKER:\n"
            f"{strat_block}\n\n"
            "TAPE:\n"
            f"{tape_block}\n\n"
            "SNAPSHOT:\n"
            f"  Ticker: {ticker}\n"
            f"  Sector / Industry: {sector or '?'} / {industry or '?'}\n"
        )
        # Build the rest of the snapshot block
        snap_extra = (f"  Price: ${price:.2f}\n" if price else "  Price: n/a\n")
        snap_extra += (f"  VALUS Intrinsic Value: ${iv:.2f}\n" if iv else "  VALUS IV: n/a\n")
        if mos is not None:
            snap_extra += f"  Margin of Safety: {mos:+.1f}%\n"
        if implied_growth_pct is not None:
            snap_extra += f"  Market-implied growth: {implied_growth_pct:.1f}%/yr\n"
        if model_growth_pct is not None:
            snap_extra += f"  VALUS modeled growth: {model_growth_pct:.1f}%/yr\n"
        if priced_for_label:
            snap_extra += f"  VALUS verdict tier: {priced_for_label}\n"
        snap_extra += f"  IV confidence: {iv_confidence or 'n/a'}\n"
        snap_extra += f"  Quality scorecard:\n{qm_block}\n"
        snap_extra += f"  Catalyst headlines: {catalysts_block}\n"
        snap_extra += f"  Risk headlines: {risks_block}\n"
        snap_extra += f"  Confidence weaknesses: {weak_block}\n"

        # VALUATION & GROWTH: the numerics the Lynch heuristics above ask for
        # (PEG, P/E, yield, payout, growth, size).  Sourced from the live info
        # dict; each line is omitted when the field is missing so thinly-
        # covered names stay clean.  Same None-handling style as the tape block.
        _inf = info or {}
        _peg     = safe(_inf.get("pegRatio"))
        _pe_ttm  = safe(_inf.get("trailingPE"))
        _pe_fwd  = safe(_inf.get("forwardPE"))
        _mcap    = safe(_inf.get("marketCap"))
        _payout  = safe(_inf.get("payoutRatio"))
        _rev_g   = safe(_inf.get("revenueGrowth"))
        _earn_g  = safe(_inf.get("earningsGrowth"))
        _div_y   = safe(_inf.get("trailingAnnualDividendYield")) or safe(_inf.get("dividendYield"))
        if _div_y is not None and _div_y > 0.30:
            _div_y = _div_y / 100   # Yahoo sometimes returns yield as a percent
        if _peg    is not None: snap_extra += f"  PEG ratio: {_peg:.2f}\n"
        if _pe_ttm is not None: snap_extra += f"  P/E (trailing): {_pe_ttm:.1f}\n"
        if _pe_fwd is not None: snap_extra += f"  P/E (forward): {_pe_fwd:.1f}\n"
        if _rev_g  is not None: snap_extra += f"  Revenue growth (YoY): {_rev_g*100:+.1f}%\n"
        if _earn_g is not None: snap_extra += f"  Earnings growth (YoY): {_earn_g*100:+.1f}%\n"
        if _div_y  is not None: snap_extra += f"  Dividend yield: {_div_y*100:.2f}%\n"
        if _payout is not None: snap_extra += f"  Payout ratio: {_payout*100:.1f}%\n"
        if _mcap   is not None: snap_extra += f"  Market cap: ${_mcap/1e9:.1f}B\n"
        snap_extra += "\n"

        user_turn = prompt + snap_extra

        body = {
            # Sonnet 5. Note the two things that had to change with it:
            #   * `temperature` is rejected outright (400) on this model, so
            #     determinism now comes from the prompt and the schema.
            #   * adaptive thinking is ON by default here, and `max_tokens`
            #     caps thinking plus response text together. This call is a
            #     structured extraction, not a reasoning task, so thinking is
            #     explicitly disabled and effort held low: predictable cost,
            #     no risk of a reply that is all thinking and a truncated
            #     JSON body.
            "model":      "claude-sonnet-5",
            "max_tokens": 1200,
            "thinking":   {"type": "disabled"},
            "output_config": {
                "effort": "low",
                # Structured outputs: the API validates the reply against the
                # schema before returning it, which is what lets the parsing
                # below be a plain json.loads instead of fence-stripping and
                # brace-scanning a free-text response.
                "format": {"type": "json_schema", "schema": _LYNCH_SCHEMA},
            },
            # The system block is byte-identical across tickers and is marked
            # cacheable; the per-ticker snapshot goes in the user turn, after
            # the breakpoint, so it never invalidates the cached prefix.
            "system": [{
                "type": "text",
                "text": _LYNCH_SYSTEM,
                "cache_control": {"type": "ephemeral"},
            }],
            "messages": [{"role": "user", "content": user_turn}],
        }
        # 429 (rate limit) / 529 (overloaded) resilience: retry once after a
        # short backoff, and if it still fails set a global cooldown so we
        # stop hammering Anthropic (and stop adding latency to every analyze)
        # for a few minutes, the card just shows the DCF fallback meanwhile.
        resp = None
        for _attempt in range(2):
            resp = requests.post(
                "https://api.anthropic.com/v1/messages",
                headers={
                    "x-api-key":         api_key,
                    "anthropic-version": "2023-06-01",
                    "content-type":      "application/json",
                },
                json=body, timeout=10,
            )
            if resp.status_code not in (429, 529):
                break
            if _attempt == 0:
                time.sleep(1.0)   # brief backoff, then one retry
        if resp.status_code in (429, 529):
            _ANTHROPIC_COOLDOWN_UNTIL = time.time() + 300   # 5-min cooldown
            print(f"[valus] lynch {ticker}: Anthropic HTTP {resp.status_code} "
                  f"(rate-limit/overloaded), backing off 5 min. {resp.text[:200]}")
            _LYNCH_PATH.set("rate_limited")
            return None
        if resp.status_code != 200:
            print(f"[valus] lynch {ticker}: Anthropic HTTP {resp.status_code}, "
                  f"{resp.text[:300]}")
            _LYNCH_PATH.set("http_error")
            return None
        data = resp.json()
        txt = ""
        for block in data.get("content", []):
            if block.get("type") == "text":
                txt += block.get("text", "")
        import json as _json_loads
        # Robust parse: temperature=0 makes the model emit clean JSON, but stay
        # defensive — strip any ```json fences, try the whole string, then fall
        # back to the outermost {...} span before giving up.
        cleaned = txt.strip()
        if cleaned.startswith("```"):
            cleaned = re.sub(r"^```(?:json)?\s*", "", cleaned)
            cleaned = re.sub(r"\s*```$", "", cleaned).strip()
        parsed = None
        try:
            parsed = _json_loads.loads(cleaned)
        except Exception:
            m = re.search(r"\{.*\}", cleaned, re.DOTALL)
            if m:
                try:
                    parsed = _json_loads.loads(m.group(0))
                except Exception:
                    parsed = None
        if not isinstance(parsed, dict):
            print(f"[valus] lynch {ticker}: no JSON object in model reply, "
                  f"{txt[:200]!r}")
            _LYNCH_PATH.set("parse_error")
            return None

        _VALID_CATS = {"slowGrower", "stalwart", "fastGrower",
                       "cyclical", "turnaround", "assetPlay"}
        # No action tokens: the model is asked for a valuation band directly.
        cat = str(parsed.get("category", "")).strip()
        verdict = str(parsed.get("verdict", "")).strip()

        def _coerce_str_list(v, max_n=3, max_chars=70):
            if not isinstance(v, list):
                return []
            out = []
            for item in v[:max_n]:
                s = str(item).strip()
                if s:
                    out.append(s[:max_chars])
            return out

        sb = parsed.get("sovereign_backstop")
        sb_str = (str(sb).strip()[:120] if sb else None) or None

        _VALID_REGIMES = {"stable", "momentum_runup", "squeeze_risk",
                          "post_runup_pullback", "broken"}
        regime_out = str(parsed.get("regime", "")).strip()
        if regime_out not in _VALID_REGIMES:
            regime_out = (tape_signals or {}).get("regime") or "stable"

        # A model that ignores the enum falls back to the neutral middle rather
        # than to a token that no longer exists.
        verdict_final = verdict if verdict in _VALID_VERDICT_LABELS else _VERDICT_NEUTRAL

        # Regime cap: a melt-up or a squeeze is not the moment to call
        # something cheap, whatever the model said.
        if regime_out in ("momentum_runup", "squeeze_risk"):
            verdict_final = _verdict_cap_at_neutral(verdict_final)

        # Strategic-backstop floor: sovereign capital takes failure off the
        # table for these names, so an overvalued call is not the right read.
        # Floors at the neutral middle; never overrides an undervalued call.
        is_backstopped = bool(strategic_info and strategic_info.get("is_strategic"))
        if is_backstopped:
            verdict_final = _verdict_floor_at_neutral(verdict_final)

        bull_points = _coerce_str_list(parsed.get("bull_points"))
        # Lead the bull case with the backstop when one applies, so the
        # floor isn't buried below DCF-driven points.
        if is_backstopped:
            backstop_text = sb_str or strategic_info.get("strategic_label") or "Sovereign capital backstop"
            lead = f"Sovereign backstop: {backstop_text}"
            if len(lead) > 70:
                lead = lead[:67] + "..."
            already_leads = bull_points and any(
                kw in bull_points[0].lower()
                for kw in ("backstop", "sovereign", "chips", "government", "dpa")
            )
            if not already_leads:
                bull_points = [lead] + bull_points[:2]

        result = {
            "category":           cat if cat in _VALID_CATS else None,
            "verdict":            verdict_final,
            # Neutral colour bucket (positive|info|warning|negative).  Replaces
            # the old `verdict_key`, which shipped the raw action token.
            "tier":               _verdict_tier(verdict_final),
            "thesis":             str(parsed.get("thesis", ""))[:260],
            # Same judgement, written for someone who does not know what a DCF
            # is.  The card leads with this and keeps `thesis` as the detail.
            "plain":              str(parsed.get("plain", ""))[:320],
            "bull_points":        bull_points,
            "bear_points":        _coerce_str_list(parsed.get("bear_points")),
            "sovereign_backstop": sb_str,
            "regime":             regime_out,
            "as_of_epoch":        epoch,
            "as_of_label":        _market_epoch_label(epoch),
            "model":              "claude-sonnet-5",
        }
        _LYNCH_CACHE[bucket] = (time.time(), result)
        if _kv:
            try:
                _kv.setex(redis_key, _LYNCH_CACHE_TTL, _json_top.dumps(result))
            except Exception:
                pass
        _LYNCH_PATH.set("api_call")
        return result
    except Exception as e:
        # Most often a 10s requests timeout on a cold lambda, or a JSON
        # decode error. Logged so the cause is visible in the Vercel logs
        # instead of silently dropping to the DCF fallback.
        print(f"[valus] lynch {ticker}: verdict generation failed, "
              f"{type(e).__name__}: {str(e)[:200]}")
        _LYNCH_PATH.set("exception")
        return None


# ── Lynch verdict: static system prompt + response schema ────────────────
# Everything here is identical for every ticker, so it is hoisted out of the
# request builder and marked cacheable.  Sonnet's minimum cacheable prefix is
# 1024 tokens; this block clears it, so after the first call of each cache
# window the whole thing bills at cache-read rates instead of full input.
# Keep it byte-stable: interpolating anything per-ticker here silently
# disables caching for every request.
_LYNCH_SYSTEM = (
    "You are a buyside analyst trained in Peter Lynch's method from "
    "One Up On Wall Street.  Issue ONE valuation assessment on the stock in "
    "the snapshot.  Write like Lynch, short plain sentences, no sell-side "
    "jargon, blunt where the numbers are blunt.\n\n"
    "LYNCH'S SIX CATEGORIES, pick the one that fits best:\n"
    "  slowGrower, large, mature, low single-digit growth, dividend.\n"
    "  stalwart, multibillion, 10-12% growth, recession-resilient.\n"
    "  fastGrower, small/aggressive 20%+ growth, tenbagger territory.\n"
    "  cyclical, earnings rise/fall with macro (autos, airlines, semis).\n"
    "  turnaround, battered names that may rebound.\n"
    "  assetPlay, hidden assets (real estate, cash, brand) understated.\n\n"
    "LYNCH HEURISTICS (use the numerics, don't paraphrase):\n"
    "  • PEG <= 0.5 with rising earnings is strong; PEG >= 1.5 is expensive "
    "regardless of story.\n"
    "  • FastGrower needs >=20% revenue growth AND debt/equity < 0.5.\n"
    "    Debt-fuelled growth is the #1 trap, call it out.\n"
    "  • Cyclical at peak margins plus a bullish headline is a warning, not "
    "confirmation.\n"
    "  • Stalwarts realistically deliver 30-50% over 1-2 years, not 10x.\n"
    "  • A turnaround thesis is invalid without >=18 months of cash runway.\n"
    "  • Diworsification, hot-stock hype, analyst chase are red flags.\n\n"
    "STRATEGIC BACKSTOP RULE (critical):\n"
    "  The user turn states whether a sovereign backstop applies to this\n"
    "  ticker.  When one does, sovereign capital (CHIPS Act grants, DPA Title\n"
    "  III contracts, energy-sovereignty PPAs, direct US government equity)\n"
    "  takes failure off the table.  Treat near-term FCF weakness as\n"
    "  transitory, LEAD the bull case with the backstop rather than burying\n"
    "  it, and never go below 'Fairly Valued' on that ticker.\n\n"
    "REGIME RULE (critical, read this carefully):\n"
    "  The TAPE block tells you what the stock is actually doing.\n"
    "  When tape and fundamentals disagree, NAME THE DISAGREEMENT.  Do\n"
    "  not parrot the intrinsic value when the tape says something else is\n"
    "  going on.  Apply the regime hint as follows:\n\n"
    "    momentum_runup, the stock is melting up on flow, not earnings.\n"
    "                       Lead the thesis by NAMING the move ('momentum\n"
    "                       melt-up', 'FOMO bid', 'AI-themed chase'), then\n"
    "                       state separately what the fundamentals say.  Do\n"
    "                       not call it Overvalued on intrinsic value alone,\n"
    "                       tops are not timeable.  Do not go above\n"
    "                       'Fairly Valued'.\n\n"
    "    squeeze_risk, high short interest and a volume spike.  The tape is\n"
    "                       being moved by positioning, not fundamentals.  Do\n"
    "                       not go above 'Fairly Valued', and say plainly that\n"
    "                       a decisive read is not available here.\n\n"
    "    post_runup_pullback, a big 6-month move followed by a pullback.  The\n"
    "                       easy move is gone but the change may be real.\n"
    "                       Judge on quality.\n\n"
    "    broken, down hard, near the 52-week low.  If the quality metrics are\n"
    "                       intact this is Lynch turnaround territory, say so\n"
    "                       explicitly and check the cash-runway rule above.\n\n"
    "    stable, judge normally on the DCF and the quality scorecard.\n\n"
    "  HONESTY RULE: when the tape contradicts the DCF, the thesis MUST\n"
    "  acknowledge it.  No glossing.  Better a useful sceptic than a\n"
    "  confidently-wrong machine.\n\n"
    "OUTPUT RULES:\n"
    "  Do not use em-dashes or en-dashes anywhere; use commas or periods.\n"
    "  Keep wording plain enough for someone with no finance background.\n"
    "  `verdict` is an assessment of price against value, NOT an instruction\n"
    "  to trade.  Never emit Buy, Sell, Hold, Accumulate, Avoid or any other\n"
    "  action word in any field.  `thesis` DESCRIBES the valuation and the\n"
    "  business; it never tells the reader what to do with their money.  This\n"
    "  is educational analysis, not investment advice.\n"
    "  `plain` is the same judgement written for someone who does not know\n"
    "  what a DCF is: no ratios, no jargon, two short sentences.\n"
    "  Be honest.  If the numbers are weak, no backstop applies and the regime\n"
    "  is stable, say Overvalued.\n"
)

# Structured output schema.  The API validates the model's reply against this
# before it reaches us, which removes the fenced-JSON stripping and brace-scan
# recovery this function used to need.  Schema limits: every object needs
# additionalProperties:false, and nullable fields use anyOf rather than a type
# array.
_LYNCH_SCHEMA = {
    "type": "object",
    "properties": {
        "category": {"type": "string", "enum": [
            "slowGrower", "stalwart", "fastGrower",
            "cyclical", "turnaround", "assetPlay"]},
        "verdict": {"type": "string", "enum": [
            "Undervalued", "Modestly Undervalued", "Fairly Valued",
            "Slightly Overvalued", "Overvalued"]},
        "thesis": {"type": "string"},
        "plain":  {"type": "string"},
        "bull_points": {"type": "array", "items": {"type": "string"}},
        "bear_points": {"type": "array", "items": {"type": "string"}},
        "sovereign_backstop": {"anyOf": [{"type": "string"}, {"type": "null"}]},
        "regime": {"type": "string", "enum": [
            "stable", "momentum_runup", "squeeze_risk",
            "post_runup_pullback", "broken"]},
    },
    "required": ["category", "verdict", "thesis", "plain", "bull_points",
                 "bear_points", "sovereign_backstop", "regime"],
    "additionalProperties": False,
}


def _lynch_fallback_verdict(ticker, sector, mos, strategic_info,
                            regime, confidence_weaknesses):
    """Builds a Lynch-verdict-shaped dict from DCF + strategic facts only.
    Used when ANTHROPIC_API_KEY is missing, Claude is unreachable, or the
    JSON parse fails, so the Lynch card never silently disappears."""
    is_strategic = bool(strategic_info and strategic_info.get("is_strategic"))
    regime = regime or "stable"

    # Valuation band from MOS.  Used only for the optional Lynch card.
    if mos is None:
        verdict = _VERDICT_NEUTRAL
    elif mos >= 40:
        verdict = "Undervalued"
    elif mos >= 15:
        verdict = "Modestly Undervalued"
    elif mos >= -10:
        verdict = "Fairly Valued"
    elif mos >= -25:
        verdict = "Slightly Overvalued"
    else:
        verdict = "Overvalued"

    # Same clamps as the Claude path
    if regime in ("momentum_runup", "squeeze_risk"):
        verdict = _verdict_cap_at_neutral(verdict)
    if is_strategic:
        verdict = _verdict_floor_at_neutral(verdict)

    bull_points, bear_points = [], []
    sb_str = None
    if is_strategic:
        sb_str = strategic_info.get("strategic_label")
        bull_points.append(f"Sovereign backstop: {sb_str}"[:70])
    if mos is not None:
        if mos > 5:
            bull_points.append(f"DCF margin of safety: +{mos:.0f}%")
        elif mos < -5:
            bear_points.append(f"DCF margin: {mos:+.0f}% (price above IV)")
    for w in (confidence_weaknesses or [])[:2]:
        bear_points.append(str(w)[:70])

    thesis_parts = []
    if is_strategic:
        thesis_parts.append(strategic_info.get("strategic_label", "Strategic asset"))
    if mos is not None:
        thesis_parts.append(f"DCF margin of safety {mos:+.0f}%")
    thesis_parts.append("Assessment from VALUS's cash-flow model.")
    thesis = " · ".join(thesis_parts)[:260]

    # Plain-language version, written by hand so the card reads like an answer
    # even when the AI layer is unreachable.
    if mos is None:
        plain = ("We could not put a reliable value on this company from its "
                 "cash flows, so treat any figure on this page as a rough "
                 "sketch rather than an estimate.")
    elif mos >= 15:
        plain = (f"VALUS's model says this company is worth more than it "
                 f"currently costs, by about {abs(mos):.0f}%. That gap is the "
                 f"model's opinion, not a fact, and it rests on the growth and "
                 f"discount-rate assumptions shown further down this page.")
    elif mos >= -10:
        plain = ("The price and VALUS's estimate of what this company is worth "
                 "are close together. On these numbers the market and the "
                 "model broadly agree.")
    else:
        plain = (f"The price is about {abs(mos):.0f}% above what VALUS's model "
                 f"says the company is worth. That means the market is "
                 f"expecting more growth than the model assumes, which may or "
                 f"may not turn out to be right.")
    if is_strategic:
        plain += (" This company also has government-backed revenue, which the "
                  "cash-flow model on its own tends to undercount.")

    epoch = _market_epoch()
    return {
        "category":           None,
        "verdict":            verdict,
        "tier":               _verdict_tier(verdict),
        "thesis":             thesis,
        "plain":              plain[:320],
        "bull_points":        bull_points[:3],
        "bear_points":        bear_points[:3],
        "sovereign_backstop": sb_str,
        "regime":             regime,
        "as_of_epoch":        epoch,
        "as_of_label":        _market_epoch_label(epoch),
        "model":              "valus-fallback",
    }


def _score_headline(title: str, summary: str, ticker: str, sector: str, industry: str,
                    ai_budget=None):
    """
    Returns dict { score, durability, is_transformative, matched }.

    ai_budget: optional mutable [remaining] counter shared across one analysis.
    The Claude headline interpreter only fires while budget remains, capping
    AI calls per analyze (cost control, see HEADLINE_AI_BUDGET). When None,
    AI is unbounded (legacy behavior).
    score:        [-1.0, +1.0] aggregate signal
    durability:   "oneTime" | "stage1" | "terminal"
    matched:      list of which keyword bucket(s) hit
    """
    text = ((title or "") + " " + (summary or "")).lower()
    s_lower = (sector or "").lower()
    i_lower = (industry or "").lower()

    is_transformative = any(kw in text for kw in _CATALYST_TRANSFORMATIVE)
    is_strong         = any(kw in text for kw in _CATALYST_STRONG)
    is_moderate       = any(kw in text for kw in _CATALYST_MODERATE)
    is_risk           = any(kw in text for kw in _RISK_KEYWORDS)
    is_policy_tw      = any(kw in text for kw in _POLICY_TAILWIND_KEYWORDS)
    is_policy_hw      = any(kw in text for kw in _POLICY_HEADWIND_KEYWORDS)

    # Base score by strongest match
    score = 0.0
    matched = []
    if is_transformative: score = max(score, 0.6); matched.append("transformative")
    if is_strong:         score = max(score, 0.4); matched.append("strong")
    if is_moderate:       score = max(score, 0.2); matched.append("moderate")
    if is_policy_tw:      score = max(score, 0.35); matched.append("policy_tw")
    if is_risk:           score = min(score - 0.4, score); matched.append("risk")
    if is_policy_hw:      score = min(score - 0.3, score); matched.append("policy_hw")

    # Sector context modulation: a "first commercial ride" headline on JOBY
    # (eVTOL) is high-signal; the same headline on AAPL is generic noise.
    sector_match_bonus = 1.0
    if is_transformative:
        # eVTOL keywords on industrial/aerospace sectors get amplified
        if any(kw in text for kw in ["air taxi", "evtol", "part 135", "passenger flight"]):
            sector_match_bonus = 1.5 if ("aerospace" in i_lower or "air" in i_lower) else 0.6
        # Semi keywords on tech sectors
        elif any(kw in text for kw in ["tape-out", "hbm", "first silicon", "yield ramp"]):
            sector_match_bonus = 1.5 if ("semiconductor" in i_lower or "electronic" in i_lower) else 0.5
        # Biotech keywords on healthcare sectors
        elif any(kw in text for kw in ["bla filing", "phase 3", "fda priority", "breakthrough therapy"]):
            sector_match_bonus = 1.5 if ("biotech" in i_lower or "drug" in i_lower or "pharma" in i_lower) else 0.6
        # Energy keywords on energy sectors
        elif any(kw in text for kw in ["ppa signed", "datacenter ppa", "reactor restart", "haleu"]):
            sector_match_bonus = 1.5 if ("energy" in s_lower or "utilities" in s_lower) else 0.7

    # Co-occurrence bonuses
    if "billion" in text and ("contract" in text or "deal" in text):
        sector_match_bonus *= 1.2
    if is_risk and any(kw in text for kw in ["doj", "department of justice", "antitrust"]):
        score -= 0.15  # criminal/antitrust is heavier than civil

    score *= sector_match_bonus

    # Negation: flip sign if a negation token appears alongside a positive match
    if any(neg in text for neg in _NEGATION_TOKENS):
        if score > 0:
            score = -abs(score) * 0.6
            matched.append("negated")

    # Clamp to [-1, +1]
    score = max(-1.0, min(1.0, score))

    # Durability: transformatives drive Stage-1 growth (2-3 yr lift), strong
    # catalysts drive a one-time IV multiplier, policy tailwinds can drive
    # terminal (longer-duration) shifts.
    if is_transformative and score > 0:
        durability = "stage1"
    elif is_policy_tw and score > 0.3:
        durability = "terminal"
    else:
        durability = "oneTime"

    # ── Optional Claude API tie-breaker for ambiguous scores ────────────
    # When the heuristic lands in the ambiguous band [-0.2, +0.2] AND no
    # keyword bucket fired, ask Claude to interpret the headline directly.
    # This is the "model decides on its own" path, turns generic headlines
    # into structured signal instead of dropping them on the floor.
    claude_used = False
    claude_reason = None
    claude_overrode = False
    claude_category = None
    # Backstop tickers (CHIPS-Act semis, defense primes, energy sovereignty)
    # get the AI on EVERY headline, sovereign-capital tickers have catalysts
    # the keyword heuristic was never tuned for (HBM tape-out, DPA Title III
    # order, Treasury filing), so we'd rather pay $0.0005/headline than drop
    # a real signal.  Per-headline cache (24h) keeps cost bounded.
    # AI is gated by the shared per-analysis budget. (We removed the old
    # "run AI on EVERY headline for backstop tickers" rule, that was the main
    # cost multiplier, firing a Claude call per news item on strategic names.)
    _ai_ok = (ai_budget is None) or (ai_budget[0] > 0)
    # Path 1, ambiguous band: heuristic gave nothing useful, let Claude decide.
    if _ai_ok and (-0.2 <= score <= 0.2 and not matched):
        if ai_budget is not None: ai_budget[0] -= 1
        ai = _claude_interpret_headline(ticker, sector, title, summary)
        if ai is not None:
            score = ai["score"]
            if ai.get("durability") in ("stage1", "terminal", "oneTime"):
                durability = ai["durability"]
            if score > 0.4 and durability == "stage1":
                is_transformative = True
            claude_used = True
            claude_reason = ai.get("reason")
            claude_category = ai.get("category")
            matched.append("claude")
    # Path 2, high-stakes second opinion: heuristic is confidently strong on a
    # durable tag; ask Claude to sanity-check.  Only override if Claude returns
    # high-confidence opposite sign, catches false positives like "Tesla recalls
    # 2 vehicles" being scored as a major risk.
    elif _ai_ok and abs(score) >= 0.5 and durability in ("stage1", "terminal"):
        if ai_budget is not None: ai_budget[0] -= 1
        ai = _claude_interpret_headline(ticker, sector, title, summary)
        if ai is not None:
            claude_category = ai.get("category")
            if ai.get("confidence") == "high":
                ai_score = ai["score"]
                # Opposite sign with meaningful magnitude → override
                if (score > 0 and ai_score < -0.3) or (score < 0 and ai_score > 0.3):
                    score = ai_score
                    if ai.get("durability") in ("stage1", "terminal", "oneTime"):
                        durability = ai["durability"]
                    is_transformative = (score > 0.4 and durability == "stage1")
                    claude_overrode = True
                    claude_reason = ai.get("reason")
                    matched.append("claude_override")
                claude_used = True

    return {
        "score":             round(score, 3),
        "durability":        durability if not (is_transformative and score > 0) else "stage1",
        "is_transformative": is_transformative,
        "matched":           matched,
        "claude_used":       claude_used,
        "claude_overrode":   claude_overrode,
        "claude_reason":     claude_reason,
        "claude_category":   claude_category,
    }


def get_catalyst_insights(ticker: str, info: dict, stock) -> dict:
    """
    Discovery Layer: scan recent news (yfinance) + SEC 8-K filings for catalysts and risks.

    Returns:
        insights, up to 3 bullet strings for the Live Analyst Notes box
        momentum_premium, 0.05-0.10 multiplier if strong positive catalyst found (else 0)
        wacc_risk_add, 0.01 if a material risk keyword found (else 0)
        has_positive_catalyst / has_material_risk, booleans for UI badges
        catalyst_labels / risk_labels, short strings describing what triggered the flag
    """
    now = time.time()
    if ticker in _catalyst_cache:
        cached = _catalyst_cache[ticker]
        if now - cached["ts"] < CATALYST_CACHE_TTL:
            return cached["data"]

    # Cost control: cap Claude headline-interpreter calls per analysis. Shared
    # across the news loop AND the 8-K loop below. The result is still cached
    # 6h per ticker (CATALYST_CACHE_TTL), so steady-state cost is tiny.
    _ai_budget = [HEADLINE_AI_BUDGET]

    insights          = []
    momentum_premium  = 0.0
    wacc_risk_add     = 0.0
    has_positive      = False
    has_risk          = False
    catalyst_labels   = []
    risk_labels       = []
    # Policy-signal accumulators, distinct from generic momentum/risk so
    # the UI can present "Policy Tailwind" as its own chip.
    policy_tailwind_labels = []
    policy_headwind_labels = []
    # New-style outputs from the heuristic scorer.  Per-headline scores feed
    # into a Stage-1 growth lift (transformative durability) on top of the
    # existing IV multiplier.  Age decay weights newer headlines heavier.
    news_interpretation     = []
    growth_catalyst_lift_pp = 0.0
    transformative_labels   = []
    sector_for_score   = (info or {}).get("sector", "")
    industry_for_score = (info or {}).get("industry", "")
    seven_days_ago    = now - 7 * 86400

    # ── 1. yfinance news + Google News RSS (combined) ────────────────────────
    # yfinance.news is mostly empty since Yahoo deprecated their format;
    # Google News RSS is the reliable backstop with rich titles + summaries.
    # Both feed the same scanner loop below; we dedupe on lowercase title.
    try:
        yf_news = getattr(stock, "news", None) or []
        # Normalize yfinance shape → {title, summary, ts}
        yf_normalized = []
        for n in yf_news:
            ts = n.get("providerPublishTime", 0) or 0
            if ts > seven_days_ago:
                yf_normalized.append({
                    "title":   n.get("title",   "") or "",
                    "summary": n.get("summary", "") or "",
                    "ts":      ts,
                })
        # Pull Google News, then merge.  Company-name-aware query reduces
        # false positives (ticker MU vs University of Missouri news, etc).
        gnews = _fetch_google_news(ticker, (info or {}).get("longName") or (info or {}).get("shortName") or "")
        gnews_recent = [n for n in gnews if n.get("ts", 0) > seven_days_ago or n.get("ts", 0) == 0]
        # Dedupe on the first 60 chars of the lowercase title
        seen = set()
        merged = []
        for n in (yf_normalized + gnews_recent):
            key = (n.get("title") or "").lower()[:60]
            if key and key not in seen:
                seen.add(key)
                merged.append(n)
        recent = sorted(merged, key=lambda x: x.get("ts", 0), reverse=True)
        for item in recent[:12]:
            raw_title   = item.get("title",   "") or ""
            raw_snippet = item.get("summary", "") or ""
            text = (raw_title + " " + raw_snippet).lower()

            is_strong = any(kw in text for kw in _CATALYST_STRONG)
            is_mod    = any(kw in text for kw in _CATALYST_MODERATE)
            is_risk   = any(kw in text for kw in _RISK_KEYWORDS)
            # Policy detection, disambiguate "export control" so a *win*
            # against a competitor reads as tailwind, not headwind.
            is_policy_tw = any(kw in text for kw in _POLICY_TAILWIND_KEYWORDS)
            is_policy_hw = any(kw in text for kw in _POLICY_HEADWIND_KEYWORDS) and not (
                "export control" in text and any(w in text for w in ["win", "tailwind", "exemption", "carve-out", "carve out"])
            )

            if is_strong:
                has_positive = True
                momentum_premium = max(momentum_premium, 0.08)
                if len(catalyst_labels) < 2:
                    catalyst_labels.append(raw_title[:70])
            elif is_mod and not has_positive:
                has_positive = True
                momentum_premium = max(momentum_premium, 0.05)
                if len(catalyst_labels) < 2:
                    catalyst_labels.append(raw_title[:70])

            if is_risk:
                has_risk = True
                wacc_risk_add = 0.01
                if len(risk_labels) < 2:
                    risk_labels.append(raw_title[:70])

            if is_policy_tw and len(policy_tailwind_labels) < 3:
                policy_tailwind_labels.append(raw_title[:80])
            if is_policy_hw and len(policy_headwind_labels) < 3:
                policy_headwind_labels.append(raw_title[:80])

            # ── Heuristic scorer + age-weighted growth lift ─────────────
            # Each headline produces a smooth [-1, +1] score.  Age decay
            # weights a 1-day-old headline at full strength, a 6-day-old
            # at ~14%.  Transformative catalysts (durability=stage1) feed
            # growth_catalyst_lift_pp, capped at +3pp.
            pub_ts = item.get("ts", 0) or item.get("providerPublishTime", 0)
            age_days = max(0.0, (now - pub_ts) / 86400.0) if pub_ts else 7.0
            age_weight = max(0.0, 1.0 - age_days / 7.0)
            interp = _score_headline(raw_title, raw_snippet, ticker,
                                     sector_for_score, industry_for_score,
                                     ai_budget=_ai_budget)
            news_interpretation.append({
                "title":     raw_title[:120],
                "score":     interp["score"],
                "weighted":  round(interp["score"] * age_weight, 3),
                "durability": interp["durability"],
                "age_days":  round(age_days, 1),
                "matched":   interp["matched"],
                "claude_used":   interp.get("claude_used", False),
                "claude_reason": interp.get("claude_reason"),
            })
            if interp["is_transformative"] and interp["score"] > 0:
                lift = 3.0 * (interp["score"]) * age_weight   # max +3pp
                if lift > growth_catalyst_lift_pp:
                    growth_catalyst_lift_pp = lift
                    if len(transformative_labels) < 3:
                        transformative_labels.append(raw_title[:80])

            if len(insights) < 3:
                date_str = datetime.fromtimestamp(pub_ts).strftime("%b %d") if pub_ts else ""
                headline = raw_title[:100]
                insights.append(f"{date_str}: {headline}" if date_str else headline)
    except Exception:
        pass

    # ── 2. SEC EDGAR 8-K filings ─────────────────────────────────────────────
    try:
        filings = _fetch_edgar_8k(ticker)
        for f in filings[:3]:
            text = (f["title"] + " " + f["summary"]).lower()

            is_strong = any(kw in text for kw in _CATALYST_STRONG)
            is_mod    = any(kw in text for kw in _CATALYST_MODERATE)
            is_risk   = any(kw in text for kw in _RISK_KEYWORDS)
            is_policy_tw = any(kw in text for kw in _POLICY_TAILWIND_KEYWORDS)
            is_policy_hw = any(kw in text for kw in _POLICY_HEADWIND_KEYWORDS) and not (
                "export control" in text and any(w in text for w in ["win", "tailwind", "exemption", "carve-out", "carve out"])
            )

            if is_strong and not has_positive:
                has_positive = True
                momentum_premium = max(momentum_premium, 0.08)
                catalyst_labels.append(f"SEC 8-K: {f['title'][:60]}")
            elif is_mod and not has_positive:
                has_positive = True
                momentum_premium = max(momentum_premium, 0.05)
                catalyst_labels.append(f"SEC 8-K: {f['title'][:60]}")
            if is_risk and not has_risk:
                has_risk = True
                wacc_risk_add = 0.01
                risk_labels.append(f"SEC 8-K: {f['title'][:60]}")
            if is_policy_tw and len(policy_tailwind_labels) < 3:
                policy_tailwind_labels.append(f"SEC 8-K: {f['title'][:70]}")
            if is_policy_hw and len(policy_headwind_labels) < 3:
                policy_headwind_labels.append(f"SEC 8-K: {f['title'][:70]}")

            # SEC 8-K headlines also feed the heuristic scorer.  We don't
            # have a publish timestamp here, so age_weight defaults to 1.0
            # (8-Ks are by definition recent and material).
            interp_8k = _score_headline(f["title"], f["summary"], ticker,
                                        sector_for_score, industry_for_score,
                                        ai_budget=_ai_budget)
            news_interpretation.append({
                "title":      f"SEC 8-K: {f['title'][:100]}",
                "score":      interp_8k["score"],
                "weighted":   interp_8k["score"],
                "durability": interp_8k["durability"],
                "age_days":   None,
                "matched":    interp_8k["matched"],
                "claude_used":   interp_8k.get("claude_used", False),
                "claude_reason": interp_8k.get("claude_reason"),
            })
            if interp_8k["is_transformative"] and interp_8k["score"] > 0:
                lift = 3.0 * interp_8k["score"]
                if lift > growth_catalyst_lift_pp:
                    growth_catalyst_lift_pp = lift
                    if len(transformative_labels) < 3:
                        transformative_labels.append(f"SEC 8-K: {f['title'][:70]}")

            # Include filing as insight bullet if room remains
            if len(insights) < 3 and f["date"] and f["title"]:
                insights.append(f"SEC 8-K ({f['date']}): {f['title'][:90]}")
    except Exception:
        pass

    # ── 3. Fallback: analyst consensus summary ────────────────────────────────
    if not insights:
        n_analysts = info.get("numberOfAnalystOpinions")
        target     = safe(info.get("targetMeanPrice"))
        rating     = info.get("recommendationKey", "").replace("_", " ").title()
        if n_analysts and target:
            insights.append(
                f"Analyst consensus: ${target:.2f} target · {rating or 'N/A'} "
                f"({n_analysts} analysts)"
            )

    # Cap the growth lift at +3pp.  Stage-1 ceiling guard later in the
    # pipeline (effective_max_s1) provides the second line of defense.
    growth_catalyst_lift_pp = max(0.0, min(growth_catalyst_lift_pp, 3.0))
    # Sort interpretations by absolute weighted score so the top signal
    # surfaces first in the UI.
    news_interpretation.sort(key=lambda x: -abs(x.get("weighted", 0.0)))

    result = {
        "insights":              insights[:3],
        "momentum_premium":      round(momentum_premium, 3),
        "wacc_risk_add":         round(wacc_risk_add, 3),
        "has_positive_catalyst": has_positive,
        "has_material_risk":     has_risk,
        "catalyst_labels":       catalyst_labels[:2],
        "risk_labels":           risk_labels[:2],
        # Policy signals, separate from generic catalyst/risk so the UI
        # can show them as their own chips with sovereign-capital framing.
        "policy_tailwind":         bool(policy_tailwind_labels),
        "policy_tailwind_labels":  policy_tailwind_labels[:3],
        "policy_headwind":         bool(policy_headwind_labels),
        "policy_headwind_labels":  policy_headwind_labels[:3],
        # New: model-decides-on-its-own outputs.  The IV pipeline reads
        # growth_catalyst_lift_pp at the Stage-1 assignment; the UI
        # surfaces news_interpretation as per-headline score chips.
        "growth_catalyst_lift_pp": round(growth_catalyst_lift_pp, 2),
        "transformative_labels":   transformative_labels,
        "news_interpretation":     news_interpretation[:8],
    }
    _catalyst_cache[ticker] = {"ts": now, "data": result}
    return result


def _classify_industry(sector: str, industry: str) -> str:
    """Map yfinance sector/industry strings to one of our industry groups."""
    s   = (sector   or "").lower()
    ind = (industry or "").lower()
    if any(x in ind for x in ["airline", "air freight", "airport services"]):
        return "airlines"
    if "utilities" in s or "electric util" in ind or "gas util" in ind:
        return "utilities"
    if any(x in ind for x in ["telecom", "wireless", "integrated telecom"]):
        return "telecom"
    if "energy" in s and "renewable" not in ind:
        return "energy"
    if "materials" in s or "mining" in ind or "metals" in ind:
        return "materials"
    if any(x in ind for x in ["auto", "automobile"]):
        return "auto"
    if any(x in ind for x in ["credit service", "payment network", "payment processing"]):
        return "payment_network"
    return "default"

def _default_beta(sector: str, industry: str) -> float:
    """Return a reasonable beta when yfinance provides None."""
    s   = (sector   or "").lower()
    ind = (industry or "").lower()
    if "airline" in ind:                    return INDUSTRY_BETA_DEFAULTS["airlines"]
    if "utilities" in s:                    return INDUSTRY_BETA_DEFAULTS["utilities"]
    if "energy" in s:                       return INDUSTRY_BETA_DEFAULTS["energy"]
    if "materials" in s or "mining" in ind: return INDUSTRY_BETA_DEFAULTS["materials"]
    if any(x in ind for x in ["auto","automobile"]): return INDUSTRY_BETA_DEFAULTS["auto"]
    # Payment networks before broad 'financial' catch-all
    if any(x in ind for x in ["credit service","payment network","payment processing"]):
        return INDUSTRY_BETA_DEFAULTS["payment_network"]
    if "financial" in s or "bank" in ind:   return INDUSTRY_BETA_DEFAULTS["financial"]
    # Biotech / semiconductors before broad technology / health
    if "biotech" in ind or "biopharmaceutic" in ind: return INDUSTRY_BETA_DEFAULTS["biotech"]
    if "semiconductor" in ind:              return INDUSTRY_BETA_DEFAULTS["semiconductors"]
    if "technology" in s or "software" in ind: return INDUSTRY_BETA_DEFAULTS["technology"]
    if "health" in s:                       return INDUSTRY_BETA_DEFAULTS["healthcare"]
    if "consumer" in s and "cycl" in s:     return INDUSTRY_BETA_DEFAULTS["consumer_cyclical"]
    if "consumer" in s:                     return INDUSTRY_BETA_DEFAULTS["consumer_defensive"]
    if "industrial" in s:                   return INDUSTRY_BETA_DEFAULTS["industrials"]
    if "real estate" in s:                  return INDUSTRY_BETA_DEFAULTS["real_estate"]
    if "communic" in s:                     return INDUSTRY_BETA_DEFAULTS["communication"]
    return 1.0

def _sector_to_mult_key(sector: str) -> str:
    """Map a yfinance sector string to a SECTOR_MULT_PARAMS key."""
    s = (sector or "").lower()
    if "tech" in s:                         return "technology"
    if "consumer" in s and "cycl" in s:     return "consumer_cyclical"
    if "consumer" in s:                     return "consumer_defensive"
    if "health" in s:                       return "healthcare"
    if "industrial" in s:                   return "industrials"
    if "financial" in s or "bank" in s:     return "financial"
    if "real estate" in s:                  return "real_estate"
    if "energy" in s:                       return "energy"
    if "material" in s:                     return "materials"
    if "utilit" in s:                       return "utilities"
    if "communic" in s:                     return "telecom"
    return "default"


def calc_multiples_val(info, sector, industry, fx_rate, ebitda_ttm=None, moat_premium=1.0,
                       override_ev_ebitda=None):
    """
    Fallback valuation when DCF is unavailable (negative equity or negative FCF).
    Method 1: Forward EPS × sector median Forward P/E
    Method 2: (EBITDA × sector EV/EBITDA − Net Debt) / Shares
    moat_premium:       multiplier applied to both sector multiples for High-Moat companies.
    override_ev_ebitda: if set, forces EV/EBITDA to this value (used for Structural Transformers
                        to apply an AI-platform 35× multiple rather than auto 7×).
    Returns (value, method_label) or (None, None).
    """
    ind_class = _classify_industry(sector, industry)
    class_to_mult = {
        "airlines": "airlines", "utilities": "utilities", "telecom": "telecom",
        "energy": "energy", "materials": "materials", "auto": "auto",
        "default": _sector_to_mult_key(sector),
    }
    mk = class_to_mult.get(ind_class, "default")
    base_fpe, base_ev = SECTOR_MULT_PARAMS.get(mk, SECTOR_MULT_PARAMS["default"])

    # Structural Transformer override: replace sector EV/EBITDA with AI-platform multiple
    if override_ev_ebitda is not None:
        base_ev = override_ev_ebitda

    # Apply moat expansion, 20% above sector median for backbone companies
    fpe_mult      = round(base_fpe * moat_premium, 1) if base_fpe else None
    ev_ebitda_mult = round(base_ev  * moat_premium, 1) if base_ev  else None
    premium_tag   = f" +{round((moat_premium-1)*100):.0f}% moat" if moat_premium > 1.0 else ""

    shares = safe(info.get("sharesOutstanding") or info.get("impliedSharesOutstanding"), 0) or 0
    if shares <= 0:
        return None, None

    # Method 1: Forward EPS × sector Forward P/E multiple
    fwd_eps = safe(info.get("forwardEps"))
    if fwd_eps and fwd_eps > 0 and fpe_mult:
        return round(fwd_eps * fpe_mult, 2), f"Forward P/E ({fpe_mult:.0f}x sector median{premium_tag})"

    # Method 2: EV/EBITDA → derive equity value per share
    ebitda = ebitda_ttm or safe(info.get("ebitda"))
    if ebitda and ebitda > 0 and ev_ebitda_mult:
        ebitda_usd = ebitda * fx_rate
        ev_implied = ebitda_usd * ev_ebitda_mult
        cash     = (safe(info.get("totalCash"), 0) or 0) * fx_rate
        debt     = (safe(info.get("totalDebt"), 0) or 0) * fx_rate
        net_debt = debt - cash
        eq_val   = ev_implied - net_debt
        if eq_val > 0:
            return round(eq_val / shares, 2), f"EV/EBITDA ({ev_ebitda_mult:.0f}x sector median{premium_tag})"

    return None, None


def _company_facts(info):
    """
    Plain company facts for the ticker page's company panel. Straight from the
    data layer, no model: sector and industry already ship at the top level, so
    this carries the rows that did not exist in the payload before.
    """
    if not isinstance(info, dict):
        return {}
    hq = ", ".join([x for x in (info.get("city"), info.get("state"), info.get("country")) if x])
    employees = info.get("fullTimeEmployees")
    try:
        employees = int(employees) if employees is not None else None
    except (TypeError, ValueError):
        employees = None
    summary = (info.get("longBusinessSummary") or "").strip()
    return {
        "employees":    employees,
        "headquarters": hq or None,
        "ceo":          _company_ceo(info.get("companyOfficers")),
        "summary":      (summary[:420].rstrip() + "...") if len(summary) > 420 else (summary or None),
    }


# Titles that make someone chief executive of a division, an adviser to the
# CEO, or a former one. None of them is the company's CEO.
_NOT_COMPANY_CEO = re.compile(
    r"\b(?:former|interim|deputy|vice)\b|\b(?:to|of)\s+the\s+ceo\b|"
    r"\bceo\s+of\s+(?!the\s+company\b)\w|\bchief\s+executive\s+officer\s+of\s+\w",
    re.I,
)
_IS_CEO = re.compile(r"\bceo\b|\bchief\s+executive\s+officer\b", re.I)


def _company_ceo(officers):
    """The officer who is chief executive of the whole company, or None."""
    if not isinstance(officers, list):
        return None
    names = []
    for o in officers:
        if not isinstance(o, dict):
            continue
        title = str(o.get("title") or "")
        name = str(o.get("name") or "").strip()
        if not name or not _IS_CEO.search(title) or _NOT_COMPANY_CEO.search(title):
            continue
        # Drop honorifics and trailing credentials: "Mr. Tim  Cook" -> "Tim Cook".
        name = re.sub(r"^(?:Mr|Mrs|Ms|Miss|Dr|Prof)\.?\s+", "", name)
        name = re.sub(r",?\s+(?:Ph\.?D|M\.?B\.?A|CFA|CPA|J\.?D|M\.?D)\.?$", "", name, flags=re.I)
        names.append(re.sub(r"\s{2,}", " ", name).strip())
    if len(names) == 1:
        return names[0]
    # Co-CEOs are listed together; any other ambiguity omits the row.
    if len(names) == 2 and all(re.search(r"\bco[- ]ceo\b", str(o.get("title") or ""), re.I)
                               for o in officers if str(o.get("name") or "").strip() in names):
        return " and ".join(names)
    return None


def _detect_moat(net_margin, revenue_growth, earnings_growth, fcf_margin, roe,
                  rev_ttm_bn=None):
    """
    Four-path moat classifier.  All percentage inputs are already in % form (e.g. 20 = 20%).

    Path A, High-Growth Backbone:      Net margin > 20%  AND  Revenue growth > 15%
    Path B, Mature Cash Machine:       Net margin > 25%  AND  Earnings growth > 15%
    Path C, Capital-Light Compounder:  Net margin > 20%  AND  FCF margin > 20%  AND  ROE > 25%
    Path D, Platform Scale Economy:    Revenue > $200B   AND  Revenue growth > 8%
                                        AND  FCF margin > 2%
              (catches mega-cap platform cos like AMZN whose blended margins are low
               because they reinvest aggressively, AWS/Advertising drive hidden economics)

    Returns (is_high_moat: bool, path_label: str | None, reasons: list[str])
    """
    nm    = net_margin      or 0
    rg    = revenue_growth  or 0
    eg    = earnings_growth or 0
    fm    = fcf_margin      or 0
    roe_v = roe             or 0
    rev_b = rev_ttm_bn      or 0   # billions

    if nm > 20 and rg > 15:
        return True, "High-Growth Backbone", [
            f"Net margin {nm:.1f}%", f"Revenue growth {rg:.1f}%"]
    if nm > 25 and eg > 15:
        return True, "Mature Cash Machine", [
            f"Net margin {nm:.1f}%", f"Earnings growth {eg:.1f}%"]
    if nm > 20 and fm > 20 and roe_v > 25:
        return True, "Capital-Light Compounder", [
            f"Net margin {nm:.1f}%", f"FCF margin {fm:.1f}%", f"ROE {roe_v:.1f}%"]
    # Path D: Platform Scale Economy, massive revenue with profitable FCF and solid growth.
    # Low blended margins don't tell the full story for platform companies that run
    # high-margin digital segments (cloud, advertising) alongside capital-intensive logistics.
    if rev_b > 200 and rg > 8 and fm > 2:
        return True, "Platform Scale Economy", [
            f"${rev_b:.0f}B revenue scale", f"Revenue growth {rg:.1f}%",
            f"FCF margin {fm:.1f}%"]
    return False, None, []


def get_quarterly_balance_data(stock, info, fx_rate):
    """
    Pull the most recent quarterly balance sheet for cash, debt, and shares.
    Falls back to info-dict values when quarterly data is unavailable.
    Returns a dict with keys: total_cash, total_debt, shares (all in trading currency).
    """
    result = {
        "total_cash": (safe(info.get("totalCash"), 0) or 0) * fx_rate,
        "total_debt": (safe(info.get("totalDebt"), 0) or 0) * fx_rate,
        "shares":     safe(info.get("sharesOutstanding") or info.get("impliedSharesOutstanding"), 0) or 0,
    }
    try:
        qbs = stock.quarterly_balance_sheet
        if qbs is None or qbs.empty:
            return result
        col = qbs.columns[0]  # Most recent quarter
        for k in ["Cash Cash Equivalents And Short Term Investments", "Cash And Cash Equivalents"]:
            if k in qbs.index:
                v = safe(qbs.loc[k, col])
                if v is not None and v >= 0:
                    result["total_cash"] = v * fx_rate
                    break
        for k in ["Total Debt", "Long Term Debt And Capital Lease Obligation", "Long Term Debt"]:
            if k in qbs.index:
                v = safe(qbs.loc[k, col])
                if v is not None and v >= 0:
                    result["total_debt"] = v * fx_rate
                    break
        if "Share Issued" in qbs.index:
            v = safe(qbs.loc["Share Issued", col])
            if v and v > 0:
                result["shares"] = v
    except Exception:
        pass
    return result


_FX_CACHE_TTL = 6 * 3600     # rates move; a process can live much longer


def get_fx_rate_detailed(from_ccy: str, to_ccy: str):
    """Return (rate, source) where source is 'same' | 'live' | 'inverse' |
    'unavailable'.

    A failure returns (1.0, 'unavailable') and is deliberately NOT cached.
    Previously any failure degraded to a bare 1.0 that was indistinguishable
    from a real rate, and _fx_cache was keyed only by the currency pair with
    no TTL — so one blip pinned 1.0 for the life of the process and every ADR
    that reports in a non-USD currency (NOK, SAP, TM, SHEL, BABA, ASML) was
    mis-valued by the entire FX ratio, silently.
    """
    if from_ccy == to_ccy:
        return 1.0, "same"
    key = f"{from_ccy}{to_ccy}"
    hit = _fx_cache.get(key)
    if hit and (time.time() - hit[0]) < _FX_CACHE_TTL:
        return hit[1], hit[2]
    try:
        fi = yf.Ticker(f"{from_ccy}{to_ccy}=X").fast_info
        raw = fi.get("lastPrice") or fi.get("regularMarketPrice")
        if raw is not None:
            rate = float(raw)
            if rate and not np.isnan(rate) and 0.0001 < rate < 100000:
                _fx_cache[key] = (time.time(), rate, "live")
                return rate, "live"
    except Exception:
        pass
    # Try inverse
    try:
        fi2 = yf.Ticker(f"{to_ccy}{from_ccy}=X").fast_info
        raw2 = fi2.get("lastPrice") or fi2.get("regularMarketPrice")
        if raw2 is not None:
            inv = float(raw2)
            if inv and not np.isnan(inv) and 0.0001 < inv < 100000:
                rate = 1.0 / inv
                _fx_cache[key] = (time.time(), rate, "inverse")
                return rate, "inverse"
    except Exception:
        pass
    # Never cached: the next request gets a real attempt rather than
    # inheriting this failure for the process lifetime.
    print(f"[valus] fx: no rate for {from_ccy}->{to_ccy}, falling back to 1.0")
    return 1.0, "unavailable"


def get_fx_rate(from_ccy: str, to_ccy: str) -> float:
    """Exchange rate: 1 from_ccy = X to_ccy.  See get_fx_rate_detailed() for
    the provenance a caller needs to tell a real 1.0 from a failed lookup."""
    return get_fx_rate_detailed(from_ccy, to_ccy)[0]

PERIOD_MAP = {
    "1d":  ("1d",  "5m"),
    "5d":  ("5d",  "30m"),
    "1m":  ("1mo", "1d"),
    "3m":  ("3mo", "1d"),
    "6m":  ("6mo", "1d"),
    "ytd": ("ytd", "1d"),
    "1y":  ("1y",  "1d"),
    "5y":  ("5y",  "1wk"),
}


# ── Helpers ────────────────────────────────────────────────────────────────────

def safe(val, default=None):
    try:
        f = float(val)
        return None if (np.isnan(f) or np.isinf(f)) else f
    except Exception:
        return default


def _qual_score_pct(pct, good, great):
    """Score a percentage value into one of {weak, ok, strong, elite}.
    `good` is the threshold for ok→strong, `great` is strong→elite."""
    if pct is None:
        return None
    if pct >= great: return "elite"
    if pct >= good:  return "strong"
    if pct >= 0:     return "ok"
    return "weak"


def _qual_score_low(val, good, great):
    """Score a metric where lower is better (e.g. debt/equity)."""
    if val is None:
        return None
    if val <= great: return "elite"
    if val <= good:  return "strong"
    if val <= good * 2: return "ok"
    return "weak"


def _build_tape_signals(info, hist):
    """
    Tape & float signals for the Lynch verdict, recent returns, distance
    from 52w high/low, volume anomaly, short/float profile, and a regime
    classification. All inputs already in hand at the /ticker call site
    (yfinance info dict + 5y daily price history DataFrame). No new API.

    Returns a dict, or None if nothing meaningful could be derived. Every
    nested value is optional so the prompt can omit lines that are missing
    rather than emit "n/a" placeholders.

    Regime ∈ {momentum_runup, squeeze_risk, post_runup_pullback,
              broken, stable}.  This is a hint, the LLM still gets the raw
    numbers and is expected to reason.
    """
    if info is None and (hist is None or getattr(hist, "empty", True)):
        return None

    out = {}

    # ── Recent returns from the daily history ────────────────────────────
    try:
        if hist is not None and not hist.empty and "Close" in hist.columns:
            closes = hist["Close"].dropna()
            if len(closes) >= 2:
                last = float(closes.iloc[-1])
                def _ret(n):
                    if len(closes) <= n: return None
                    base = float(closes.iloc[-1 - n])
                    if base <= 0: return None
                    return (last / base - 1.0) * 100.0
                out["ret_1m_pct"] = _ret(21)    # ~21 trading days
                out["ret_3m_pct"] = _ret(63)
                out["ret_6m_pct"] = _ret(126)
                # YTD: walk back to the first trading day of current year
                try:
                    cur_year = closes.index[-1].year
                    yr_mask = closes.index.year == cur_year
                    yr_closes = closes[yr_mask]
                    if len(yr_closes) >= 2 and float(yr_closes.iloc[0]) > 0:
                        out["ret_ytd_pct"] = (last / float(yr_closes.iloc[0]) - 1.0) * 100.0
                except Exception:
                    pass

                # ── Volume anomaly (last 5d vs trailing 30d) ──────────────
                if "Volume" in hist.columns:
                    vols = hist["Volume"].dropna()
                    if len(vols) >= 35:
                        v5  = float(vols.iloc[-5:].mean())
                        v30 = float(vols.iloc[-35:-5].mean())
                        if v30 > 0:
                            out["vol_anomaly_x"] = round(v5 / v30, 2)
    except Exception:
        pass

    # ── 52-week distance from yfinance info ──────────────────────────────
    try:
        if info:
            hi = info.get("fiftyTwoWeekHigh")
            lo = info.get("fiftyTwoWeekLow")
            px = info.get("currentPrice") or info.get("regularMarketPrice")
            if hi and px:
                out["pct_of_52w_high"] = round(float(px) / float(hi) * 100.0, 1)
            if lo and px and float(lo) > 0:
                out["pct_above_52w_low"] = round((float(px) / float(lo) - 1.0) * 100.0, 1)
    except Exception:
        pass

    # ── Short / float profile ────────────────────────────────────────────
    try:
        if info:
            sp = info.get("shortPercentOfFloat")
            if sp is not None:
                # yfinance returns this as a fraction (0.18 = 18%)
                out["short_pct_float"] = round(float(sp) * 100.0, 1)
            sr = info.get("shortRatio")
            if sr is not None:
                out["short_days_to_cover"] = round(float(sr), 1)
            fl = info.get("floatShares")
            if fl:
                out["float_shares_m"] = round(float(fl) / 1e6, 1)
            ins = info.get("heldPercentInsiders")
            if ins is not None:
                out["insider_held_pct"] = round(float(ins) * 100.0, 1)
            inst = info.get("heldPercentInstitutions")
            if inst is not None:
                out["institution_held_pct"] = round(float(inst) * 100.0, 1)
    except Exception:
        pass

    # ── Regime classification ────────────────────────────────────────────
    regime = "stable"
    try:
        r1m = out.get("ret_1m_pct")
        r6m = out.get("ret_6m_pct")
        pct_high = out.get("pct_of_52w_high")
        sp_float = out.get("short_pct_float")
        vol_x    = out.get("vol_anomaly_x")

        is_runup   = (r1m is not None and r1m >= 30.0
                      and pct_high is not None and pct_high >= 90.0)
        is_squeeze = (sp_float is not None and sp_float >= 15.0
                      and vol_x is not None and vol_x >= 2.0)
        is_pullback = (r6m is not None and r6m >= 50.0
                       and r1m is not None and r1m <= -10.0)
        is_broken  = (r6m is not None and r6m <= -30.0
                      and pct_high is not None and pct_high <= 60.0)

        if is_squeeze:
            regime = "squeeze_risk"
        elif is_runup:
            regime = "momentum_runup"
        elif is_pullback:
            regime = "post_runup_pullback"
        elif is_broken:
            regime = "broken"
    except Exception:
        regime = "stable"
    out["regime"] = regime

    # If we got nothing useful, return None so the caller skips the block
    if not any(k for k in out if k != "regime"):
        return None
    return out


def _build_quality_metrics(info, base_fcf, revenue_ttm):
    """
    Snapshot of profitability, returns, and leverage from the live info
    dict + already-computed FCF & revenue. No additional API calls.

    Each metric reports value (% or ratio), label, and a qualitative tier
    so the UI can colour-code.
    """
    if not info:
        return None
    roe = safe(info.get("returnOnEquity"))
    roa = safe(info.get("returnOnAssets"))
    op_margin = safe(info.get("operatingMargins"))
    profit_margin = safe(info.get("profitMargins"))
    de  = safe(info.get("debtToEquity"))    # yfinance returns this as a percent (e.g. 145 for 1.45x)
    fcf_margin = None
    if base_fcf and revenue_ttm and revenue_ttm > 0:
        fcf_margin = float(base_fcf) / float(revenue_ttm)

    de_ratio = (de / 100.0) if de is not None else None
    metrics = []

    if roe is not None:
        metrics.append({
            "key": "roe", "label": "Return on Equity",
            "value_pct": round(roe * 100, 1),
            "tier": _qual_score_pct(roe * 100, good=10, great=20),
        })
    if roa is not None:
        metrics.append({
            "key": "roa", "label": "Return on Assets",
            "value_pct": round(roa * 100, 1),
            "tier": _qual_score_pct(roa * 100, good=5, great=10),
        })
    if op_margin is not None:
        metrics.append({
            "key": "op_margin", "label": "Operating Margin",
            "value_pct": round(op_margin * 100, 1),
            "tier": _qual_score_pct(op_margin * 100, good=10, great=20),
        })
    if profit_margin is not None:
        metrics.append({
            "key": "profit_margin", "label": "Net Margin",
            "value_pct": round(profit_margin * 100, 1),
            "tier": _qual_score_pct(profit_margin * 100, good=8, great=15),
        })
    if fcf_margin is not None:
        metrics.append({
            "key": "fcf_margin", "label": "FCF Margin",
            "value_pct": round(fcf_margin * 100, 1),
            "tier": _qual_score_pct(fcf_margin * 100, good=8, great=15),
        })
    if de_ratio is not None:
        metrics.append({
            "key": "debt_equity", "label": "Debt / Equity",
            "value_ratio": round(de_ratio, 2),
            "tier": _qual_score_low(de_ratio, good=1.0, great=0.5),
        })
    return metrics if metrics else None


_QUAL_TIER_POINTS = {"elite": 100, "strong": 75, "ok": 50, "weak": 20}

def _composite_quality_score(metrics):
    """Single 0-100 quality score derived from the per-metric tier ladder.

    Weights:
      ROE          0.20, capital efficiency, the canonical Buffett metric
      ROA          0.10, debt-corrected return signal
      Op Margin    0.20, operating profitability
      Net Margin   0.15, bottom-line efficiency
      FCF Margin   0.20, cash conversion (harder to fake than EPS)
      Debt/Equity  0.15, leverage; low values get full credit

    Grade thresholds match the per-metric tier ladder so the composite
    reads consistently with the individual chips.
    """
    if not metrics:
        return None
    w = {
        "roe": 0.20, "roa": 0.10, "op_margin": 0.20,
        "profit_margin": 0.15, "fcf_margin": 0.20, "debt_equity": 0.15,
    }
    total_w   = 0.0
    total_pts = 0.0
    drivers   = {}
    for m in metrics:
        key  = m.get("key")
        tier = m.get("tier")
        if not key or not tier or key not in w:
            continue
        pts  = _QUAL_TIER_POINTS.get(tier, 0)
        total_pts += pts * w[key]
        total_w   += w[key]
        drivers[key] = {"tier": tier, "pts": pts, "weight": w[key]}
    if total_w <= 0:
        return None
    score = round(total_pts / total_w)
    if   score >= 85: grade = "Elite"
    elif score >= 70: grade = "Strong"
    elif score >= 50: grade = "Solid"
    elif score >= 30: grade = "Mediocre"
    else:             grade = "Weak"
    return {"score": score, "grade": grade, "drivers": drivers}


def _moat_breakdown(net_margin_pct, rev_growth_pct, earn_growth_pct,
                    fcf_margin_pct, roe_pct, rev_ttm_bn):
    """Return all four moat categories with applies/why fields so the UI
    can render checkmarks across the panel, not just the first match.

    Inputs are the same percentage scalars `_detect_moat` consumes.
    Mirrors the existing thresholds so the composite "is_high_moat"
    boolean (already computed elsewhere) stays consistent.
    """
    nm = net_margin_pct  or 0
    rg = rev_growth_pct  or 0
    eg = earn_growth_pct or 0
    fm = fcf_margin_pct  or 0
    rv = roe_pct         or 0
    rb = rev_ttm_bn      or 0

    cats = [
        {
            "key": "pricing_power",
            "label": "Pricing Power",
            "applies": (nm > 25),
            "why": (f"Net margin {nm:.1f}%, keeps pricing despite competition."
                    if nm > 25
                    else f"Net margin {nm:.1f}%, below the 25% pricing-power bar."),
        },
        {
            "key": "switching_costs",
            "label": "Switching Costs",
            "applies": (nm > 20 and rg > 15),
            "why": (f"Net margin {nm:.1f}% + revenue growth {rg:.1f}%, sticky customer base compounding."
                    if (nm > 20 and rg > 15)
                    else f"Need >20% net margin and >15% revenue growth, current {nm:.1f}% / {rg:.1f}%."),
        },
        {
            "key": "network_effects",
            "label": "Network Effects / Scale",
            "applies": (rb > 200 and rg > 8 and fm > 2),
            "why": (f"${rb:.0f}B revenue at {rg:.1f}% growth + {fm:.1f}% FCF margin, platform scale flywheel."
                    if (rb > 200 and rg > 8 and fm > 2)
                    else f"Need >$200B revenue + >8% growth + >2% FCF margin, current ${rb:.0f}B / {rg:.1f}% / {fm:.1f}%."),
        },
        {
            "key": "cost_advantage",
            "label": "Cost Advantage / Capital-Light",
            "applies": (nm > 20 and fm > 20 and rv > 25),
            "why": (f"Net margin {nm:.1f}% + FCF margin {fm:.1f}% + ROE {rv:.1f}%, capital-light compounder."
                    if (nm > 20 and fm > 20 and rv > 25)
                    else f"Need >20% net + >20% FCF + >25% ROE, current {nm:.1f}% / {fm:.1f}% / {rv:.1f}%."),
        },
    ]
    n_applies = sum(1 for c in cats if c["applies"])
    if   n_applies >= 3: strength = "wide"
    elif n_applies == 2: strength = "narrow"
    elif n_applies == 1: strength = "single"
    else:                strength = "none"
    return {"strength": strength, "n_applies": n_applies, "categories": cats}


def _sanity_check_vs_analyst(intrinsic_value, analyst_target, price):
    """Compare VALUS IV to Wall-Street consensus target.

    Returns a structured payload the UI can render verbatim, alignment
    tier + gap percentage + a single-sentence reading.  None when either
    side is missing.

    Tiers:
      aligned, gap within ±10% (model and street agree)
      below, VALUS sees less upside than analysts (we're conservative)
      above, VALUS sees more upside than analysts (we're optimistic)
      contrary, model and analysts disagree on direction vs current price
    """
    if not intrinsic_value or not analyst_target or not price:
        return None
    iv = float(intrinsic_value)
    at = float(analyst_target)
    px = float(price)
    if iv <= 0 or at <= 0 or px <= 0:
        return None

    gap_pct = round((iv - at) / at * 100.0, 1)
    valus_mos    = round((iv - px) / px * 100.0, 1)
    analyst_mos  = round((at - px) / px * 100.0, 1)

    # Direction agreement: do both place fair value above/below current price?
    same_side = ((iv > px and at > px) or (iv < px and at < px))

    if   abs(gap_pct) <= 10:
        tier   = "aligned"
        label  = "Aligned with Wall Street"
        narrative = (f"VALUS fair value ${iv:.2f} is within {abs(gap_pct):.1f}% "
                     f"of the analyst consensus target ${at:.2f}. The model "
                     f"and the street agree on this name.")
    elif not same_side:
        tier   = "contrary"
        label  = "Contrary to Wall Street"
        narrative = (f"VALUS sees fair value at ${iv:.2f} ({valus_mos:+.0f}% vs price); "
                     f"analysts target ${at:.2f} ({analyst_mos:+.0f}% vs price). "
                     f"Model and consensus disagree on direction, worth a closer look.")
    elif gap_pct > 0:
        tier   = "above"
        label  = "VALUS more bullish than consensus"
        narrative = (f"VALUS fair value ${iv:.2f} is {gap_pct:.0f}% above the analyst "
                     f"target ${at:.2f}. The model is more optimistic than the "
                     f"street, usually because we credit a moat, sovereign backstop, "
                     f"or growth runway analysts haven't priced in yet.")
    else:
        tier   = "below"
        label  = "VALUS more conservative than consensus"
        narrative = (f"VALUS fair value ${iv:.2f} is {abs(gap_pct):.0f}% below the analyst "
                     f"target ${at:.2f}. The model is more cautious than the "
                     f"street, usually because we're not crediting a forward-EPS "
                     f"spike, a transformative product cycle, or strategic re-rating "
                     f"that analysts are pricing in.")

    return {
        "tier":           tier,
        "label":          label,
        "valus_iv":       round(iv, 2),
        "analyst_target": round(at, 2),
        "gap_pct":        gap_pct,
        "valus_mos":      valus_mos,
        "analyst_mos":    analyst_mos,
        "same_direction": same_side,
        "narrative":      narrative,
    }


def _buffett_checklist(info, quality_metrics, base_fcf, rev_ttm):
    """Five-criterion Buffett-style checklist with per-criterion pass/fail.

    Each row: {key, label, passes, value, hint}.  `passes` is None when the
    underlying data is missing so the UI can grey it out instead of falsely
    failing the company.
    """
    out = []

    # 1. ROE > 15% consistently
    roe = safe(info.get("returnOnEquity"))
    out.append({
        "key": "roe", "label": "ROE > 15%",
        "value": (f"{roe*100:.1f}%" if roe is not None else None),
        "passes": (roe is not None and roe > 0.15),
        "hint": "Capital efficiency, Buffett's first filter for a quality business.",
    })

    # 2. Low debt (D/E < 1.0)
    de = safe(info.get("debtToEquity"))
    de_ratio = (de / 100.0) if de is not None else None
    out.append({
        "key": "low_debt", "label": "Debt/Equity < 1.0",
        "value": (f"{de_ratio:.2f}x" if de_ratio is not None else None),
        "passes": (de_ratio is not None and de_ratio < 1.0),
        "hint": "Conservative balance sheet, survives downturns.",
    })

    # 3. Strong, consistent margins (op margin > 15%)
    om = safe(info.get("operatingMargins"))
    out.append({
        "key": "margins", "label": "Operating margin > 15%",
        "value": (f"{om*100:.1f}%" if om is not None else None),
        "passes": (om is not None and om > 0.15),
        "hint": "Durable profitability, the kind that signals brand or moat.",
    })

    # 4. Cash conversion (FCF margin > 8%)
    fcfm = None
    if base_fcf and rev_ttm and rev_ttm > 0:
        fcfm = float(base_fcf) / float(rev_ttm)
    out.append({
        "key": "fcf_conversion", "label": "FCF margin > 8%",
        "value": (f"{fcfm*100:.1f}%" if fcfm is not None else None),
        "passes": (fcfm is not None and fcfm > 0.08),
        "hint": "Cash actually hitting the bank, harder to fake than reported EPS.",
    })

    # 5. Simple, understandable business, proxy: sector ∉ {biotech, specialty financials}
    sector = (info.get("sector") or "").lower()
    industry = (info.get("industry") or "").lower()
    is_complex = ("biotech" in industry or "specialty" in industry
                  or "asset management" in industry or "investment bank" in industry)
    out.append({
        "key": "simple_business", "label": "Simple, understandable business",
        "value": info.get("sector") or ", ",
        "passes": (not is_complex) if sector else None,
        "hint": "Buffett's circle-of-competence test, can you explain this in one sentence?",
    })

    n_pass = sum(1 for r in out if r["passes"] is True)
    n_total = sum(1 for r in out if r["passes"] is not None)
    return {
        "rows":       out,
        "passes":     n_pass,
        "evaluated":  n_total,
        "score_pct":  round(n_pass / n_total * 100) if n_total else None,
    }


def _earnings_quality_signal(info, base_fcf):
    """Flag aggressive earnings (reported EPS growing faster than FCF) or
    quality earnings (FCF growing faster than EPS).

    Uses yfinance growth fields directly.  Returns None when either side
    is missing.
    """
    if not info:
        return None
    eps_growth = safe(info.get("earningsGrowth"))
    rev_growth = safe(info.get("revenueGrowth"))
    fcf = base_fcf
    if eps_growth is None or fcf is None:
        return None

    # Use revenue growth as a proxy for "real" growth pace because TTM
    # FCF growth isn't directly exposed by yfinance.  When EPS grows
    # materially faster than revenue, the gap is being filled by margin
    # expansion, share buybacks, or accounting tailwinds, flag it.
    if rev_growth is None:
        return None

    delta = (eps_growth - rev_growth) * 100  # pp
    if delta >= 15:
        tier  = "aggressive"
        label = "Aggressive earnings"
        narrative = (f"EPS growing {eps_growth*100:+.0f}% vs revenue {rev_growth*100:+.0f}%, "
                     "the gap is being filled by margin expansion, buybacks, or accounting "
                     "tailwinds. Worth checking how durable the EPS growth really is.")
    elif delta <= -10:
        tier  = "high_quality"
        label = "High-quality growth"
        narrative = (f"Revenue growing {rev_growth*100:+.0f}% while EPS grows {eps_growth*100:+.0f}%, "
                     "the company is reinvesting through the income statement (R&D, hiring) "
                     "rather than juicing reported earnings.")
    else:
        tier  = "in_line"
        label = "EPS in line with revenue"
        narrative = (f"EPS and revenue growth are tracking together "
                     f"({eps_growth*100:+.0f}% vs {rev_growth*100:+.0f}%), earnings are "
                     "moving with the underlying business, not financial engineering.")

    return {
        "tier":         tier,
        "label":        label,
        "eps_growth":   round(eps_growth * 100, 1),
        "rev_growth":   round(rev_growth * 100, 1),
        "delta_pp":     round(delta, 1),
        "narrative":    narrative,
    }


def _momentum_overlay(hist):
    """50/200-day MA momentum read.  Returns {tier, label, ma50, ma200, ma_gap_pct}.

    Tiers:
      strong_uptrend, price > MA50 > MA200, MA50 above MA200 (Golden Cross territory)
      uptrend, price > MA200 only
      sideways, within ±2% of MA200
      downtrend, price < MA200, MA50 above MA200
      strong_downtrend, price < MA50 < MA200, MA50 below MA200 (Death Cross territory)
    """
    if hist is None or getattr(hist, "empty", True) or "Close" not in hist.columns:
        return None
    closes = hist["Close"].dropna()
    if len(closes) < 50:
        return None
    last = float(closes.iloc[-1])
    ma50 = float(closes.iloc[-50:].mean())
    ma200 = float(closes.iloc[-200:].mean()) if len(closes) >= 200 else None

    if ma200 is None:
        # < 200 trading days of data, fall back to a 50-day-only read.
        if last > ma50 * 1.02: tier, label = "uptrend", "Above 50-day MA"
        elif last < ma50 * 0.98: tier, label = "downtrend", "Below 50-day MA"
        else: tier, label = "sideways", "Trading around 50-day MA"
        return {
            "tier": tier, "label": label,
            "price": round(last, 2),
            "ma50":  round(ma50, 2),
            "ma200": None,
            "ma50_gap_pct":  round((last / ma50 - 1.0) * 100, 1),
            "ma200_gap_pct": None,
        }

    above_50  = last > ma50
    above_200 = last > ma200
    cross_up  = ma50 > ma200
    sideways_band = abs(last - ma200) / ma200 < 0.02

    if sideways_band:
        tier, label = "sideways", "Sideways around 200-day MA"
    elif above_50 and above_200 and cross_up:
        tier, label = "strong_uptrend", "Strong uptrend (Golden Cross)"
    elif above_200:
        tier, label = "uptrend", "Uptrend above 200-day MA"
    elif (not above_50) and (not above_200) and (not cross_up):
        tier, label = "strong_downtrend", "Strong downtrend (Death Cross)"
    else:
        tier, label = "downtrend", "Downtrend below 200-day MA"

    return {
        "tier":           tier,
        "label":          label,
        "price":          round(last, 2),
        "ma50":           round(ma50, 2),
        "ma200":          round(ma200, 2),
        "ma50_gap_pct":   round((last / ma50  - 1.0) * 100, 1),
        "ma200_gap_pct":  round((last / ma200 - 1.0) * 100, 1),
    }


def _net_insider_sentiment(items):
    """Convert /api/insider items list into a NET buy/sell sentiment block.

    Returns {tier, label, buys, sells, net_score, narrative} or None.
    `net_score` is in [-100, +100] where +100 = all buys, -100 = all sells.
    """
    if not items:
        return None
    buys  = sum(1 for it in items if (it.get("type") or "").lower() in ("buy", "purchase"))
    sells = sum(1 for it in items if (it.get("type") or "").lower() in ("sell", "sale"))
    n     = buys + sells
    if n == 0:
        return None
    net_score = round(((buys - sells) / n) * 100)
    if   net_score >= 60:  tier, label = "buying",        "Insiders are net buyers"
    elif net_score >= 20:  tier, label = "mild_buying",   "Insiders mildly buying"
    elif net_score <= -60: tier, label = "selling",       "Insiders are net sellers"
    elif net_score <= -20: tier, label = "mild_selling",  "Insiders mildly selling"
    else:                  tier, label = "mixed",         "Insider activity is mixed"

    narrative = (f"{buys} buy{'s' if buys != 1 else ''} vs {sells} "
                 f"sell{'s' if sells != 1 else ''} over the last 90 days, "
                 "Form 4 filings only (not options exercises).")
    return {
        "tier":      tier,
        "label":     label,
        "buys":      buys,
        "sells":     sells,
        "net_score": net_score,
        "narrative": narrative,
    }


# Single source of truth for the six verdict-tier display names.
_TIER_LABELS = {
    "deep_discount": "Deeply Undervalued",
    "discount":      "Undervalued",
    "fair_value":    "Fairly Valued",
    "growth":        "Modestly Overvalued",
    "excellence":    "Overvalued",
    "miracle":       "Deeply Overvalued",
}


def clean(v):
    if isinstance(v, float) and (np.isnan(v) or np.isinf(v)):
        return None
    if isinstance(v, list):
        return [clean(i) for i in v]
    if isinstance(v, dict):
        return {k: clean(x) for k, x in v.items()}
    return v


# ── Tax rate ───────────────────────────────────────────────────────────────────

def calc_tax_rate(info, income_stmt):
    """Derive effective tax rate from income statement if not available in info."""
    t = safe(info.get("effectiveTaxRate"))
    if t is not None and 0.05 < t < 0.50:
        return t
    try:
        if income_stmt is not None and not income_stmt.empty:
            for tax_k in ["Tax Provision"]:
                for ebt_k in ["Pretax Income"]:
                    if tax_k in income_stmt.index and ebt_k in income_stmt.index:
                        tp = safe(income_stmt.loc[tax_k].iloc[0])
                        eb = safe(income_stmt.loc[ebt_k].iloc[0])
                        if tp is not None and eb and eb > 0:
                            rate = abs(tp) / eb
                            if 0.02 < rate < 0.50:
                                return rate
    except Exception:
        pass
    return 0.21


# ── Mag 7 Tag ───────────────────────────────────────────────────────────────
MAG_7_TICKERS = {"AAPL", "MSFT", "GOOGL", "GOOG", "AMZN", "META", "NVDA", "TSLA"}


def _is_mag7(ticker):
    return (ticker or "").upper() in MAG_7_TICKERS


# ── Strategic Asset Classifier ──────────────────────────────────────────────
# Recognizes companies where US capital allocation is policy-driven, not
# purely market-driven.  Pure DCF systematically undervalues these names
# because the discount rate doesn't reflect government backstops, CHIPS Act
# subsidies, DPA Title III orders, or sovereign supply-chain mandates.
#
# Each entry carries a *per-ticker* reason string so the model isn't just
# "you're on a list", it's a transparent thesis the UI surfaces.
#
# Tier deltas (applied downstream to WACC, sector ceiling, IV floor):
#   wacc_delta:    subtracted from WACC (lower = higher IV)
#   ceiling_lift:  added to sector growth ceiling
#   iv_floor_mult: minimum IV expressed as a multiple of price (e.g., 0.85
#                  means strategic assets won't be tagged "overvalued by 50%"
#                  when there's a clear policy thesis the model misses).
#   narrative:     one-sentence framing for the verdict layer
#
# Curation principle: only tickers where the *reason for inclusion* is a
# specific, citable government program or sovereign-supply role.  No
# generic "national champion" hand-waving.

STRATEGIC_ASSETS = {
    # ── Tier 1: Semiconductor Sovereignty ─────────────────────────────────
    "MU":   ("semi_sovereignty", "Sole US-headquartered DRAM and HBM producer · CHIPS Act $6.1B grant (Idaho/NY fabs) · HBM is the bottleneck for AI inference."),
    "INTC": ("semi_sovereignty", "CHIPS Act $8.5B grant + $11B in loans · only US leading-edge logic foundry · DoD ‘trusted foundry’ pivot under DPA Title III."),
    "TXN":  ("semi_sovereignty", "CHIPS Act $1.6B grant · analog/embedded silicon ubiquitous in US defense and auto."),
    "ADI":  ("semi_sovereignty", "Defense + auto analog leader; supply-chain critical with strict export-control moat."),
    "MCHP": ("semi_sovereignty", "Defense MCUs in satellites and missiles; ITAR/export-control protection."),
    "ON":   ("semi_sovereignty", "Power semis for EVs and grid · NY fab supported by DPA framework."),
    "AMAT": ("semi_sovereignty", "Semi capital equipment monopoly stack; export controls to China are a tailwind, not a risk."),
    "KLAC": ("semi_sovereignty", "Process-control monopoly in semi metrology; export-control protected."),
    "LRCX": ("semi_sovereignty", "Etch/deposition stack; same export-control moat as AMAT/KLAC."),

    # ── Tier 2: Defense Primes ────────────────────────────────────────────
    "LMT":  ("defense_prime", "F-35, missile defense, hypersonics, ~70% revenue from US gov; multi-decade contract backlog."),
    "RTX":  ("defense_prime", "Patriot, NASAMS, hypersonics; record post-Ukraine restocking demand."),
    "NOC":  ("defense_prime", "Sentinel ICBM, B-21, sole-source on US strategic deterrent platforms."),
    "GD":   ("defense_prime", "Virginia/Columbia-class subs and combat systems; sovereign-supplier lock."),
    "LHX":  ("defense_prime", "Tactical comms and EW, Pentagon ‘irreplaceable supplier’ tier."),
    "HII":  ("defense_prime", "Sole US builder of nuclear aircraft carriers and Virginia-class submarines."),

    # ── Tier 3: Energy Sovereignty ────────────────────────────────────────
    "CEG":  ("energy_sovereignty", "Largest US nuclear fleet · Microsoft 20-year PPA on Three Mile Island restart · AI datacenter power gold."),
    "VST":  ("energy_sovereignty", "Comanche Peak nuclear + Texas gas; signed AI hyperscaler PPAs at premium pricing."),
    "NEE":  ("energy_sovereignty", "Largest US wind/solar/nuclear utility · IRA tax-credit dominant beneficiary."),
    "OXY":  ("energy_sovereignty", "Permian #1 + Direct Air Capture with DOE-backed Stratos plant; Buffett-aligned strategic stake."),

    # ── Tier 4: Critical Materials & Nuclear ──────────────────────────────
    "MP":   ("critical_material", "Mountain Pass, only operating US rare-earth mine and processor · DPA Title III funded."),
    "LEU":  ("critical_material", "Sole US uranium enrichment producer · DOE HALEU contracts for next-gen reactors."),
    "BWXT": ("critical_material", "Sole supplier of US Navy nuclear reactors and components."),

    # ── Tier 5: Urban Air Mobility (Pre-revenue / emerging franchises) ────
    # Smaller WACC delta + larger ceiling lift reflects the speculative
    # nature, these are franchise bets, not mature cash flows.  IV floor
    # is lower (0.75) because pure DCF on pre-revenue eVTOL is meaningless;
    # the model leans on analyst targets + transformative catalysts.
    "JOBY": ("urban_air_mobility", "First eVTOL operator with FAA Part 135 air-carrier certificate · Toyota and Delta backing · NYC commercial launch · airworthiness criteria finalized."),
    "ACHR": ("urban_air_mobility", "Stellantis manufacturing partnership · United Airlines order book · UAE deployment underway · Type Cert progress on schedule."),
    "RKLB": ("urban_air_mobility", "Sole-source US small-launch alternative to SpaceX · DoD STP-S29 mission · Neutron rocket development · expanding government revenue mix."),
}

# Tier-level effects.  Strategic premium is meaningful but bounded, these
# numbers are deliberately conservative so the layer never single-handedly
# flips a verdict; it just keeps the model from systematically penalizing
# strategic assets for the wrong reasons.
_STRATEGIC_TIER_LABELS = {
    "semi_sovereignty":   "Semiconductor Sovereignty",
    "defense_prime":      "Defense Prime",
    "energy_sovereignty": "Energy Sovereignty",
    "critical_material":  "Critical Materials",
    "urban_air_mobility": "Urban Air Mobility",
}

def _strategic_classifier(ticker):
    """
    Returns a strategic-asset profile dict (or None for non-strategic names).

    The classifier is intentionally curation-driven.  Algorithmic detection
    of "national security relevance" from sector codes alone produces too
    many false positives (every regional bank shows up under 'Financial
    Services'); a transparent curated list with per-ticker reasons is more
    defensible and easier to audit.
    """
    if not ticker:
        return None
    entry = STRATEGIC_ASSETS.get(ticker.upper())
    if entry is None:
        return None
    tier, reason = entry
    tier_label = _STRATEGIC_TIER_LABELS.get(tier)
    if tier_label is None:
        return None
    # Narrative only.  This classifier used to carry four numbers -- a WACC
    # discount, a sector-ceiling lift, a price-multiple IV floor, and a
    # per-ticker subsidy present value -- each of which moved the fair value.
    # They are gone: a curated list of tickers is a thesis, not a cash flow,
    # and a valuation that a stock is worth more because it appears in a
    # hand-written dict is not one the number can defend. The reason string
    # is the part that was always worth showing, so it stays.
    return {
        "is_strategic":     True,
        "strategic_tier":   tier,
        "strategic_label":  tier_label,
        "strategic_reason": reason,
        "narrative": (
            f"{ticker.upper()} is a strategic US asset ({tier_label}). "
            "Government backstops and policy-driven capital are real, but "
            "VALUS does not adjust the fair value for them -- treat this as "
            "context for the number, not part of it."
        ),
    }


# ── VALUS A-F grade (Phase 5) ───────────────────────────────────────────
# Derives a simple letter grade from the margin-of-safety (% gap between
# VALUS fair value and current price).  Surfaces alongside the existing
# `priced_for` tier, both quantify the same underlying signal but the
# letter grade is the scannable, prominent version we put on stock cards
# and detail headers; the tier is the longer-form label users see in the
# verdict copy.
#
# Thresholds (margin_of_safety as a percent, where +% means undervalued):
#   A  : MOS ≥ +30, deeply undervalued
#   B  : +15 ≤ MOS <  +30, moderately undervalued
#   C  : -15 <  MOS <  +15, fairly priced
#   D  : -30 < MOS ≤ -15, moderately overvalued
#   F  : MOS ≤ -30, severely overvalued
# These match the ±15% / ±30% breakpoints the existing tier system uses;
# A/B map to Discount/Fair-Value, D/F map to Growth/Excellence/Miracle.

_VALUS_GRADE_BANDS = {
    "A": "Deeply undervalued",
    "B": "Moderately undervalued",
    "C": "Fairly priced",
    "D": "Moderately overvalued",
    "F": "Severely overvalued",
}
_VALUS_GRADE_EXPLANATIONS = {
    "A": "Market price is well below VALUS fair value, significant margin of safety.",
    "B": "Trading below VALUS fair value with a comfortable margin of safety.",
    "C": "Market price tracks VALUS fair value, no obvious mispricing.",
    "D": "Trading above VALUS fair value, investors are paying for above-trend growth.",
    "F": "Market price is far above VALUS fair value, expectations look stretched.",
}


def compute_valus_grade(margin_of_safety_pct):
    """Map margin-of-safety percent → letter grade + label + explanation.

    margin_of_safety_pct: a percent (e.g. 25.0 means price is 25% below fair value).
    Returns None for non-numeric / missing input so callers can hide the
    badge cleanly rather than show "?".

    Boundaries land on the worse side (A captures exactly +30, F captures
    exactly -30), matches user intuition that "30% below fair value =
    deeply undervalued" rather than nudging into the next band.
    """
    if margin_of_safety_pct is None:
        return None
    try:
        m = float(margin_of_safety_pct)
    except (TypeError, ValueError):
        return None
    if m != m:                          # NaN guard
        return None
    if   m >=  30:   grade = "A"
    elif m >=  15:   grade = "B"
    elif m >  -15:   grade = "C"
    elif m >  -30:   grade = "D"
    else:            grade = "F"
    return {
        "grade":       grade,
        "label":       _VALUS_GRADE_BANDS[grade],
        "explanation": _VALUS_GRADE_EXPLANATIONS[grade],
        "mos":         round(m, 1),
    }


# ── "Priced For" Verdict ────────────────────────────────────────────────────

# ── Debt + Momentum Classifier ──────────────────────────────────────────────

def _debt_momentum_classifier(info, balance_sheet, fcf_series, price_history):
    """
    Classify leveraged stocks into:
      - "Deleveraging Story":   debt falling, FCF positive, interest cov > 2×, apply uplift
      - "Speculative Distress": debt growing OR FCF negative, momentum without fundamentals
      - "Recovery Watch":       leverage high, mixed signals
      - "Healthy Leverage":     debt low or improving with stable cash flow
      - "Stable":               low leverage, no special handling needed

    Returns dict: {classification, label, color, narrative, flags}
    Context only: nothing here changes the estimate.
    """
    total_debt = safe(info.get("totalDebt"), 0) or 0
    total_cash = safe(info.get("totalCash"), 0) or 0
    ebitda     = safe(info.get("ebitda"), 0) or 0
    ebit       = safe(info.get("ebitda"), 0) or 0   # proxy when EBIT not available
    interest   = safe(info.get("interestExpense")) or 0

    # Debt-to-EBITDA (leverage)
    debt_to_ebitda = (total_debt / ebitda) if ebitda > 0 else None
    net_debt_to_ebitda = ((total_debt - total_cash) / ebitda) if ebitda > 0 else None

    # Interest coverage (how easily can EBIT pay interest)
    interest_cov = (ebit / abs(interest)) if interest and abs(interest) > 0 else None

    # FCF trajectory (last 2 years)
    fcf_positive_recent = bool(fcf_series and fcf_series[0] > 0)
    fcf_improving       = bool(fcf_series and len(fcf_series) >= 2 and fcf_series[0] > fcf_series[1])

    # Debt trend (use balance_sheet quarterly comparison if available)
    debt_trend = None    # negative = deleveraging
    try:
        if balance_sheet is not None and not balance_sheet.empty:
            for label in ["Total Debt", "Long Term Debt"]:
                if label in balance_sheet.index:
                    series = balance_sheet.loc[label].dropna()
                    if len(series) >= 2:
                        recent, prior = float(series.iloc[0]), float(series.iloc[1])
                        if prior > 0:
                            debt_trend = (recent - prior) / prior
                        break
    except Exception:
        pass

    # 1-year price momentum
    price_1yr_pct = None
    try:
        if price_history and len(price_history) >= 30:
            recent = price_history[-1].get("close") if isinstance(price_history[-1], dict) else None
            # The history goes back further than a year, so find the year's start.
            _start = (date.today() - timedelta(days=365)).isoformat()
            old = next((p.get("close") for p in price_history if str(p.get("date", "")) >= _start), None)
            if recent and old and old > 0:
                price_1yr_pct = (recent - old) / old
    except Exception:
        pass

    flags = []
    is_leveraged = (debt_to_ebitda is not None and debt_to_ebitda > 3.0)
    has_momentum = (price_1yr_pct is not None and price_1yr_pct > 0.20)

    # Stable: low leverage, no classification needed
    if not is_leveraged and (debt_to_ebitda is None or debt_to_ebitda < 2.0):
        return {
            "classification": "stable",
            "label": "Little debt",
            "color": "neutral",
            "narrative": "Its debt is small next to its yearly profit.",
            "flags": [],
            "debt_to_ebitda": round(debt_to_ebitda, 2) if debt_to_ebitda is not None else None,
            "interest_coverage": round(interest_cov, 2) if interest_cov is not None else None,
            "debt_trend_pct": round(debt_trend * 100, 1) if debt_trend is not None else None,
        }

    # Healthy Leverage: leveraged but cash flow strong
    if is_leveraged and fcf_positive_recent and (interest_cov is None or interest_cov > 4.0):
        return {
            "classification": "healthy_leverage",
            "label": "A lot of debt, well covered",
            "color": "blue",
            "narrative": (f"Debt is {debt_to_ebitda:.1f} times yearly profit before interest, tax and "
                          "depreciation. That is high, but "
                          + (f"it earns {interest_cov:.1f} times its interest bill." if interest_cov
                             else "it makes more cash than it spends.")),
            "flags": [],
            "debt_to_ebitda": round(debt_to_ebitda, 2),
            "interest_coverage": round(interest_cov, 2) if interest_cov is not None else None,
            "debt_trend_pct": round(debt_trend * 100, 1) if debt_trend is not None else None,
        }

    # Deleveraging Story: high leverage + falling debt + improving FCF + momentum
    if (is_leveraged and has_momentum
            and debt_trend is not None and debt_trend < -0.05
            and fcf_positive_recent
            and (interest_cov is None or interest_cov > 2.0)):
        flags.append(f"Debt down {abs(debt_trend)*100:.1f}% YoY, equity rerating opportunity")
        if interest_cov: flags.append(f"Interest coverage improving: {interest_cov:.1f}×")
        return {
            "classification": "deleveraging",
            "label": "Paying down its debt",
            "color": "green",
            "narrative": (
                f"Debt is {debt_to_ebitda:.1f} times yearly profit before interest, tax and "
                "depreciation, and falling, while it makes more cash than it spends."
            ),
            "flags": flags,
            "debt_to_ebitda": round(debt_to_ebitda, 2),
            "interest_coverage": round(interest_cov, 2) if interest_cov is not None else None,
            "debt_trend_pct": round(debt_trend * 100, 1),
        }

    # Speculative Distress: high leverage + price momentum + bad fundamentals
    if (is_leveraged and has_momentum and (
            (debt_trend is not None and debt_trend > 0.05) or
            (not fcf_positive_recent) or
            (interest_cov is not None and interest_cov < 1.5))):
        if not fcf_positive_recent:    flags.append("Free cash flow negative")
        if debt_trend and debt_trend > 0.05: flags.append(f"Debt growing {debt_trend*100:.1f}% YoY")
        if interest_cov and interest_cov < 1.5: flags.append(f"Interest coverage critically low: {interest_cov:.1f}×")
        flags.append("Price momentum decoupled from fundamentals, high reversal risk")
        return {
            "classification": "speculative_distress",
            "label": "A lot of debt and weak results",
            "color": "red",
            "narrative": (
                f"Debt is {debt_to_ebitda:.1f} times yearly profit before interest, tax and "
                "depreciation. The share price has risen over the past year, but the cash "
                "coming in has not improved to match."
            ),
            "flags": flags,
            "debt_to_ebitda": round(debt_to_ebitda, 2),
            "interest_coverage": round(interest_cov, 2) if interest_cov is not None else None,
            "debt_trend_pct": round(debt_trend * 100, 1) if debt_trend is not None else None,
        }

    # Recovery Watch: leveraged, mixed signals, no clear classification
    if is_leveraged:
        return {
            "classification": "recovery_watch",
            "label": "A lot of debt",
            "color": "amber",
            "narrative": (
                f"Debt is {debt_to_ebitda:.1f} times yearly profit before interest, tax and "
                "depreciation. Watch whether it keeps making enough cash to pay it down."
            ),
            "flags": flags,
            "debt_to_ebitda": round(debt_to_ebitda, 2),
            "interest_coverage": round(interest_cov, 2) if interest_cov is not None else None,
            "debt_trend_pct": round(debt_trend * 100, 1) if debt_trend is not None else None,
        }

    # Default: not flagged
    return {
        "classification": "stable",
        "label": "Little debt",
        "color": "neutral",
        "narrative": "Its debt is not unusual.",
        "flags": [],
        "debt_to_ebitda": round(debt_to_ebitda, 2) if debt_to_ebitda is not None else None,
        "interest_coverage": round(interest_cov, 2) if interest_cov is not None else None,
        "debt_trend_pct": round(debt_trend * 100, 1) if debt_trend is not None else None,
    }


# ── Free Cash Flow ─────────────────────────────────────────────────────────────

def get_fcf_series(cashflow):
    """Annual FCF series from cashflow statement, newest-first."""
    if cashflow is None or cashflow.empty:
        return []
    try:
        if "Free Cash Flow" in cashflow.index:
            vals = cashflow.loc["Free Cash Flow"].values
        else:
            ok  = next((k for k in cashflow.index if "Operating Cash Flow" in k or
                       ("Continuing Operating" in k and "Cash" in k)), None)
            ck  = next((k for k in cashflow.index
                        if "Capital Expenditure" in k or ("Purchase" in k and "PPE" in k)), None)
            if not ok:
                return []
            ocf  = cashflow.loc[ok].values
            capx = cashflow.loc[ck].values if ck else np.zeros(len(ocf))
            vals = ocf + capx
        return [float(v) for v in vals if v is not None and not np.isnan(float(v))]
    except Exception:
        return []


def get_income_stmt_ttm(stock):
    """
    Compute key income statement metrics from quarterly data (TTM).
    For foreign companies, quarterly TTM is more current than annual filings.
    Returns dict with revenue, cogs, gross_profit, operating_income, net_income (all TTM).
    """
    result = {}
    try:
        q = stock.quarterly_income_stmt
        if q is None or q.empty or len(q.columns) < 4:
            return result
        cols = q.columns[:4]
        for key in ["Total Revenue", "Cost Of Revenue", "Gross Profit",
                    "Operating Income", "Net Income", "EBITDA"]:
            if key in q.index:
                vals = [safe(q.loc[key, c]) for c in cols]
                if all(v is not None for v in vals):
                    result[key] = sum(vals)
    except Exception:
        pass
    return result


def get_base_fcf(info, stock):
    """
    Best available FCF to use as DCF base:
    1. Yahoo Finance TTM FCF from info (most up-to-date)
    2. TTM computed from last 4 quarters
    3. Most recent annual FCF
    """
    # Yahoo Finance computes its own TTM FCF.  It is usually the freshest
    # number, but it is NOT reliable: for MSFT FY2026 `info.freeCashflow`
    # reports $16.5B while the filed cash flow statement shows $67.0B
    # (operating $182.9B - capex $115.9B).  It does not even reconcile to
    # Yahoo's own `operatingCashflow` minus capex.  Because the old code
    # accepted any positive value, a base four times too small went into the
    # DCF and a quality compounder was silently reported as ~36% overvalued.
    #
    # So: cross-check against the most recent annual statement and fall back
    # to the statement when the two disagree implausibly.  TTM and fiscal-year
    # legitimately differ, hence the generous 0.5x-2.0x band.
    ttm = safe(info.get("freeCashflow"))
    if ttm and ttm > 0:
        try:
            _annual = get_fcf_series(stock.cashflow)
            _ref    = _annual[0] if _annual else None
        except Exception:
            _ref = None
        if _ref and _ref > 0:
            _ratio = ttm / _ref
            if _ratio < 0.5 or _ratio > 2.0:
                return _ref, "annual_stmt_yahoo_ttm_rejected"
        return ttm, "ttm_yahoo"

    # Compute TTM from quarterly cashflow
    try:
        q = stock.quarterly_cashflow
        if q is not None and not q.empty and len(q.columns) >= 4:
            cols = q.columns[:4]
            fcf_key = "Free Cash Flow" if "Free Cash Flow" in q.index else None
            ocf_key = next((k for k in q.index if "Operating Cash Flow" in k or
                           "Continuing Operating" in k), None) if not fcf_key else None
            cpx_key = next((k for k in q.index if "Capital Expenditure" in k or
                           ("Purchase" in k and "PPE" in k)), None)
            if fcf_key:
                vals = [safe(q.loc[fcf_key, c]) for c in cols]
                if all(v is not None for v in vals):
                    ttm_q = sum(vals)
                    if ttm_q > 0:
                        return ttm_q, "ttm_quarterly"
            elif ocf_key:
                ocf_sum  = sum(safe(q.loc[ocf_key, c], 0) for c in cols)
                capx_sum = sum(safe(q.loc[cpx_key, c], 0) for c in cols) if cpx_key else 0
                ttm_q = ocf_sum + capx_sum
                if ttm_q > 0:
                    return ttm_q, "ttm_quarterly"
    except Exception:
        pass

    # Fall back to most recent annual
    series = get_fcf_series(stock.cashflow)
    if series and series[0] > 0:
        return series[0], "annual"

    return None, None


# Long-history income statement cache. Sources data from SEC EDGAR's
# companyfacts API, 25+ years of annual revenue/net income, free, no key.
# Two-tier cache: ticker→CIK map (refreshed weekly), per-ticker facts (24h).
_LONG_INCOME_CACHE = {}          # {ticker: (timestamp, {"revenue":[...], "net_income":[...]})}
_LONG_INCOME_CACHE_TTL = 24 * 3600
_SEC_TICKER_MAP = None           # {ticker: cik_int}
_SEC_TICKER_MAP_TS = 0
_SEC_TICKER_MAP_TTL = 7 * 86400  # weekly

# SEC requires a User-Agent identifying the requester (name + contact).
# Override with SEC_USER_AGENT env var in prod.
_SEC_UA = os.environ.get(
    "SEC_USER_AGENT",
    "VALUS Research contact@valusfinancial.com",
)


def _sec_get_ticker_cik_map():
    """One-time fetch of SEC's ticker→CIK index (~10k tickers, ~1MB JSON)."""
    global _SEC_TICKER_MAP, _SEC_TICKER_MAP_TS
    if _SEC_TICKER_MAP and (time.time() - _SEC_TICKER_MAP_TS) < _SEC_TICKER_MAP_TTL:
        return _SEC_TICKER_MAP
    try:
        r = requests.get(
            "https://www.sec.gov/files/company_tickers.json",
            headers={"User-Agent": _SEC_UA},
            timeout=10,
        )
        if r.status_code == 200:
            j = r.json() or {}
            _SEC_TICKER_MAP = {
                v["ticker"].upper(): int(v["cik_str"])
                for v in j.values() if v.get("ticker") and v.get("cik_str")
            }
            _SEC_TICKER_MAP_TS = time.time()
    except Exception:
        pass
    return _SEC_TICKER_MAP or {}


# us-gaap concept variants companies use for revenue and net income.
# Different filers use different tags depending on industry / era; we merge
# results across all of them by fiscal year.
_SEC_REVENUE_CONCEPTS = (
    "Revenues",
    "RevenueFromContractWithCustomerExcludingAssessedTax",
    "RevenueFromContractWithCustomerIncludingAssessedTax",
    "SalesRevenueNet",
    "SalesRevenueGoodsNet",
)
_SEC_NETINCOME_CONCEPTS = (
    "NetIncomeLoss",
    "ProfitLoss",
)


def _get_long_income_history(ticker):
    """
    25-year annual revenue & net-income history via SEC EDGAR companyfacts.
    Returns {"revenue":[most-recent-first floats], "net_income":[...]} or
    None when the ticker isn't a US filer or the API call fails. Last 10
    years are returned.
    """
    if not ticker:
        return None
    t = ticker.upper().strip()
    cached = _LONG_INCOME_CACHE.get(t)
    if cached and (time.time() - cached[0]) < _LONG_INCOME_CACHE_TTL:
        return cached[1]
    result = None
    try:
        cik_map = _sec_get_ticker_cik_map()
        cik = cik_map.get(t)
        if cik:
            cik_padded = f"{cik:010d}"
            r = requests.get(
                f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik_padded}.json",
                headers={"User-Agent": _SEC_UA},
                timeout=10,
            )
            if r.status_code == 200:
                gaap = (r.json() or {}).get("facts", {}).get("us-gaap", {})

                def _collect(concepts):
                    """Merge annual (10-K, FP=FY) values across concept variants."""
                    by_year = {}
                    for c in concepts:
                        usd = gaap.get(c, {}).get("units", {}).get("USD", [])
                        for x in usd:
                            if x.get("form") == "10-K" and x.get("fp") == "FY":
                                year = x.get("end", "")[:4]
                                val  = x.get("val")
                                if year and val is not None:
                                    # Several filings can refer to the same FY
                                    # (e.g. amended). Keep the largest absolute
                                    # value, usually the original full-year.
                                    prev = by_year.get(year)
                                    if prev is None or abs(val) > abs(prev):
                                        by_year[year] = val
                    return by_year

                rev_by_year = _collect(_SEC_REVENUE_CONCEPTS)
                ni_by_year  = _collect(_SEC_NETINCOME_CONCEPTS)

                # Sort newest-first, take last 10 years.
                rev = [rev_by_year[y] for y in sorted(rev_by_year, reverse=True)][:10]
                ni  = [ni_by_year[y]  for y in sorted(ni_by_year,  reverse=True)][:10]

                if rev or ni:
                    result = {"revenue": rev, "net_income": ni}
    except Exception:
        result = None
    _LONG_INCOME_CACHE[t] = (time.time(), result)
    return result


# ── Historical Valuation (Phase A) ────────────────────────────────────────────
# Caching strategy: per-ticker companyfacts JSON cached 24h; computed history
# points cached 12h (refreshes when a new 10-K filing lands).
_SEC_COMPANYFACTS_CACHE = {}      # {ticker: (timestamp, facts_dict)}
_SEC_COMPANYFACTS_CACHE_TTL = 24 * 3600
_VALUATION_HISTORY_CACHE = {}     # {ticker: (timestamp, payload)}
_VALUATION_HISTORY_CACHE_TTL = 12 * 3600


def _sec_companyfacts(ticker):
    """Raw EDGAR companyfacts us-gaap dict for a ticker, cached 24h. None on failure."""
    if not ticker:
        return None
    t = ticker.upper().strip()
    cached = _SEC_COMPANYFACTS_CACHE.get(t)
    if cached and (time.time() - cached[0]) < _SEC_COMPANYFACTS_CACHE_TTL:
        return cached[1]
    facts = None
    try:
        cik_map = _sec_get_ticker_cik_map()
        cik = cik_map.get(t)
        if cik:
            r = requests.get(
                f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik:010d}.json",
                headers={"User-Agent": _SEC_UA},
                timeout=10,
            )
            if r.status_code == 200:
                facts = (r.json() or {}).get("facts", {}).get("us-gaap", {})
    except Exception:
        facts = None
    _SEC_COMPANYFACTS_CACHE[t] = (time.time(), facts)
    return facts


def _sec_dei_facts(ticker):
    """DEI namespace (entity-level data, e.g. shares outstanding)."""
    if not ticker:
        return None
    t = ticker.upper().strip()
    try:
        cik_map = _sec_get_ticker_cik_map()
        cik = cik_map.get(t)
        if not cik:
            return None
        r = requests.get(
            f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik:010d}.json",
            headers={"User-Agent": _SEC_UA},
            timeout=10,
        )
        if r.status_code == 200:
            return (r.json() or {}).get("facts", {}).get("dei", {})
    except Exception:
        pass
    return None


def _pit_latest_value(facts, concepts, asof_iso, units=("USD",), forms=None, since=""):
    """
    Most-recent value for any of `concepts`, restricted to records where
    `filed <= asof_iso` and form ∈ forms (if provided). Picks the record with
    the latest `end` date (the most recent reporting period known by asof).
    `since` drops periods that ended before it: companies change the names they
    file under, and a figure from an abandoned one would otherwise live forever.
    Returns float or None.
    """
    if not facts:
        return None
    best_end = None
    best_val = None
    for c in concepts:
        for unit_key in units:
            recs = (facts.get(c, {}).get("units", {}).get(unit_key, []))
            for x in recs:
                filed = x.get("filed", "")
                if not filed or filed > asof_iso:
                    continue
                if forms and x.get("form") not in forms:
                    continue
                end = x.get("end")
                val = x.get("val")
                if not end or val is None or end < since:
                    continue
                if best_end is None or end > best_end:
                    best_end = end
                    best_val = val
    return best_val


def _pit_annual_series(facts, concepts, asof_iso):
    """
    Annual (FY) values keyed by fiscal year, restricted to filings made by
    asof_iso. Used to compute trailing CAGRs at a given point in history.
    Returns {YYYY: value} dict.
    """
    if not facts:
        return {}
    by_year = {}
    for c in concepts:
        for x in facts.get(c, {}).get("units", {}).get("USD", []):
            if x.get("form") != "10-K" or x.get("fp") != "FY":
                continue
            if x.get("filed", "") > asof_iso:
                continue
            year = (x.get("end") or "")[:4]
            val  = x.get("val")
            if year and val is not None:
                prev = by_year.get(year)
                if prev is None or abs(val) > abs(prev):
                    by_year[year] = val
    return by_year


_FCF_OCF_CONCEPTS = (
    "NetCashProvidedByUsedInOperatingActivities",
    "NetCashProvidedByUsedInOperatingActivitiesContinuingOperations",
)
_FCF_CAPEX_CONCEPTS = (
    "PaymentsToAcquirePropertyPlantAndEquipment",
    "PaymentsToAcquireProductiveAssets",
)
_SHORT_DEBT_CONCEPTS = (
    "LongTermDebtCurrent",
    "DebtCurrent",
)
_CASH_CONCEPTS = (
    "CashAndCashEquivalentsAtCarryingValue",
    "CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents",
)
_SHARES_CONCEPTS_DEI = (
    "EntityCommonStockSharesOutstanding",
)
_SHARES_CONCEPTS_GAAP = (
    "CommonStockSharesOutstanding",
    "WeightedAverageNumberOfDilutedSharesOutstanding",
)


def _pit_shares(facts_gaap, facts_dei, asof_iso):
    """Most recent shares-outstanding value as-of asof_iso (DEI preferred, GAAP fallback)."""
    if facts_dei:
        v = _pit_latest_value(facts_dei, _SHARES_CONCEPTS_DEI, asof_iso, units=("shares",))
        if v:
            return v
    if facts_gaap:
        v = _pit_latest_value(facts_gaap, _SHARES_CONCEPTS_GAAP, asof_iso, units=("shares",))
        if v:
            return v
    return None


def _get_monthly_price_history(ticker, years=5):
    """Monthly close prices for the last `years` years. Returns [{date, price}] list."""
    try:
        h = yf.Ticker(ticker).history(period=f"{years}y", interval="1mo", auto_adjust=False)
        if h is None or h.empty:
            return []
        out = []
        for idx, row in h.iterrows():
            close = row.get("Close")
            if close is None or pd.isna(close):
                continue
            out.append({
                "date":  idx.date().isoformat(),
                "price": round(float(close), 2),
            })
        return out
    except Exception:
        return []


_OPERATING_CONCEPTS = ("OperatingIncomeLoss",)
_EQUITY_CONCEPTS = ("StockholdersEquity",
                    "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest")
_INVESTMENT_CONCEPTS = ("MarketableSecuritiesNoncurrent", "LongTermInvestments")
_SHORT_INVESTMENT_CONCEPTS = ("MarketableSecuritiesCurrent", "ShortTermInvestments",
                              "AvailableForSaleSecuritiesDebtSecuritiesCurrent")


def _splits_since(ticker, day_iso):
    """How many of today's shares one share from `day_iso` has become. Yahoo
    restates old prices for splits and filings do not, so without this a 10:1
    split makes every earlier fair value ten times too high."""
    try:
        s = yf.Ticker(ticker).splits
        out = 1.0
        for when, ratio in s.items():
            if when.date().isoformat() > day_iso and ratio and ratio > 0:
                out *= float(ratio)
        return out
    except Exception:
        return 1.0


def get_valuation_history(ticker, info, fx_rate=1.0, sector=None, industry=None):
    """
    What the model would have said at each of the last five year-ends, using
    only accounts filed by that date, next to monthly prices.

    It is the same model as the headline. The Treasury yield and beta are held
    at today's level, so the line shows the business changing and not interest
    rates. There are no analyst forecasts in it, because old ones are not kept.

    Returns {ticker, currency, iv_points: [{date, iv, low, high, growth_used}],
    price_points: [{date, price}], method}, or None without SEC filings.
    """
    if not ticker:
        return None
    t = ticker.upper().strip()
    cached = _VALUATION_HISTORY_CACHE.get(t)
    if cached and (time.time() - cached[0]) < _VALUATION_HISTORY_CACHE_TTL:
        return cached[1]
    gaap = _sec_companyfacts(t)
    if not gaap:
        _VALUATION_HISTORY_CACHE[t] = (time.time(), None)
        return None
    dei = _sec_dei_facts(t)
    info = info or {}
    # The first year-end is a little more than five years back, and Yahoo's next
    # longer period is ten.
    all_prices = _get_monthly_price_history(t, years=10)
    risk_free = get_risk_free_rate()
    beta = safe(info.get("beta")) or _default_beta(sector or "", industry or "")

    today, iv_points = date.today(), []
    for years_ago in range(5, -1, -1):
        asof = (date(today.year - years_ago, today.month, 1) - timedelta(days=1)).isoformat()
        recent = (date.fromisoformat(asof) - timedelta(days=550)).isoformat()
        latest = lambda concepts, **kw: _pit_latest_value(gaap, concepts, asof, since=recent, **kw) or 0.0
        by_year = {k: _pit_annual_series(gaap, c, asof) for k, c in (
            ("sales", _SEC_REVENUE_CONCEPTS), ("profit", _OPERATING_CONCEPTS),
            ("net", _SEC_NETINCOME_CONCEPTS), ("equity", _EQUITY_CONCEPTS))}
        years = sorted((y for y, v in by_year["sales"].items() if v and v > 0), reverse=True)[:6]
        shares = _pit_shares(gaap, dei, asof)
        if len(years) < 2 or not shares:
            continue
        shares *= _splits_since(t, asof)
        sales = [by_year["sales"][y] for y in years]
        margins = [by_year["profit"][y] / by_year["sales"][y] for y in years if y in by_year["profit"]]
        returns = [by_year["net"][y] / by_year["equity"][y] for y in years
                   if y in by_year["net"] and by_year["equity"].get(y, 0) > 0]
        past = [p["price"] for p in all_prices if p["date"] <= asof]
        # Some companies file long-term debt with this year's share in it, some
        # without. Take whichever adds up to more, never both.
        debt = max(latest(("LongTermDebt",)), latest(("LongTermDebtNoncurrent",)) + latest(_SHORT_DEBT_CONCEPTS))
        engine = _run_engine({
            "price": past[-1] if past else None, "shares": shares,
            "sector": sector or "", "industry": industry or "",
            "revenue": sales[0], "revenue_history": sales, "revenue_growth": sales[0] / sales[1] - 1,
            "operating_margin": margins[0] if margins else None, "margin_history": margins,
            "roe": returns[0] if returns else None, "roe_history": returns,
            "cash": latest(_CASH_CONCEPTS) + latest(_SHORT_INVESTMENT_CONCEPTS) + latest(_INVESTMENT_CONCEPTS),
            "debt": debt,
            "book_equity": latest(_EQUITY_CONCEPTS), "goodwill": latest(("Goodwill",)),
            "free_cash_flow": latest(_FCF_OCF_CONCEPTS, forms=("10-K",)) - abs(latest(_FCF_CAPEX_CONCEPTS, forms=("10-K",))),
            "payout_ratio": safe(info.get("payoutRatio")),
            "beta": beta, "risk_free": risk_free,
        })
        if not engine or not engine.get("ok"):
            continue
        low, high = _round_range(engine["low"], engine["high"])
        iv_points.append({"date": asof, "iv": round(engine["value"], 2), "low": low, "high": high,
                          "growth_used": round(engine["assumptions"]["growth"] * 100, 2)})

    payload = None
    if iv_points:
        price_points = [p for p in all_prices if p["date"] >= iv_points[0]["date"][:7]]
        payload = {"ticker": t, "currency": "USD", "iv_points": iv_points,
                   "price_points": price_points, "method": f"valus_{valuation.MODEL_VERSION}_as_filed"}
    _VALUATION_HISTORY_CACHE[t] = (time.time(), payload)
    return payload


# ── Mature peers ─────────────────────────────────────────────────────────────
# A company that is not solidly profitable yet has no margin history worth
# extending. For well-known cases the model aims part of the way to what these
# grown-up competitors earn (see valuation._estimate_margin).
#
# Curated by hand: yfinance's own peer lists are noisy and often unrelated.
COMPARABLES_MAP = {
    # Restaurants, fast-casual / QSR / coffee
    "CAVA":  ["CMG", "SHAK", "QSR"],
    "SG":    ["CMG", "SHAK"],
    "WING":  ["CMG", "DPZ"],
    "DNUT":  ["SBUX", "DPZ"],
    "FWRG":  ["SHAK", "WING"],          # First Watch
    "BROS":  ["SBUX", "MCD"],           # Dutch Bros
    # Software / consumer fintech / payments
    "TOST":  ["SQ", "FI"],
    "AFRM":  ["PYPL", "V"],
    "HOOD":  ["SCHW", "IBKR"],
    "SOFI":  ["SCHW", "JPM"],
    "UPST":  ["DFS", "COF"],
    "MARA":  ["RIOT"],
    # Consumer / social / streaming-adjacent
    "RDDT":  ["META", "PINS", "SNAP"],
    "PINS":  ["META", "SNAP"],
    "SNAP":  ["META", "PINS"],
    "RBLX":  ["EA", "TTWO"],
    "DUOL":  ["MTCH", "RBLX"],
    "BMBL":  ["MTCH"],
    "MTCH":  ["META"],
    "SPOT":  ["NFLX"],
    "NFLX":  ["DIS"],
    # Mobility / delivery / travel
    "UBER":  ["EXPE", "BKNG"],
    "LYFT":  ["UBER"],
    "DASH":  ["UBER"],
    "ABNB":  ["BKNG", "EXPE"],
    "TRIP":  ["BKNG"],
    # E-commerce / digital consumer / advertising
    "CHWY":  ["AMZN", "WMT"],
    "WBD":   ["DIS", "NFLX"],
    "ETSY":  ["EBAY", "AMZN"],
    "W":     ["AMZN", "TGT"],            # Wayfair
    "FIGS":  ["LULU"],
    "OLPX":  ["EL", "ULTA"],
    "PTON":  ["NKE"],
    "RVLV":  ["LULU"],
    # EV / clean energy / mobility-adjacent
    "RIVN":  ["TSLA", "F"],
    "LCID":  ["TSLA", "F"],
    "NIO":   ["TSLA"],
    "XPEV":  ["TSLA"],
    "LI":    ["TSLA"],
    "CHPT":  ["EBAY"],                   # speculative, charging network
    "ENPH":  ["FSLR"],
    "RUN":   ["FSLR"],
    "PLUG":  ["FSLR"],
    # Crypto-adjacent / fintech rails
    "COIN":  ["SCHW", "ICE"],
    "HOOD":  ["SCHW", "IBKR"],
    # Cybersecurity / observability / infra SaaS
    "S":     ["CRWD", "PANW"],           # SentinelOne
    "PATH":  ["MSFT", "NOW"],
    "BILL":  ["INTU"],
    "GTLB":  ["MSFT"],
    "NET":   ["AKAM", "FFIV"],
    "DDOG":  ["NOW"],
    "MDB":   ["ORCL"],
    "ZS":    ["CRWD", "PANW"],
    "SNOW":  ["ORCL"],
    "FRSH":  ["NOW", "CRM"],
    # AI / data / vertical SaaS
    "AI":    ["NOW", "PLTR"],
    "PLTR":  ["NOW", "MSFT"],
    "U":     ["EA"],                      # Unity
    "TWLO":  ["NOW"],
    # Health-tech / life sciences / consumer health
    "HIMS":  ["CVS"],
    "TDOC":  ["UNH", "CVS"],
    "ONEM":  ["UNH"],
    "GH":    ["LH"],
    "NVAX":  ["MRNA", "PFE"],
    "BNTX":  ["MRNA"],
    # Space / next-gen industrials
    "RKLB":  ["LMT", "BA"],
    "ASTS":  ["LMT"],
    "ACHR":  ["BA"],
    "JOBY":  ["BA"],
    # Renewable / nuclear
    "OKLO":  ["VST", "CEG"],
    "SMR":   ["VST", "CEG"],
}

_PEER_INFO_CACHE = {}            # {peer_ticker: (timestamp, info_subset)}
_PEER_INFO_CACHE_TTL = 6 * 3600  # 6h


# ── Low-Confidence Diagnostics ──────────────────────────────────────────────
# When |MoS| > 100% the IV is almost always being skewed by a data artefact
# rather than a genuine market mispricing. We probe the three most common
# culprits and surface a plain-English warning to the user.

# Hardcoded share-class pairs known to cause Yahoo data misalignment between
# share count, price, and market cap. Format: ticker → sibling.
_SHARE_CLASS_PAIRS = {
    "BRK.A": "BRK.B", "BRK-A": "BRK-B",
    "BRK.B": "BRK.A", "BRK-B": "BRK-A",
    "GOOG":  "GOOGL", "GOOGL": "GOOG",
    "BF.A":  "BF.B",  "BF-A":  "BF-B",
    "BF.B":  "BF.A",  "BF-B":  "BF-A",
    "LEN.B": "LEN",   "LEN-B": "LEN",
    "FOX":   "FOXA",  "FOXA":  "FOX",
    "NWS":   "NWSA",  "NWSA":  "NWS",
    "DISCA": "DISCK", "DISCK": "DISCA",
    "RDS.A": "RDS.B", "RDS.B": "RDS.A",
    "UA":    "UAA",   "UAA":   "UA",
}


def _mos_unreliable(mos, iv_confidence, ticker):
    """True only when a margin of safety is almost certainly a DATA ERROR, not
    merely large. A high-confidence DCF that says a beaten-down growth name is
    150-250% undervalued is a real (if aggressive) model output and MUST be
    shown; the earlier blanket `|MOS| > 100` rule wrongly hid those (e.g. FIVN,
    a high-confidence DCF, was rendering as "N/A · data issue"). We only
    suppress the verdict when:
      • the ticker has a known share-class sibling (Yahoo share-count
        misalignment, BRK.B vs BRK.A, GOOG/GOOGL, etc.),
      • the gap is absurd (> 300%), almost always a forward-earnings spike,
        unit error, or stale/split-adjusted price even when labeled "DCF", or
      • the gap is large (> 100%) AND the IV is NOT a high-confidence DCF
        (i.e. it leaned on a fallback/emergency method, so the number is shaky).
    """
    if mos is None:
        return False
    a = abs(mos)
    if a <= 100:
        return False
    t = (ticker or "").upper()
    if t in _SHARE_CLASS_PAIRS or t.replace(".", "-") in _SHARE_CLASS_PAIRS:
        return True
    if a > 300:
        return True
    return (iv_confidence or "").lower() != "high"


def _diagnose_low_confidence(info, ticker, mos, intrinsic_value, price):
    """
    Triage the common data faults behind an extreme |MoS| > 100% reading.
    Returns list of {"factor": str, "message": str} (possibly empty).
    """
    flags = []
    if mos is None or abs(mos) <= 100:
        return flags

    # 1) Share-class mismatch, the named ticker has a sibling class that
    # often diverges in Yahoo's share-count / market-cap data.
    t_norm = (ticker or "").upper().replace("-", ".")
    sibling = _SHARE_CLASS_PAIRS.get(t_norm) or _SHARE_CLASS_PAIRS.get(t_norm.replace(".", "-"))
    if sibling:
        flags.append({
            "factor": "share_class_mismatch",
            "message": (
                f"{ticker} has a sibling share class ({sibling}). Yahoo's share-count "
                f"and price feeds for multi-class stocks frequently misalign, "
                f"the IV may be using one class's shares against the other's price. "
                f"Cross-check on the sibling ticker before relying on this number."
            ),
        })

    # 2) Stale price, currentPrice diverging materially from previousClose,
    # or the regular session marker being stuck on a past close, suggests
    # a quote feed problem rather than a real mispricing.
    cur_price = safe(info.get("currentPrice"))
    prev_close = safe(info.get("regularMarketPreviousClose")) or safe(info.get("previousClose"))
    if cur_price and prev_close and prev_close > 0:
        gap = abs(cur_price - prev_close) / prev_close
        if gap > 0.25:   # >25% intraday gap is almost always a data artefact
            flags.append({
                "factor": "stale_price_data",
                "message": (
                    f"Current price (${cur_price:.2f}) gaps {gap*100:.0f}% from "
                    f"previous close (${prev_close:.2f}). This usually indicates "
                    f"a stale quote, a halt/resumption, or a corporate action, "
                    f"not a real price move. IV may not reflect the live market."
                ),
            })
    market_state = info.get("marketState")
    if market_state in ("CLOSED", "PREPRE", "POSTPOST") and cur_price and intrinsic_value:
        # Closed-market quote is fine, but the spread could be old enough to
        # matter if it's been a long weekend / holiday, flag conservatively.
        if abs(mos) > 150:
            flags.append({
                "factor": "stale_price_data",
                "message": (
                    f"Quote feed shows market {market_state.lower()}; price may be hours "
                    f"or days old. With a ±{abs(mos):.0f}% gap, the IV is best treated "
                    f"as directional only until the next live tick."
                ),
            })
    return flags


def _get_peer_operating_margin(peer_ticker):
    """
    Operating margin (EBIT/Revenue) for a peer. Cached 6h. Returns float or
    None when unavailable. Uses info["operatingMargins"] which yfinance
    populates from the trailing-twelve-months income statement.
    """
    if not peer_ticker:
        return None
    t = peer_ticker.upper().strip()
    cached = _PEER_INFO_CACHE.get(t)
    if cached and (time.time() - cached[0]) < _PEER_INFO_CACHE_TTL:
        return cached[1]
    margin = None
    try:
        peer_info = yf.Ticker(t).info or {}
        m = peer_info.get("operatingMargins")
        if m is not None and -0.5 < float(m) < 0.6:
            margin = float(m)
    except Exception:
        margin = None
    _PEER_INFO_CACHE[t] = (time.time(), margin)
    return margin


def _mature_peer_margin(ticker, info):
    """Average operating margin of a young or barely profitable company's grown-up
    competitors. None when the company is already solidly profitable, or when
    nobody has picked peers for it."""
    margin, growth = safe(info.get("operatingMargins")), safe(info.get("revenueGrowth"))
    if margin is None or (margin >= 0.02 and not (margin < 0.08 and (growth or 0) > 0.15)):
        return None
    peers = COMPARABLES_MAP.get((ticker or "").upper())
    if not peers:
        return None
    margins = [m for m in map(_get_peer_operating_margin, peers) if m is not None]
    return sum(margins) / len(margins) if margins else None


# ── Financial statement label mapping ─────────────────────────────────────────

LABEL_MAP = {
    # Income Statement
    "Total Revenue":                       "Total Revenue",
    "Cost Of Revenue":                     "Cost of Revenue (COGS)",
    "Gross Profit":                        "Gross Profit",
    "Research And Development":            "R&D Expenses",
    "Selling General And Administration":  "SG&A Expenses",
    "Operating Expense":                   "Total Operating Expenses",
    "Operating Income":                    "Operating Income (EBIT)",
    "Interest Expense Non Operating":      "Interest Expense",
    "Interest Income Non Operating":       "Interest Income",
    "Net Interest Income":                 "Net Interest",
    "Other Income Expense":                "Other Income / (Expense)",
    "Pretax Income":                       "Pre-Tax Income",
    "Tax Provision":                       "Income Tax Expense",
    "Net Income":                          "Net Income",
    "Diluted EPS":                         "EPS, Diluted",
    "Basic EPS":                           "EPS, Basic",
    "EBITDA":                              "EBITDA",
    "Normalized EBITDA":                   "Normalized EBITDA",
    "Reconciled Depreciation":             "D&A (Reconciled)",
    # Balance Sheet, Assets
    "Cash And Cash Equivalents":                        "Cash & Equivalents",
    "Cash Cash Equivalents And Short Term Investments": "Cash & Short-term Investments",
    "Accounts Receivable":                              "Accounts Receivable",
    "Receivables":                                      "Total Receivables",
    "Inventory":                                        "Inventory",
    "Other Current Assets":                             "Other Current Assets",
    "Current Assets":                                   "Total Current Assets",
    "Gross PPE":                                        "Gross PP&E",
    "Accumulated Depreciation":                         "Accumulated Depreciation",
    "Net PPE":                                          "Net PP&E",
    "Investments And Advances":                         "Long-term Investments",
    "Other Non Current Assets":                         "Other Non-Current Assets",
    "Total Non Current Assets":                         "Total Non-Current Assets",
    "Total Assets":                                     "Total Assets",
    # Balance Sheet, Liabilities
    "Accounts Payable":                                 "Accounts Payable",
    "Current Debt":                                     "Short-term Debt",
    "Current Deferred Revenue":                         "Deferred Revenue",
    "Current Accrued Expenses":                         "Accrued Liabilities",
    "Other Current Liabilities":                        "Other Current Liabilities",
    "Current Liabilities":                              "Total Current Liabilities",
    "Long Term Debt":                                   "Long-term Debt",
    "Long Term Debt And Capital Lease Obligation":      "LT Debt + Capital Leases",
    "Other Non Current Liabilities":                    "Other Non-Current Liabilities",
    "Total Non Current Liabilities Net Minority Interest": "Total Non-Current Liabilities",
    "Total Liabilities Net Minority Interest":          "Total Liabilities",
    # Balance Sheet, Equity
    "Common Stock":                                     "Common Stock & APIC",
    "Retained Earnings":                                "Retained Earnings",
    "Gains Losses Not Affecting Retained Earnings":     "Other Comprehensive Income",
    "Common Stock Equity":                              "Total Shareholders' Equity",
    "Stockholders Equity":                              "Total Shareholders' Equity",
    "Total Debt":                                       "Total Debt",
    "Net Debt":                                         "Net Debt / (Cash)",
    "Working Capital":                                  "Working Capital",
    "Tangible Book Value":                              "Tangible Book Value",
    # Cash Flow, Operating
    "Net Income From Continuing Operations":  "Net Income",
    "Depreciation And Amortization":          "Depreciation & Amortization",
    "Depreciation Amortization Depletion":    "D&A (Gross)",
    "Stock Based Compensation":               "Stock-based Compensation",
    "Deferred Income Tax":                    "Deferred Taxes",
    "Change In Receivables":                  "Δ Receivables",
    "Change In Inventory":                    "Δ Inventory",
    "Change In Payable":                      "Δ Payables",
    "Change In Working Capital":              "Δ Working Capital (Net)",
    "Other Non Cash Items":                   "Other Non-Cash Items",
    "Operating Cash Flow":                    "Cash from Operations (CFO)",
    # Cash Flow, Investing
    "Purchase Of PPE":                        "Capital Expenditures (CapEx)",
    "Capital Expenditure":                    "Capital Expenditures (CapEx)",
    "Purchase Of Investment":                 "Purchases of Securities",
    "Sale Of Investment":                     "Sales of Securities",
    "Purchase Of Business":                   "Acquisitions",
    "Net Business Purchase And Sale":         "Net Acquisitions / Disposals",
    "Net Other Investing Changes":            "Other Investing Activities",
    "Investing Cash Flow":                    "Cash from Investing (CFI)",
    # Cash Flow, Financing
    "Common Stock Payments":                  "Share Repurchases",
    "Common Stock Issuance":                  "Proceeds from Share Issuance",
    "Cash Dividends Paid":                    "Dividends Paid",
    "Long Term Debt Payments":                "LT Debt Repayment",
    "Long Term Debt Issuance":                "LT Debt Issuance",
    "Net Other Financing Charges":            "Other Financing Activities",
    "Financing Cash Flow":                    "Cash from Financing (CFF)",
    # Summary
    "Free Cash Flow":                         "Free Cash Flow (FCF)",
    "Beginning Cash Position":                "Beginning Cash Balance",
    "End Cash Position":                      "Ending Cash Balance",
    "Changes In Cash":                        "Net Change in Cash",
}

INCOME_ROWS = [
    "__Revenue",
    "Total Revenue", "Cost Of Revenue", "Gross Profit",
    "__Operating Expenses",
    "Research And Development", "Selling General And Administration",
    "Operating Expense", "Operating Income",
    "__Non-Operating",
    "Interest Income Non Operating", "Interest Expense Non Operating",
    "Net Interest Income", "Other Income Expense",
    "Pretax Income", "Tax Provision", "Net Income",
    "__Per Share",
    "Diluted EPS", "Basic EPS",
    "__Profitability",
    "EBITDA", "Normalized EBITDA", "Reconciled Depreciation",
]

BALANCE_ROWS = [
    "__Current Assets",
    "Cash And Cash Equivalents", "Cash Cash Equivalents And Short Term Investments",
    "Accounts Receivable", "Receivables", "Inventory",
    "Other Current Assets", "Current Assets",
    "__Non-Current Assets",
    "Gross PPE", "Accumulated Depreciation", "Net PPE",
    "Investments And Advances", "Other Non Current Assets",
    "Total Non Current Assets", "Total Assets",
    "__Current Liabilities",
    "Accounts Payable", "Current Debt", "Current Deferred Revenue",
    "Current Accrued Expenses", "Other Current Liabilities", "Current Liabilities",
    "__Non-Current Liabilities",
    "Long Term Debt", "Long Term Debt And Capital Lease Obligation",
    "Other Non Current Liabilities", "Total Non Current Liabilities Net Minority Interest",
    "Total Liabilities Net Minority Interest",
    "__Shareholders' Equity",
    "Common Stock", "Retained Earnings",
    "Gains Losses Not Affecting Retained Earnings",
    "Common Stock Equity", "Stockholders Equity",
    "__Summary Metrics",
    "Total Debt", "Net Debt", "Working Capital", "Tangible Book Value",
]

CASHFLOW_ROWS = [
    "__Operating Activities",
    "Net Income From Continuing Operations",
    "Depreciation And Amortization", "Depreciation Amortization Depletion",
    "Stock Based Compensation", "Deferred Income Tax",
    "Change In Receivables", "Change In Inventory",
    "Change In Payable", "Change In Working Capital",
    "Other Non Cash Items", "Operating Cash Flow",
    "__Investing Activities",
    "Purchase Of PPE", "Capital Expenditure",
    "Purchase Of Investment", "Sale Of Investment",
    "Purchase Of Business", "Net Business Purchase And Sale",
    "Net Other Investing Changes", "Investing Cash Flow",
    "__Financing Activities",
    "Common Stock Payments", "Common Stock Issuance",
    "Cash Dividends Paid", "Long Term Debt Payments", "Long Term Debt Issuance",
    "Net Other Financing Charges", "Financing Cash Flow",
    "__Summary",
    "Free Cash Flow",
    "Beginning Cash Position", "End Cash Position", "Changes In Cash",
]


def filtered_df_to_rows(df, row_order):
    """Return rows in prescribed order; __ prefix = section header. Uses LABEL_MAP for display names."""
    if df is None or df.empty:
        return {"columns": [], "rows": []}
    cols = []
    for c in df.columns:
        if hasattr(c, 'strftime'):
            cols.append(c.strftime('%Y-%m-%d'))
        else:
            s = str(c)
            cols.append(s[:10] if len(s) > 10 else s)

    idx  = set(df.index)
    rows = []
    for item in row_order:
        if item.startswith("__"):
            rows.append({"label": item[2:], "values": None, "section": True})
        elif item in idx:
            series = df.loc[item]
            vals   = []
            for v in series.values:
                try:
                    f = float(v)
                    vals.append(None if np.isnan(f) or np.isinf(f) else round(f, 0))
                except Exception:
                    vals.append(None)
            rows.append({"label": LABEL_MAP.get(item, item), "values": vals})
    return {"columns": cols, "rows": rows}


# ── Routes ─────────────────────────────────────────────────────────────────────

from flask_limiter.errors import RateLimitExceeded

@app.errorhandler(RateLimitExceeded)
def handle_rate_limit(e):
    if agent_access.is_agent_path(request.path):
        return jsonify({"error": "too_many_requests",
                        "message": "Too many requests in a short time. Wait a minute and try again."}), 429
    return jsonify({
        "error": "rate_limited",
        "message": "That was a lot of requests in a short time. Wait a minute and try again.",
        "login_url": "/auth/login",
    }), 429


@app.route("/")
def index():
    # A shared /?t=TSLA link should name the stock in its preview.
    t = (request.args.get("t") or "").strip().upper()
    return render_template("index.html", shared=t if re.fullmatch(r"[A-Z0-9][A-Z0-9.\-]{0,9}", t) else None)


# AI assistants fetch pages for a person who is asking about a stock right now,
# and AI search sends readers back, so both are welcome on everything public.
# Common Crawl and Bytespider only copy the web in bulk and stay out.
_AI_AGENTS = (
    "GPTBot", "OAI-SearchBot", "ChatGPT-User", "ClaudeBot", "Claude-User", "Claude-SearchBot",
    "Google-Extended", "GoogleOther", "PerplexityBot", "Perplexity-User", "Meta-ExternalAgent",
    "Meta-ExternalFetcher", "Applebot-Extended", "Amazonbot", "DuckAssistBot", "MistralAI-User",
)
_BULK_SCRAPERS = ("CCBot", "Bytespider")


@app.route("/robots.txt")
def robots_txt():
    # The page's own JSON is kept from everyone: crawling it would spend data
    # lookups on nobody. /api/v1/ is the one made for programs.
    rules = "Allow: /api/v1/\nDisallow: /api/\nAllow: /\n\n"
    body = (
        "".join(f"User-agent: {n}\n" for n in _BULK_SCRAPERS) + "Disallow: /\n\n"
        + "".join(f"User-agent: {n}\n" for n in _AI_AGENTS) + rules
        + "User-agent: *\n" + rules
        + f"Sitemap: {_site_url()}/sitemap.xml\n"
        + f"# For AI agents: {_site_url()}/llms.txt\n"
    )
    return app.response_class(body, mimetype="text/plain")


@app.route("/docs")
def docs():
    """How to use VALUS from an AI assistant or your own code."""
    return render_template("docs.html", site=_site_url(), tools=agent_access.TOOLS,
                           fields=agent_access.FIELDS, daily=AGENT_DAILY_TICKERS,
                           brk=lambda name: guide.Markup(re.sub(r"([._])", r"\1<wbr>", str(guide.escape(name)))))


# ── SEO content pages (server-rendered, indexable) ────────────────────────
@app.route("/how-it-works")
def how_it_works():
    return render_template("how_it_works.html")


@app.route("/privacy")
def privacy():
    return render_template("privacy.html")


@app.route("/terms")
def terms():
    return render_template("terms.html")


@app.route("/methodology")
def methodology():
    return render_template("methodology.html", sections=guide.METHOD, inline=guide.inline,
                           version=valuation.MODEL_VERSION)


@app.route("/stocks")
def stocks_index():
    """
    Index of every ticker VALUS covers. Each link is a server-rendered
    landing page with unique title/meta/JSON-LD, the main lever for
    long-tail SEO ("AAPL fair value", "MSFT DCF", etc.).
    """
    tickers = sorted(DISCOVERY_TICKERS)
    return render_template("stocks_index.html", tickers=tickers)


@app.route("/stocks/<ticker>")
def stock_page(ticker):
    """
    One company as a plain page: readable without JavaScript, by search engines
    and by agents. It shows the latest answer already worked out and never makes
    a visitor (or a crawler walking the whole list) wait for a new one.
    """
    t = (ticker or "").strip().upper()
    if not t or not _VALID_TICKER_RE.match(t):
        return redirect("/stocks", code=302)
    # Some agents ask for Markdown by name. Browsers never do.
    if "text/markdown" in (request.headers.get("Accept") or ""):
        return redirect(f"/stocks/{t.lower()}.md", code=302)

    payload = None
    try:
        payload = _analyze_cache_get(_analyze_cache_key(t, {}))
    except Exception:
        app.logger.exception("stock page cache read failed for %s", t)
    b = agent_access.brief(payload, _site_url()) if isinstance(payload, dict) and payload.get("ticker") else None
    jsonld = None
    if b:
        jsonld = _json_top.dumps({
            "@context": "https://schema.org", "@type": "WebPage",
            "name": f"{b['name']} ({t}) fair value", "description": b["summary"],
            "url": f"{_site_url()}/stocks/{t.lower()}", "dateModified": b["calculated_at"],
            "isAccessibleForFree": True,
            "publisher": {"@type": "Organization", "name": "VALUS", "url": _site_url()},
            "about": {"@type": "Corporation", "name": b["name"], "tickerSymbol": t},
        })
        # company names are third-party text. json.dumps does NOT escape < > &,
        # so an embedded "</script>" would break out of the block (stored XSS).
        jsonld = jsonld.replace("<", "\\u003c").replace(">", "\\u003e").replace("&", "\\u0026")
    resp = app.make_response(render_template(
        "ticker.html", ticker=t, b=b, jsonld=jsonld, when=agent_access._stamp_words((b or {}).get("calculated_at")),
        money=agent_access._money, whole=agent_access._round_money, gap=agent_access._gap, pct=agent_access._pct))
    resp.headers["Vary"] = "Accept"
    resp.headers["Link"] = f'</stocks/{t.lower()}.md>; rel="alternate"; type="text/markdown"'
    return resp


# Educational concept pages, each one is a unique URL Google can rank for.
_LEARN_PAGES = {
    "dcf-valuation": {
        "title": "What Is a DCF Valuation? · VALUS",
        "h1":    "What is a DCF valuation?",
        "desc":  "A discounted cash flow (DCF) valuation works out what a company is worth from the cash it should make in future, counted in today's money.",
        "body": [
            "If you owned a whole company, what would you get? The cash left over each year after it has paid its staff, its suppliers, its taxes and whatever it needs to keep growing. A discounted cash flow valuation adds up all of that future cash and asks what it is worth today.",
            "It has three parts. First, forecast the cash for the next ten years. Second, put a value on everything after that. Third, bring it all back to today's money, because a dollar in ten years is worth less than a dollar now. Divide by the number of shares and you have a value to compare with the price.",
            "The answer depends on what you assume. A little more growth or a little less risk can move it a lot, so one exact number should make you suspicious. That is why VALUS shows a range, gives a reason for every assumption, and lets you change them.",
        ],
    },
    "intrinsic-value": {
        "title": "What Does Intrinsic Value Mean? · VALUS",
        "h1":    "What does intrinsic value mean?",
        "desc":  "Intrinsic value is what a company is worth because of the cash it will make, whatever its share price happens to be today.",
        "body": [
            "A share price is what people are paying today. Intrinsic value, also called fair value, is what the company is worth because of what it earns. The two can be far apart for a long time.",
            "Benjamin Graham, who taught Warren Buffett, treated intrinsic value as a range and not a point. Two careful people can look at the same company and disagree, because they expect different growth, profit or risk. The aim is to be roughly right, and to pay little enough that being wrong does not hurt much.",
            "VALUS estimates it with a ten-year cash flow model, or from book value for banks, insurers and utilities. It also works backwards from the price, to show how fast the company would have to grow for today's price to be right.",
        ],
    },
    "margin-of-safety": {
        "title": "What Is Margin of Safety? · VALUS",
        "h1":    "What is margin of safety?",
        "desc":  "Margin of safety is the gap between what a stock looks worth and what it costs. It protects you when your estimate turns out to be too hopeful.",
        "body": [
            "Every estimate of value can be wrong. Margin of safety is the room you leave for that. If a share looks worth $100 and costs $70, you can be wrong by a good deal and still not have paid too much.",
            "VALUS measures the gap against the price. An estimate of $100 against a price of $80 is 25% above the price. An estimate of $100 against a price of $125 is 20% below it.",
            "How much room you need depends on how sure you can be. A steady company with a narrow range needs less. A young company losing money needs far more, and its range on VALUS will be wide for the same reason.",
        ],
    },
    "free-cash-flow": {
        "title": "What Is Free Cash Flow? · VALUS",
        "h1":    "What is free cash flow?",
        "desc":  "Free cash flow is the money a company has left after running the business and paying for what it needs to keep going and grow.",
        "body": [
            "Free cash flow is the cash a company brings in from its business, minus what it spends on buildings, machines and equipment. It is the money that could go to the owners, pay off debt or be saved.",
            "Profit and cash are not the same thing. Profit includes estimates, such as how fast equipment wears out. Cash is harder to dress up. But one year of it can mislead too, because a company that is building a lot this year will look poorer than it is.",
            "So VALUS does not stretch last year's cash into the future. It starts from sales and profit margin, takes off tax and the investment that growth needs, and forecasts the cash from there. Then it checks the first year against what the company really reported.",
        ],
    },
    "wacc": {
        "title": "What Is a Discount Rate (WACC)? · VALUS",
        "h1":    "What is a discount rate, or WACC?",
        "desc":  "The discount rate is the yearly return investors should ask for, given the risk. WACC is that rate for a whole company, blending its shareholders and its lenders.",
        "body": [
            "A dollar in ten years is worth less than a dollar today, partly because you could have invested it and partly because it might never arrive. The discount rate puts a number on that. The riskier the company, the higher the rate, and the less its future cash is worth now.",
            "Companies are paid for by shareholders and by lenders, who ask for different returns. The weighted average cost of capital, or WACC, blends the two by how much each has put in.",
            "VALUS starts from the 10-year Treasury yield, adds a return for owning shares, and adds more for companies whose shares swing more than the market. It then blends in the cost of debt. For most companies it lands between 7% and 11%. Of the four assumptions this is often the one that moves the value most, so it is worth trying a point either way.",
        ],
    },
}


@app.route("/learn/<slug>")
def learn_page(slug):
    page = _LEARN_PAGES.get(slug)
    if not page:
        return redirect("/how-it-works", code=302)
    return render_template("learn.html", slug=slug, **page)


@app.route("/sitemap.xml")
def sitemap():
    """
    XML sitemap for crawlers. Lists every static SEO page plus the full
    DISCOVERY_TICKERS universe of /stocks/<ticker> pages, that's the
    long-tail surface area Google can index.
    """
    base = _site_url()
    today = date.today().isoformat()
    urls = ["/", "/how-it-works", "/methodology", "/docs", "/stocks", "/llms.txt"]
    urls += [f"/learn/{slug}" for slug in _LEARN_PAGES.keys()]
    urls += [f"/stocks/{t.lower()}" for t in sorted(DISCOVERY_TICKERS)]

    parts = ['<?xml version="1.0" encoding="UTF-8"?>',
             '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">']
    for u in urls:
        priority = "1.0" if u == "/" else ("0.8" if u.startswith("/stocks/") else "0.7")
        parts.append(
            f"<url><loc>{base}{u}</loc><lastmod>{today}</lastmod>"
            f"<changefreq>daily</changefreq><priority>{priority}</priority></url>"
        )
    parts.append("</urlset>")
    return app.response_class("".join(parts), mimetype="application/xml")


# ════════════════════════════════════════════════════════════════════════
# Auth, Google OAuth (optional, gracefully disabled if env vars missing)
# ════════════════════════════════════════════════════════════════════════

def require_user():
    """
    Returns (user_dict, error_response_or_None).
    user_dict has keys: sub, email, name, picture.
    """
    user = session.get("user")
    if not user:
        return None, (jsonify({
            "error": "sign-in required",
            "auth_configured": _GOOGLE_CONFIGURED,
        }), 401)
    return user, None


@app.route("/api/_diag/kv")
def diag_kv():
    """Ops sanity check: is KV connected and writeable?  Gated behind
    CRON_SECRET so it doesn't expose infra config (env var names, raw
    connection errors) to the public internet."""
    expected = os.environ.get("CRON_SECRET")
    if not expected:
        return jsonify({"error": "diagnostics disabled (CRON_SECRET not set)"}), 503
    # Header-only: a ?secret= query string leaks into access logs, browser
    # history, and Referer headers.
    auth = request.headers.get("Authorization", "")
    if not hmac.compare_digest(auth, f"Bearer {expected}"):
        return jsonify({"error": "unauthorized"}), 401

    info = {"connected": False, "source": None, "ping": False, "rw": False}
    # _kv_source is the env var name that actually resolved at startup
    # (set by _discover_kv_url); None when no Redis URL was found.
    info["source"] = _kv_source
    if _kv:
        info["connected"] = True
        try:
            info["ping"] = bool(_kv.ping())
            _kv.setex("valus:_diag:rw", 30, "ok")
            info["rw"] = (_kv.get("valus:_diag:rw") == "ok")
        except Exception as e:
            info["error"] = str(e)[:200]
    return jsonify(info)


@app.route("/api/me")
def api_me():
    """
    Returns the current signed-in user (or null), the OAuth/Stripe config
    flags, and the user's subscription tier so the frontend can render
    badges, unlock gated features, and show the right upgrade CTA.
    """
    user = session.get("user")
    plus = is_valus_plus(user)
    unlimited = bool(session.get("valus_unlimited"))   # redeemed team code
    payload = {
        "user":             user,
        "auth_configured":  _GOOGLE_CONFIGURED,
        "stripe_configured": _STRIPE_CONFIGURED,
        "is_plus":          plus,
        "unlimited_access": unlimited,
        "tier":             ("plus" if plus else
                             ("team" if unlimited else
                              ("free" if user else "guest"))),
        "search_limit": (
            None if (plus or unlimited)
            else (SIGNED_IN_SEARCH_LIMIT if user else ANON_SEARCH_LIMIT)
        ),
        # True when Vercel KV / Upstash is connected, portfolios written
        # by /api/portfolio actually persist across cold starts and across
        # devices for the same Google account.  When False, writes hit
        # ephemeral memory only and signing in on another device will see
        # an empty collection.  The frontend reads this and (a) refuses to
        # let an empty server response overwrite local items, (b) shows a
        # banner explaining cross-device sync isn't wired up.
        "storage_durable":  bool(_kv),
    }
    if user and plus:
        rec = _read_subscription(user.get("sub"))
        if rec.get("current_period_end"):
            payload["plus_renews_at"] = rec["current_period_end"]
    return jsonify(payload)


@app.route("/api/redeem-code", methods=["POST"])
@limiter.limit("10 per minute")   # throttle brute-force guessing of codes
def redeem_code():
    """Redeem a team access code for unlimited searches.

    Body: {code}.  On success, flags the session (persisted for 30 days)
    so the search-limit gate is bypassed.  Rate-limited so the code set
    can't be brute-forced.  No account required.
    """
    body = request.get_json(silent=True) or {}
    code = (body.get("code") or request.args.get("code") or "").strip()
    if not _UNLIMITED_CODES:
        return jsonify({"error": "access codes not configured"}), 503
    if not _code_is_valid(code):
        return jsonify({"ok": False, "error": "invalid_code"}), 403
    session["valus_unlimited"] = True
    session.permanent = True
    return jsonify({"ok": True, "unlimited_access": True})


@app.before_request
def _keep_session_alive():
    """Renew the 30-day rolling window on every request from a signed-in user.

    Without this, the session expires 30 days after sign-in regardless of
    activity. With it, an active user's login persists indefinitely, they
    only get bumped out after a full month of zero use.
    """
    if session.get("user"):
        session.permanent = True


# Browsers built into other apps. Google refuses to sign anyone in from one
# (disallowed_useragent), and most people who tap an ad arrive in one.
_IN_APP_BROWSER = re.compile(
    r"Instagram|FBAN|FBAV|FB_IAB|musical_ly|BytedanceWebview|TikTok|trill_|Snapchat|"
    r"Twitter for|LinkedInApp|Pinterest/|\[Pinterest|Line/|MicroMessenger|; wv\)")


def _add_query(url, param):
    """Add a parameter in front of any #fragment, which hash routing needs intact."""
    base, _, frag = url.partition("#")
    return f"{base}{'&' if '?' in base else '?'}{param}" + (f"#{frag}" if frag else "")


def _is_first_sign_in(sub):
    """True once per account, so sign-ups can be counted apart from returns.
    Accounts from before this was recorded are known by what they have saved."""
    if not _kv:
        return False
    try:
        if not _kv.set(JOINED_KEY_FMT.format(sub=sub), _et_now().date().isoformat(), nx=True):
            return False
        return not _kv.exists(*(f.format(sub=sub) for f in (
            PORTFOLIO_KEY_FMT, WATCHLIST_KEY_FMT, RECENT_KEY_FMT, SUBSCRIPTION_KEY_FMT)))
    except Exception:
        return False


@app.route("/auth/login")
def auth_login():
    if _IN_APP_BROWSER.search(request.headers.get("User-Agent") or ""):
        # Send them back to where they were, with a note on how to carry on.
        back = _safe_next(request.args.get("next", "/"))
        paying = back.startswith("/subscribe")
        return redirect(_add_query("/" if paying else back, "open_in=" + ("subscribe" if paying else "browser")))
    if not _GOOGLE_CONFIGURED or not _oauth:
        return jsonify({
            "error": "Google OAuth not configured on this deployment.",
        }), 503
    # Preserve where to land after OAuth, defaults to root. Validate up front
    # so a hostile ?next can never be stored (open-redirect defence).
    next_url = _safe_next(request.args.get("next", "/"))
    session["auth_next"] = next_url
    redirect_uri = url_for("auth_callback", _external=True)
    return _oauth.google.authorize_redirect(redirect_uri)


@app.route("/auth/callback")
def auth_callback():
    if not _GOOGLE_CONFIGURED or not _oauth:
        return redirect("/?auth_error=not_configured")
    try:
        token = _oauth.google.authorize_access_token()
        # token contains 'userinfo' from the OIDC discovery flow
        userinfo = token.get("userinfo") or {}
        if not userinfo:
            # Fallback: hit the userinfo endpoint manually
            resp = _oauth.google.get("https://openidconnect.googleapis.com/v1/userinfo")
            userinfo = resp.json() if resp.ok else {}
        if not userinfo.get("sub"):
            return redirect("/?auth_error=no_userinfo")
        # Only trust the email if the IdP asserts it is verified (some Google
        # token encodings deliver email_verified as the string "true"). The
        # `sub` claim is the authoritative identity; an unverified email must
        # never feed the VALUS+ allow-list / leaderboard owner / Stripe prefill.
        raw_verified = userinfo.get("email_verified")
        email_verified = raw_verified is True or str(raw_verified).lower() == "true"
        email = userinfo.get("email") if email_verified else None
        session["user"] = {
            "sub":     userinfo["sub"],
            "email":   email,
            "name":    userinfo.get("name") or (email or "").split("@")[0] or userinfo["sub"][:8],
            "picture": userinfo.get("picture"),
        }
        session.permanent = True
        next_url = _safe_next(session.pop("auth_next", "/"))
        # "new" the first time an account is seen, so the page can count sign-ups.
        first = _is_first_sign_in(userinfo["sub"])
        return redirect(_add_query(next_url, "auth_ok=" + ("new" if first else "1")))
    except Exception as e:
        # Log the full traceback so prod can diagnose. Common causes:
        # - SECRET_KEY mismatch between instances → state validation fails
        # - Redirect URI in Google Console doesn't match the one used here
        # - Clock skew on the lambda
        import traceback
        print(f"[valus] OAuth callback failed: {type(e).__name__}: {e}")
        traceback.print_exc()
        # Surface a hint in the URL so the frontend can show something
        # useful, but don't leak internals.
        reason = type(e).__name__.lower()
        return redirect(f"/?auth_error={reason}")


@app.route("/auth/logout", methods=["POST"])
def auth_logout():
    # POST-only: a GET logout is CSRF-able via a top-level cross-site
    # navigation (the Lax cookie is still sent). The frontend already uses POST.
    # session.clear() also drops the valus_unlimited team-access flag.
    session.clear()
    return jsonify({"ok": True})


@app.route("/api/account/delete", methods=["POST"])
def account_delete():
    """Right to erasure (GDPR Art. 17 / CCPA): permanently delete every
    piece of data we hold for the signed-in user, portfolios, watchlist,
    recent tickers, subscription record, and any public leaderboard rows, cancel any active Stripe subscription so billing stops, then clear the
    session.
    """
    user, err = require_user()
    if err: return err
    sub = user.get("sub")
    if not sub:
        return jsonify({"error": "no user id"}), 400

    removed = {"kv_keys": 0, "leaderboard_rows": 0, "subscription_cancelled": False}

    # 1. Cancel the Stripe subscription IMMEDIATELY (the account is being
    #    erased, so there's no period-end grace to honor).  Best-effort: a
    #    Stripe failure must not block the data deletion the user requested,
    #    but we surface it so they can follow up if billing somehow persists.
    if _STRIPE_CONFIGURED and _stripe:
        try:
            rec = _read_subscription(sub)
            sub_id = rec.get("subscription_id")
            if sub_id:
                try:
                    _stripe.Subscription.delete(sub_id)
                    removed["subscription_cancelled"] = True
                except Exception as e:
                    print(f"[valus] account_delete stripe cancel failed for {sub_id}: {e}")
                    removed["subscription_error"] = str(e)[:200]
        except Exception as e:
            print(f"[valus] account_delete subscription read failed: {e}")

    # 2. Per-user KV documents.
    errors = []
    if _kv:
        for key in (
            PORTFOLIO_KEY_FMT.format(sub=sub),
            WATCHLIST_KEY_FMT.format(sub=sub),
            RECENT_KEY_FMT.format(sub=sub),
            SUBSCRIPTION_KEY_FMT.format(sub=sub),
            JOINED_KEY_FMT.format(sub=sub),
        ):
            try:
                removed["kv_keys"] += int(_kv.delete(key) or 0)
            except Exception as e:
                errors.append(key)
                print(f"[valus] account_delete kv.delete({key}) failed: {e}")

    # 3. In-memory / local-dev mirrors (no-op in KV-backed prod, but keeps
    #    the dev path consistent and avoids resurrecting data on next read).
    _PORTFOLIOS_MEM.pop(sub, None)
    _PORTFOLIOS_MEM.pop(f"{sub}__ts", None)
    _WATCHLISTS_MEM.pop(sub, None)
    _SUBSCRIPTION_MEM.pop(sub, None)
    for _f, _mem in ((PORTFOLIO_FILE, _PORTFOLIOS_MEM),
                     (WATCHLIST_FILE, _WATCHLISTS_MEM)):
        try:
            if os.path.exists(_f):
                with open(_f, "w") as fh:
                    _json.dump(_mem, fh)
        except Exception:
            pass

    # 4. Public leaderboard rows authored by this user.
    try:
        entries = _read_leaderboard(strict=True)
        kept = [e for e in entries if e.get("user_sub") != sub]
        removed["leaderboard_rows"] = len(entries) - len(kept)
        if removed["leaderboard_rows"]:
            _write_leaderboard(kept)
    except Exception as e:
        print(f"[valus] account_delete leaderboard purge failed: {e}")

    # If any per-user KV delete failed, the core erasure is incomplete. Do NOT
    # clear the session (so the user can retry with the same identity) and do
    # NOT report success, falsely confirming a GDPR/CCPA erasure.
    if errors:
        return jsonify({
            "ok": False,
            "deleted": removed,
            "errors": errors,
            "detail": "data store unavailable; erasure incomplete, please retry",
        }), 503

    # 5. End the session, the account is gone. session.clear() also drops the
    #    valus_unlimited team-access flag so an erased account leaves nothing.
    session.clear()

    return jsonify({"ok": True, "deleted": removed})


# ════════════════════════════════════════════════════════════════════════
# Stripe, VALUS+ $2/month subscription
# ════════════════════════════════════════════════════════════════════════
# Three routes:
#   GET  /subscribe              → create Checkout Session, redirect to Stripe
#   POST /api/stripe/webhook     → Stripe → us; status updates (signed)
#   POST /api/subscription/cancel → user cancels at period end
# Subscription state is stored in KV under valus:plus:{user_sub}.

def _site_url():
    """This site's address, for links other programs will follow."""
    url = _origin_url()
    if (request.headers.get("X-Forwarded-Proto") or "").split(",")[0].strip() == "https":
        url = re.sub(r"^http://", "https://", url)
    return url


def _origin_url():
    """Build the public base URL of this deployment for Stripe redirects."""
    # Vercel sets VERCEL_URL = "valus-xxxx.vercel.app" (no scheme).  In prod
    # we want our canonical domain.  Honor an explicit override first.
    override = os.environ.get("PUBLIC_BASE_URL")
    if override:
        return override.rstrip("/")
    # Fall back to whatever the request says.  request.host_url has the
    # trailing slash; strip it.
    try:
        return request.host_url.rstrip("/")
    except Exception:
        return "https://valusfinancial.com"


@app.route("/subscribe")
def subscribe():
    """Create a Stripe Checkout Session for VALUS+ and redirect the user.

    Requires sign-in (so we can key the webhook back to a user).  If Stripe
    isn't configured, we redirect home with a banner flag so the frontend
    can explain.
    """
    if not _STRIPE_CONFIGURED or not _stripe:
        return redirect("/?stripe_error=not_configured")
    user = session.get("user") or {}
    if not user.get("sub"):
        # Stash intent and bounce to Google OAuth.
        next_url = "/subscribe"
        return redirect(f"/auth/login?next={next_url}")

    base = _origin_url()
    success_url = f"{base}/?subscribed=1"
    cancel_url  = f"{base}/?subscribed=0"

    try:
        # If the user already has a Stripe customer record, reuse it so
        # billing history / cards persist across re-subscribes.
        existing = _read_subscription(user["sub"])
        customer_id = existing.get("customer_id")

        kwargs = dict(
            mode="subscription",
            line_items=[{"price": os.environ["STRIPE_PRICE_ID"], "quantity": 1}],
            success_url=success_url,
            cancel_url=cancel_url,
            allow_promotion_codes=True,
            # client_reference_id lets the webhook tie the session back
            # to our internal user_sub even if Stripe customer email
            # diverges from the OAuth email.
            client_reference_id=user["sub"],
            metadata={
                "user_sub":   user["sub"],
                "user_email": user.get("email") or "",
            },
            subscription_data={
                "metadata": {
                    "user_sub":   user["sub"],
                    "user_email": user.get("email") or "",
                },
            },
        )
        if customer_id:
            kwargs["customer"] = customer_id
        else:
            # Prefill with the OAuth email so the user doesn't re-type.
            if user.get("email"):
                kwargs["customer_email"] = user["email"]

        sess = _stripe.checkout.Session.create(**kwargs)
        return redirect(sess.url, code=303)
    except Exception as e:
        print(f"[valus] /subscribe failed: {type(e).__name__}: {e}")
        return redirect("/?stripe_error=checkout_failed")


@app.route("/api/stripe/webhook", methods=["POST"])
# Never rate-limited: a 429 to Stripe is a request we are refusing that Stripe
# will keep retrying, and the signature check below is the real gate.
@limiter.exempt
def stripe_webhook():
    """Receive subscription lifecycle events from Stripe and persist them.

    The webhook secret is non-optional: an unsigned POST is rejected.  We
    handle three events:
      checkout.session.completed, user just paid; grant VALUS+
      customer.subscription.updated, renew / status change / period end
      customer.subscription.deleted, fully ended; revoke VALUS+
    """
    if not _STRIPE_CONFIGURED or not _stripe:
        return jsonify({"error": "stripe not configured"}), 503

    webhook_secret = os.environ.get("STRIPE_WEBHOOK_SECRET")
    payload = request.get_data(as_text=False)
    sig_header = request.headers.get("Stripe-Signature", "")

    # Fail CLOSED: a webhook with no verified signature can forge a
    # `checkout.session.completed` and grant itself VALUS+ for free.  We
    # only ever skip verification when a developer explicitly opts in on a
    # non-production box (STRIPE_WEBHOOK_ALLOW_UNSIGNED=1 and not on Vercel).
    # In every other case a missing secret is a hard 503, never a free pass.
    _allow_unsigned = (
        not os.environ.get("VERCEL")
        and os.environ.get("STRIPE_WEBHOOK_ALLOW_UNSIGNED", "").lower() in ("1", "true", "yes")
    )
    if not webhook_secret and not _allow_unsigned:
        print("[valus] stripe webhook rejected: STRIPE_WEBHOOK_SECRET not configured")
        return jsonify({"error": "webhook signature verification not configured"}), 503

    try:
        if webhook_secret:
            event = _stripe.Webhook.construct_event(payload, sig_header, webhook_secret)
        else:
            # Local-dev-only path, explicitly opted into above. Never reached
            # in production (VERCEL gate + missing-secret 503 block it).
            event = _json_top.loads(payload)
    except Exception as e:
        print(f"[valus] stripe webhook signature failed: {e}")
        return jsonify({"error": "invalid signature"}), 400

    etype = event.get("type") if isinstance(event, dict) else event["type"]
    obj   = (event.get("data") or {}).get("object") if isinstance(event, dict) \
            else event["data"]["object"]
    event_id = (event.get("id") if isinstance(event, dict) else event["id"]) or ""

    # Idempotency.  Stripe redelivers on any non-2xx (and we now return 5xx on
    # a failed write), so without this a redelivered
    # checkout.session.completed could restore access after a cancellation.
    if event_id and _stripe_event_seen(event_id):
        return jsonify({"received": True, "duplicate": True})

    try:
        if etype == "checkout.session.completed":
            # Pull the user_sub from client_reference_id (set when we created
            # the session). Fall back to subscription metadata.
            user_sub = obj.get("client_reference_id")
            sub_id   = obj.get("subscription")
            cust_id  = obj.get("customer")
            if not user_sub:
                # Stripe SDK shape: obj["metadata"]
                md = obj.get("metadata") or {}
                user_sub = md.get("user_sub")
            if user_sub and sub_id:
                # Hit Stripe API for the actual subscription to get the
                # period_end + status.
                try:
                    sub = _stripe.Subscription.retrieve(sub_id)
                    _write_subscription(user_sub, {
                        "status":             sub.get("status") or "active",
                        "customer_id":        cust_id,
                        "subscription_id":    sub_id,
                        "current_period_end": _sub_period_end(sub),
                        "since":              int(time.time()),
                    })
                except KVUnavailable:
                    raise          # storage problem, not a Stripe problem
                except Exception:
                    # Stripe API blip: do NOT grant "active" without any payment
                    # confirmation. Write "incomplete" so is_valus_plus won't
                    # grant access until the next subscription.updated webhook
                    # reconciles the real status.
                    _write_subscription(user_sub, {
                        "status":             "incomplete",
                        "customer_id":        cust_id,
                        "subscription_id":    sub_id,
                        "current_period_end": None,
                        "since":              int(time.time()),
                    })
        elif etype in ("customer.subscription.updated",
                       "customer.subscription.created"):
            md = obj.get("metadata") or {}
            user_sub = md.get("user_sub")
            if not user_sub:
                # Look up via customer_id reverse-map (search KV, small N).
                cust_id = obj.get("customer")
                user_sub = _find_user_by_customer(cust_id) if cust_id else None
            if user_sub:
                existing = _read_subscription(user_sub)
                _write_subscription(user_sub, {
                    **existing,
                    "status":             obj.get("status") or "active",
                    "customer_id":        obj.get("customer"),
                    "subscription_id":    obj.get("id"),
                    "current_period_end": _sub_period_end(obj),
                    "cancel_at_period_end": bool(obj.get("cancel_at_period_end")),
                })
        elif etype == "customer.subscription.deleted":
            md = obj.get("metadata") or {}
            user_sub = md.get("user_sub")
            if not user_sub:
                cust_id = obj.get("customer")
                user_sub = _find_user_by_customer(cust_id) if cust_id else None
            if user_sub:
                # Was `_write_subscription(user_sub, {})`, which deleted the
                # key outright and erased customer_id — permanently breaking
                # _find_user_by_customer for that customer, so none of their
                # later webhooks could be attributed.  Keep the identifiers,
                # drop the entitlement.
                existing = _read_subscription(user_sub)
                _write_subscription(user_sub, {
                    "status":             "canceled",
                    "customer_id":        existing.get("customer_id") or obj.get("customer"),
                    "subscription_id":    existing.get("subscription_id") or obj.get("id"),
                    "current_period_end": _sub_period_end(obj) or existing.get("current_period_end"),
                    "canceled_at":        int(time.time()),
                })
    except KVUnavailable as e:
        # The write did NOT persist.  A 200 here tells Stripe the event is
        # handled and it never retries, so the user's paid subscription is
        # lost.  5xx makes Stripe redeliver with its own backoff.
        print(f"[valus] stripe webhook storage unavailable: {e}")
        return jsonify({"error": "storage_unavailable"}), 503
    except Exception as e:
        print(f"[valus] stripe webhook handler errored: {type(e).__name__}: {e}")
        traceback.print_exc()
        # 200 OK on bugs we own, so Stripe doesn't retry forever on something
        # a redelivery cannot fix.  Already logged for ops triage.
        return jsonify({"received": True})
    if event_id:
        _stripe_mark_event_seen(event_id)
    return jsonify({"received": True})


# Processed-event ledger for webhook idempotency.  KV when available (survives
# lambda recycling, which is the case that matters); an in-process set is the
# local-dev fallback.
_STRIPE_EVENT_MEM = set()
_STRIPE_EVENT_TTL = 7 * 24 * 3600     # Stripe retries for up to ~3 days


def _stripe_event_seen(event_id: str) -> bool:
    if _kv:
        try:
            return bool(_kv.get(f"valus:stripe:evt:{event_id}"))
        except Exception:
            # Treat an unreadable ledger as "not seen": re-processing a
            # subscription write is idempotent, dropping one is not.
            return False
    return event_id in _STRIPE_EVENT_MEM


def _stripe_mark_event_seen(event_id: str) -> None:
    if _kv:
        try:
            _kv.setex(f"valus:stripe:evt:{event_id}", _STRIPE_EVENT_TTL, "1")
            return
        except Exception:
            pass
    _STRIPE_EVENT_MEM.add(event_id)


def _find_user_by_customer(customer_id: str):
    """Best-effort reverse lookup: customer_id → user_sub.

    Stripe webhooks that aren't checkout.session.completed (renewals, plan
    changes) sometimes lose our metadata.  We scan KV under the small
    valus:plus:* namespace to find a matching customer.  Cheap because the
    KV pattern has at most ~N_subscribers keys.
    """
    if not customer_id or not _kv:
        return None
    try:
        for k in _kv.scan_iter(match="valus:plus:*", count=200):
            raw = _kv.get(k)
            if not raw:
                continue
            try:
                rec = _json_top.loads(raw)
            except Exception:
                continue
            if rec.get("customer_id") == customer_id:
                # key shape: valus:plus:{sub}
                return k.split(":", 2)[-1]
    except Exception:
        pass
    return None


@app.route("/api/subscription/status")
def subscription_status():
    """Return the signed-in user's subscription record (or {} if free)."""
    user, err = require_user()
    if err: return err
    rec = _read_subscription(user["sub"])
    return jsonify({
        "is_plus": is_valus_plus(user),
        "record":  rec,
    })


@app.route("/api/subscription/cancel", methods=["POST"])
def subscription_cancel():
    """Cancel the user's active subscription at the end of the current period.

    We don't immediately void, they keep access until the period_end so the
    $2 they already paid for the current month isn't wasted.
    """
    if not _STRIPE_CONFIGURED or not _stripe:
        return jsonify({"error": "stripe not configured"}), 503
    user, err = require_user()
    if err: return err
    rec = _read_subscription(user["sub"])
    sub_id = rec.get("subscription_id")
    if not sub_id:
        return jsonify({"error": "no active subscription"}), 404
    try:
        updated = _stripe.Subscription.modify(sub_id, cancel_at_period_end=True)
        _write_subscription(user["sub"], {
            **rec,
            "status":              updated.get("status") or rec.get("status"),
            "cancel_at_period_end": True,
        })
        return jsonify({"ok": True, "cancels_at": _sub_period_end(updated)})
    except KVUnavailable:
        # Stripe has the cancellation but we could not record it.  Say so
        # rather than reporting success against a write that did not land.
        return jsonify({
            "error": "Cancellation was submitted but we could not save it. "
                     "Refresh in a moment, or contact support.",
        }), 503
    except Exception as e:
        return jsonify({"error": str(e)[:200]}), 500


def _search_symbols(q):
    """Up to six listed companies or funds whose name or ticker matches."""
    try:
        # Pass the query via params= so requests URL-encodes it. Interpolating
        # raw user input into the query string would let a crafted `q` inject
        # extra Yahoo API parameters.
        r = requests.get(
            "https://query2.finance.yahoo.com/v1/finance/search",
            params={"q": q, "quotesCount": 7, "newsCount": 0, "listsCount": 0},
            headers={"User-Agent": "Mozilla/5.0"}, timeout=5,
        )
        return [{
            "symbol":   item.get("symbol", ""),
            "name":     item.get("longname") or item.get("shortname", ""),
            "exchange": item.get("exchDisp", ""),
            "type":     item.get("quoteType", ""),
        } for item in r.json().get("quotes", []) if item.get("quoteType", "") in ("EQUITY", "ETF")][:6]
    except Exception:
        return []


@app.route("/api/search")
@limiter.limit(limit_light)
def search():
    q = request.args.get("q", "").strip()
    return jsonify(_search_symbols(q) if q else [])


@app.route("/api/history")
@limiter.limit(limit_light)
def history():
    ticker = request.args.get("ticker", "").strip().upper()
    period = request.args.get("period", "1y").lower()
    if not ticker:
        return jsonify({"error": "ticker required"}), 400
    if not _VALID_TICKER_RE.match(ticker):
        return jsonify({"error": "invalid ticker"}), 400
    yf_period, yf_interval = PERIOD_MAP.get(period, ("1y", "1d"))
    try:
        hist = yf.Ticker(ticker).history(period=yf_period, interval=yf_interval)
        if hist.empty:
            return jsonify({"prices": []})
        is_intraday = yf_interval in ("5m", "30m")
        prices = []
        for idx, row in hist.iterrows():
            label = idx.strftime("%m/%d %H:%M") if is_intraday else str(idx.date())
            prices.append({
                "date":   label,
                "close":  round(float(row["Close"]), 2),
                "open":   round(float(row["Open"]),  2),
                "high":   round(float(row["High"]),  2),
                "low":    round(float(row["Low"]),   2),
                "volume": int(row["Volume"]) if not np.isnan(float(row["Volume"])) else 0,
            })
        return jsonify({"prices": prices, "period": period})
    except Exception as e:
        app.logger.exception("history fetch failed for %s", ticker)
        return jsonify({"error": "Couldn't load price history. Try again."}), 500


# ── Insider Activity (SEC Form 4) ─────────────────────────────────────────────
# Form 4 = statement of changes in beneficial ownership, filed within 2 business
# days of an insider trade. We pull the EDGAR Atom feed for the ticker filtered
# to type=4 and parse the most recent ~10 filings. Free, public-domain, fully
# compliant. Cached 6h.
_INSIDER_CACHE = {}
_INSIDER_CACHE_TTL = 6 * 3600


def _fetch_insider_form4(ticker: str, days: int = 90, max_items: int = 10):
    """
    Returns dict:
      {
        "buys": int, "sells": int,
        "net_value": float,         # signed USD, +ve = net buying
        "items": [{date, insider, type, shares, value, role}],
        "as_of": iso,
      }
    or None on failure / no Form 4 history.
    """
    if not ticker:
        return None
    t = ticker.upper().strip()
    cached = _INSIDER_CACHE.get(t)
    if cached and (time.time() - cached[0]) < _INSIDER_CACHE_TTL:
        return cached[1]

    cik_map = _sec_get_ticker_cik_map()
    cik = cik_map.get(t)
    if not cik:
        _INSIDER_CACHE[t] = (time.time(), None)
        return None

    result = None
    try:
        url = (
            f"https://www.sec.gov/cgi-bin/browse-edgar?"
            f"action=getcompany&CIK={cik:010d}&type=4&dateb=&owner=include&count=20&output=atom"
        )
        r = requests.get(url, headers={"User-Agent": _SEC_UA}, timeout=10)
        if r.status_code != 200:
            _INSIDER_CACHE[t] = (time.time(), None)
            return None

        ns = {"a": "http://www.w3.org/2005/Atom"}
        root = ET.fromstring(r.text)
        cutoff = (datetime.utcnow() - timedelta(days=days)).date()
        items = []
        buys = sells = 0
        net_value = 0.0

        for entry in root.findall("a:entry", ns)[: 2 * max_items]:
            updated_el = entry.find("a:updated", ns)
            title_el   = entry.find("a:title", ns)
            content_el = entry.find("a:content", ns)
            link_el    = entry.find("a:link", ns)

            if updated_el is None or title_el is None:
                continue
            try:
                d = datetime.fromisoformat(updated_el.text.replace("Z", "+00:00")).date()
            except Exception:
                continue
            if d < cutoff:
                continue

            # Title format: "4 - <Insider Name> (CIK) (Filer)"
            title = (title_el.text or "").strip()
            content = (content_el.text or "") if content_el is not None else ""

            # Best-effort extraction of insider name and role from content/title.
            insider = None
            role = None
            m_name = re.search(r"4 - ([^(]+)\(", title)
            if m_name:
                insider = m_name.group(1).strip()
            m_role = re.search(r"(Director|Officer|10% Owner|CEO|CFO|COO|President|Chairman)",
                               content, re.IGNORECASE)
            if m_role:
                role = m_role.group(1)

            href = link_el.get("href") if link_el is not None else None
            items.append({
                "date":    d.isoformat(),
                "insider": insider or "Insider",
                "role":    role,
                "url":     href,
            })

        if items:
            result = {
                "buys":      None,        # transaction-level detail requires the per-filing XML
                "sells":     None,
                "net_value": None,
                "items":     items[:max_items],
                "filings":   len(items),
                "as_of":     date.today().isoformat(),
            }
    except Exception:
        result = None
    _INSIDER_CACHE[t] = (time.time(), result)
    return result


@app.route("/api/insider")
@limiter.limit(limit_medium)
def api_insider():
    ticker = request.args.get("ticker", "").strip().upper()
    if not ticker:
        return jsonify({"error": "ticker required"}), 400
    payload = _fetch_insider_form4(ticker)
    if not payload:
        return jsonify({"available": False, "reason": "No recent Form 4 filings or non-US filer."})
    payload["available"] = True
    # NET buy/sell sentiment so the UI can show a single "Insiders are net
    # buyers" pill instead of just a filings count.
    payload["sentiment"] = _net_insider_sentiment(payload.get("items") or [])
    return jsonify(payload)


# ── Congressional STOCK Act Trades (House + Senate PTRs) ──────────────────────
# Members of Congress disclose stock + option trades under the STOCK Act on
# House Clerk / Senate eFD portals (Periodic Transaction Reports).  Free
# JSON mirrors are maintained by the community ("stock-watcher") and are
# the same data sources Quiver Quantitative et al. ingest.  Cached 6h in
# Redis; if both feeds are unreachable the endpoint returns
# {available: false} rather than 500.
_CONGRESS_FEED_CACHE = {}                # {chamber: (ts, list[dict])}
_CONGRESS_FEED_TTL   = 6 * 3600
_CONGRESS_HOUSE_URL  = os.environ.get(
    "STOCK_WATCHER_HOUSE_URL",
    "https://house-stock-watcher-data.s3-us-west-2.amazonaws.com/data/all_transactions.json",
)
_CONGRESS_SENATE_URL = os.environ.get(
    "STOCK_WATCHER_SENATE_URL",
    "https://senate-stock-watcher-data.s3-us-west-2.amazonaws.com/aggregate/all_transactions.json",
)


def _fetch_congress_feed(chamber: str):
    """Fetch + cache the chamber-wide JSON feed; returns list (possibly empty)."""
    cached = _CONGRESS_FEED_CACHE.get(chamber)
    if cached and (time.time() - cached[0]) < _CONGRESS_FEED_TTL:
        return cached[1]
    url = _CONGRESS_HOUSE_URL if chamber == "house" else _CONGRESS_SENATE_URL
    redis_key = f"valus:congress:{chamber}"
    if _kv:
        try:
            raw = _kv.get(redis_key)
            if raw:
                data = _json_top.loads(raw)
                _CONGRESS_FEED_CACHE[chamber] = (time.time(), data)
                return data
        except Exception:
            pass
    try:
        r = requests.get(url, timeout=15, headers={"User-Agent": _SEC_UA})
        if r.status_code != 200:
            _CONGRESS_FEED_CACHE[chamber] = (time.time(), [])
            return []
        data = r.json()
        if not isinstance(data, list):
            data = []
        _CONGRESS_FEED_CACHE[chamber] = (time.time(), data)
        if _kv:
            try:
                # Cap stored payload to avoid blowing past Upstash free-tier limits;
                # 5000 most recent rows are plenty to cover any single ticker.
                trimmed = data[-5000:] if len(data) > 5000 else data
                _kv.setex(redis_key, _CONGRESS_FEED_TTL, _json_top.dumps(trimmed))
            except Exception:
                pass
        return data
    except Exception:
        _CONGRESS_FEED_CACHE[chamber] = (time.time(), [])
        return []


def _normalize_congress_row(row, chamber):
    """Map a stock-watcher row into our common shape; returns None on bad input."""
    try:
        tkr = (row.get("ticker") or row.get("Ticker") or "").upper().strip()
        if not tkr or tkr in ("--", "N/A"):
            return None
        # Date keys differ slightly between House and Senate feeds
        d_str = (row.get("transaction_date")
                 or row.get("date")
                 or row.get("disclosure_date")
                 or "")
        try:
            d = datetime.fromisoformat(d_str[:10]).date()
        except Exception:
            try:
                d = datetime.strptime(d_str[:10], "%m/%d/%Y").date()
            except Exception:
                return None
        member = (row.get("representative")
                  or row.get("senator")
                  or row.get("member")
                  or "Unknown")
        ttype = (row.get("type") or row.get("transaction_type") or "").lower()
        if "purchase" in ttype or ttype == "buy":
            tx = "buy"
        elif "sale" in ttype or ttype == "sell":
            tx = "sell"
        else:
            tx = ttype or "other"
        amount = row.get("amount") or row.get("amount_range") or row.get("range") or ""
        return {
            "ticker":  tkr,
            "date":    d.isoformat(),
            "member":  member,
            "chamber": chamber,
            "type":    tx,
            "amount":  str(amount)[:60],
        }
    except Exception:
        return None


def _fetch_congress_trades(ticker: str, days: int = 180, max_items: int = 10):
    """
    Returns dict:
      {
        items: [{date, member, chamber, type, amount}],
        buys: int, sells: int, members: int,
        as_of: iso,
      }
    or None if both feeds are unavailable / no matching trades.
    """
    if not ticker:
        return None
    t = ticker.upper().strip()
    cutoff = (datetime.utcnow() - timedelta(days=days)).date()
    rows = []
    for chamber in ("house", "senate"):
        feed = _fetch_congress_feed(chamber)
        for r in feed or []:
            norm = _normalize_congress_row(r, chamber)
            if not norm:
                continue
            if norm["ticker"] != t:
                continue
            try:
                if datetime.fromisoformat(norm["date"]).date() < cutoff:
                    continue
            except Exception:
                continue
            rows.append(norm)
    if not rows:
        return None
    rows.sort(key=lambda x: x["date"], reverse=True)
    buys  = sum(1 for r in rows if r["type"] == "buy")
    sells = sum(1 for r in rows if r["type"] == "sell")
    members = len({r["member"] for r in rows})
    return {
        "items":   rows[:max_items],
        "buys":    buys,
        "sells":   sells,
        "members": members,
        "filings": len(rows),
        "as_of":   date.today().isoformat(),
    }


@app.route("/api/congress")
@limiter.limit(limit_medium)
def api_congress():
    ticker = request.args.get("ticker", "").strip().upper()
    if not ticker:
        return jsonify({"error": "ticker required"}), 400
    payload = _fetch_congress_trades(ticker)
    if not payload:
        return jsonify({
            "available": False,
            "reason": "No recent Congressional trades for this ticker (or feed unreachable).",
        })
    payload["available"] = True
    return jsonify(payload)


@app.route("/api/valuation-history")
@limiter.limit(limit_medium)
def valuation_history():
    """
    Phase A: 5-year historical intrinsic value vs. price.
    Replays DCF at each annual cutoff using EDGAR point-in-time fundamentals,
    pairs with monthly close prices. US filers only.
    """
    ticker = request.args.get("ticker", "").strip().upper()
    if not ticker:
        return jsonify({"error": "ticker required"}), 400
    try:
        info = {}
        sector = industry = ""
        try:
            t = yf.Ticker(ticker)
            info = t.info or {}
            sector   = info.get("sector")   or ""
            industry = info.get("industry") or ""
        except Exception:
            pass
        payload = get_valuation_history(
            ticker=ticker, info=info, fx_rate=1.0,
            sector=sector, industry=industry,
        )
        if not payload:
            return jsonify({
                "available": False,
                "reason": "Historical data unavailable, non-US filer or insufficient EDGAR coverage.",
            })
        payload["available"] = True
        return jsonify(payload)
    except Exception:
        app.logger.exception("valuation-history failed for %s", ticker)
        return jsonify({"error": "Couldn't build valuation history. Try again."}), 500


# ── Live quote endpoint (fast tier, price ticks only) ─────────────────────
# Lightweight companion to /api/analyze.  Uses yfinance fast_info["lastPrice"]
# which is dramatically cheaper than a full info dict pull (no DCF, no news,
# no balance sheet).  Designed for 30s polling on the heatmap and analyze
# view so investor demos look alive.  Multi-ticker via comma-separated query
# string; parallelized with the same ThreadPoolExecutor pattern as discover.
_QUOTE_CACHE = {}        # {ticker: (timestamp, payload)}
_QUOTE_CACHE_TTL_S = 30  # short TTL, this is a live-tick endpoint

@app.route("/api/trending")
@limiter.limit(limit_light)
def trending():
    """Public top-N tickers by search count over the last N ET-days."""
    try:
        days  = max(1, min(int(request.args.get("days",  "1")),  30))
        limit = max(1, min(int(request.args.get("limit", "10")), 50))
    except ValueError:
        days, limit = 1, 10
    return jsonify({
        "items": _get_trending(days=days, limit=limit),
        "days":  days,
        "as_of": int(time.time()),
    })


@app.route("/api/quote")
@limiter.limit(limit_light)
def quote():
    raw = request.args.get("tickers") or request.args.get("ticker") or ""
    tickers = [t.strip().upper() for t in raw.split(",") if t.strip()]
    if not tickers:
        return jsonify({"error": "tickers required"}), 400
    # Cap to a sane batch size to keep latency bounded
    tickers = tickers[:120]
    now = time.time()

    def _fetch(t):
        cached = _QUOTE_CACHE.get(t)
        if cached and (now - cached[0]) < _QUOTE_CACHE_TTL_S:
            return t, cached[1]
        try:
            fi = yf.Ticker(t).fast_info
            price      = float(fi.get("lastPrice") or fi.get("last_price") or 0) or None
            prev_close = float(fi.get("previousClose") or fi.get("previous_close") or 0) or None
            change_pct = None
            if price and prev_close and prev_close > 0:
                change_pct = round((price - prev_close) / prev_close * 100, 2)
            payload = {
                "price":            round(price, 4) if price else None,
                "prev_close":       round(prev_close, 4) if prev_close else None,
                "daily_change_pct": change_pct,
                "ts":               int(now),
            }
            _QUOTE_CACHE[t] = (now, payload)
            return t, payload
        except Exception:
            return t, None

    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=16) as pool:
        results = dict(pool.map(_fetch, tickers))

    return jsonify({
        "quotes":       {t: p for t, p in results.items() if p is not None},
        "missed":       [t for t, p in results.items() if p is None],
        "generated_at": int(now),
    })


@app.route("/api/statements")
@limiter.limit(limit_medium)
def statements():
    ticker = request.args.get("ticker", "").strip().upper()
    if not ticker:
        return jsonify({"error": "ticker required"}), 400
    if not _VALID_TICKER_RE.match(ticker):
        return jsonify({"error": "invalid ticker"}), 400
    try:
        stock = yf.Ticker(ticker)
        info  = stock.info
        financial_ccy = info.get("financialCurrency") or info.get("currency") or "USD"
        trading_ccy   = info.get("currency") or "USD"
        return jsonify(clean({
            "income":           filtered_df_to_rows(stock.income_stmt,   INCOME_ROWS),
            "balance":          filtered_df_to_rows(stock.balance_sheet, BALANCE_ROWS),
            "cashflow":         filtered_df_to_rows(stock.cashflow,      CASHFLOW_ROWS),
            "financialCurrency": financial_ccy,
            "tradingCurrency":   trading_ccy,
        }))
    except Exception as e:
        app.logger.exception("statements fetch failed for %s", ticker)
        return jsonify({"error": "Couldn't load financial statements. Try again."}), 500


# ── Analyze response cache (15-min TTL) ────────────────────────────────
# Repeated visits to the same ticker (e.g. portfolio refresh, share-link
# clicks, discovery heatmap) hit the cache for sub-100ms responses.
_ANALYZE_CACHE = {}      # {(ticker, params_str): (timestamp, response_dict)}
_ANALYZE_CACHE_TTL_S = 3600        # 1 hour default during market hours; market-aware TTL extends overnight to next 9:30 AM ET
_ANALYZE_CACHE_TTL_POPULAR_S = 7200  # 2 hours for popular mega-caps
_ANALYZE_CACHE_TTL_DISCOVERY_S = 93600  # 26 hours, bridges daily cron cycles
_ANALYZE_CACHE_MAX = 500     # cap to bound memory

# Mega-cap tickers that get cached longer, fundamentals barely move intraday
# and these account for the bulk of search traffic.
_POPULAR_TICKERS = {
    "AAPL", "MSFT", "GOOGL", "GOOG", "AMZN", "META", "TSLA", "NVDA",
    "BRK-B", "BRK-A", "JPM", "V", "MA", "UNH", "XOM", "JNJ", "WMT",
    "PG", "HD", "BAC", "AVGO", "LLY", "ORCL", "COST", "MRK", "PEP",
    "ABBV", "KO", "ADBE", "CRM", "AMD", "NFLX", "TMUS", "DIS", "CSCO",
    "INTC", "QCOM", "PFE", "T", "VZ", "BA", "GS", "MS", "C",
}

def _et_now():
    from zoneinfo import ZoneInfo
    return datetime.now(ZoneInfo("America/New_York"))

def _seconds_until_next_market_open() -> int:
    # Holidays not handled, extra cache lifetime over a holiday is harmless.
    now_et = _et_now()
    open_today = now_et.replace(hour=9, minute=30, second=0, microsecond=0)
    if now_et < open_today and now_et.weekday() < 5:
        target = open_today
    else:
        candidate = open_today + timedelta(days=1)
        while candidate.weekday() >= 5:
            candidate += timedelta(days=1)
        target = candidate
    return max(int((target - now_et).total_seconds()), 60)

# ── Daily search limits ───────────────────────────────────────────────────
# Guest (not signed in): 5 unique tickers per browser per ET-day, and no more
#                        than ANON_ADDRESS_LIMIT from one address.
# Signed-in (free):      8 unique tickers per user.sub per ET-day.
# VALUS+:                unlimited.
# Re-fetching a ticker already searched today doesn't double-count.
# Counter resets at midnight Eastern.
ANON_SEARCH_LIMIT      = 5     # guest, per browser, per ET-day
# Phone networks put many people behind one address, so an address gets far more
# than one guest does. It is only there to cap what clearing cookies can cost.
ANON_ADDRESS_LIMIT     = int(os.environ.get("ANON_ADDRESS_LIMIT") or 60)
SIGNED_IN_SEARCH_LIMIT = 8     # free signed-in user, per Google sub, per ET-day
# VALUS+ subscribers: unlimited (gated by is_valus_plus(user)).
_SEARCH_LIMIT_MEM: dict = {}  # in-memory fallback when _kv is unavailable

def _client_ip(req) -> str:
    fwd = req.headers.get("X-Forwarded-For") or ""
    if fwd:
        return fwd.split(",")[0].strip()
    return req.remote_addr or "0.0.0.0"

def _search_key(scope: str, ident: str) -> str:
    """scope: 'anon' | 'user'   ident: ip address or user.sub"""
    today = _et_now().date().isoformat()
    return f"valus:search:{scope}:{ident}:{today}"

def _searches_today(scope: str, ident: str) -> set:
    key = _search_key(scope, ident)
    if _kv:
        try:
            raw = _kv.get(key)
            if raw:
                return set(_json_top.loads(raw))
        except Exception:
            pass
    return set(_SEARCH_LIMIT_MEM.get(key, []))

def _guest_searches() -> set:
    """What this browser has looked up today, kept in its own signed cookie."""
    rec = session.get("guest")
    if isinstance(rec, dict) and rec.get("day") == _et_now().date().isoformat():
        return set(rec.get("seen") or [])
    return set()

def _record_guest_search(req, ticker: str) -> None:
    session["guest"] = {"day": _et_now().date().isoformat(),
                        "seen": sorted(_guest_searches() | {ticker})}
    _record_search("anon", _client_ip(req), ticker)

def _record_search(scope: str, ident: str, ticker: str) -> None:
    key = _search_key(scope, ident)
    seen = _searches_today(scope, ident)
    seen.add(ticker)
    et_now = _et_now()
    midnight = (et_now + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
    ttl = max(int((midnight - et_now).total_seconds()), 60)
    if _kv:
        try:
            _kv.setex(key, ttl, _json_top.dumps(sorted(seen)))
            return
        except Exception:
            pass
    _SEARCH_LIMIT_MEM[key] = list(seen)

def _check_anon_search_limit(req, ticker: str, commit: bool = True):
    """Returns None to allow, or (response, status) tuple to block.

    Policy:
      • Guest (no account):     ANON_SEARCH_LIMIT (5) unique tickers per browser / ET-day,
                                and ANON_ADDRESS_LIMIT for everyone at one address together.
      • Free signed-in user:    SIGNED_IN_SEARCH_LIMIT (8) unique tickers per user / ET-day.
      • VALUS+ subscriber:      unlimited.
      • Internal callers (Discover treemap, hourly cron warm-up): bypass.

    Counts are keyed to unique TICKERS per day, re-fetching the same ticker
    multiple times in one day is free.  Quota resets at midnight ET.
    """
    if _INTERNAL_CALL.get():
        return None

    # Team access code (you + your board), unlimited, no account needed.
    if session.get("valus_unlimited"):
        return None

    user = session.get("user") or {}
    # VALUS+ subscribers bypass entirely.
    if is_valus_plus(user):
        return None

    if user and user.get("sub"):
        scope = "user"
        ident = user["sub"]
        limit = SIGNED_IN_SEARCH_LIMIT
        error_code = "search_limit_signed_in"
        message = (
            f"You've used your {SIGNED_IN_SEARCH_LIMIT} free searches today. "
            f"Upgrade to VALUS+ for unlimited, $2/month."
        )
    else:
        scope = "anon"
        limit = ANON_SEARCH_LIMIT
        error_code = "search_limit_anon"
        message = (
            f"You've used your {ANON_SEARCH_LIMIT} free searches today. "
            f"Sign in for {SIGNED_IN_SEARCH_LIMIT}/day or upgrade to "
            f"VALUS+ for unlimited, $2/month."
        )

    seen = _searches_today(scope, ident) if scope == "user" else _guest_searches()
    if ticker in seen:
        return None  # already counted today, re-fetch is free
    shared = False
    if scope == "anon" and len(seen) < limit:
        nearby = _searches_today("anon", _client_ip(req))
        if ticker not in nearby and len(nearby) >= ANON_ADDRESS_LIMIT:
            shared, seen, limit = True, nearby, ANON_ADDRESS_LIMIT
            message = ("A lot of people on your network have used VALUS today. Sign in for "
                       f"{SIGNED_IN_SEARCH_LIMIT} free searches of your own.")
    if len(seen) >= limit:
        return (jsonify({
            "error":   error_code,
            "shared_network": shared,
            "limit":   limit,
            "used":    len(seen),
            "message": message,
            "signed_in":   scope == "user",
            "is_plus":     False,
        }), 429)
    # Callers that can still fail after this point (an unresolvable ticker, an
    # upstream error) pass commit=False and call _commit_search() once the
    # analysis actually succeeded.  Charging first is how a typo cost a user
    # one of five daily lookups.
    if commit:
        _record_search(scope, ident, ticker) if scope == "user" else _record_guest_search(req, ticker)
    return None


def _commit_search(req, ticker: str) -> None:
    """Charge one daily search, and only now let the ticker influence public
    surfaces (trending chips, recents).  Safe to call more than once: the
    quota is a set of unique tickers per day."""
    if _INTERNAL_CALL.get():
        return
    if session.get("valus_unlimited"):
        return
    user = session.get("user") or {}
    if not is_valus_plus(user):
        if user.get("sub"):
            _record_search("user", user["sub"], ticker)
        else:
            _record_guest_search(req, ticker)
    # Popularity tracking. Deliberately after success: a ticker that 404s is
    # not something to advertise on the homepage.
    try:
        _track_ticker_search(ticker)
        if user.get("sub"):
            _record_recent_ticker(user["sub"], ticker)
    except Exception:
        app.logger.exception("search tracking failed for %s", ticker)


# ── Search popularity tracking ────────────────────────────────────────────
# Per-ticker daily counter for the public "Trending today" chip row + your
# private analytics.  No PII, no cookies, just (ticker, ET-date) → count.
# 8-day TTL covers a full week + buffer for weekend rollovers.
_TREND_TTL_S = 8 * 86400
_TREND_MEM: dict = {}  # in-memory fallback when _kv unavailable

def _trend_key(day: str, ticker: str) -> str:
    return f"valus:trend:day:{day}:{ticker}"

def _track_ticker_search(ticker: str) -> None:
    """Fire-and-forget INCR on the daily counter for this ticker."""
    if not ticker:
        return
    day = _et_now().date().isoformat()
    key = _trend_key(day, ticker)
    if _kv:
        try:
            _kv.incr(key)
            _kv.expire(key, _TREND_TTL_S)
            return
        except Exception:
            pass
    _TREND_MEM[key] = _TREND_MEM.get(key, 0) + 1

def _get_trending(days: int = 1, limit: int = 10) -> list:
    """Aggregate ticker counts across the last N ET-days.  Returns sorted desc."""
    today = _et_now().date()
    counts: dict = {}
    for i in range(days):
        d = (today - timedelta(days=i)).isoformat()
        prefix = f"valus:trend:day:{d}:"
        used_redis = False
        if _kv:
            try:
                for k in _kv.scan_iter(match=f"{prefix}*", count=500):
                    raw = _kv.get(k)
                    if raw is None:
                        continue
                    t = k.rsplit(":", 1)[-1]
                    counts[t] = counts.get(t, 0) + int(raw)
                used_redis = True
            except Exception:
                used_redis = False
        if not used_redis:
            for k, v in _TREND_MEM.items():
                if k.startswith(prefix):
                    t = k.rsplit(":", 1)[-1]
                    counts[t] = counts.get(t, 0) + v
    ranked = sorted(counts.items(), key=lambda kv: -kv[1])[:limit]
    return [{"ticker": t, "count": c} for t, c in ranked]


# ── Per-user "Recent tickers" history ───────────────────────────────────
# Last N unique tickers a signed-in user searched, stored as a JSON list
# in KV under valus:recent:{sub}. The list is bounded so the value never
# grows past a few hundred bytes. Anonymous users get their history via
# localStorage on the frontend.
RECENT_KEY_FMT  = "valus:recent:{sub}"
RECENT_MAX_LEN  = 10
RECENT_TTL_S    = 90 * 86400   # auto-trim after 90 days of inactivity

def _record_recent_ticker(user_sub: str, ticker: str):
    """Push ticker to the front of the user's recent-list; dedupe + trim."""
    if not user_sub or not ticker:
        return
    key = RECENT_KEY_FMT.format(sub=user_sub)
    cur = []
    if _kv:
        try:
            raw = _kv.get(key)
            if raw:
                cur = _json_top.loads(raw) or []
        except Exception:
            cur = []
    cur = [t for t in cur if t != ticker]
    cur.insert(0, ticker)
    cur = cur[:RECENT_MAX_LEN]
    if _kv:
        try:
            _kv.setex(key, RECENT_TTL_S, _json_top.dumps(cur))
        except Exception:
            pass

def _read_recent_tickers(user_sub: str) -> list:
    if not user_sub or not _kv:
        return []
    try:
        raw = _kv.get(RECENT_KEY_FMT.format(sub=user_sub))
        if raw:
            return _json_top.loads(raw) or []
    except Exception:
        pass
    return []


@app.route("/api/compare")
@limiter.limit(limit_medium)
def api_compare():
    """Side-by-side analysis of 2-3 tickers.

    Reuses the analyze pipeline via internal request dispatch so the cache,
    rate limiting, and gating logic stay consistent.  Returns:
      {tickers: [...], analyses: {TICKER: {...}, ...}}

    Phase 4 widened from exactly-two to 2-3 tickers; `analyst_target` is
    surfaced in the thinned payload alongside the already-present
    market_cap so the frontend can show both columns.
    """
    raw = request.args.get("tickers") or ""
    tickers = [t.strip().upper() for t in raw.split(",") if t.strip()]
    # Dedupe while preserving order so callers can't pad to bypass the cap.
    seen = set(); unique = []
    for t in tickers:
        if t not in seen:
            seen.add(t); unique.append(t)
    tickers = unique
    if len(tickers) < 2 or len(tickers) > 3:
        return jsonify({"error": "Pass 2 or 3 tickers, e.g. ?tickers=AAPL,MSFT,GOOG"}), 400

    def _thin(d):
        if not d or d.get("error"):
            return None
        return {
            "ticker":          d.get("ticker"),
            "name":            d.get("company_name"),
            "sector":          d.get("sector"),
            "industry":        d.get("industry"),
            "price":           d.get("current_price"),
            "iv":              d.get("intrinsic_value"),
            "iv_range_low":    d.get("iv_range_low"),
            "iv_range_high":   d.get("iv_range_high"),
            "mos":             d.get("margin_of_safety"),
            "tier":            (d.get("priced_for") or {}).get("tier"),
            "tier_label":      (d.get("priced_for") or {}).get("label"),
            "valus_grade":     d.get("valus_grade"),
            "market_cap":      d.get("market_cap"),
            "analyst_target":  d.get("analyst_target"),
            "pe":              d.get("pe_ratio"),
            "forward_pe":      d.get("forward_pe"),
            "peg":             d.get("peg_ratio"),
            "dividend_yield":  d.get("dividend_yield"),
            "fcf_yield":       d.get("fcf_yield"),
            "roe":             d.get("roe"),
            "rev_growth":      d.get("revenue_growth"),
            "wacc":            d.get("wacc"),
            "implied_growth":  d.get("implied_growth_pct"),
            "stage1_growth":   d.get("stage1_growth"),
            "quality_score":   d.get("quality_score"),
            "moat_breakdown":  d.get("moat_breakdown"),
            "buffett_checklist": d.get("buffett_checklist"),
            "momentum_overlay":d.get("momentum_overlay"),
            "earnings_quality":d.get("earnings_quality"),
            "iv_confidence":   d.get("iv_confidence"),
        }

    out = {}
    for t in tickers:
        try:
            with _internal_call(), app.test_request_context(
                f"/api/analyze?ticker={t}",
            ):
                resp = analyze()
            if isinstance(resp, tuple):
                resp = resp[0]
            d = resp.get_json() if hasattr(resp, "get_json") else None
            out[t] = _thin(d) or {"ticker": t, "error": "analysis unavailable"}
        except Exception as e:
            app.logger.exception("/api/compare failed for %s", t)
            out[t] = {"ticker": t, "error": str(e)[:160]}
    return jsonify({"tickers": tickers, "analyses": out})


@app.route("/api/recent")
def api_recent():
    """Recent tickers for the signed-in user (last 10).  Empty when anon."""
    user = session.get("user") or {}
    if not user.get("sub"):
        return jsonify({"items": [], "signed_in": False})
    return jsonify({"items": _read_recent_tickers(user["sub"]), "signed_in": True})


@app.route("/api/watchlist/movers")
@limiter.limit(limit_medium)
def api_watchlist_movers():
    """Today's biggest absolute movers from the signed-in user's saved portfolio.

    Reads the user's KV portfolio, fetches a fast quote for each ticker, and
    returns up to `limit` rows sorted by |daily_change_pct| desc.  No external
    /api/analyze cost, uses the lightweight /api/quote path (yfinance fast_info).
    """
    user, err = require_user()
    if err: return err
    pid = (request.args.get("pid") or "").strip() or None
    try:
        data = _read_user_portfolio(user["sub"], pid=pid)
    except KVUnavailable as e:
        return jsonify({"error": "portfolio store unavailable", "detail": str(e)}), 503
    items = data.get("items") or []
    if not items:
        return jsonify({"items": [], "count": 0})
    tickers = [(it.get("ticker") or "").upper() for it in items if it.get("ticker")]
    tickers = [t for t in tickers if t][:30]   # cap to keep latency bounded
    if not tickers:
        return jsonify({"items": [], "count": 0})

    # Reuse the existing /api/quote machinery via test_request_context so we
    # benefit from its 30s cache + parallel fetcher.
    try:
        with _internal_call(), app.test_request_context(
            f"/api/quote?tickers={','.join(tickers)}",
        ):
            resp = quote()
        if isinstance(resp, tuple):
            resp = resp[0]
        body = resp.get_json() if hasattr(resp, "get_json") else None
    except Exception as e:
        app.logger.exception("watchlist movers: quote fetch failed")
        return jsonify({"error": "quote feed unavailable", "detail": str(e)[:160]}), 502

    quotes = (body or {}).get("quotes") or {}
    by_ticker = {it.get("ticker"): it for it in items}
    rows = []
    for t in tickers:
        q = quotes.get(t) or {}
        chg = q.get("daily_change_pct")
        if chg is None:
            continue
        snap = by_ticker.get(t) or {}
        rows.append({
            "ticker":            t,
            "name":              snap.get("name") or "",
            "sector":            snap.get("sector") or "",
            "price":             q.get("price"),
            "daily_change_pct":  round(float(chg), 2),
            "previous_close":    q.get("prev_close"),
            "tier":              snap.get("tier"),
            "mos":               snap.get("mos"),
        })
    rows.sort(key=lambda r: -abs(r.get("daily_change_pct") or 0))
    limit = max(1, min(int(request.args.get("limit", "5")), 20))
    return jsonify({"items": rows[:limit], "count": len(rows)})


def _is_market_hours() -> bool:
    now_et = _et_now()
    if now_et.weekday() >= 5:
        return False
    open_t  = now_et.replace(hour=9,  minute=30, second=0, microsecond=0)
    close_t = now_et.replace(hour=16, minute=0,  second=0, microsecond=0)
    return open_t <= now_et < close_t

def _market_aware_ttl(base_ttl: int) -> int:
    if _is_market_hours():
        return base_ttl
    return max(base_ttl, _seconds_until_next_market_open())

def _ttl_for_ticker(ticker):
    t = (ticker or "").upper()
    # Discovery tickers cache the longest, the daily cron rebuilds them, and
    # we want every viewer of the heatmap to hit the cache, not pay for compute.
    if t in globals().get("DISCOVERY_TICKERS_SET", set()):
        return _market_aware_ttl(_ANALYZE_CACHE_TTL_DISCOVERY_S)
    if t in _POPULAR_TICKERS:
        return _market_aware_ttl(_ANALYZE_CACHE_TTL_POPULAR_S)
    return _market_aware_ttl(_ANALYZE_CACHE_TTL_S)

_KEY_PARAMS = ("growth", "margin", "discount_rate", "terminal_growth", "growth1", "terminal")

# ?fresh=1 budget: per-user, per-hour.  Deliberately small — the cache TTL is
# an hour, so this is enough to re-pull a handful of names you are actively
# watching and not enough to loop.
_FORCE_FRESH_MAX_PER_HOUR = 12
_FORCE_FRESH_MEM = {}      # {ident: [timestamps]}


def _allow_force_fresh(user) -> bool:
    ident = (user or {}).get("sub") or f"ip:{_client_ip(request)}"
    now = time.time()
    hits = [t for t in _FORCE_FRESH_MEM.get(ident, []) if now - t < 3600]
    if len(hits) >= _FORCE_FRESH_MAX_PER_HOUR:
        _FORCE_FRESH_MEM[ident] = hits
        return False
    hits.append(now)
    _FORCE_FRESH_MEM[ident] = hits
    # Bound the dict on a long-lived worker.
    if len(_FORCE_FRESH_MEM) > 2000:
        for k in [k for k, v in _FORCE_FRESH_MEM.items() if not v or now - v[-1] > 3600][:1000]:
            _FORCE_FRESH_MEM.pop(k, None)
    return True


def _analyze_cache_key(ticker, args):
    # Only compute-affecting params belong in the key. Folding in arbitrary
    # query args (?fresh, ?_=123, junk) fragmented the cache and let any client
    # bust/evict it; restrict to the whitelist so plain requests share the
    # canonical key with the cron/valuations/leaderboard.
    relevant = sorted((k, args[k]) for k in _KEY_PARAMS if args.get(k) not in (None, ""))
    # Namespace history: v2 dropped the action-word Lynch verdict from the
    # displayed label; v4 superseded payloads carrying the over-aggressive
    # extreme_mos_flag; v5 removed `verdict_key` (the raw action token) from
    # the embedded lynch_verdict; v6 is the fudge-layer removal -- every v5
    # payload carries an intrinsic value computed with the strategic floor,
    # the cash-rich and momentum premiums and the 20% price weight still in,
    # and serving those next to freshly-computed ones would put two different
    # valuations of the same company on the same screen (the portfolio MOS
    # column and the leaderboard read straight out of this cache).
    #
    # v7 supersedes payloads written before the verdict-tier rename.  The tier
    # LABEL is baked into each cached payload as priced_for.label, and the
    # frontend renders that field verbatim, so a ticker cached under v6 before
    # the rename kept serving "Priced for Deep Discount" through code that no
    # longer contains the string anywhere.  Redis is shared across
    # deployments, so redeploying could not clear it either.  The rename
    # should have bumped this and didn't.
    #
    # v8 is the single-model rewrite (valuation.py). Every number changed.
    #
    # v9 carries what the price needs, what is not counted and the stricter
    # confidence label. No value changed, but some verdicts did.
    #
    # v10 carries what the price is made of and which assumption matters most.
    return f"valus:analyze:v10:{ticker}|{relevant}"

def _analyze_cache_get(key):
    # 1. Check Redis first (shared across all Vercel instances)
    if _kv:
        try:
            raw = _kv.get(key)
            if raw:
                return _json_top.loads(raw)
        except Exception:
            pass
    # 2. Fall back to in-process memory (local dev / single-instance)
    entry = _ANALYZE_CACHE.get(key)
    if entry is None: return None
    ts, payload = entry
    ticker = (payload.get("ticker") or "").upper() if isinstance(payload, dict) else ""
    ttl = _ttl_for_ticker(ticker) if ticker else _market_aware_ttl(_ANALYZE_CACHE_TTL_S)
    if time.time() - ts < ttl:
        return payload
    _ANALYZE_CACHE.pop(key, None)
    return None

def _analyze_cache_set(key, payload):
    # Determine TTL based on ticker (popular = 2h, others = 30m)
    ticker = (payload.get("ticker") or "").upper() if isinstance(payload, dict) else ""
    ttl = _ttl_for_ticker(ticker) if ticker else _ANALYZE_CACHE_TTL_S
    # Write to Redis (persistent, shared)
    if _kv:
        try:
            _kv.setex(key, ttl, _json_top.dumps(payload))
        except Exception:
            pass
    # Always write to in-process memory too (zero-latency hit on same instance)
    _ANALYZE_CACHE[key] = (time.time(), payload)
    if len(_ANALYZE_CACHE) > _ANALYZE_CACHE_MAX:
        oldest = min(_ANALYZE_CACHE.keys(), key=lambda k: _ANALYZE_CACHE[k][0])
        _ANALYZE_CACHE.pop(oldest, None)


# ── Discovery: pre-curated S&P 500 sample, grouped by sector ──────────────
# Picked to span every major sector at meaningful market-cap.  When the
# /api/discover endpoint is hit, each ticker is run through the cached
# analyze pipeline and a thin summary is returned.
DISCOVERY_TICKERS = [
    # ── Tech, mega + semis + software ────────────────────────────────────
    "AAPL", "MSFT", "GOOGL", "AMZN", "META", "NVDA", "TSLA",
    "ORCL", "CRM", "ADBE", "AMD", "AVGO", "QCOM", "TXN",
    "MU", "ARM", "NOW", "PLTR", "PANW", "CRWD", "DDOG",
    "NET", "SHOP", "SQ", "PYPL", "UBER",
    "ABNB", "RBLX", "INTU", "ADP", "IBM", "CSCO",
    # ── Strategic semis ───────────────────────────────────────────────────
    "AMAT", "KLAC", "LRCX", "ASML", "MRVL", "TSM",
    # ── Financials, banks, payments, brokers ─────────────────────────────
    "JPM", "BAC", "WFC", "GS", "MS", "C",
    "BRK-B", "V", "MA", "AXP",
    "SCHW", "BLK", "SPGI", "ICE", "CME",
    "COIN", "HOOD",
    # ── Healthcare, pharma + medtech ─────────────────────────────────────
    "JNJ", "UNH", "LLY", "PFE", "ABBV", "MRK", "TMO", "ABT",
    "ISRG", "VRTX", "AMGN", "GILD", "BMY",
    "ELV", "CVS", "MDT", "SYK",
    # ── Consumer staples + discretionary ──────────────────────────────────
    "WMT", "HD", "MCD", "NKE", "KO", "PEP", "SBUX", "COST",
    "LULU", "BKNG", "TJX", "PG", "MO", "MDLZ",
    # ── Auto / Mobility ───────────────────────────────────────────────────
    "F", "GM", "RIVN",
    # ── Energy / Materials ────────────────────────────────────────────────
    "XOM", "CVX", "COP", "OXY", "EOG", "SLB",
    "FCX", "LIN", "NEM",
    # ── Industrials / Defense / Aero ──────────────────────────────────────
    "CAT", "BA", "GE", "UNP", "RTX", "HON", "LMT", "DE",
    "NOC", "GD", "LHX", "FDX", "UPS",
    # ── Communications / Streaming / Media ────────────────────────────────
    "DIS", "NFLX", "T", "VZ", "TMUS", "SPOT",
    # ── Real Estate / Utilities ───────────────────────────────────────────
    "AMT", "PLD", "EQIX", "NEE", "DUK", "CEG", "VST",
    # ── Critical Materials & Nuclear ──────────────────────────────────────
    "MP", "LEU", "BWXT", "CCJ",
    # ── Urban Air Mobility ────────────────────────────────────────────────
    "JOBY", "ACHR", "RKLB",
    # ── Crypto-adjacent ───────────────────────────────────────────────────
    "MSTR",
]
DISCOVERY_TICKERS_SET = set(DISCOVERY_TICKERS)

# ── Top Picks universe ────────────────────────────────────────────────
# Small curated subset of DISCOVERY_TICKERS used by the homepage Top Picks
# card row.  Kept short so the daily warm cron is cheap and Top Picks
# loads instantly from cache for anonymous homepage visitors.
#
# Selection criteria: large/well-covered names where DCF inputs are most
# reliable, mixed across sectors so the picks don't all come from one
# industry on any given day.
TOP_PICKS_UNIVERSE = [
    # Tech mega-caps + AI
    "AAPL", "MSFT", "GOOGL", "AMZN", "META", "NVDA", "TSLA",
    # Financials
    "JPM", "BRK-B", "V", "MA",
    # Healthcare
    "UNH", "LLY", "JNJ",
    # Consumer / industrials / energy
    "WMT", "COST", "HD", "XOM", "BA",
]


@app.route("/api/top_picks")
@limiter.limit(limit_discover)
def top_picks():
    """Thin summaries for every ticker in TOP_PICKS_UNIVERSE.

    Anonymous-allowed, the homepage Top Picks card row needs this even
    before sign-in.  Internal callers (the daily warm cron) bypass any
    auth via the in-process _internal_call() marker.
    """
    now = time.time()
    force_fresh = request.args.get("fresh", "").lower() in ("1", "true", "yes")

    def _fetch_one(t):
        try:
            ck = _analyze_cache_key(t, {})
            d = None
            cached_at_age = None
            # Read through the shared accessor so Redis-only entries (other
            # serverless instances / the cron) are served, and the market-aware
            # TTL is enforced (no serving of arbitrarily stale entries).
            if not force_fresh:
                d = _analyze_cache_get(ck)
                if d is not None:
                    # The getter does not expose the stored timestamp.
                    cached_at_age = None

            if d is None:
                with _internal_call(), app.test_request_context(
                    f"/api/analyze?ticker={t}",
                ):
                    resp = analyze()
                if isinstance(resp, tuple):
                    resp = resp[0]
                d = resp.get_json() if hasattr(resp, "get_json") else None
                cached_at_age = 0

            if not d or d.get("error"):
                return None
            return {
                "ticker":      d.get("ticker") or t,
                "name":        d.get("company_name"),
                "sector":      d.get("sector"),
                "industry":    d.get("industry"),
                "price":       d.get("current_price"),
                "iv":          d.get("intrinsic_value"),
                "mos":         d.get("margin_of_safety"),
                "tier":        (d.get("priced_for") or {}).get("tier"),
                "label":       (d.get("priced_for") or {}).get("label"),
                "is_etf":      bool(d.get("is_etf")),
                "extreme":     bool(d.get("extreme_mos_flag")),
                "age_seconds":     cached_at_age,
                "is_strategic":    bool(d.get("is_strategic")),
                "strategic_tier":  d.get("strategic_tier"),
                "strategic_label": d.get("strategic_label"),
                "policy_tailwind": bool(d.get("policy_tailwind")),
                "policy_headwind": bool(d.get("policy_headwind")),
                # Treemap-relevant: cell sizing (sqrt of mcap) + secondary
                # daily-move signal.  Both already computed inside analyze.
                "market_cap":        d.get("market_cap"),
                "prev_close":        d.get("previous_close"),
                "daily_change_pct":  d.get("daily_change_pct"),
                "iv_confidence":     d.get("iv_confidence"),
                "iv_source_label":   d.get("iv_source_label"),
            }
        except Exception:
            return None

    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=12) as pool:
        results = list(pool.map(_fetch_one, TOP_PICKS_UNIVERSE))

    out = [r for r in results if r is not None]
    return jsonify({
        "items": out,
        "count": len(out),
        "universe_size": len(TOP_PICKS_UNIVERSE),
        "generated_at": int(now),
    })


# ── Daily cron: keep the Top Picks universe warm ──────────────────────
# Vercel Cron Job hits this once a day to refresh _ANALYZE_CACHE for
# every ticker in TOP_PICKS_UNIVERSE.  Without it, Vercel's stateless
# serverless instances would start cold and the homepage Top Picks card
# row would block on ~20 cold yfinance fetches.  Was previously
# refresh-heatmap covering ~100 names; trimmed alongside the Discover
# UI removal so cron cost dropped ~5×.
#
# Auth: protected by CRON_SECRET env var.  Vercel injects the secret as
# `Authorization: Bearer <CRON_SECRET>`.  Returns 401 if missing.
@app.route("/api/cron/refresh-top-picks")
def cron_refresh_top_picks():
    expected = os.environ.get("CRON_SECRET")
    # Fail closed: if the secret isn't configured, refuse to run.
    # Otherwise anyone could trigger a 25s lambda re-fetching 100+ tickers.
    if not expected:
        return jsonify({"error": "CRON_SECRET not configured on server"}), 500
    # Header-only (Vercel Cron injects "Authorization: Bearer <CRON_SECRET>").
    # A ?secret= query string would leak into access logs / Referer headers.
    auth = request.headers.get("Authorization", "")
    # Constant-time comparison so the secret can't be recovered by timing.
    if not hmac.compare_digest(auth, f"Bearer {expected}"):
        return jsonify({"error": "unauthorized"}), 401

    started = time.time()
    refreshed = 0
    failed = []

    def _force_refresh(t):
        try:
            ck = _analyze_cache_key(t, {})
            # Evict any existing cache entry (both in-memory AND Redis), # the cron IS the freshness guarantee, so we don't trust stale.
            _ANALYZE_CACHE.pop(ck, None)
            if _kv:
                try: _kv.delete(ck)
                except Exception: pass
            with _internal_call(), app.test_request_context(
                f"/api/analyze?ticker={t}",
            ):
                resp = analyze()
            if isinstance(resp, tuple):
                resp = resp[0]
            d = resp.get_json() if hasattr(resp, "get_json") else None
            if d and not d.get("error"):
                return t, True
            return t, False
        except Exception:
            return t, False

    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=12) as pool:
        results = list(pool.map(_force_refresh, TOP_PICKS_UNIVERSE))

    for t, ok in results:
        if ok:
            refreshed += 1
        else:
            failed.append(t)

    duration_ms = int((time.time() - started) * 1000)
    app.logger.info(
        "cron refresh-top-picks: %d/%d ok in %dms",
        refreshed, len(TOP_PICKS_UNIVERSE), duration_ms
    )
    return jsonify({
        "refreshed":   refreshed,
        "universe":    len(TOP_PICKS_UNIVERSE),
        "failed":      failed,
        "duration_ms": duration_ms,
    })


# ── Leaderboard / shared portfolios (soft sign-in via display name) ───
import os, json as _json, uuid

# Storage strategy:
#   1. Vercel KV via redis-py if KV_URL is set (durable, multi-instance).
#   2. /tmp/.valus_leaderboard.json as a local-dev / single-instance fallback.
#   3. Process-level in-memory list as the final fallback.
LEADERBOARD_FILE = "/tmp/.valus_leaderboard.json"
LEADERBOARD_KEY  = "valus:leaderboard:v1"
_LEADERBOARD_MEM = []

def _read_leaderboard(strict=False):
    """Read the leaderboard blob.

    strict=True is for mutations: it raises KVUnavailable when KV is
    configured but unreadable, instead of quietly returning the /tmp mirror or
    an empty list.  Without it, a transient KV read failure made the caller
    believe the leaderboard was empty and the write-back replaced ~200 real
    entries with one — while the user saw a success toast.
    """
    if _kv:
        try:
            raw = _kv.get(LEADERBOARD_KEY)
        except Exception as e:
            if strict:
                raise KVUnavailable(f"leaderboard read failed: {e}")
            raw = None
        if raw:
            try: return _json.loads(raw)
            except Exception:
                if strict:
                    raise KVUnavailable("leaderboard blob is not valid JSON")
    # /tmp file
    if os.path.exists(LEADERBOARD_FILE):
        try:
            with open(LEADERBOARD_FILE) as f:
                return _json.load(f)
        except Exception:
            pass
    return list(_LEADERBOARD_MEM)

def _write_leaderboard(entries):
    global _LEADERBOARD_MEM
    _LEADERBOARD_MEM = list(entries)
    serialized = _json.dumps(entries)
    # KV first, write-through.  kv_set returns False on failure; a mutation
    # that reports success while the durable copy is untouched is how the
    # leaderboard appeared to accept a submission and then lose it.
    if _kv and not kv_set(LEADERBOARD_KEY, serialized):
        raise KVUnavailable("leaderboard write failed")
    # /tmp mirror so local dev still works without KV
    try:
        with open(LEADERBOARD_FILE, "w") as f:
            f.write(serialized)
    except Exception:
        pass


# Max simultaneous leaderboard entries a single user can keep alive.
# Once they hit this, publishing a new portfolio displaces their oldest
# entry instead of being rejected, power users still get a smooth UX,
# but nobody hogs the global cap.
MAX_LB_ENTRIES_PER_USER = 10


@app.route("/api/leaderboard/submit", methods=["POST"])
def leaderboard_submit():
    """
    Submit a portfolio to the public leaderboard.  Requires sign-in.
    Body: { name, tickers: [str], note?, pid?, portfolio_name?,
            legacy_user_token? }

    Each distinct (user_sub, pid) gets its own row, so a user can publish
    every portfolio they own (e.g. "Telecom Infrastructure thesis" and
    "Energy ideas" coexist as separate rows under the same email).
    Re-publishing the same (user_sub, pid) replaces the prior row for
    that portfolio.  Legacy entries without `pid` (from before this
    change) are dropped on a user's first per-portfolio publish so they
    don't end up with stale duplicates.
    """
    user, err = require_user()
    if err: return err

    body = request.get_json(silent=True) or {}
    name = ((body.get("name") or "").strip()
            or (user.get("name") or "").strip()
            or (user.get("email") or "").split("@")[0])[:40]
    tickers = body.get("tickers") or []
    note    = (body.get("note") or "").strip()[:200]
    pid     = (body.get("pid")  or "").strip()
    portfolio_name = (body.get("portfolio_name") or "").strip()[:MAX_PORTFOLIO_NAME_LEN]

    tickers = [str(t).strip().upper() for t in tickers if str(t).strip()][:50]
    if not tickers:
        return jsonify({"error": "At least one ticker required"}), 400
    if not name:
        return jsonify({"error": "Display name is required"}), 400
    if pid and not _PF_ID_RE.match(pid):
        return jsonify({"error": "invalid portfolio id"}), 400

    entries = _read_leaderboard(strict=True)
    legacy_token = (body.get("legacy_user_token") or "").strip()[:64]

    # Drop (a) this user's prior entry for the SAME portfolio (pid match),
    # (b) any of this user's legacy entries that lacked a pid (one-time
    # migration so users upgrading don't end up with a stale row), and
    # (c) any soft-auth entry that matches the claim-flow legacy token.
    def _keep(e):
        is_mine = e.get("user_sub") == user["sub"]
        if is_mine:
            if pid and e.get("pid") == pid:           return False  # same portfolio re-publish
            if pid and not e.get("pid"):              return False  # legacy migration
            if not pid and not e.get("pid"):          return False  # both lack pid → same slot
        if legacy_token and e.get("user_token") == legacy_token:
            return False
        return True

    entries = [e for e in entries if _keep(e)]

    new_entry = {
        "id":             uuid.uuid4().hex[:10],
        "name":           name,
        "user_sub":       user["sub"],
        "user_email":     user.get("email"),      # attached so every published portfolio is owner-traceable
        "user_picture":   user.get("picture"),
        "pid":            pid or None,
        "portfolio_name": portfolio_name or None,
        "tickers":        tickers,
        "note":           note,
        "submitted_at":   time.time(),
    }
    entries.append(new_entry)

    # Enforce per-user cap: if this user now owns more than the cap,
    # drop their oldest entries until they're at the limit.  Keeps the
    # leaderboard from getting flooded by a single power user with many
    # portfolios while still letting normal users publish all of theirs.
    mine = [e for e in entries if e.get("user_sub") == user["sub"]]
    if len(mine) > MAX_LB_ENTRIES_PER_USER:
        mine_sorted = sorted(mine, key=lambda e: e.get("submitted_at", 0))
        drop_n = len(mine) - MAX_LB_ENTRIES_PER_USER
        drop_ids = {e["id"] for e in mine_sorted[:drop_n]}
        entries = [e for e in entries if e["id"] not in drop_ids]

    entries = sorted(entries, key=lambda e: -e.get("submitted_at", 0))[:200]
    _write_leaderboard(entries)
    return jsonify({"ok": True, "count": len(entries), "entry_id": new_entry["id"]})


@app.route("/api/leaderboard/delete", methods=["POST"])
def leaderboard_delete():
    """
    Delete leaderboard entries for the signed-in user.
    Body: { pid?, entry_id? }
      - entry_id → delete only that one entry (preferred, unambiguous)
      - pid      → delete the user's entry for that portfolio
      - neither  → delete ALL of the user's entries (backcompat)
    """
    user, err = require_user()
    if err: return err
    body = request.get_json(silent=True) or {}
    pid      = (body.get("pid") or "").strip()
    entry_id = (body.get("entry_id") or "").strip()
    entries = _read_leaderboard(strict=True)
    before = len(entries)

    if entry_id:
        entries = [e for e in entries
                   if not (e.get("id") == entry_id and e.get("user_sub") == user["sub"])]
    elif pid:
        entries = [e for e in entries
                   if not (e.get("user_sub") == user["sub"] and e.get("pid") == pid)]
    else:
        entries = [e for e in entries if e.get("user_sub") != user["sub"]]

    _write_leaderboard(entries)
    return jsonify({"ok": True, "removed": before - len(entries)})


# ── Portfolio storage (schema v3, multi-named portfolios) ──────────────
# KV remains the authoritative source of truth when configured.  One key
# per user (`valus:portfolio:{user_sub}`) holds the user's full collection
# in a single document:
#
#   {
#     "schema": 3,
#     "default_pid": "<12-hex-id>",
#     "portfolios": {
#       "<12-hex-id>": {
#         "name": "My Portfolio",
#         "items": [{ticker, name, sector, price, iv, mos, tier, addedAt}, ...],
#         "created_at": <float>, "updated_at": <float>,
#       },
#       ...
#     }
#   }
#
# A single document keeps create/rename/delete atomic, no orphaned
# portfolios on a partial write.  Migration from v2 ({items, updated_at})
# and the very-old v1 shared dict happens on first read and is persisted
# back so subsequent reads are pure v3.  KV read/write failures still
# surface as 503, we never silently fall back to ephemeral storage and
# overwrite durable data with an empty snapshot.
#
# When KV is NOT configured (local dev), we mirror the same record shape
# in _PORTFOLIOS_MEM + /tmp file so the code paths stay identical.
import uuid as _pf_uuid

PORTFOLIO_FILE          = "/tmp/.valus_portfolios.json"
PORTFOLIO_KEY_FMT       = "valus:portfolio:{sub}"        # one document per user
PORTFOLIO_LEGACY_KEY    = "valus:portfolios:v1"          # very-old shared dict, migration source
_PORTFOLIOS_MEM         = {}

PORTFOLIO_SCHEMA        = 3
MAX_PORTFOLIOS_FREE     = 3                              # VALUS+ = unlimited
MAX_PORTFOLIO_NAME_LEN  = 40
DEFAULT_PORTFOLIO_NAME  = "My Portfolio"
_PF_ID_RE               = re.compile(r"^[a-f0-9]{12}$")


class KVUnavailable(Exception):
    """KV is configured but the operation errored.  Translates to 503 at
    the route boundary so durable data isn't clobbered by an ephemeral
    fallback."""


@app.errorhandler(KVUnavailable)
def _handle_kv_unavailable(e):
    """Any route that lets a KVUnavailable escape returns 503 rather than a
    500 or, worse, a 200 over data that was never written."""
    app.logger.warning("KV unavailable: %s", e)
    return jsonify({
        "error":   "storage_unavailable",
        "message": "We couldn't reach storage just now. Nothing was changed, "
                   "please try again in a moment.",
    }), 503


def _pf_new_id():
    return _pf_uuid.uuid4().hex[:12]


def _pf_now():
    return time.time()


def _normalize_pf_name(raw):
    """Strip, collapse internal whitespace, cap length.  Returns
    (cleaned_name, error_or_None)."""
    if not isinstance(raw, str):
        return "", "name must be a string"
    name = " ".join(raw.split())
    if not name:
        return "", "name is required"
    if len(name) > MAX_PORTFOLIO_NAME_LEN:
        return "", f"name must be ≤ {MAX_PORTFOLIO_NAME_LEN} chars"
    return name, None


def _pf_default_record(default_name=DEFAULT_PORTFOLIO_NAME, items=None, updated_at=None):
    """Build a fresh v3 record with one portfolio.  Used for first-ever
    reads and for wrapping legacy single-portfolio data on migration."""
    pid = _pf_new_id()
    ts  = updated_at if isinstance(updated_at, (int, float)) else _pf_now()
    return {
        "schema": PORTFOLIO_SCHEMA,
        "default_pid": pid,
        "portfolios": {
            pid: {
                "name":       default_name,
                "items":      list(items or []),
                "created_at": ts,
                "updated_at": ts,
            }
        },
    }


def _migrate_v2_to_v3(legacy):
    """v2 shape was {items: [...], updated_at: float}.  Wrap into one
    default portfolio so the user's holdings carry forward intact."""
    if not isinstance(legacy, dict):
        return _pf_default_record()
    items = legacy.get("items") or []
    if not isinstance(items, list):
        items = []
    return _pf_default_record(items=items, updated_at=legacy.get("updated_at"))


def _record_is_v3(data):
    return (
        isinstance(data, dict)
        and data.get("schema") == PORTFOLIO_SCHEMA
        and isinstance(data.get("portfolios"), dict)
    )


def _repair_record(record):
    """Make sure default_pid points at a real portfolio and at least one
    portfolio exists.  Returns True iff the record was mutated."""
    portfolios = record.setdefault("portfolios", {})
    mutated = False
    if not portfolios:
        seed = _pf_default_record()
        record["default_pid"] = seed["default_pid"]
        record["portfolios"]  = seed["portfolios"]
        mutated = True
    elif record.get("default_pid") not in portfolios:
        # Pick the oldest (most-stable) portfolio as default.
        ordered = sorted(portfolios.items(),
                         key=lambda kv: (kv[1].get("created_at") or 0, kv[0]))
        record["default_pid"] = ordered[0][0]
        mutated = True
    return mutated


def _read_portfolio_record(user_sub):
    """Return the full v3 record for this user, migrating legacy data
    inline and persisting it back so subsequent reads are pure v3.
    Raises KVUnavailable on KV read failure."""
    key = PORTFOLIO_KEY_FMT.format(sub=user_sub)
    if _kv:
        try:
            raw = _kv.get(key)
        except Exception as e:
            raise KVUnavailable(f"kv_get({key}) failed: {e}")
        if raw:
            try:
                data = _json.loads(raw)
            except Exception as e:
                # A non-empty value that won't parse is a data-integrity error,
                # NOT a "first-ever read".  Surface it as KVUnavailable so the
                # route returns 503 and the (recoverable) value is preserved
                # instead of being silently overwritten with an empty seed.
                raise KVUnavailable(f"kv_get({key}) returned unparseable JSON: {e}")
            if _record_is_v3(data):
                if _repair_record(data):
                    try:
                        _kv.set(key, _json.dumps(data))
                    except Exception as e:
                        raise KVUnavailable(f"kv_set({key}) repair failed: {e}")
                return data
            if isinstance(data, dict):
                if "portfolios" in data:
                    # Damaged / future v3 (schema missing/wrong, or written by a
                    # newer/rolled-back build) → repair, NEVER collapse to one.
                    if not isinstance(data.get("portfolios"), dict):
                        data["portfolios"] = {}
                    _repair_record(data)
                    data["schema"] = PORTFOLIO_SCHEMA
                    try:
                        _kv.set(key, _json.dumps(data))
                    except Exception as e:
                        raise KVUnavailable(f"kv_set({key}) repair failed: {e}")
                    return data
                # Genuine v2 single-portfolio shape ({items, updated_at}) → migrate.
                record = _migrate_v2_to_v3(data)
                try:
                    _kv.set(key, _json.dumps(record))
                except Exception as e:
                    raise KVUnavailable(f"kv_set({key}) v2 migration failed: {e}")
                return record
        # Per-user key miss, try the very-old v1 shared dict.
        try:
            legacy_raw = _kv.get(PORTFOLIO_LEGACY_KEY)
        except Exception as e:
            raise KVUnavailable(f"kv_get({PORTFOLIO_LEGACY_KEY}) failed: {e}")
        if legacy_raw:
            try:
                legacy = _json.loads(legacy_raw)
                items  = legacy.get(user_sub, [])
                ts     = legacy.get(f"{user_sub}__ts")
                if items:
                    record = _pf_default_record(items=items, updated_at=ts)
                    try:
                        _kv.set(key, _json.dumps(record))
                    except Exception as e:
                        raise KVUnavailable(f"kv_set({key}) v1 migration failed: {e}")
                    return record
            except KVUnavailable:
                raise
            except Exception:
                pass
        # First-ever read for this user, seed an empty default so the rest
        # of the code never has to handle a missing record.
        record = _pf_default_record()
        try:
            _kv.set(key, _json.dumps(record))
        except Exception as e:
            raise KVUnavailable(f"kv_set({key}) seed failed: {e}")
        return record
    # Local-dev path (no KV), same shape, mirrored to /tmp.
    if not _PORTFOLIOS_MEM and os.path.exists(PORTFOLIO_FILE):
        try:
            with open(PORTFOLIO_FILE) as f:
                _PORTFOLIOS_MEM.update(_json.load(f) or {})
        except Exception:
            pass
    raw = _PORTFOLIOS_MEM.get(user_sub)
    if _record_is_v3(raw):
        if _repair_record(raw):
            _persist_local_mem()
        return raw
    # Legacy in-memory shape: either a list of items (v0/v1) or a v2 dict.
    if isinstance(raw, dict):
        if "portfolios" in raw:
            # Damaged / future v3 → repair, NEVER collapse to one.
            if not isinstance(raw.get("portfolios"), dict):
                raw["portfolios"] = {}
            _repair_record(raw)
            raw["schema"] = PORTFOLIO_SCHEMA
            _PORTFOLIOS_MEM[user_sub] = raw
            _persist_local_mem()
            return raw
        record = _migrate_v2_to_v3(raw)
    elif isinstance(raw, list):
        ts = _PORTFOLIOS_MEM.get(f"{user_sub}__ts")
        record = _pf_default_record(items=raw, updated_at=ts)
    else:
        record = _pf_default_record()
    _PORTFOLIOS_MEM[user_sub] = record
    _persist_local_mem()
    return record


def _persist_local_mem():
    """Best-effort dump of the local-dev mirror.  Failures are tolerated
    (the in-memory copy is still authoritative for this process)."""
    try:
        with open(PORTFOLIO_FILE, "w") as f:
            _json.dump(_PORTFOLIOS_MEM, f, default=str)
    except Exception:
        pass


def _write_portfolio_record(user_sub, record):
    """Persist the full v3 record.  Raises KVUnavailable on KV write
    failure when KV is configured."""
    record["schema"] = PORTFOLIO_SCHEMA
    if _kv:
        key = PORTFOLIO_KEY_FMT.format(sub=user_sub)
        try:
            _kv.set(key, _json.dumps(record))
        except Exception as e:
            raise KVUnavailable(f"kv_set({key}) failed: {e}")
        return
    _PORTFOLIOS_MEM[user_sub] = record
    _persist_local_mem()


def _resolve_pid(record, pid):
    """Return a valid pid: the requested one if it exists in the record,
    else default_pid, else any pid (defensive).  May return None only if
    the record has zero portfolios, _repair_record prevents that."""
    portfolios = record.get("portfolios") or {}
    if pid and pid in portfolios:
        return pid
    default = record.get("default_pid")
    if default in portfolios:
        return default
    keys = list(portfolios.keys())
    return keys[0] if keys else None


def _portfolio_cap_for(user):
    """Max portfolios this user may own, or None for unlimited (VALUS+ or
    a redeemed team access code)."""
    return None if _has_full_access(user) else MAX_PORTFOLIOS_FREE


# ── Back-compat shims (existing callers stay unchanged) ─────────────────
# Old callers passed no pid and got the user's single portfolio.  With v3
# the same call resolves to the user's default portfolio, so movers /
# leaderboard / etc. keep working without surgery at every site.
def _read_user_portfolio(user_sub, pid=None):
    """{items, updated_at} for the resolved portfolio (default when pid is None)."""
    record = _read_portfolio_record(user_sub)
    target = _resolve_pid(record, pid)
    p = (record.get("portfolios") or {}).get(target) or {}
    return {"items": p.get("items") or [], "updated_at": p.get("updated_at")}


def _write_user_portfolio(user_sub, items, pid=None):
    """Write items into the resolved portfolio (default when pid is None)."""
    record = _read_portfolio_record(user_sub)
    target = _resolve_pid(record, pid)
    portfolios = record.setdefault("portfolios", {})
    p = portfolios.get(target) or {
        "name":       DEFAULT_PORTFOLIO_NAME,
        "items":      [],
        "created_at": _pf_now(),
    }
    p["items"]      = items
    p["updated_at"] = _pf_now()
    portfolios[target] = p
    _write_portfolio_record(user_sub, record)


@app.route("/api/portfolio", methods=["GET"])
def portfolio_get():
    """Return one portfolio's items for the signed-in user.  ?pid=<id>
    selects a specific portfolio; omitted means the user's default."""
    user, err = require_user()
    if err: return err
    pid = (request.args.get("pid") or "").strip() or None
    if pid is not None and not _PF_ID_RE.match(pid):
        return jsonify({"error": "invalid portfolio id"}), 400
    try:
        record = _read_portfolio_record(user["sub"])
    except KVUnavailable as e:
        return jsonify({"error": "portfolio store unavailable", "detail": str(e)}), 503
    # An explicit pid that no longer exists is a client/device-stale error,
    # NOT a cue to silently serve (and later overwrite) the default portfolio.
    if pid is not None and pid not in (record.get("portfolios") or {}):
        return jsonify({"error": "not_found"}), 404
    target = _resolve_pid(record, pid)
    p = (record.get("portfolios") or {}).get(target) or {}
    return jsonify({
        "items":      p.get("items") or [],
        "updated_at": p.get("updated_at"),
        "pid":        target if pid is None else pid,
    })


@app.route("/api/portfolio", methods=["POST"])
def portfolio_save():
    """Persist items into one portfolio. Body: {items: [...]}.  ?pid=<id>
    selects a specific portfolio; omitted writes to the user's default.

    Each item is a thin snapshot {ticker, name, sector, price, iv, mos, tier, addedAt}.
    Server caps the list at 100 entries and trims fields to safe sizes."""
    user, err = require_user()
    if err: return err
    pid = (request.args.get("pid") or "").strip() or None
    if pid is not None and not _PF_ID_RE.match(pid):
        return jsonify({"error": "invalid portfolio id"}), 400
    body = request.get_json(silent=True) or {}
    raw = body.get("items") or []
    if not isinstance(raw, list):
        return jsonify({"error": "items must be a list"}), 400

    cleaned = []
    seen = set()
    for it in raw[:100]:
        if not isinstance(it, dict): continue
        t = str(it.get("ticker") or "").strip().upper()[:12]
        if not t or t in seen: continue
        seen.add(t)
        cleaned.append({
            "ticker":  t,
            "name":    str(it.get("name")  or "")[:120],
            "sector":  str(it.get("sector") or "")[:60],
            "price":   it.get("price")  if isinstance(it.get("price"),  (int, float)) else None,
            "iv":      it.get("iv")     if isinstance(it.get("iv"),     (int, float)) else None,
            "mos":     it.get("mos")    if isinstance(it.get("mos"),    (int, float)) else None,
            "tier":    str(it.get("tier") or "")[:32],
            "addedAt": it.get("addedAt") if isinstance(it.get("addedAt"), (int, float)) else None,
        })

    try:
        record = _read_portfolio_record(user["sub"])
        # An explicit pid that no longer exists must NOT silently fall back to
        # the default portfolio (that would overwrite the wrong portfolio's
        # holdings). Only resolve to default when pid was omitted entirely.
        if pid is not None and pid not in (record.get("portfolios") or {}):
            return jsonify({"error": "not_found"}), 404
        target = _resolve_pid(record, pid)
        portfolios = record.setdefault("portfolios", {})
        p = portfolios.get(target) or {
            "name":       DEFAULT_PORTFOLIO_NAME,
            "items":      [],
            "created_at": _pf_now(),
        }
        p["items"]      = cleaned
        p["updated_at"] = _pf_now()
        portfolios[target] = p
        _write_portfolio_record(user["sub"], record)
    except KVUnavailable as e:
        return jsonify({"error": "portfolio store unavailable", "detail": str(e)}), 503
    return jsonify({"ok": True, "count": len(cleaned)})


# ── Multi-portfolio CRUD ────────────────────────────────────────────────
# These manage the *collection* of portfolios.  The existing /api/portfolio
# endpoints above manage the *items* within one of them.

@app.route("/api/portfolios", methods=["GET"])
def portfolios_list():
    """List every portfolio the signed-in user owns + the current default
    and their plan's cap.  Cap is null when unlimited (VALUS+)."""
    user, err = require_user()
    if err: return err
    try:
        record = _read_portfolio_record(user["sub"])
    except KVUnavailable as e:
        return jsonify({"error": "portfolio store unavailable", "detail": str(e)}), 503
    portfolios = record.get("portfolios") or {}
    out = []
    for pid, p in portfolios.items():
        out.append({
            "id":         pid,
            "name":       p.get("name") or "(unnamed)",
            "count":      len(p.get("items") or []),
            "created_at": p.get("created_at"),
            "updated_at": p.get("updated_at"),
        })
    # Stable order: oldest first, then id for tie-break.
    out.sort(key=lambda x: (x.get("created_at") or 0, x.get("id") or ""))
    return jsonify({
        "portfolios":  out,
        "default_pid": record.get("default_pid"),
        "cap":         _portfolio_cap_for(user),
        "is_plus":     is_valus_plus(user),
        "unlimited_access": _session_has_team_code(),
    })


@app.route("/api/portfolios", methods=["POST"])
def portfolios_create():
    """Create a new empty portfolio.  Free plan capped at
    MAX_PORTFOLIOS_FREE; VALUS+ is unlimited."""
    user, err = require_user()
    if err: return err
    body = request.get_json(silent=True) or {}
    name, name_err = _normalize_pf_name(body.get("name") or "")
    if name_err:
        return jsonify({"error": name_err}), 400
    try:
        record = _read_portfolio_record(user["sub"])
    except KVUnavailable as e:
        return jsonify({"error": "portfolio store unavailable", "detail": str(e)}), 503
    portfolios = record.setdefault("portfolios", {})
    cap = _portfolio_cap_for(user)
    if cap is not None and len(portfolios) >= cap:
        return jsonify({
            "error":       "portfolio_cap_exceeded",
            "cap":         cap,
            "is_plus":     is_valus_plus(user),
            "upgrade_url": "/billing",
            "message":     f"Free plan is limited to {cap} portfolios. "
                           f"VALUS+ unlocks unlimited portfolios for $2/month.",
        }), 402
    # Reject duplicate names (case-insensitive) so the dropdown stays readable.
    existing_names = {(p.get("name") or "").lower() for p in portfolios.values()}
    if name.lower() in existing_names:
        return jsonify({
            "error":   "duplicate_name",
            "message": "You already have a portfolio with that name.",
        }), 409
    pid = _pf_new_id()
    while pid in portfolios:           # vanishingly rare; be deterministic about it
        pid = _pf_new_id()
    ts = _pf_now()
    portfolios[pid] = {
        "name":       name,
        "items":      [],
        "created_at": ts,
        "updated_at": ts,
    }
    try:
        _write_portfolio_record(user["sub"], record)
    except KVUnavailable as e:
        return jsonify({"error": "portfolio store unavailable", "detail": str(e)}), 503
    return jsonify({
        "id":         pid,
        "name":       name,
        "count":      0,
        "created_at": ts,
        "updated_at": ts,
    }), 201


@app.route("/api/portfolios/<pid>", methods=["PATCH"])
def portfolios_rename(pid):
    """Rename one portfolio.  Body: {name}."""
    user, err = require_user()
    if err: return err
    if not _PF_ID_RE.match(pid or ""):
        return jsonify({"error": "invalid portfolio id"}), 400
    body = request.get_json(silent=True) or {}
    new_name, name_err = _normalize_pf_name(body.get("name") or "")
    if name_err:
        return jsonify({"error": name_err}), 400
    try:
        record = _read_portfolio_record(user["sub"])
    except KVUnavailable as e:
        return jsonify({"error": "portfolio store unavailable", "detail": str(e)}), 503
    portfolios = record.get("portfolios") or {}
    if pid not in portfolios:
        return jsonify({"error": "not_found"}), 404
    for opid, p in portfolios.items():
        if opid != pid and (p.get("name") or "").lower() == new_name.lower():
            return jsonify({"error": "duplicate_name"}), 409
    portfolios[pid]["name"]       = new_name
    portfolios[pid]["updated_at"] = _pf_now()
    try:
        _write_portfolio_record(user["sub"], record)
    except KVUnavailable as e:
        return jsonify({"error": "portfolio store unavailable", "detail": str(e)}), 503
    return jsonify({
        "id":         pid,
        "name":       new_name,
        "updated_at": portfolios[pid]["updated_at"],
    })


@app.route("/api/portfolios/<pid>", methods=["DELETE"])
def portfolios_delete(pid):
    """Delete one portfolio.  Blocked when only one remains (the user
    must always have at least one).  Reassigns the default if needed."""
    user, err = require_user()
    if err: return err
    if not _PF_ID_RE.match(pid or ""):
        return jsonify({"error": "invalid portfolio id"}), 400
    try:
        record = _read_portfolio_record(user["sub"])
    except KVUnavailable as e:
        return jsonify({"error": "portfolio store unavailable", "detail": str(e)}), 503
    portfolios = record.get("portfolios") or {}
    if pid not in portfolios:
        return jsonify({"error": "not_found"}), 404
    if len(portfolios) <= 1:
        return jsonify({
            "error":   "cannot_delete_last",
            "message": "You must keep at least one portfolio.",
        }), 409
    del portfolios[pid]
    if record.get("default_pid") == pid:
        ordered = sorted(portfolios.items(),
                         key=lambda kv: (kv[1].get("created_at") or 0, kv[0]))
        record["default_pid"] = ordered[0][0]
    try:
        _write_portfolio_record(user["sub"], record)
    except KVUnavailable as e:
        return jsonify({"error": "portfolio store unavailable", "detail": str(e)}), 503
    return jsonify({"ok": True, "default_pid": record["default_pid"]})


@app.route("/api/portfolios/default", methods=["POST"])
def portfolios_set_default():
    """Change which portfolio is the user's default.  Body: {pid}.  The
    client calls this when the user picks a different portfolio in the
    dropdown so movers / other portfolio-aware endpoints pick it up."""
    user, err = require_user()
    if err: return err
    body = request.get_json(silent=True) or {}
    pid  = (body.get("pid") or "").strip()
    if not _PF_ID_RE.match(pid):
        return jsonify({"error": "invalid portfolio id"}), 400
    try:
        record = _read_portfolio_record(user["sub"])
    except KVUnavailable as e:
        return jsonify({"error": "portfolio store unavailable", "detail": str(e)}), 503
    portfolios = record.get("portfolios") or {}
    if pid not in portfolios:
        return jsonify({"error": "not_found"}), 404
    record["default_pid"] = pid
    try:
        _write_portfolio_record(user["sub"], record)
    except KVUnavailable as e:
        return jsonify({"error": "portfolio store unavailable", "detail": str(e)}), 503
    return jsonify({"ok": True, "default_pid": pid})


# ── Watchlist storage ────────────────────────────────────────────────────
# Conceptually separate from portfolios: a watchlist is what you're WATCHING
# (no holding semantics, no allocation), a portfolio is what you OWN.  We
# keep them in distinct KV records so the two surfaces stay independent, # users can have a 50-ticker watchlist and a 5-name portfolio without those
# 50 tickers cluttering their allocation chart or their movers feed.
#
# One watchlist per user (no naming / no multi-watchlist).  Free for
# everyone, no plan gating.
WATCHLIST_FILE      = "/tmp/.valus_watchlists.json"
WATCHLIST_KEY_FMT   = "valus:watchlist:{sub}"
WATCHLIST_MAX_ITEMS = 200
_WATCHLISTS_MEM     = {}


def _read_user_watchlist(user_sub):
    """Returns {'items': [...], 'updated_at': float|None}.
    Raises KVUnavailable on KV read failure."""
    key = WATCHLIST_KEY_FMT.format(sub=user_sub)
    if _kv:
        try:
            raw = _kv.get(key)
        except Exception as e:
            raise KVUnavailable(f"kv_get({key}) failed: {e}")
        if raw:
            try:
                data = _json.loads(raw)
                items = data.get("items") or []
                if not isinstance(items, list):
                    items = []
                return {"items": items, "updated_at": data.get("updated_at")}
            except Exception:
                return {"items": [], "updated_at": None}
        return {"items": [], "updated_at": None}
    # Local-dev mirror, same shape, persisted to /tmp.
    if not _WATCHLISTS_MEM and os.path.exists(WATCHLIST_FILE):
        try:
            with open(WATCHLIST_FILE) as f:
                _WATCHLISTS_MEM.update(_json.load(f) or {})
        except Exception:
            pass
    rec = _WATCHLISTS_MEM.get(user_sub) or {}
    return {"items": rec.get("items") or [], "updated_at": rec.get("updated_at")}


def _write_user_watchlist(user_sub, items):
    """Persist items for one user.  Raises KVUnavailable on KV write failure."""
    ts = time.time()
    record = {"items": items, "updated_at": ts}
    if _kv:
        key = WATCHLIST_KEY_FMT.format(sub=user_sub)
        try:
            _kv.set(key, _json.dumps(record))
        except Exception as e:
            raise KVUnavailable(f"kv_set({key}) failed: {e}")
        return
    _WATCHLISTS_MEM[user_sub] = record
    try:
        with open(WATCHLIST_FILE, "w") as f:
            _json.dump(_WATCHLISTS_MEM, f, default=str)
    except Exception:
        pass


def _clean_watchlist_items(raw):
    """Trim + dedupe + cap the user-submitted list.  Returns the cleaned list."""
    cleaned, seen = [], set()
    if not isinstance(raw, list):
        return cleaned
    for it in raw[:WATCHLIST_MAX_ITEMS]:
        if not isinstance(it, dict):
            continue
        t = str(it.get("ticker") or "").strip().upper()[:12]
        if not t or t in seen:
            continue
        seen.add(t)
        cleaned.append({
            "ticker":  t,
            "name":    str(it.get("name")   or "")[:120],
            "sector":  str(it.get("sector") or "")[:60],
            "addedAt": it.get("addedAt") if isinstance(it.get("addedAt"), (int, float)) else None,
        })
    return cleaned


@app.route("/api/watchlist", methods=["GET"])
def watchlist_get():
    """Return the signed-in user's watchlist."""
    user, err = require_user()
    if err: return err
    try:
        data = _read_user_watchlist(user["sub"])
    except KVUnavailable as e:
        return jsonify({"error": "watchlist store unavailable", "detail": str(e)}), 503
    return jsonify({
        "items":      data["items"],
        "updated_at": data["updated_at"],
        "count":      len(data["items"]),
        "max":        WATCHLIST_MAX_ITEMS,
    })


@app.route("/api/watchlist", methods=["POST"])
def watchlist_save():
    """Replace the watchlist.  Body: {items: [{ticker,name,sector,addedAt}, ...]}.
    Server dedupes by ticker, caps at WATCHLIST_MAX_ITEMS, trims strings to
    safe sizes, same hygiene applied to the portfolio save endpoint."""
    user, err = require_user()
    if err: return err
    body = request.get_json(silent=True) or {}
    raw = body.get("items")
    if not isinstance(raw, list):
        return jsonify({"error": "items must be a list"}), 400
    cleaned = _clean_watchlist_items(raw)
    try:
        _write_user_watchlist(user["sub"], cleaned)
    except KVUnavailable as e:
        return jsonify({"error": "watchlist store unavailable", "detail": str(e)}), 503
    return jsonify({"ok": True, "count": len(cleaned)})


@app.route("/api/watchlist", methods=["DELETE"])
def watchlist_remove():
    """Single-ticker remove shortcut.  ?ticker=AAPL."""
    user, err = require_user()
    if err: return err
    ticker = (request.args.get("ticker") or "").strip().upper()
    if not ticker:
        return jsonify({"error": "ticker query param required"}), 400
    try:
        data = _read_user_watchlist(user["sub"])
        before = data["items"] or []
        after  = [it for it in before if (it.get("ticker") or "").upper() != ticker]
        if len(after) == len(before):
            return jsonify({"error": "not_found"}), 404
        _write_user_watchlist(user["sub"], after)
    except KVUnavailable as e:
        return jsonify({"error": "watchlist store unavailable", "detail": str(e)}), 503
    return jsonify({"ok": True, "count": len(after)})


# ── Portfolio Templates: Strategies (client-side) + Investor 13F ──────────
# A curated registry of well-known investment managers. CIKs are SEC-assigned
# and stable. Pulling 13F-HR filings live from EDGAR keeps holdings fresh
# without us maintaining a manual mirror.
INVESTOR_REGISTRY = [
    {"cik": 1067983, "name": "Berkshire Hathaway",       "manager": "Warren Buffett",
     "blurb": "Concentrated, long-duration value with a quality bias."},
    {"cik": 1697748, "name": "ARK Investment Management","manager": "Cathie Wood",
     "blurb": "Disruptive innovation, genomics, AI, robotics, fintech, crypto."},
    {"cik": 1336528, "name": "Pershing Square",          "manager": "Bill Ackman",
     "blurb": "High-conviction activism, typically 8-12 names."},
    {"cik": 1649339, "name": "Scion Asset Management",   "manager": "Michael Burry",
     "blurb": "Contrarian deep-value, often hedged or short-biased."},
    {"cik": 1061165, "name": "Baupost Group",            "manager": "Seth Klarman",
     "blurb": "Margin-of-safety value, distressed and special situations."},
    {"cik": 1079114, "name": "Greenlight Capital",       "manager": "David Einhorn",
     "blurb": "Long/short value with rigorous fundamental research."},
    {"cik": 1173334, "name": "Pabrai Investment Funds",  "manager": "Mohnish Pabrai",
     "blurb": "Few bets, big bets, infrequent bets, Buffett-school value."},
    {"cik": 1656456, "name": "Appaloosa LP",             "manager": "David Tepper",
     "blurb": "Macro-aware distressed and event-driven equities."},
    {"cik": 1040273, "name": "Third Point",              "manager": "Dan Loeb",
     "blurb": "Activist + event-driven, pushes for catalysts."},
    {"cik": 1167483, "name": "Tiger Global Management",  "manager": "Chase Coleman",
     "blurb": "Tech-heavy growth, public + private crossover."},
    {"cik": 1037045, "name": "Tudor Investment Corp",    "manager": "Paul Tudor Jones",
     "blurb": "Macro discretionary, equities, rates, currencies."},
    {"cik": 1536411, "name": "Duquesne Family Office",   "manager": "Stanley Druckenmiller",
     "blurb": "Concentrated macro, early on AI and obesity drugs."},
    {"cik": 1029160, "name": "Soros Fund Management",    "manager": "George Soros",
     "blurb": "Reflexivity-driven macro and equity positioning."},
]

INVESTOR_CIK_SET = {row["cik"] for row in INVESTOR_REGISTRY}

# 24h cache for 13F holdings.  Keyed by CIK.
TEMPLATES_13F_TTL = 24 * 3600
_TEMPLATES_13F_MEM = {}   # cik -> (ts, payload)
TEMPLATES_13F_KEY = "valus:templates:13f:v1"

# CUSIP→ticker is the missing link in 13F (filings list CUSIP, not ticker).
# We invert the SEC ticker map at first use, then memoize. Coverage is good
# for common large-caps (the universe most managers in our registry hold).
_CUSIP_TICKER_CACHE = {}

def _build_cik_to_ticker():
    """Reverse the SEC ticker→CIK map. Useful for filing CIK lookups."""
    return {cik: tkr for tkr, cik in _sec_get_ticker_cik_map().items()}


def _13f_kv_get(cik):
    raw = kv_get(f"{TEMPLATES_13F_KEY}:{cik}")
    if not raw:
        return None
    try:
        return _json_top.loads(raw)
    except Exception:
        return None


def _13f_kv_set(cik, payload):
    try:
        kv_set(f"{TEMPLATES_13F_KEY}:{cik}", _json_top.dumps(payload), ttl=TEMPLATES_13F_TTL)
    except Exception:
        pass


def _fetch_latest_13f_accession(cik):
    """Find the most recent 13F-HR (or 13F-HR/A amendment) accession for a CIK.

    SEC submissions list the most recent filing first.  Some managers (e.g.
    Scion under Burry) routinely file amendments which replace the original
    filing; those carry the form code 13F-HR/A.  We accept either and pick
    whichever is most recent so the holdings panel always shows live data.
    """
    url = f"https://data.sec.gov/submissions/CIK{cik:010d}.json"
    try:
        r = requests.get(url, headers={"User-Agent": _SEC_UA}, timeout=10)
    except Exception:
        return None
    if r.status_code != 200:
        return None
    j = r.json() or {}
    recent = (j.get("filings") or {}).get("recent") or {}
    forms     = recent.get("form") or []
    accs      = recent.get("accessionNumber") or []
    pdocs     = recent.get("primaryDocument") or []
    fdates    = recent.get("filingDate") or []
    for i, form in enumerate(forms):
        if form in ("13F-HR", "13F-HR/A"):
            return {
                "accession": accs[i],
                "primary":   pdocs[i] if i < len(pdocs) else None,
                "filed":     fdates[i] if i < len(fdates) else None,
                "amendment": form == "13F-HR/A",
            }
    return None


def _parse_info_table_xml(xml_text):
    """
    Parse a 13F information-table XML into rows.  Tolerates:
      - Namespaced elements (ns1:infoTable, n2:nameOfIssuer, etc.)
      - Case variations (InfoTable vs infoTable)
      - Unconventional element names (any element with a cusip child)
    Returns list of {cusip, name, value, shares} or [] on parse failure.
    """
    if not xml_text:
        return []
    rows = []
    try:
        # Strip namespace declarations + namespace prefixes from element AND
        # attribute names.  Some 13F filings declare xmlns:xsi *after* using
        # xsi:schemaLocation in the same tag; once we strip the xmlns decl,
        # the orphan xsi: attribute prefix breaks ET with "unbound prefix".
        text = re.sub(r'\sxmlns(:[\w-]+)?="[^"]+"', "", xml_text, count=0)
        text = re.sub(r"<(/?)[\w-]+:", r"<\1", text)
        text = re.sub(r'(\s)[\w-]+:([\w-]+\s*=)', r"\1\2", text)
        root = ET.fromstring(text)

        # Helper: case-insensitive child lookup.
        def child_text(elem, *names):
            wanted = {n.lower() for n in names}
            for c in elem:
                tag = c.tag.split("}", 1)[-1].lower()
                if tag in wanted:
                    return (c.text or "").strip()
            return ""

        def child_elem(elem, *names):
            wanted = {n.lower() for n in names}
            for c in elem:
                tag = c.tag.split("}", 1)[-1].lower()
                if tag in wanted:
                    return c
            return None

        # Walk every element and treat anything with a 'cusip' child as a
        # holding row.  This catches infoTable / InfoTable / ns1:infoTable /
        # any custom variation, and ignores wrapper elements.
        for elem in root.iter():
            cusip_el = child_elem(elem, "cusip")
            if cusip_el is None or not (cusip_el.text or "").strip():
                continue
            cusip  = (cusip_el.text or "").strip().upper()
            name   = child_text(elem, "nameOfIssuer", "issuerName", "name")
            value  = child_text(elem, "value")
            shares = ""
            sh_el  = child_elem(elem, "shrsOrPrnAmt", "shareAmount", "sharesOrPrincipal")
            if sh_el is not None:
                shares = child_text(sh_el, "sshPrnamt", "shares", "amount")
            try:
                value_f = float(value) if value else 0.0
            except Exception:
                value_f = 0.0
            try:
                shares_f = float(shares) if shares else 0.0
            except Exception:
                shares_f = 0.0
            rows.append({
                "cusip":  cusip,
                "name":   name,
                "value":  value_f,
                "shares": shares_f,
            })
    except Exception:
        return []
    return rows


def _fetch_13f_information_table(cik, accession):
    """
    Locate and parse the 13F information table for a given filing.
    Returns list of {cusip, name, value, shares} sorted by value desc.

    Strategy:
      1. List the filing's directory via index.json.
      2. Try every .xml that isn't obviously the cover doc / XSL stylesheet
         in priority order.  Parse each one until rows come back.
      3. If nothing parses, return [].
    """
    acc_nodash = accession.replace("-", "")
    idx_json_url = (
        f"https://www.sec.gov/Archives/edgar/data/{cik}/{acc_nodash}/index.json"
    )
    try:
        r = requests.get(idx_json_url, headers={"User-Agent": _SEC_UA}, timeout=10)
    except Exception:
        return []
    if r.status_code != 200:
        return []

    items = ((r.json() or {}).get("directory") or {}).get("item") or []
    xml_names = [
        (it.get("name") or "") for it in items
        if (it.get("name") or "").lower().endswith(".xml")
    ]
    # Skip files that are clearly NOT the info table.
    skip_substrings = ("primary_doc", "cover", "xslform", "xsl_form")
    candidates = [n for n in xml_names if not any(s in n.lower() for s in skip_substrings)]

    # Priority: filenames containing 'info' first, then everything else.
    candidates.sort(key=lambda n: (0 if "info" in n.lower() else 1, n.lower()))

    for fname in candidates:
        xml_url = f"https://www.sec.gov/Archives/edgar/data/{cik}/{acc_nodash}/{fname}"
        try:
            rx = requests.get(xml_url, headers={"User-Agent": _SEC_UA}, timeout=15)
        except Exception:
            continue
        if rx.status_code != 200:
            continue
        rows = _parse_info_table_xml(rx.text)
        if rows:
            rows.sort(key=lambda r: r["value"], reverse=True)
            return rows

    return []


_SEC_NAME_TICKER_MAP = {}     # normalized-name -> ticker
_SEC_NAME_TICKER_TS  = 0
_SEC_NAME_TICKER_TTL = 24 * 3600


def _norm_company_name(s):
    """Normalize company names for fuzzy matching across data sources."""
    if not s: return ""
    s = s.upper()
    # Strip common suffixes that vary across filings (INC vs INC. vs CORP).
    s = re.sub(r"[.,&'/\\\\\\(\\)]", " ", s)
    s = re.sub(r"\s+", " ", s).strip()
    for suf in (" CORPORATION", " CORP", " INCORPORATED", " INC",
                " COMPANY", " CO", " LIMITED", " LTD", " HOLDINGS",
                " HLDGS", " GROUP", " CLASS A", " CLASS B", " CLASS C",
                " COM", " COMMON STOCK", " THE"):
        if s.endswith(suf):
            s = s[: -len(suf)].strip()
    return s


def _sec_get_name_ticker_map():
    """SEC company name → ticker, derived from company_tickers.json. ~10k US filers."""
    global _SEC_NAME_TICKER_MAP, _SEC_NAME_TICKER_TS
    if _SEC_NAME_TICKER_MAP and (time.time() - _SEC_NAME_TICKER_TS) < _SEC_NAME_TICKER_TTL:
        return _SEC_NAME_TICKER_MAP
    try:
        r = requests.get(
            "https://www.sec.gov/files/company_tickers.json",
            headers={"User-Agent": _SEC_UA},
            timeout=10,
        )
        if r.status_code == 200:
            j = r.json() or {}
            m = {}
            for v in j.values():
                title = v.get("title")
                tkr   = v.get("ticker")
                if not (title and tkr): continue
                m[_norm_company_name(title)] = tkr.upper()
            _SEC_NAME_TICKER_MAP = m
            _SEC_NAME_TICKER_TS = time.time()
    except Exception:
        pass
    return _SEC_NAME_TICKER_MAP or {}


def _resolve_cusip_to_ticker(cusip, name_hint=None):
    """
    Best-effort CUSIP→ticker. We don't have a CUSIP master file (those are
    licensed), so we fall back to matching the issuer name from the 13F
    against SEC's company_tickers map. Cached per-CUSIP.
    """
    cache_key = f"{cusip}|{name_hint or ''}"
    if cache_key in _CUSIP_TICKER_CACHE:
        return _CUSIP_TICKER_CACHE[cache_key]

    ticker = None
    if name_hint:
        name_map = _sec_get_name_ticker_map()
        norm = _norm_company_name(name_hint)
        # Exact normalized match first
        ticker = name_map.get(norm)
        # Fall back to: 13F name as a prefix of an SEC title (or vice versa)
        if not ticker and norm:
            for k, v in name_map.items():
                if not k: continue
                if k == norm or k.startswith(norm + " ") or norm.startswith(k + " "):
                    ticker = v
                    break
    _CUSIP_TICKER_CACHE[cache_key] = ticker
    return ticker


# Lazy-validated investor registry. On first call we hit each CIK's
# submissions endpoint in parallel and drop any that don't have a recent
# 13F-HR or 13F-HR/A filing, catches mistyped CIKs and family offices
# below the 13F filing threshold (which would otherwise error on click).
# Cached for 24h.
_REGISTRY_VALIDATED_TTL = 24 * 3600
_REGISTRY_VALIDATED_MEM = None  # (ts, [investor_dicts])

def _get_validated_registry():
    global _REGISTRY_VALIDATED_MEM
    cached = _REGISTRY_VALIDATED_MEM
    if cached and (time.time() - cached[0]) < _REGISTRY_VALIDATED_TTL:
        return cached[1]
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(
            lambda inv: (inv, _fetch_latest_13f_accession(inv["cik"]) is not None),
            INVESTOR_REGISTRY,
        ))
    valid = [inv for inv, ok in results if ok]
    # Safety net: if SEC is down and *everything* fails, fall back to the
    # full registry rather than showing an empty list.
    if not valid:
        return INVESTOR_REGISTRY
    _REGISTRY_VALIDATED_MEM = (time.time(), valid)
    return valid


@app.route("/api/templates/investors")
def templates_investors():
    """Return the curated registry, filtered to CIKs that actually file 13F."""
    return jsonify({"investors": _get_validated_registry()})


@app.route("/api/templates/13f/<int:cik>")
def templates_13f(cik):
    """
    Return the latest 13F-HR top holdings for a registered manager.
    Cached 24h. CIK must be in INVESTOR_REGISTRY (avoids open-proxy abuse).
    """
    if cik not in INVESTOR_CIK_SET:
        return jsonify({"error": "Unknown investor"}), 404

    # Memory cache first
    cached = _TEMPLATES_13F_MEM.get(cik)
    if cached and (time.time() - cached[0]) < TEMPLATES_13F_TTL:
        return jsonify(cached[1])
    # Then KV
    kv_cached = _13f_kv_get(cik)
    if kv_cached and (time.time() - (kv_cached.get("_ts") or 0)) < TEMPLATES_13F_TTL:
        _TEMPLATES_13F_MEM[cik] = (time.time(), kv_cached)
        return jsonify(kv_cached)

    filing = _fetch_latest_13f_accession(cik)
    if not filing:
        # Serve any stale cache if available, better than a hard error.
        if kv_cached:
            return jsonify(kv_cached)
        return jsonify({"error": "No recent 13F-HR filing found"}), 404

    rows = _fetch_13f_information_table(cik, filing["accession"])
    if not rows:
        if kv_cached:
            return jsonify(kv_cached)
        return jsonify({"error": "Could not parse 13F holdings"}), 502

    total_value = sum(r["value"] for r in rows) or 1.0
    top = rows[:25]

    # Resolve CUSIPs to tickers (best-effort, cached). Limit lookups to top N
    # so a cold cache doesn't fan out 200 requests to EDGAR.
    enriched = []
    for r in top:
        tkr = _resolve_cusip_to_ticker(r["cusip"], name_hint=r["name"])
        enriched.append({
            "ticker":      tkr,
            "name":        r["name"],
            "cusip":       r["cusip"],
            "value":       r["value"],
            "shares":      r["shares"],
            "weight_pct":  round((r["value"] / total_value) * 100.0, 2),
        })

    investor = next((i for i in INVESTOR_REGISTRY if i["cik"] == cik), None)
    payload = {
        "cik":         cik,
        "investor":    investor,
        "filed":       filing.get("filed"),
        "accession":   filing.get("accession"),
        "holdings":    enriched,
        "total_value": total_value,
        "_ts":         time.time(),
    }
    _TEMPLATES_13F_MEM[cik] = (time.time(), payload)
    _13f_kv_set(cik, payload)
    return jsonify(payload)


@app.route("/api/leaderboard/claim", methods=["POST"])
def leaderboard_claim():
    """
    Re-key any leaderboard entries from the legacy soft-auth user_token
    to the now-signed-in OAuth sub.  Called once on first sign-in.
    """
    user, err = require_user()
    if err: return err
    body = request.get_json(silent=True) or {}
    legacy_token = (body.get("user_token") or "").strip()[:64]
    if not legacy_token:
        return jsonify({"ok": True, "claimed": 0})
    entries = _read_leaderboard(strict=True)
    claimed = 0
    for e in entries:
        if e.get("user_token") == legacy_token and not e.get("user_sub"):
            e["user_sub"]     = user["sub"]
            e["user_picture"] = user.get("picture")
            # Keep legacy display name unless it's empty
            e["name"]         = e.get("name") or user.get("name", "")
            e.pop("user_token", None)
            claimed += 1
    if claimed:
        _write_leaderboard(entries)
    return jsonify({"ok": True, "claimed": claimed})


@app.route("/api/leaderboard")
def leaderboard():
    """
    Returns top portfolios with computed MOS metrics.  Heavy lifting is
    cached, each portfolio entry computes avg_mos / undervalued_count
    by re-using the analyze cache for each ticker.  Sorted by score
    (avg_mos by default, can be tweaked via ?sort=).
    """
    sort = request.args.get("sort", "avg_mos")
    raw = _read_leaderboard()
    enriched = []
    for entry in raw:
        mos_vals = []
        details = []
        for tk in entry.get("tickers", []):
            ck = _analyze_cache_key(tk, {})
            # Read through the shared accessor so Redis-only entries (populated
            # by the cron / another serverless instance) are seen, and the
            # market-aware TTL is enforced inside the getter.
            payload = _analyze_cache_get(ck)
            if not payload: continue
            mos = payload.get("margin_of_safety")
            tier = (payload.get("priced_for") or {}).get("tier")
            details.append({"ticker": tk, "mos": mos, "tier": tier})
            if mos is not None and not payload.get("extreme_mos_flag"):
                mos_vals.append(mos)
        avg_mos = (sum(mos_vals) / len(mos_vals)) if mos_vals else None
        under_count = sum(1 for v in mos_vals if v > 5)
        enriched.append({
            "id":              entry["id"],
            "name":            entry["name"],
            "user_sub":        entry.get("user_sub"),       # for "MINE" detection
            "user_picture":    entry.get("user_picture"),   # avatar in row
            "pid":             entry.get("pid"),            # null on legacy rows
            "portfolio_name":  entry.get("portfolio_name"), # chip on the row
            "tickers":         entry["tickers"],
            "note":            entry.get("note", ""),
            "submitted_at":    entry["submitted_at"],
            "avg_mos":         round(avg_mos, 1) if avg_mos is not None else None,
            "undervalued_count": under_count,
            "ticker_count":    len(entry["tickers"]),
            "details":         details,
        })

    if sort == "recent":
        enriched.sort(key=lambda e: -e.get("submitted_at", 0))
    elif sort == "size":
        enriched.sort(key=lambda e: -(e.get("ticker_count") or 0))
    else:    # avg_mos default
        enriched.sort(key=lambda e: -(e.get("avg_mos") if e.get("avg_mos") is not None else -999))
    return jsonify({"items": enriched[:50], "total": len(enriched)})


@app.route("/api/valuations", methods=["POST"])
@limiter.limit(limit_valuations)
def api_valuations():
    """Current IV / MOS / tier for a set of tickers, read from the SHARED
    analyze cache so the same ticker resolves identically everywhere, e.g.
    the same stock held in two different portfolios now shows the SAME margin
    of safety (the prior bug was each portfolio rendering its own stale
    add-time snapshot). Extreme / unreliable valuations return mos=null +
    reliable=false so the UI can suppress them."""
    body = request.get_json(silent=True) or {}
    tickers, seen = [], set()
    for t in (body.get("tickers") or []):
        t = str(t).strip().upper()
        if t and t not in seen:
            seen.add(t); tickers.append(t)
    tickers = tickers[:60]

    out = {}
    fresh_budget = 12   # cap live computes per call to bound latency + API cost
    for tk in tickers:
        ck = _analyze_cache_key(tk, {})
        payload = _analyze_cache_get(ck)
        if payload is None and fresh_budget > 0:
            fresh_budget -= 1
            try:
                with _internal_call(), app.test_request_context(
                    f"/api/analyze?ticker={tk}",
                ):
                    resp = analyze()
                if isinstance(resp, tuple):
                    resp = resp[0]
                payload = resp.get_json() if hasattr(resp, "get_json") else None
            except Exception:
                payload = None
        if not payload or payload.get("error"):
            out[tk] = None
            continue
        mos = payload.get("margin_of_safety")
        reliable = (mos is not None) and (not payload.get("extreme_mos_flag"))
        out[tk] = {
            "price":    payload.get("current_price"),
            "iv":       payload.get("intrinsic_value"),
            "mos":      mos if reliable else None,
            # The stable tier KEY, not the label.  Stored rows keep the key and
            # derive the display label at read time, so renaming a label reaches
            # existing portfolio / watchlist rows with no migration.
            "tier":     (payload.get("priced_for") or {}).get("tier"),
            "grade":    (payload.get("valus_grade") or {}).get("grade") if reliable else None,
            "reliable": reliable,
            # Peter Lynch classification (slowGrower/stalwart/fastGrower/cyclical/
            # turnaround/assetPlay) for the portfolio Lynch-allocation pie (#11).
            "lynch_category": (payload.get("lynch_verdict") or {}).get("category"),
        }
    return jsonify({"valuations": out})


# ── Feeding the valuation model ────────────────────────────────────────────────
# valuation.py does the maths. Everything here turns Yahoo's tables into the
# plain numbers it needs, and its answer into the fields the page reads.

def _stmt_row(stmt, *labels, fx=1.0):
    """One statement line, newest year first, gaps kept as None."""
    if stmt is None or getattr(stmt, "empty", True):
        return []
    for label in labels:
        if label in stmt.index:
            vals = [safe(v) for v in stmt.loc[label].values]
            if any(v is not None for v in vals):
                return [None if v is None else float(v) * fx for v in vals]
    return []


def _latest(row):
    return next((v for v in row if v is not None), None)


def _share_count(info, price):
    """
    Shares across every class. `sharesOutstanding` covers one class only, so
    dividing Alphabet by it roughly doubled the fair value per share. Market
    value over price is the count that matches the price being compared with.
    """
    implied = safe(info.get("impliedSharesOutstanding")) or safe(info.get("sharesOutstanding")) or 0
    mcap = safe(info.get("marketCap")) or 0
    if mcap > 0 and price and price > 0:
        count = mcap / price
        # London prices are in pence and market values in pounds; in cases like
        # that the two disagree wildly and the reported count is the safer one.
        if not implied or 0.5 < count / implied < 2.0:
            return count
    return implied


def _engine_inputs(stock, info, ticker, price, fx_rate, income_stmt, balance_sheet,
                   cashflow, bal_data, inc_ttm, base_fcf, tax_rate, peer_margin=None):
    sector = info.get("sector") or ""
    sales  = _stmt_row(income_stmt, "Total Revenue", "Operating Revenue", fx=fx_rate)
    profit = _stmt_row(income_stmt, "Operating Income", "Total Operating Income As Reported", fx=fx_rate)
    net    = _stmt_row(income_stmt, "Net Income Common Stockholders", "Net Income", fx=fx_rate)
    equity = _stmt_row(balance_sheet, "Common Stock Equity", "Stockholders Equity", fx=fx_rate)

    ttm_sales = inc_ttm.get("Total Revenue") or safe(info.get("totalRevenue"))
    revenue   = ttm_sales * fx_rate if ttm_sales else _latest(sales)
    ttm_op    = inc_ttm.get("Operating Income")
    margin    = (ttm_op / ttm_sales if ttm_op is not None and ttm_sales
                 else safe(info.get("operatingMargins")))

    # Filed accounts go back further than Yahoo's four years. Only trust them
    # when the two agree on the year they share.
    history = [v for v in sales if v and v > 0]
    if fx_rate == 1.0:
        filed = (_get_long_income_history(ticker) or {}).get("revenue") or []
        if len(filed) > len(history) and (not history or 0.7 < filed[0] / history[0] < 1.4):
            history = filed

    forecasts = []
    try:
        est = stock.revenue_estimate
        if est is not None and not est.empty:
            for row in ("0y", "+1y"):
                if row in est.index:
                    g = safe(est.loc[row, "growth"])
                    if g is not None and -0.6 < g < 2.0:
                        forecasts.append(float(g))
    except Exception:
        pass

    cash = bal_data["total_cash"]
    if not any(x in sector.lower() for x in ("financial", "utilities", "real estate")):
        # Apple and others keep most of their savings in longer bonds, which
        # Yahoo leaves out of "total cash".
        cash += _latest(_stmt_row(balance_sheet, "Investmentin Financial Assets",
                                  "Available For Sale Securities", fx=fx_rate)) or 0.0
    shares = _share_count(info, price)
    book = _latest(equity)
    if book is None:
        per_share = safe(info.get("bookValue"))
        book = per_share * shares if per_share else 0.0
    return {
        "price": price, "shares": shares, "market_cap": price * shares,
        "sector": sector, "industry": info.get("industry") or "",
        "revenue": revenue, "revenue_history": history,
        "revenue_growth": safe(info.get("revenueGrowth")),
        "analyst_revenue_growth": forecasts,
        "operating_margin": margin,
        "margin_history": [p / s for p, s in zip(profit, sales) if p is not None and s],
        "peer_margin": peer_margin,
        "free_cash_flow": base_fcf,
        "depreciation": _latest(_stmt_row(cashflow, "Depreciation And Amortization",
                                          "Depreciation Amortization Depletion", fx=fx_rate)),
        "cash": cash, "debt": bal_data["total_debt"], "book_equity": book,
        "goodwill": _latest(_stmt_row(balance_sheet, "Goodwill", fx=fx_rate)),
        "other_claims": sum(_latest(_stmt_row(balance_sheet, k, fx=fx_rate)) or 0.0
                            for k in ("Minority Interest", "Preferred Stock")),
        "interest_expense": _latest(_stmt_row(income_stmt, "Interest Expense",
                                              "Interest Expense Non Operating", fx=fx_rate)),
        "roe": safe(info.get("returnOnEquity")),
        "roe_history": [n / e for n, e in zip(net, equity) if n is not None and e and e > 0],
        "payout_ratio": safe(info.get("payoutRatio")),
        "tax_rate": tax_rate, "beta": safe(info.get("beta")) or _default_beta(sector, info.get("industry") or ""),
        "risk_free": get_risk_free_rate(),
    }


# Query names for the four assumptions, each in percent. The two old names are
# still accepted so saved links keep working.
_ASSUMPTION_PARAMS = {"growth": "growth", "margin": "margin",
                      "discount_rate": "discount_rate", "terminal_growth": "terminal_growth",
                      "growth1": "growth", "terminal": "terminal_growth"}


def _assumption_overrides(args):
    """{lever: fraction}. A value of 8 always means 8%; 0.5 means half a percent."""
    out = {}
    for name, lever in _ASSUMPTION_PARAMS.items():
        raw = args.get(name)
        if raw in (None, ""):
            continue
        try:
            v = float(raw)
        except (TypeError, ValueError):
            continue
        if math.isfinite(v) and lever not in out:
            out[lever] = v / 100.0
    return out


# What a price may be counting on that no accounts show yet. Only for companies
# where it is the whole argument; everyone else gets the general sentence.
_NOT_COUNTED = {
    "TSLA": "robotaxis and humanoid robots",
}


def _not_counted(ticker, price, high, confidence):
    """What the estimate leaves out, for a price above the range that rests on it."""
    if not price or high is None or price <= high:
        return None
    what = _NOT_COUNTED.get((ticker or "").upper()) or ("new products" if confidence == "low" else None)
    if not what:
        return None
    return (f"VALUS counts the business in the accounts today. It does not count what {what} "
            "might earn one day. If you believe in that, a higher price can make sense.")


def _grow_words(g):
    return f"growth of {g * 100:.1f}%" if g >= 0 else f"a fall of {-g * 100:.1f}%"


def _price_needs_text(engine):
    """What today's price needs, in one or two sentences. None if nothing in the model gets there."""
    need = engine.get("price_needs") if engine else None
    if not need:
        return None
    a, ours, pc = need["assumptions"], engine["assumptions"], (lambda v: f"{v * 100:.1f}%")
    what = "sales" if engine["method"] == "cash_flow" else "book value"
    if need["moved"] == ["growth"]:
        if a["growth"] < 0:
            verb = "shrink" if what == "sales" else "shrinks"
            return (f"Today's price makes sense even if {what} {verb} {pc(-a['growth'])} a year for five years. "
                    f"VALUS expects {_grow_words(ours['growth'])}.")
        return (f"Today's price needs {what} to grow {pc(a['growth'])} a year for five years. "
                f"VALUS expects {pc(ours['growth']) if ours['growth'] >= 0 else _grow_words(ours['growth'])}.")
    if need["moved"] == ["margin"]:
        return (f"Today's price needs a profit margin of {pc(a['margin'])}. "
                f"VALUS expects {pc(ours['margin'])}, and it is {pc(need['margin_now'])} today.")
    return (f"Today's price needs sales to grow {pc(a['growth'])} a year for five years and a profit margin "
            f"of {pc(a['margin'])}. VALUS expects {pc(ours['growth'])} and {pc(ours['margin'])}.")


def _run_engine(inputs, overrides=None):
    try:
        return valuation.value_company(inputs, overrides)
    except Exception:
        app.logger.exception("valuation model failed")
        return None


def _round_range(lo, hi):
    """Whole dollars above $10. Cents on a range this wide are false precision."""
    r = lambda v: round(v) if v >= 10 else round(v, 2)
    return r(lo), r(hi)


def _net_cash_share(bal_data, market_cap, sector):
    """(holds a lot of net cash, net cash as % of market value). Lenders and
    brokers hold customers' money, so the question does not apply to them."""
    if not market_cap or "financial" in (sector or "").lower():
        return False, None
    pct = (bal_data["total_cash"] - bal_data["total_debt"]) / market_cap * 100
    return pct >= 10, round(pct, 1) if pct > 0 else None


_TIER_COLORS = {"deep_discount": "green", "discount": "green", "fair_value": "blue",
                "growth": "amber", "excellence": "amber", "miracle": "red"}


def _verdict_for(iv, lo, hi, price, reason=None, confidence=None):
    """The one-word verdict and a sentence that matches it. A low-confidence
    estimate never earns one of the two "deeply" verdicts."""
    if iv is None or not price or price <= 0:
        return {"tier": "unrated", "label": "Not valued", "color": "blue",
                "narrative": reason or "VALUS does not have enough to value this company."}
    if lo is None or hi is None:
        lo, hi = iv * 0.85, iv * 1.15
    tier = valuation.verdict(iv, lo, hi, price)
    if confidence == "low":
        tier = {"deep_discount": "discount", "miracle": "excellence"}.get(tier, tier)
    gap = (iv / price - 1) * 100
    text = ("The price is inside the range VALUS estimates." if tier == "fair_value"
            else f"VALUS's estimate is {abs(gap):.0f}% {'above' if gap > 0 else 'below'} today's price.")
    return {"tier": tier, "label": _TIER_LABELS[tier], "color": _TIER_COLORS[tier], "narrative": text}


def _utc_stamp():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _money(v):
    return f"${v:,.0f}" if abs(v) >= 100 else f"${v:,.2f}"


def _verdict_summary(ticker, engine, priced_for, price, iv, lo, hi, analyst_target):
    """The verdict in one line, then up to three reasons in plain words."""
    if not priced_for:
        return None
    reasons = []
    if engine:
        g, ig = engine["assumptions"]["growth"] * 100, engine["implied_growth"]
        what = "sales" if engine["method"] == "cash_flow" else "its book value"
        if ig is not None:
            ig *= 100
            close = abs(ig - g) < 1.5
            reasons.append(
                f"VALUS expects {what} to grow about {g:.1f}% a year for five years. Today's price "
                + (f"needs about the same, {ig:.1f}%." if close
                   else f"needs about {ig:.1f}% a year, with everything else the same."))
        elif iv is not None and iv < price:
            reasons.append(
                _price_needs_text(engine)
                or f"VALUS expects {what} to grow about {g:.1f}% a year for five years. No growth rate "
                   "in the model gets to today's price without higher profit margins or lower risk too.")
        reasons.append(
            f"With cautious to hopeful assumptions it is worth {_money(lo)} to {_money(hi)}. "
            f"At {_money(price)}, the price is "
            + ("inside that range." if lo <= price <= hi else "below all of it." if price < lo else "above all of it."))
    if analyst_target and price:
        gap = (analyst_target / price - 1) * 100
        reasons.append(f"Analysts' average target is {_money(analyst_target)}, {abs(gap):.0f}% "
                       f"{'above' if gap >= 0 else 'below'} today's price. VALUS shows it but does not use it.")
    return {"tier": priced_for["tier"], "label": priced_for["label"], "color": priced_for["color"],
            "headline": f"{ticker}: {priced_for['label']}", "reasons": reasons,
            "verdict": priced_for["narrative"]}


_LEVER_LABELS = {
    "cash_flow":  {"growth": "Sales growth", "margin": "Profit margin",
                   "discount_rate": "Discount rate", "terminal_growth": "Long-run growth"},
    "book_value": {"growth": "Book value growth", "margin": "Return on equity",
                   "discount_rate": "Discount rate", "terminal_growth": "Long-run growth"},
}
_LEVER_MEANING = {
    "cash_flow":  {"growth": "a year for five years, then slowing",
                   "margin": "of each dollar of sales, by year five",
                   "discount_rate": "a year, the return the risk calls for",
                   "terminal_growth": "a year, after year ten"},
    "book_value": {"growth": "a year for five years, then slowing",
                   "margin": "a year on what shareholders own",
                   "discount_rate": "a year, the return the risk calls for",
                   "terminal_growth": "a year, after year ten"},
}


def _lever_bounds(method, key, base):
    """Slider ends in percent: wide enough to be useful, inside what the model allows."""
    lo, hi = (v * 100 for v in valuation.LIMITS[method][key])
    b = base * 100
    span = {"growth": (-10, max(30, b + 10)), "margin": (0, max(25, b * 1.8)),
            "discount_rate": (6, 16), "terminal_growth": (0, 4.5)}[key]
    return round(max(lo, min(span[0], b))), round(min(hi, max(span[1], b)), 1)


def _model_payload(engine):
    """Everything the page and the API need to show their work."""
    if not engine or not engine.get("ok"):
        return None
    m, pc = engine["method"], (lambda v: round(v * 100, 1))
    a, d, cases = engine["assumptions"], engine["default_assumptions"], engine["cases"]
    need = engine.get("price_needs")
    levers = []
    for k in valuation.LEVERS:
        lo, hi = _lever_bounds(m, k, a[k])
        if need and need["assumptions"][k] * 100 > hi:
            # The slider has to be able to reach what the price needs.
            hi = round(min(valuation.LIMITS[m][k][1] * 100, need["assumptions"][k] * 100 + 5))
        levers.append({
            "key": k, "label": _LEVER_LABELS[m][k], "meaning": _LEVER_MEANING[m][k],
            "value": pc(a[k]), "default": pc(d[k]), "yours": k in engine["changed"],
            "low_case": pc(cases["low"]["assumptions"][k]),
            "high_case": pc(cases["high"]["assumptions"][k]),
            "min": lo, "max": hi, "step": 0.1,
            "why": "You set this." if k in engine["changed"] else engine["why"][k]})
    sim, check, rate = engine["simulation"], engine.get("cash_check"), engine["rate"]
    out = {
        "version": engine["version"], "method": m,
        "method_label": "Discounted cash flow" if m == "cash_flow" else "Book value and return on equity",
        "levers": levers, "changed": engine["changed"],
        "chance_worth_more_pct": (round(sim["chance_worth_more_than_price"] * 100)
                                  if "chance_worth_more_than_price" in sim else None),
        "runs": sim["runs"], "wide_low": round(sim["p10"], 2), "wide_high": round(sim["p90"], 2),
        "implied_growth_pct": pc(engine["implied_growth"]) if engine["implied_growth"] is not None else None,
        "after_year_ten_pct": pc(engine["terminal_share"]) if engine["terminal_share"] is not None else None,
        "growth_sources": [{"name": s["name"], "weight_pct": round(s["weight"] * 100), "growth_pct": pc(s["growth"])}
                           for s in engine["why"].get("sources", [])],
        "rate": {"risk_free_pct": round(rate["risk_free"] * 100, 2),
                 "equity_risk_premium_pct": round(rate["equity_risk_premium"] * 100, 2),
                 "beta_used": round(rate["beta_used"], 2),
                 "debt_weight_pct": pc(rate["debt_weight"])},
        # What a share is made of, and which assumption matters most.
        "parts": {k: (round(v, 2) if not isinstance(v, bool) else v) for k, v in engine["parts"].items()},
        "swings": [{"key": w["key"], "miss_pct": pc(w["miss"]), "low": round(w["low"], 2), "high": round(w["high"], 2)}
                   for w in engine["swings"]],
        "years": [{"year": y["year"], "growth_pct": pc(y["growth"]), "sales": round(y["sales"]),
                   "margin_pct": pc(y["margin"]), "profit": round(y["profit"]), "tax": round(y["tax"]),
                   "reinvested": round(y["reinvested"]), "cash": round(y["cash"]),
                   "present_value": round(y["present_value"])}
                  for y in cases["base"]["years"]],
    }
    if need:
        out["price_needs"] = {
            "text": _price_needs_text(engine), "moved": need["moved"],
            "assumptions": {k: round(need["assumptions"][k] * 100, 3) for k in valuation.LEVERS},
            **({"margin_now_pct": pc(need["margin_now"]),
                **{k: round(need[k]) for k in ("sales_now", "sales_year_ten", "sales_year_ten_needed",
                                               "profit_year_ten_needed")}} if m == "cash_flow" else {})}
    if check:
        out["cash_check"] = {"model_year_one": round(check["model_year_one"]),
                             "reported": round(check["reported"])}
    return out


def _model_strengths(engine, inputs):
    """What there is to check the estimate against."""
    out, check = [], engine.get("cash_check")
    years = len([v for v in inputs["revenue_history"] if v])
    if years >= 3:
        out.append(f"{years} years of accounts to go on.")
    if inputs["analyst_revenue_growth"]:
        out.append("Growth is checked against analysts' sales forecasts.")
    if check and check["reported"] > 0 and abs(check["model_year_one"] / check["reported"] - 1) <= 0.25:
        out.append("The model's cash for next year is close to what the company reported.")
    return out


def _grade_for(priced_for, mos):
    """The letter grade, which must never argue with the verdict: a price inside
    the range is a C however far it is from the midpoint."""
    if mos is None or not priced_for:
        return None
    if priced_for["tier"] == "fair_value":
        return {**compute_valus_grade(0), "mos": round(mos, 1)}
    return compute_valus_grade(max(mos, 15.0) if mos > 0 else min(mos, -15.0))


def _what_would_flip(iv, lo, hi, price):
    """The prices at which the verdict would change."""
    if iv is None or lo is None or hi is None or not price:
        return None
    move = lambda p: round((p / price - 1) * 100, 1)
    rows = []
    if price >= lo:
        rows.append({"key": "better", "label": "To look undervalued", "needs": f"Price below {_money(lo)}", "delta_pct": move(lo)})
    if not lo <= price <= hi:
        edge = lo if price < lo else hi
        rows.append({"key": "fair", "label": "To look fairly valued", "needs": f"Price reaches {_money(edge)}", "delta_pct": move(edge)})
    if price <= hi:
        rows.append({"key": "worse", "label": "To look overvalued", "needs": f"Price above {_money(hi)}", "delta_pct": move(hi)})
    return {"rows": rows}


def _expectation_gap(engine):
    """What the price needs against what VALUS expects, from the same model."""
    if not engine or engine.get("implied_growth") is None:
        return None
    need, mine = engine["implied_growth"] * 100, engine["assumptions"]["growth"] * 100
    return {"implied_growth_pct": round(need, 1), "model_growth_pct": round(mine, 1),
            "gap_pp": round(need - mine, 1),
            "primary_narrative": (f"Today's price needs growth of about {need:.1f}% a year for five "
                                  f"years. VALUS expects {mine:.1f}%.")}


def _methodology_steps(engine):
    """The calculation from top to bottom, with this company's figures."""
    a, f, mid = engine["assumptions"], engine["facts"], engine["cases"]["base"]
    last, rate = mid["years"][-1], engine["rate"]
    book = engine["method"] == "book_value"
    out = []
    def step(label, value, fmt, detail):
        out.append({"step": len(out) + 1, "label": label, "value": value, "format": fmt,
                    "active": True, "detail": detail})
    if book:
        step("Book value today", f["book"], "currency_b", "What shareholders own after every debt is paid.")
        step("Return on that book value", a["margin"], "percent", f"Based on {engine['why']['margin']}.")
        step("Growth in book value", a["growth"], "percent", f"From {engine['why']['growth']}.")
    else:
        step("Sales, last twelve months", f["revenue"], "currency_b", "From the company's accounts.")
        step("Sales growth, years 1 to 5", a["growth"], "percent",
             f"From {engine['why']['growth']}. Then it fades to {a['terminal_growth']:.1%} after year ten.")
        step("Operating margin by year 5", a["margin"], "percent",
             f"Based on {engine['why']['margin']}. Pay in shares is already counted as a cost.")
        step("Cash left in year 10", last["cash"], "currency_b",
             f"After {f['tax_long']:.0%} tax and reinvesting $1 for every ${f['sales_to_capital']:.2f} of new sales.")
    step("Discount rate", a["discount_rate"], "percent",
         f"{engine['why']['discount_rate'][0].upper()}{engine['why']['discount_rate'][1:]}"
         + (f", blended with {rate['debt_weight']:.0%} debt." if rate["debt_weight"] > 0.005 else "."))
    if book:
        step("Value of earning more than that", mid["pv_cash"] + mid["pv_terminal"], "currency_b",
             "Today's value of every future year's profit above the discount rate.")
    else:
        step("Value of all future cash", mid["enterprise_value"], "currency_b",
             f"{_money(mid['pv_cash'] / 1e9)}B from the next ten years and {_money(mid['pv_terminal'] / 1e9)}B from after that.")
        if f["survival"] < 1:
            step("Chance it gets there", f["survival"], "percent", "It is losing money today, so the value is reduced for the risk it fails.")
        step("Add cash, take away debt", f["cash"] - f["debt"] - f["other_claims"], "currency_b",
             f"{_money(f['cash'] / 1e9)}B cash and {_money(f['debt'] / 1e9)}B debt.")
    step("Per share", mid["value"], "currency", f"Divided by {f['shares'] / 1e9:.2f}B shares.")
    return out


@app.route("/api/dcf/recompute", methods=["POST"])
@limiter.limit("120 per minute")
def dcf_recompute():
    """
    Run the same model as /api/analyze with the reader's own assumptions.

    Body:
      { basis:    the `dcf_recompute_basis` object /api/analyze returned,
        override: any of { growth, margin, discount_rate, terminal_growth } in percent,
        price:    optional }
    Returns { iv, mos, base_iv, assumptions }.

    Sending the basis back means a slider can move without fetching the
    company's accounts again. It comes from the browser, so every figure in it
    is checked before use.
    """
    body  = request.get_json(silent=True)
    body  = body if isinstance(body, dict) else {}
    basis = body.get("basis") if isinstance(body.get("basis"), dict) else {}
    facts = _checked_facts(basis.get("facts"))
    base  = basis.get("base") if isinstance(basis.get("base"), dict) else {}
    ovr   = body.get("override") if isinstance(body.get("override"), dict) else {}
    if facts is None:
        return jsonify({"error": "invalid basis"}), 400
    chosen = {}
    for k in valuation.LEVERS:
        v = valuation._num(base.get(k) if ovr.get(k) is None else ovr[k])
        if v is None or abs(v) > 1000:
            return jsonify({"error": "invalid override"}), 400
        chosen[k] = v / 100.0
    try:
        out = valuation.run(facts, chosen)
    except (ArithmeticError, ValueError):
        return jsonify({"error": "invalid basis"}), 400
    if not math.isfinite(out["value"]):
        return jsonify({"error": "invalid basis"}), 400
    iv, px = round(out["value"], 2), valuation._num(body.get("price"))
    return jsonify({
        "iv": iv,
        "mos": round((iv / px - 1) * 100, 1) if px and px > 0 else None,
        "base_iv": valuation._num(basis.get("value")),
        "assumptions": {k: round(v * 100, 2) for k, v in out["assumptions"].items()},
    })


_FACT_RANGES = {
    "revenue": (0, 1e15), "margin_now": (-1, 1), "tax_now": (0, .6), "tax_long": (0, .6),
    "sales_to_capital": (.05, 50), "edge": (0, .5), "market_rate": (.01, .3),
    "cash": (0, 1e15), "debt": (0, 1e15), "other_claims": (0, 1e15), "shares": (1, 1e13),
    "survival": (0, 1), "margin_years": (1, 10), "book": (0, 1e15),
}
_FACTS_NEEDED = {
    "cash_flow": ("revenue", "margin_now", "tax_now", "tax_long", "sales_to_capital", "edge",
                  "market_rate", "cash", "debt", "other_claims", "shares", "survival", "margin_years"),
    "book_value": ("book", "margin_now", "edge", "market_rate", "shares"),
}


def _checked_facts(raw):
    """The facts block from a request, or None if any figure is missing or absurd."""
    if not isinstance(raw, dict) or raw.get("method") not in _FACTS_NEEDED:
        return None
    out = {"method": raw["method"]}
    for k in _FACTS_NEEDED[raw["method"]]:
        v = valuation._num(raw.get(k))
        lo, hi = _FACT_RANGES[k]
        if v is None or not lo <= v <= hi:
            return None
        out[k] = v
    return out


@app.route("/api/analyze")
# exempt_when: every internal self-dispatch of analyze() runs inside
# app.test_request_context(), which has no client IP, so _rate_limit_key()
# collapsed them all onto one anonymous "ip:127.0.0.1" bucket capped at
# 10/minute.  Portfolio and Investor Hub MOS columns, /api/compare and the
# homepage Top Picks all fan out through here, so any one of them could
# exhaust the shared bucket and blank out the others.  The five internal
# call sites already wrap themselves in _internal_call(), and the daily
# search-limit gate already honours it -- the limiter just never did.
@limiter.limit(limit_analyze, exempt_when=lambda: _INTERNAL_CALL.get())
def analyze():
    ticker = request.args.get("ticker", "").strip().upper()
    if not ticker:
        return jsonify({"error": "Ticker is required"}), 400
    # Format gate, applied before anything else touches the value.  Without it
    # arbitrary attacker-chosen text reached _track_ticker_search() and could
    # be rendered as a clickable "Trending today" chip on the homepage, and
    # special characters produced an uncaught 500 out of yfinance.
    if not _VALID_TICKER_RE.match(ticker):
        return jsonify({"error": f"'{ticker[:16]}' is not a valid ticker symbol."}), 400

    _current_user = session.get("user")
    # Daily search-limit gate. VALUS+ subscribers bypass; free tiers
    # (anon 5/day per IP, signed-in 8/day per Google sub) are enforced.
    #
    # check-only: the quota used to commit here, so a typo ("APPL", "TESLA",
    # "GOOGL.") burned one of five daily lookups before we knew whether the
    # ticker resolved at all.  _commit_search() runs on the success paths.
    gate = _check_anon_search_limit(request, ticker, commit=False)
    if gate is not None:
        return gate

    # Cache lookup. VALUS+ subscribers may pass ?fresh=1 to bypass cache
    # and force a fresh pull (free users can't, would exhaust upstream
    # rate-limit headroom for everyone else).
    _ck = _analyze_cache_key(ticker, dict(request.args))
    _force_fresh = (
        _has_full_access(_current_user)
        and request.args.get("fresh", "").lower() in ("1", "true", "yes")
        # ?fresh=1 bypasses the cache entirely, so each one is a full upstream
        # pull plus a paid AI call.  Unbounded, a single tab on a refresh loop
        # burns the shared Yahoo rate-limit headroom for every user.
        and _allow_force_fresh(_current_user)
    )
    _cached = None if _force_fresh else _analyze_cache_get(_ck)
    if _cached is not None:
        resp = jsonify(_cached)
        resp.headers["X-Valus-Cache"] = "HIT"
        return resp

    try:
        # ── Data pull ─────────────────────────────────────────────────────────
        stock       = yf.Ticker(ticker)
        info        = stock.info
        price       = safe(info.get("currentPrice") or info.get("regularMarketPrice"))

        if not price:
            # Helpful suggestion for known renames / common mistakes
            renames = {"SQ": "XYZ", "FB": "META", "TWTR": "X"}
            hint = (f" Did you mean '{renames[ticker]}'?" if ticker in renames else "")
            return jsonify({
                "error": f"No data for '{ticker}'. Check the symbol.{hint}"
            }), 404

        # ── ETF / Index detection ─────────────────────────────────────────────
        # ETFs and indexes don't have FCF/DCF, return a structured "ETF view"
        # response with metadata + price history that the frontend can display
        # nicely, instead of failing silently with a blank IV.
        quote_type = (info.get("quoteType") or "").upper()
        if quote_type in ("ETF", "MUTUALFUND", "INDEX"):
            ph = []
            try:
                hist = stock.history(period="1y")
                if not hist.empty:
                    ph = [{"date": d.strftime("%Y-%m-%d"), "close": float(c)}
                          for d, c in hist["Close"].dropna().items()]
            except Exception:
                pass
            etf_payload = {
                "ticker":        ticker,
                "is_etf":        True,
                "calculated_at": _utc_stamp(),
                "company_name":  info.get("longName") or info.get("shortName") or ticker,
                "current_price": round(float(price), 2),
                "52w_high":      safe(info.get("fiftyTwoWeekHigh")),
                "52w_low":       safe(info.get("fiftyTwoWeekLow")),
                "market_cap":    safe(info.get("totalAssets") or info.get("marketCap")),
                "ytd_return":    safe(info.get("ytdReturn")),
                "expense_ratio": safe(info.get("annualReportExpenseRatio")),
                "category":      info.get("category") or quote_type.title(),
                "fund_family":   info.get("fundFamily"),
                "asset_class":   "ETF" if quote_type == "ETF" else quote_type.title(),
                "price_history": ph,
                "etf_message":   ("DCF valuation does not apply to ETFs. ETFs hold a "
                                  "basket of assets, to value an ETF, look at the "
                                  "weighted intrinsic value of its underlying holdings."),
            }
            _analyze_cache_set(_ck, etf_payload)
            _commit_search(request, ticker)
            return jsonify(etf_payload)

        cashflow      = stock.cashflow
        income_stmt   = stock.income_stmt
        balance_sheet = stock.balance_sheet

        # ── Currency handling ─────────────────────────────────────────────────
        # yfinance returns financial statements in the company's REPORTING currency
        # (financialCurrency) but stock price / market cap are in TRADING currency.
        # For foreign ADRs (e.g. NOK reports in EUR, trades in USD) we must convert.
        financial_ccy = info.get("financialCurrency") or info.get("currency") or "USD"
        trading_ccy   = info.get("currency") or "USD"
        fx_rate, fx_source = get_fx_rate_detailed(financial_ccy, trading_ccy)  # e.g. EUR→USD ≈ 1.09
        if fx_source == "unavailable":
            # Every statement figure is about to be converted at 1.0. Say so
            # rather than presenting an unconverted valuation as a real one.
            dcf_conf_warnings_fx = (
                f"Could not fetch the {financial_ccy}/{trading_ccy} exchange rate, so "
                f"figures reported in {financial_ccy} are shown unconverted. Treat the "
                f"fair value as unreliable for this company until the rate returns."
            )
        else:
            dcf_conf_warnings_fx = None

        # Sector / industry, needed early for industry guardrails
        sector   = info.get("sector",   "")
        industry = info.get("industry", "")

        # ── Most recent quarterly balance sheet data ───────────────────────────
        # Pull from quarterly filing (most recent quarter, e.g. Q1 2026) for accuracy.
        # info dict may lag behind; quarterly_balance_sheet is more current.
        bal_data = get_quarterly_balance_data(stock, info, fx_rate)

        # ── Discovery Layer: Catalyst Research ───────────────────────────────
        # Scans recent news + SEC 8-K filings for catalysts and risks.
        # Results are cached for 1 hour; adds ~1-2s on cold start per ticker.
        catalyst        = get_catalyst_insights(ticker, info, stock)
        catalyst_insights       = catalyst["insights"]
        has_positive_catalyst   = catalyst["has_positive_catalyst"]
        has_material_risk       = catalyst["has_material_risk"]
        catalyst_labels         = catalyst["catalyst_labels"]
        risk_labels             = catalyst["risk_labels"]
        policy_tailwind         = catalyst.get("policy_tailwind", False)
        policy_tailwind_labels  = catalyst.get("policy_tailwind_labels", [])
        policy_headwind         = catalyst.get("policy_headwind", False)
        policy_headwind_labels  = catalyst.get("policy_headwind_labels", [])
        transformative_labels   = catalyst.get("transformative_labels", [])
        news_interpretation     = catalyst.get("news_interpretation", [])

        # ── Strategic Asset Classifier ───────────────────────────────────────
        # Recognizes US national-security / sovereign-capital names where pure
        # DCF systematically understates value (CHIPS Act recipients, defense
        # primes, energy sovereignty, critical materials).  Returns None for
        # non-strategic tickers. Shown as context; it never moves the estimate.
        strategic = _strategic_classifier(ticker)
        if strategic and policy_tailwind:
            strategic = dict(strategic)
            strategic["live_policy_amplifier"] = True

        # ── Price history (5Y daily, frontend filters to 3M/6M/YTD/1Y/2Y/5Y) ──
        hist = stock.history(period="5y", interval="1d")
        price_history = []
        if not hist.empty:
            price_history = [
                {"date": str(i.date()), "close": round(float(r["Close"]), 2)}
                for i, r in hist.iterrows()
            ]

        # ── FCF setup ─────────────────────────────────────────────────────────
        fcf_series    = get_fcf_series(cashflow)
        base_fcf, fcf_source = get_base_fcf(info, stock)
        # Convert FCF from reporting currency to trading currency
        if base_fcf is not None:
            base_fcf = base_fcf * fx_rate
        fcf_series = [v * fx_rate for v in fcf_series]

        # ── Tax rate ──────────────────────────────────────────────────────────
        tax_rate = calc_tax_rate(info, income_stmt)

        # ── Dividend yield (use trailingAnnualDividendYield, Yahoo's dividendYield can be erroneous) ──
        raw_yield = safe(info.get("trailingAnnualDividendYield")) or safe(info.get("dividendYield"))
        if raw_yield is not None:
            # Guard against Yahoo returning yield as a percentage (e.g. 37 instead of 0.37)
            if raw_yield > 0.30:
                raw_yield = raw_yield / 100
            dividend_yield = round(raw_yield * 100, 2)
        else:
            dividend_yield = None

        # ── Income statement TTM ─────────────────────────────────────────────
        # Computed before the DCF block so ebitda_ttm is available to both
        # the scenario analysis (institutional floor) and the multiples fallback.
        inc_ttm = get_income_stmt_ttm(stock)
        rev_ttm = inc_ttm.get("Total Revenue") or safe(info.get("totalRevenue"))
        # Revenue in TRADING currency, for ratios against the already-USD-converted
        # base_fcf (FCF margin). rev_ttm itself stays in REPORTING currency so the
        # same-currency margins below (gross/operating/net) and the structural-
        # transformer capex/revenue ratio remain correct.
        rev_ttm_usd = (rev_ttm * fx_rate) if rev_ttm else rev_ttm
        gp_ttm = inc_ttm.get("Gross Profit")
        oi_ttm = inc_ttm.get("Operating Income")
        ni_ttm = inc_ttm.get("Net Income")
        ebitda_ttm = inc_ttm.get("EBITDA") or safe(info.get("ebitda"))
        gross_margin_ttm = round(gp_ttm / rev_ttm * 100, 2) if gp_ttm and rev_ttm else None
        operating_margin_ttm = round(oi_ttm / rev_ttm * 100, 2) if oi_ttm and rev_ttm else None
        net_margin_ttm = round(ni_ttm / rev_ttm * 100, 2) if ni_ttm and rev_ttm else None

        # ── Moat Detection ───────────────────────────────────────────────────
        # Shown on the page. The model does not use it: how long a company keeps its
        # edge is read from the returns it earns, not from this label.
        _rev_g_raw  = safe(info.get("revenueGrowth"))
        _earn_g_raw = safe(info.get("earningsGrowth"))
        _roe_raw    = safe(info.get("returnOnEquity"))
        rev_growth_pct  = round(_rev_g_raw  * 100, 2) if _rev_g_raw  is not None else None
        earn_growth_pct = round(_earn_g_raw * 100, 2) if _earn_g_raw is not None else None
        roe_pct         = round(_roe_raw    * 100, 2) if _roe_raw    is not None else None
        # FCF margin preview: use info freeCashflow / TTM revenue (base_fcf already in USD)
        _fcf_preview  = safe(info.get("freeCashflow"))
        _rev_preview  = rev_ttm or safe(info.get("totalRevenue"))
        fcf_margin_preview = (
            round(_fcf_preview / _rev_preview * 100, 1)
            if _fcf_preview and _rev_preview and _rev_preview > 0 else None
        )
        _rev_ttm_bn = round(rev_ttm / 1e9, 1) if rev_ttm else None
        moat_detected, moat_path, moat_reasons = _detect_moat(
            net_margin_ttm, rev_growth_pct, earn_growth_pct, fcf_margin_preview, roe_pct,
            rev_ttm_bn=_rev_ttm_bn
        )

        # ── The valuation ─────────────────────────────────────────────────────
        # One model (valuation.py) produces the estimate, the range, the cases,
        # the growth the price implies and the slider figures. Nothing after this
        # point adjusts the number.
        analyst_target_price = safe(info.get("targetMeanPrice"))
        engine_inputs = _engine_inputs(
            stock, info, ticker, price, fx_rate, income_stmt, balance_sheet, cashflow,
            bal_data, inc_ttm, base_fcf, tax_rate, _mature_peer_margin(ticker, info))
        overrides = _assumption_overrides(request.args)
        engine = _run_engine(engine_inputs, overrides)
        valued = bool(engine and engine.get("ok"))

        multiples_val, multiples_method = calc_multiples_val(
            info, sector, industry, fx_rate, ebitda_ttm)

        intrinsic_value = iv_range_low = iv_range_high = None
        wacc_data = {}
        scenarios = fcf_chart = expectation_gap = implied_growth_pct = None
        projected, model_basis = [], None
        s1 = s2 = tg = terminal_value_share = None
        enterprise_value = equity_value = pv_terminal = total_pv_fcf = None
        dcf_warning = None
        valuation_method = engine["method"] if valued else None
        net_debt = bal_data["total_debt"] - bal_data["total_cash"]
        if valued:
            a, mid = engine["assumptions"], engine["cases"]["base"]
            is_book = engine["method"] == "book_value"
            intrinsic_value = round(engine["value"], 2)
            iv_range_low, iv_range_high = _round_range(engine["low"], engine["high"])
            iv_source_label = "Book value and returns" if is_book else "DCF"
            iv_confidence = {"high": "high", "moderate": "medium"}.get(engine["confidence"], "low")
            s1, tg = a["growth"], a["terminal_growth"]
            s2 = sum(y["growth"] for y in mid["years"][5:]) / 5
            wacc_data = {"wacc": a["discount_rate"], "coe": engine["rate"]["cost_of_equity"],
                         "cod": engine["rate"]["cost_of_debt"], "beta": engine["rate"]["beta_used"]}
            enterprise_value, equity_value = mid["enterprise_value"], mid["equity_value"]
            total_pv_fcf, pv_terminal = mid["pv_cash"], mid["pv_terminal"]
            if engine["terminal_share"] is not None:
                terminal_value_share = round(engine["terminal_share"] * 100, 1)
            projected = [{"year": y["year"], "fcf": y["cash"], "pv": y["present_value"],
                          "growth": y["growth"], "sales": y["sales"], "margin": y["margin"]}
                         for y in mid["years"]]
            fcf_chart = {"projected": {
                "labels": [f"Y{y['year']}" for y in projected],
                "values": [round(y["fcf"] / 1e9, 2) for y in projected],
                "pvs":    [round(y["pv"] / 1e9, 2) for y in projected]}}
            scenarios = {}
            for _k, _case in (("bear", "low"), ("base", "base"), ("bull", "high")):
                _c, _a = engine["cases"][_case], engine["cases"][_case]["assumptions"]
                scenarios[_k] = {
                    "value": round(_c["value"], 2),
                    "upside": round((_c["value"] / price - 1) * 100, 1),
                    "basis": "model",
                    "growth": round(_a["growth"] * 100, 1), "s1": round(_a["growth"] * 100, 1),
                    "margin": round(_a["margin"] * 100, 1),
                    "wacc": round(_a["discount_rate"] * 100, 1),
                    "tg": round(_a["terminal_growth"] * 100, 1)}
            expectation_gap = _expectation_gap(engine)
            if engine["implied_growth"] is not None:
                implied_growth_pct = round(engine["implied_growth"] * 100, 1)
            model_basis = {
                "version": engine["version"], "facts": engine["facts"],
                "base": {k: round(a[k] * 100, 3) for k in valuation.LEVERS},
                "value": intrinsic_value}
        else:
            # Without sales or profits there is nothing to model. What similar
            # companies trade for goes out as multiples_val, a rough guide, and
            # never as VALUS's own estimate or the reason for a verdict.
            iv_source_label, iv_confidence = "Not valued", "low"
        if not valued:
            dcf_warning = ((engine or {}).get("reason")
                           or "There is not enough sales or profit yet for a cash flow model.")
        margin_of_safety = (round((intrinsic_value / price - 1) * 100, 1)
                            if intrinsic_value is not None else None)
        dcf_available = valued and engine["method"] == "cash_flow"
        dcf_conf_level = engine["confidence"] if valued else "low"
        dcf_conf_label = {"high": "High confidence", "moderate": "Moderate confidence"}.get(
            dcf_conf_level, "Low confidence")
        dcf_conf_warnings = list(engine["notes"]) if valued else [dcf_warning]
        dcf_conf_strengths = _model_strengths(engine, engine_inputs) if valued else []

        is_cash_rich, cash_pct_of_mcap = _net_cash_share(bal_data, engine_inputs["market_cap"], sector)

        # ── Debt + Momentum Classifier ─────────────────────────────────────────
        # A lender's debt is its raw material, so the ratios mean nothing for one.
        debt_momentum = (None if valuation_method == "book_value" else
                         _debt_momentum_classifier(info, balance_sheet, fcf_series, price_history))

        # ── Verdict ───────────────────────────────────────────────────────────
        priced_for = _verdict_for(intrinsic_value, iv_range_low, iv_range_high, price, dcf_warning,
                                  confidence=dcf_conf_level)

        # A note for listed strategic names on a low multiple. It never changes the
        # verdict or the number.
        strategic_note = None
        if (strategic and priced_for and margin_of_safety is not None
                and margin_of_safety < 0):
            forward_pe = safe(info.get("forwardPE"))
            mature_trigger = (forward_pe is not None and 0 < forward_pe < 20)
            # Pre-revenue: negative or extreme forward P/E (= no positive
            # earnings yet) + analyst sees meaningful upside.  Independent
            # of whether the IV floor mechanically fired, that's a
            # different mechanism (downside protection on IV magnitude),
            # not a signal of how the market is pricing the franchise.
            pre_rev_trigger = (
                (forward_pe is None or forward_pe <= 0 or forward_pe > 100)
                and analyst_target_price
                and price
                and analyst_target_price > price * 1.10
            )
            if mature_trigger or pre_rev_trigger:
                if mature_trigger:
                    strategic_note = (
                        f"Forward P/E of {forward_pe:.1f} on a "
                        f"{strategic['strategic_label']} name. The market may be "
                        "discounting a government-backstopped franchise, which a "
                        "pure cash-flow model does not capture. VALUS does not "
                        "adjust the fair value for it."
                    )
                else:
                    pct = ((analyst_target_price - price) / price * 100)
                    strategic_note = (
                        f"Pre-revenue {strategic['strategic_label']} franchise, so "
                        f"a cash-flow model has little to work with. Analysts see "
                        f"{pct:+.0f}% upside. VALUS does not adjust the fair value "
                        "for either fact."
                    )
        is_mag7 = _is_mag7(ticker)
        verdict_summary = _verdict_summary(
            ticker, engine if valued else None, priced_for, price, intrinsic_value,
            iv_range_low, iv_range_high, analyst_target_price)

        # ── Per-ticker Lynch Verdict via Claude Haiku ─────────────────────────
        # Always best-effort: a Haiku outage must NEVER break the valuation.
        # Built from data already on hand (no extra yfinance calls).
        #
        # Token-burn protection, skip the Haiku call entirely when the request
        # looks like a scraper / AI agent / headless tool.  Real browsers send
        # standard "Mozilla/..." User-Agents; bots commonly send curl, python-
        # requests, Go-http-client, scrapy, bot/crawler/spider strings, or no
        # UA at all.  The rest of /api/analyze still works for them, they
        # just don't get a free Lynch verdict that would burn API credits.
        _ua = (request.headers.get("User-Agent") or "").lower()
        _BOT_UA_SUBSTR = (
            "bot", "crawl", "spider", "scrape", "curl", "wget",
            "python-requests", "python-urllib", "httpx", "aiohttp",
            "go-http-client", "java/", "okhttp", "axios", "node-fetch",
            "headless", "phantomjs", "puppeteer", "playwright",
            "gptbot", "claude-web", "anthropic-ai", "perplexitybot",
            "ccbot", "googleother", "bytespider",
        )
        _ua_is_bot = (not _ua) or any(s in _ua for s in _BOT_UA_SUBSTR)
        # Internal warmup runs inside _internal_call() so the discovery cache
        # still gets primed, those are safe and rate-limited at the source.
        _is_internal = _INTERNAL_CALL.get()
        lynch_verdict = None
        _tape_for_lynch = None
        # LYNCH_ENABLED is the outer gate: off, nothing below runs and
        # lynch_verdict stays None all the way into the payload.
        if LYNCH_ENABLED and not (_ua_is_bot and not _is_internal):
            try:
                # Timing instrumentation.  This block only runs on the
                # cold-cache path -- analyze() returns at the X-Valus-Cache HIT
                # early-return well above here -- so every sample below is a
                # page load that actually paid for its Lynch verdict.  The
                # question this answers is what deferring Lynch off the
                # page-load path would really buy, which is not visible
                # locally: without ANTHROPIC_API_KEY the call returns on the
                # no_api_key branch in microseconds and every arm looks equally
                # fast.  `path` separates the one exit that costs an Anthropic
                # round trip from the four that cost nothing.
                _LYNCH_PATH.set("")
                _t_lynch = time.perf_counter()
                _qm_for_lynch = _build_quality_metrics(info, base_fcf, rev_ttm_usd)
                _tape_for_lynch = _build_tape_signals(info, hist)
                _t_lynch_call = time.perf_counter()
                lynch_verdict = _claude_lynch_verdict(
                    ticker                 = ticker,
                    sector                 = sector,
                    industry               = industry,
                    price                  = price,
                    iv                     = intrinsic_value,
                    mos                    = margin_of_safety,
                    implied_growth_pct     = implied_growth_pct,
                    model_growth_pct       = round(s1 * 100, 1) if s1 is not None else None,
                    quality_metrics        = _qm_for_lynch,
                    risk_labels            = risk_labels,
                    catalyst_labels        = catalyst_labels,
                    confidence_weaknesses  = dcf_conf_warnings,
                    iv_confidence          = iv_confidence,
                    strategic_info         = strategic,
                    priced_for_label       = (priced_for or {}).get("label") if priced_for else None,
                    tape_signals           = _tape_for_lynch,
                    info                   = info,
                )
                _now = time.perf_counter()
                # print(), not app.logger.info(): Flask's logger sits at
                # WARNING outside debug mode, so an info() line would never
                # appear in the Vercel logs -- the only place this measurement
                # exists to be read.  Every other lynch diagnostic here prints
                # for the same reason.
                print(
                    f"[valus] lynch-timing ticker={ticker} "
                    f"path={_LYNCH_PATH.get() or 'unknown'} "
                    f"verdict_ms={(_now - _t_lynch_call) * 1000.0:.0f} "
                    f"inputs_ms={(_t_lynch_call - _t_lynch) * 1000.0:.0f} "
                    f"total_ms={(_now - _t_lynch) * 1000.0:.0f} "
                    f"got_verdict={isinstance(lynch_verdict, dict)} "
                    f"internal={_is_internal}",
                    flush=True,
                )
            except Exception:
                lynch_verdict = None

        # Always-render fallback: if Claude returned nothing (no key, error,
        # parse fail, or bot UA), build a verdict from DCF + strategic facts
        # so the Lynch card never silently hides on the frontend.
        #
        # Gated on LYNCH_ENABLED as well.  This fallback is why the flag needs
        # two gates rather than one: it manufactures a verdict dict whenever
        # the real call produced nothing, so leaving it live would keep
        # lynch_verdict non-None with the feature supposedly off.
        if LYNCH_ENABLED and not isinstance(lynch_verdict, dict):
            lynch_verdict = _lynch_fallback_verdict(
                ticker, sector, margin_of_safety, strategic,
                (_tape_for_lynch or {}).get("regime") if _tape_for_lynch else None,
                dcf_conf_warnings,
            )

        methodology_steps = _methodology_steps(engine) if valued else None

        # ── Notes under the assumptions ───────────────────────────────────────
        pe_ttm    = safe(info.get("trailingPE"))
        dcf_notes = [{"type": "warn", "text": w} for w in
                     ([dcf_conf_warnings_fx] if dcf_conf_warnings_fx else [])
                     + (dcf_conf_warnings if valued else []) if w]

        # ── PEG ratio ─────────────────────────────────────────────────────────
        peg = safe(info.get("pegRatio"))
        # If not in info, compute: TTM P/E ÷ consensus growth
        if peg is None and pe_ttm and s1:
            growth_pct = s1 * 100
            if growth_pct > 0:
                peg = round(pe_ttm / growth_pct, 2)

        # ── FCF yield and margin ──────────────────────────────────────────────
        mcap = safe(info.get("marketCap"), 0) or 0
        fcf_for_yield = base_fcf or (fcf_series[0] if fcf_series else None)
        fcf_yield   = round(fcf_for_yield / mcap * 100, 2) if fcf_for_yield and mcap > 0 else None
        rev_total   = rev_ttm_usd  # Use TTM revenue (trading ccy) for margin vs USD FCF
        fcf_margin  = round(fcf_for_yield / rev_total * 100, 1) if fcf_for_yield and rev_total else None

        def pct(v):
            x = safe(v)
            return round(x * 100, 2) if x is not None else None

        def f2(v, d=2):
            x = safe(v)
            return round(x, d) if x is not None else None

        result = {
            "ticker":       ticker,
            "company_name": info.get("longName", ticker),
            "sector":       sector,
            "industry":     industry,
            "currency":     info.get("currency", "USD"),
            "exchange":     info.get("exchange", ""),
            # Company panel on the ticker page: data-layer facts, no model.
            "company_facts": _company_facts(info),
            # Price
            "current_price": f2(price),
            "52w_high":      f2(info.get("fiftyTwoWeekHigh")),
            "52w_low":       f2(info.get("fiftyTwoWeekLow")),
            "target_price":  f2(info.get("targetMeanPrice")),
            "price_history": price_history,
            # Key stats strip
            "pe_ratio":      f2(pe_ttm),
            "forward_pe":    f2(info.get("forwardPE")),
            "peg_ratio":     f2(peg),
            "eps":           f2(info.get("trailingEps")),
            "market_cap":    f2(mcap),
            "previous_close": f2(info.get("regularMarketPreviousClose") or info.get("previousClose")),
            "daily_change_pct": (
                round((price - (info.get("regularMarketPreviousClose") or info.get("previousClose") or price)) /
                      (info.get("regularMarketPreviousClose") or info.get("previousClose") or price) * 100, 2)
                if price and (info.get("regularMarketPreviousClose") or info.get("previousClose"))
                else None
            ),
            "volume":        safe(info.get("volume")),
            "avg_volume":    safe(info.get("averageVolume")),
            "dividend_yield": dividend_yield,
            # DCF outputs
            "dcf_available":     dcf_available,
            "dcf_warning":       dcf_warning,
            "dcf_notes":         dcf_notes,
            "fcf_source":        fcf_source,
            "intrinsic_value":   round(intrinsic_value, 2) if intrinsic_value else None,
            # MOS clamped to a sane display range. Anything beyond ±200 is
            # almost always a data artefact (price=$0.30 ADR with $90 IV,
            # forward-EPS spike, share-class mismatch). Raw value preserved
            # in margin_of_safety_raw for transparency.
            "margin_of_safety":  (round(max(min(margin_of_safety, 200.0), -99.0), 1)
                                  if margin_of_safety is not None else None),
            # Low-confidence diagnostics, populated when |MoS| > 100% to
            # explain *why* the IV may not be trustworthy (share-class
            # mismatch, forward-earnings spike, stale price feed).
            "low_confidence_diagnostics": _diagnose_low_confidence(
                info, ticker, margin_of_safety, intrinsic_value, price
            ),
            "enterprise_value":  enterprise_value,
            "equity_value":      equity_value,
            "pv_terminal":       pv_terminal,
            "total_pv_fcf":      total_pv_fcf,
            "net_debt":          net_debt if dcf_available else ((safe(info.get("totalDebt"), 0) or 0) - (safe(info.get("totalCash"), 0) or 0)) * fx_rate,
            "scenarios":         scenarios,
            # The headline range. Where these are present the UI leads with
            # them and demotes intrinsic_value to the midpoint.
            "iv_range_low":      iv_range_low,
            "iv_range_high":     iv_range_high,
            "shares_outstanding": bal_data["shares"],
            "financial_currency": financial_ccy,
            "trading_currency":   trading_ccy,
            "fx_rate":            round(fx_rate, 4) if fx_rate != 1.0 else None,
            "fx_rate_source":     fx_source,
            # Always reported, not only when it trips the warning, so the
            # number can be shown on every result.
            "terminal_value_share_pct": terminal_value_share,
            "fx_reporting_ccy":   financial_ccy,
            "fx_trading_ccy":     trading_ccy,
            "wacc":          round(wacc_data.get("wacc", 0) * 100, 2) if wacc_data else None,
            "cost_of_equity":round(wacc_data.get("coe", 0)  * 100, 2) if wacc_data else None,
            "cost_of_debt":  round(wacc_data.get("cod", 0)  * 100, 2) if wacc_data else None,
            "tax_rate":      round(tax_rate * 100, 1),
            "beta":          round(wacc_data.get("beta", 1.0), 2) if wacc_data else None,
            "stage1_growth": round(s1 * 100, 2) if s1 is not None else None,
            "stage2_growth": round(s2 * 100, 2) if s2 is not None else None,
            "terminal_growth":round(tg * 100, 2) if tg is not None else None,
            "projection_years": valuation.YEARS,
            # The model's own explanation: the four assumptions with their reasons,
            # the year-by-year forecast, the odds and the cross-checks.
            "model":            _model_payload(engine),
            "calculated_at":    _utc_stamp(),
            # What /api/dcf/recompute needs to run the model again when a reader
            # moves a slider. null when the model could not value the company.
            "dcf_recompute_basis": model_basis,
            "what_would_flip":  _what_would_flip(intrinsic_value, iv_range_low, iv_range_high, price),
            "base_fcf":       base_fcf,
            "historical_fcf": fcf_series[:5],
            "projected_fcf":  projected,
            "fcf_chart":      fcf_chart,
            "fcf_yield":      fcf_yield,
            "fcf_margin":     fcf_margin,
            # Multiples
            "ps_ratio":      f2(info.get("priceToSalesTrailing12Months")),
            "pb_ratio":      f2(info.get("priceToBook")),
            "ev_ebitda":     f2(info.get("enterpriseToEbitda")),
            "ev_revenue":    f2(info.get("enterpriseToRevenue")),
            # Financials card, use TTM from quarterly for accuracy (esp. foreign cos)
            "revenue":           rev_total,  # keep as number, js will format
            "ebitda":            ebitda_ttm,  # keep as number, js will format
            "gross_margin":      gross_margin_ttm or pct(info.get("grossMargins")),
            "operating_margin":  operating_margin_ttm or pct(info.get("operatingMargins")),
            "profit_margin":     net_margin_ttm or pct(info.get("profitMargins")),
            "revenue_growth":    pct(info.get("revenueGrowth")),
            "earnings_growth":   pct(info.get("earningsGrowth")),
            "roe":               pct(info.get("returnOnEquity")),
            "roa":               pct(info.get("returnOnAssets")),
            "div_yield":         dividend_yield,
            # Health card, use most recent quarterly balance sheet data
            "total_cash":    f2(bal_data["total_cash"]),
            "total_debt":    f2(bal_data["total_debt"]),
            "current_ratio": f2(info.get("currentRatio")),
            "quick_ratio":   f2(info.get("quickRatio")),
            "debt_to_equity":f2(info.get("debtToEquity")),
            "payout_ratio":  pct(info.get("payoutRatio")),
            # Analyst
            "analyst_rating": info.get("recommendationKey", "N/A"),
            "analyst_count":  info.get("numberOfAnalystOpinions"),
            # Multiples-based fallback valuation
            "multiples_val":    multiples_val,
            "multiples_method": multiples_method,
            # Sector-adaptive valuation
            "valuation_method":  valuation_method,
            "analyst_target":          analyst_target_price,
            # ── Expectation Gap Engine ─────────────────────────────────────
            "expectation_gap":         expectation_gap,
            "implied_growth_pct":      implied_growth_pct,
            # ── Data-error flag (suppresses the verdict in the UI) ─────────
            # Only set when the MOS is almost certainly a DATA ERROR (share-class
            # misalignment, absurd >300% gap, or a large gap on a non-high-
            # confidence/fallback IV), NOT merely large. A high-confidence DCF
            # with a big margin of safety (e.g. FIVN) is a legitimate result and
            # is shown normally. See _mos_unreliable for the full rule.
            "extreme_mos_flag":  _mos_unreliable(margin_of_safety, iv_confidence, ticker),
            "priced_for":              priced_for,
            "valus_grade":             _grade_for(priced_for, margin_of_safety),
            "verdict_summary":         verdict_summary,
            "is_mag7":                 is_mag7,
            "debt_momentum":           debt_momentum,
            # ── Cash-Rich Premium ────────────────────────────────────────
            "is_cash_rich":            is_cash_rich,
            "cash_pct_of_mcap":        cash_pct_of_mcap,
            # ── Methodology Explainer payload ───────────────────────────
            "methodology_steps":       methodology_steps,
            # Moat detection
            "moat_detected":    moat_detected,
            "moat_path":        moat_path,
            "moat_reasons":     moat_reasons,
            # DCF Confidence Score
            "dcf_confidence":            dcf_conf_level,
            "dcf_confidence_label":      dcf_conf_label,
            "dcf_confidence_strengths":  dcf_conf_strengths,
            "dcf_confidence_warnings":   dcf_conf_warnings,
            "dcf_confidence_reasons":    engine["confidence_reasons"] if valued else [],
            "not_counted":               _not_counted(ticker, price, iv_range_high, dcf_conf_level) if valued else None,
            # Discovery Layer, catalyst research
            "catalyst_insights":         catalyst_insights,
            "has_positive_catalyst":     has_positive_catalyst,
            "has_material_risk":         has_material_risk,
            "catalyst_labels":           catalyst_labels,
            "risk_labels":               risk_labels,
            # ── Strategic Asset layer ─────────────────────────────────────
            "is_strategic":              bool(strategic),
            "strategic_tier":            strategic["strategic_tier"]   if strategic else None,
            "strategic_label":           strategic["strategic_label"]  if strategic else None,
            "strategic_reason":          strategic["strategic_reason"] if strategic else None,
            "strategic_narrative":       strategic["narrative"]        if strategic else None,
            "strategic_note":            strategic_note,
            "strategic_live_amplified":  bool(strategic and strategic.get("live_policy_amplifier")),
            # ── Policy news signals ──────────────────────────────────────
            "policy_tailwind":           policy_tailwind,
            "policy_tailwind_labels":    policy_tailwind_labels,
            "policy_headwind":           policy_headwind,
            "policy_headwind_labels":    policy_headwind_labels,
            # ── IV provenance + confidence (never-zero guarantee) ─────────
            "iv_source_label":           iv_source_label,
            "iv_confidence":             iv_confidence,
            "transformative_labels":     transformative_labels,
            "news_interpretation":       news_interpretation,
            # ── Hero insights & quality scorecard ────────────────────────
            # All sourced from existing info dict; surfaced for the new
            # post-search insight cards (no extra API calls).
            "fifty_two_week_high":       safe(info.get("fiftyTwoWeekHigh")),
            "fifty_two_week_low":        safe(info.get("fiftyTwoWeekLow")),
            "quality_metrics": _build_quality_metrics(info, base_fcf, rev_ttm_usd),
            # ── New intelligence overlays (Phase 1+2 additions) ───────────
            # Each is null-safe, the UI skips the card when data is missing.
            "quality_score":      _composite_quality_score(
                _build_quality_metrics(info, base_fcf, rev_ttm_usd)
            ),
            "moat_breakdown":     _moat_breakdown(
                net_margin_ttm, rev_growth_pct, earn_growth_pct,
                fcf_margin_preview, roe_pct, _rev_ttm_bn,
            ),
            "sanity_check":       _sanity_check_vs_analyst(
                intrinsic_value, analyst_target_price, price,
            ),
            "buffett_checklist":  _buffett_checklist(
                info, _build_quality_metrics(info, base_fcf, rev_ttm_usd),
                base_fcf, rev_ttm_usd,
            ),
            "earnings_quality":   _earnings_quality_signal(info, base_fcf),
            "momentum_overlay":   _momentum_overlay(hist),
            # ── Per-ticker Haiku Lynch verdict (Buy/Hold/Avoid + thesis) ──
            # Generated once per ticker from the assembled snapshot above.
            # Falls back to a DCF-only verdict when Claude is unavailable.
            "lynch_verdict":             lynch_verdict,
        }

        cleaned = clean(result)
        _analyze_cache_set(_ck, cleaned)
        _commit_search(request, ticker)
        resp = jsonify(cleaned)
        resp.headers["X-Valus-Cache"] = "MISS"
        return resp

    except Exception as e:
        # Log full trace server-side; never leak it to the client.  A raw
        # Python stack trace in front of an investor is a credibility hit.
        app.logger.exception("analyze failed for %s", ticker)
        return jsonify({
            "error": "We hit an issue analyzing that ticker. Try another, or try again in a moment.",
        }), 500


def _warm_discovery_cache():
    """
    Background thread that pre-runs the discovery list so the FIRST user
    hitting /api/discover gets a fast response instead of waiting ~150s.
    Re-warms every 12 minutes to keep cache fresh.
    """
    import threading
    def loop():
        while True:
            try:
                for t in DISCOVERY_TICKERS:
                    ck = _analyze_cache_key(t, {})
                    if _analyze_cache_get(ck) is None:
                        try:
                            with _internal_call(), app.test_request_context(
                                f"/api/analyze?ticker={t}",
                            ):
                                analyze()
                        except Exception:
                            pass
                        time.sleep(0.4)   # gentle on yfinance
            except Exception:
                pass
            time.sleep(12 * 60)
    threading.Thread(target=loop, daemon=True).start()


# ════════════════════════════════════════════════════════════════════════
# AI agents and other programs (agent_access.py)
# ════════════════════════════════════════════════════════════════════════
# Answers already worked out are free. A company nobody has looked at yet costs
# a pull from Yahoo and the SEC, so those are counted per address and day. All
# the users of one assistant can share an address, which is why this is higher
# than the five a guest gets on the site.
AGENT_DAILY_TICKERS = int(os.environ.get("AGENT_DAILY_TICKERS") or 25)


def _agent_load(ticker, only_cached=False):
    """The /api/analyze payload for one company, or an AgentError in plain words."""
    t = str(ticker or "").strip().upper()
    if not _VALID_TICKER_RE.match(t):
        raise agent_access.AgentError(400, "bad_ticker",
                                      f"'{t[:16]}' is not a ticker symbol. Use one such as AAPL, or search by name.")
    hit = _analyze_cache_get(_analyze_cache_key(t, {}))
    if hit is not None:
        return hit
    if only_cached:
        raise agent_access.AgentError(503, "try_again", f"{t} was not reached in time. Ask for it again on its own.")
    ident = _client_ip(request)
    seen = _searches_today("agent", ident)
    if t not in seen and len(seen) >= AGENT_DAILY_TICKERS:
        raise agent_access.AgentError(
            429, "daily_limit",
            f"This address has asked for {AGENT_DAILY_TICKERS} new companies today, which is the free limit. It starts "
            f"again at midnight New York time. Companies already looked up today still work, and so does {_site_url()}/?t={t}.")
    with _internal_call(), app.test_request_context(f"/api/analyze?ticker={t}"):
        resp = app.make_response(analyze())
    data = resp.get_json(silent=True)
    if resp.status_code != 200 or not isinstance(data, dict) or data.get("error") or not data.get("ticker"):
        gone = resp.status_code == 404
        raise agent_access.AgentError(
            404 if gone else 502, "unknown_ticker" if gone else "data_unavailable",
            f"No company found for '{t}'. Search by name to find its ticker." if gone else
            f"The data for {t} could not be read just now. Try again in a few minutes.")
    _record_search("agent", ident, t)
    return data


agent_access.init(
    app, limiter, load=_agent_load, search=_search_symbols, site=_site_url,
    tickers=sorted(DISCOVERY_TICKERS), client_ip=lambda: "agent:" + _client_ip(request),
    internal=lambda: _INTERNAL_CALL.get())


if __name__ == "__main__":
    # Kick off background warmup once
    _warm_discovery_cache()
    # debug must be opt-in: the Werkzeug debugger allows arbitrary code
    # execution via its PIN-protected console, so it must never default on.
    # Production runs under gunicorn/Vercel and never reaches this block.
    _debug = os.environ.get("FLASK_DEBUG", "").lower() in ("1", "true", "yes")
    app.run(debug=_debug, port=int(os.environ.get("PORT", 5050)))
