"""What a first visitor meets: guest searches, sign-in from inside other apps,
link previews, and what VALUS+ promises. Run: VALUS_DEV=1 python _launch_test.py"""
import json
import os
import re
import struct
import sys

os.environ.setdefault("VALUS_DEV", "1")
for k in ("KV_URL", "REDIS_URL", "UPSTASH_REDIS_URL", "STORAGE_URL"):
    os.environ.pop(k, None)

import app as A

app = A.app
fails = []


def check(name, ok, detail=""):
    print(("  ok    " if ok else "  FAIL  ") + name + (f"  ({detail})" if detail and not ok else ""))
    if not ok:
        fails.append(name)


# ── Guest searches ───────────────────────────────────────────────────────
print("\nguest searches")


@app.route("/_t/<ticker>")
def _t(ticker):
    from flask import request, jsonify
    over = A._check_anon_search_limit(request, ticker)
    if over:
        return over
    A._commit_search(request, ticker)
    return jsonify(ok=True)


def visit(client, ticker, ip="203.0.113.7"):
    return client.get(f"/_t/{ticker}", headers={"X-Forwarded-For": ip})


one = app.test_client()
codes = [visit(one, t).status_code for t in "AAA BBB CCC DDD EEE".split()]
check("five stocks are free", codes == [200] * 5, codes)
r = visit(one, "FFF")
check("the sixth is not", r.status_code == 429 and r.json["error"] == "search_limit_anon", r.status_code)
check("and it is this guest's own limit", r.json["limit"] == A.ANON_SEARCH_LIMIT and not r.json["shared_network"])
check("a stock already opened stays free", visit(one, "AAA").status_code == 200)
check("a stranger on the same phone network still has five",
      [visit(app.test_client(), "FFF").status_code] == [200])

A.ANON_ADDRESS_LIMIT, was = 8, A.ANON_ADDRESS_LIMIT
crowd = [visit(app.test_client(), f"T{i}", "198.51.100.9") for i in range(10)]
check("one address cannot search forever by clearing cookies",
      [c.status_code for c in crowd] == [200] * 8 + [429] * 2, [c.status_code for c in crowd])
check("and the message says it is the network", crowd[-1].json["shared_network"] and "network" in crowd[-1].json["message"])
check("a stock someone nearby opened costs nothing more", visit(app.test_client(), "T1", "198.51.100.9").status_code == 200)
A.ANON_ADDRESS_LIMIT = was

with app.test_request_context("/", headers={"X-Forwarded-For": "203.0.113.7"}, environ_base={"REMOTE_ADDR": "10.0.0.1"}):
    check("the speed limit counts the visitor, not the host's proxy", A._rate_limit_key() == "ip:203.0.113.7", A._rate_limit_key())

# ── Signing in ───────────────────────────────────────────────────────────
print("\nsigning in from inside another app")
IPHONE = "Mozilla/5.0 (iPhone; CPU iPhone OS 18_1 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) "
INSIDE = {
    "Instagram": IPHONE + "Mobile/15E148 Instagram 350.0.0.30.98 (iPhone15,2; iOS 18_1; en_US)",
    "TikTok": IPHONE + "Mobile/15E148 musical_ly_37.1.0 JsSdk/2.0 BytedanceWebview/d8a21c6",
    "Facebook": IPHONE + "Mobile/15E148 [FBAN/FBIOS;FBAV/480.0.0.45.108]",
    "an Android app": "Mozilla/5.0 (Linux; Android 14; Pixel 8 Build/UD1A; wv) AppleWebKit/537.36 Chrome/130.0 Mobile Safari/537.36",
}
OUTSIDE = {
    "Safari": IPHONE + "Version/18.1 Mobile/15E148 Safari/604.1",
    "the home screen app": IPHONE + "Mobile/15E148",
    "Chrome on Android": "Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 Chrome/130.0.0.0 Mobile Safari/537.36",
    "desktop Chrome": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/130.0.0.0 Safari/537.36",
}
c = app.test_client()
for name, ua in INSIDE.items():
    loc = c.get("/auth/login?next=/%3Ft%3DTSLA%23tab%3Dtry", headers={"User-Agent": ua}).headers["Location"]
    check(f"{name}: told how to carry on, same stock kept", loc == "/?t=TSLA&open_in=browser#tab=try", loc)
for name, ua in OUTSIDE.items():
    loc = c.get("/auth/login?next=/", headers={"User-Agent": ua}).headers.get("Location", "")
    check(f"{name}: left alone", "open_in" not in loc, loc)
loc = c.get("/auth/login?next=/subscribe", headers={"User-Agent": INSIDE["Instagram"]}).headers["Location"]
check("someone paying is not sent round in a circle", loc == "/?open_in=subscribe", loc)
loc = c.get("/auth/login?next=//evil.example", headers={"User-Agent": INSIDE["Instagram"]}).headers["Location"]
check("cannot be used to send people elsewhere", loc == "/?open_in=browser", loc)

js = open("static/js/main.js", encoding="utf-8").read()
page_list = re.search(r"const IN_APP_BROWSER = /(.+)/;", js).group(1).replace("\\/", "/")
check("page and server agree on the list", page_list == A._IN_APP_BROWSER.pattern, page_list)
check("one way in to Google sign-in", js.count("/auth/login?next=") == 1, js.count("/auth/login?next="))


class FakeKV:
    def __init__(self, **d):
        self.d = d

    def set(self, k, v, nx=False):
        if nx and k in self.d:
            return None
        self.d[k] = v
        return True

    def exists(self, *ks):
        return sum(k in self.d for k in ks)


real, A._kv = A._kv, FakeKV()
check("a first sign-in counts as a sign-up", A._is_first_sign_in("1") is True)
check("the next one does not", A._is_first_sign_in("1") is False)
A._kv = FakeKV(**{A.WATCHLIST_KEY_FMT.format(sub="2"): "[]"})
check("nor does someone who joined before this was counted", A._is_first_sign_in("2") is False)
A._kv = real

# ── What VALUS+ promises ─────────────────────────────────────────────────
print("\nwhat VALUS+ promises")
home = c.get("/").get_data(as_text=True)
plus = home[home.index('id="plusModal"'):home.index('id="signInModal"')]
perks = re.findall(r'data-i18n-html="plus\.perk\d">(.*?)</div>', plus)
check("two promises, both real", len(perks) == 2 and "8 stocks" in perks[0] and "gets 3" in perks[1], perks)
check("they match the real limits", A.SIGNED_IN_SEARCH_LIMIT == 8 and A.MAX_PORTFOLIOS_FREE == 3)
check("nothing free is sold", not re.search(r"insider|weighted|priority|leaderboard|history", plus, re.I))
check("no notes to the owner on a public page", not re.search(r"STRIPE_SECRET_KEY|GOOGLE_CLIENT_ID|the owner", home))
check("a free account is not called unlimited", "account also unlocks unlimited" not in js and "Sign in for unlimited" not in js)
for lang in ("es", "zh"):
    part = js[js.index(f"  {lang}: {{"):]
    check(f"{lang}: same two promises", '"plus.perk2"' in part and '"plus.perk3"' not in part and '"signin.copy"' in part)

# ── Links and icons ──────────────────────────────────────────────────────
print("\nlinks and icons")
host = {"Host": "valus.test", "X-Forwarded-Proto": "https"}
for path in ("/", "/how-it-works", "/methodology", "/docs", "/stocks", "/privacy", "/terms"):
    h = c.get(path, headers=host).get_data(as_text=True)
    img = re.findall(r'<meta property="og:image" content="([^"]+)"', h)
    check(f"{path} has a preview picture", img == ["https://valus.test/static/img/share.png"], img)
h = c.get("/?t=tsla", headers=host).get_data(as_text=True)
check("a shared stock link names the stock", 'og:title" content="What is TSLA actually worth?"' in h)
h = c.get('/?t="><script>x', headers=host).get_data(as_text=True)
check("and nothing else can be put there", "><script>x" not in h)
check("nothing left of the old first-visit box", "onboard" not in home and "onboard" not in js)

for f, size in (("share", (1200, 630)), ("icon-180", (180, 180)), ("icon-192", (192, 192)), ("icon-512", (512, 512))):
    head = open(f"static/img/{f}.png", "rb").read(24)
    check(f"{f}.png is {size[0]}x{size[1]}", struct.unpack(">II", head[16:24]) == size)
for i in json.load(open("static/manifest.webmanifest"))["icons"]:
    check(f"icon exists: {i['src']}", os.path.exists(i["src"].lstrip("/")))

print(f"\n{'ALL PASS' if not fails else str(len(fails)) + ' FAILED: ' + '; '.join(fails)}")
sys.exit(bool(fails))
