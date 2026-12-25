# How VALUS is built

VALUS estimates what a listed company is worth from its accounts, shows every
assumption, and lets people change them. It is for learning and is not financial
advice.

## Where things are

| File | What it holds |
|---|---|
| `valuation.py` | The model. Takes a company's figures, returns a value, a range, reasons and confidence. No network, no Flask. |
| `guide.py` | The method in plain words, written once. It feeds `/methodology`, `/methodology.md` and `/llms-full.txt`, and reads its numbers from `valuation.py`. |
| `agent_access.py` | Everything AI agents use: the JSON API, plain text pages, `llms.txt`, OpenAPI and the MCP server. |
| `app.py` | Fetches the data, calls the model, serves the pages. |
| `static/js/model.js` | The same model in the browser, so sliders answer at once. |
| `static/js/main.js`, `glass.js` | The page, and the glass range on the charts. |
| `agents/` | Separate TypeScript agents. Not connected to the site. See `agents/README.md`. |

## The method

Read it at `/methodology`, or in `guide.py`. The short version: ten years of cash
forecast from sales growth, profit margin and the investment that growth needs,
plus a value for everything after, discounted at a rate set by risk. Banks,
insurers and regulated utilities are valued from book value and return on equity.

Three rules the code keeps to:

1. The share price and analysts' price targets never move the estimate. They are
   shown next to it.
2. News, strategic importance and opinions never move it either.
3. When the model cannot give an honest number, the answer is "Not valued".

If you change `valuation.py`, change `static/js/model.js` to match.
`_valuation_test.py` runs both and compares them.

## For AI agents

| Address | What it gives |
|---|---|
| `/mcp` | MCP server. No sign-in, read only. |
| `/api/v1/valuation/<ticker>` | One valuation as JSON. Add `growth`, `margin`, `discount_rate` or `terminal_growth` in percent to test your own numbers. |
| `/api/v1/compare?tickers=KO,PEP` | Two to four companies. |
| `/api/v1/search?q=` | Find a ticker from a name. |
| `/stocks/<ticker>.md` | One valuation as plain text. |
| `/llms.txt`, `/llms-full.txt`, `/openapi.json` | How to use all of this, for programs. |

`/docs` explains it to people. `/api/` outside `/api/v1/` is private to the site
and can change at any time.

`AGENT_DAILY_TICKERS` (default 25) limits how many companies one address can look
up a day through these. Companies already in the cache are not counted. Set
`PUBLIC_BASE_URL` if the public address is not the one requests arrive on.

## Checks

```
VALUS_DEV=1 python3 _valuation_test.py    # the model, and the browser copy of it
VALUS_DEV=1 python3 _agent_test.py        # everything agents use
VALUS_DEV=1 python3 _phase1_test.py       # and _phase2, _phase4, _phase5
python3 scripts/valuation_check.py --port 5077   # live numbers, against a running app
```
