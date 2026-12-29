"""
How VALUS works, written once.

/methodology shows it as a page and /llms-full.txt shows it as Markdown, both
from METHOD below, and every figure that the model also uses is read from
valuation.py. So the explanation cannot drift away from the code.

A section is (id, title, blocks). A block is one of:
    ("p", text)   ("list", [text])
    ("code", text)   ("table", [head], [[cell]])
Text may hold [links](/path) and **bold**, nothing else.
"""
import re

import valuation as v
from markupsafe import Markup, escape


def _pct(x):
    return f"{x * 100:g}%"


_CAP = v.SECTOR_GROWTH_CAP

METHOD = [
    ("short", "The short version", [
        ("p", "A company is worth the cash it will hand its owners in future, counted in today's money. "
              "VALUS forecasts that cash for ten years, adds a value for everything after, takes off debt "
              "and divides by the number of shares."),
        ("p", "Four assumptions decide the answer: **sales growth, profit margin, discount rate and "
              "long-run growth**. All four are on every stock page, each with a reason, and you can change "
              "any of them."),
        ("p", "The share price never moves the estimate. Neither do analysts' price targets, news "
              "or opinions about the company."),
    ]),
    ("steps", "Step by step", [
        ("p", "For most companies, each of the ten years is worked out like this:"),
        ("code", "sales          last year's sales × (1 + growth)\n"
                 "profit         sales × operating margin\n"
                 "tax            profit × tax rate\n"
                 "reinvestment   new sales ÷ sales earned per dollar invested\n"
                 "cash           profit − tax − reinvestment\n"
                 "value today    cash ÷ (1 + discount rate) ^ years to wait"),
        ("p", "Then the ten years are added up:"),
        ("code", "+ value today of ten years of cash\n"
                 "+ value today of every year after that\n"
                 "+ cash in the bank\n"
                 "− debt, and anything owed to other owners\n"
                 "÷ shares\n"
                 "= fair value per share"),
        ("p", "Cash is counted as arriving through the year, not on the last day. Pay given to staff in "
              "shares is a real cost, so it is taken out of profit."),
    ]),
    ("assumptions", "Where the four assumptions come from", [
        ("p", "**Sales growth.** Half comes from analysts' sales forecasts for the next two years, a quarter "
              "from the company's own record over up to five years, and a quarter from its latest year. "
              f"Growth holds for {v.HOLD_YEARS} years, then slows in a straight line to the long-run rate. "
              "Big companies rarely grow quickly for long, so there is a ceiling:"),
        ("table", ["Yearly sales", "Highest growth allowed"], [
            ["Over $150 billion", _pct(v._growth_ceiling(200e9, ""))],
            ["$50 to $150 billion", _pct(v._growth_ceiling(100e9, ""))],
            ["$10 to $50 billion", _pct(v._growth_ceiling(20e9, ""))],
            ["$1 to $10 billion", _pct(v._growth_ceiling(5e9, ""))],
            ["Under $1 billion", _pct(v._growth_ceiling(5e8, ""))],
            ["Utilities, any size", _pct(_CAP["utilities"])],
            ["Energy, materials and property, any size", _pct(_CAP["energy"])],
        ]),
        ("p", "**Profit margin.** 70% today's operating margin and 30% the company's own average. For "
              "businesses that swing with the economy, such as oil, steel, airlines and car makers, it is the "
              "average. For a growing company whose margin is at a high, it is today's. "
              f"The change takes {v.MARGIN_YEARS} years."),
        ("p", "**Discount rate.** The yearly return worth asking for, given the risk. It is the 10-year "
              f"Treasury yield plus {_pct(v.EQUITY_RISK_PREMIUM)} times a risk score, blended with the cost of "
              "the company's debt. The risk score is how much the shares swing with the market, pulled a third "
              "of the way towards average. The result always stays between 6.5% and 14%."),
        ("p", "**Long-run growth.** 3% a year for ever, a little below what the economy grows. Energy, "
              "materials and utilities get 2.2%. It is always at least one point below the Treasury yield."),
    ]),
    ("after", "After year ten", [
        ("p", "A business goes on after year ten, and for most companies that part is more than half of the "
              "value, so it gets the most care."),
        ("list", [
            "Growth is never free. The model takes out the cash needed to pay for it, for ever.",
            "High returns attract competition. Only half of a company's extra return on new investment is "
            "assumed to last.",
            "Risky companies calm down. Their discount rate moves half way to the average by year ten.",
            "Tax moves to at least 21%.",
        ]),
    ]),
    ("banks", "Banks, insurers and utilities", [
        ("p", "Free cash flow says little about a bank, where money is the raw material, or about a utility, "
              "where a regulator sets the profit. For these VALUS starts from book value, which is what "
              "the owners have put in, and adds the value of earning more on it than the risk calls for."),
        ("code", "fair value = book value + value today of (return on equity − cost of equity) × book value"),
        ("p", "Banks and insurers are assumed to keep 35% of their extra return in the long run, and "
              "regulated utilities 60%."),
    ]),
    ("special", "Property trusts, and companies losing money", [
        ("p", "**Property trusts** pay almost no company tax, so the model uses 2%. Their accounts write "
              "buildings down faster than buildings wear out, so three quarters of that charge is added back."),
        ("p", "**Companies that do not make a steady profit yet** are given 70% of the journey to the margin "
              "that mature competitors earn, over eight years. If they are using up cash, the model "
              "also allows for the chance that the business fails: between 8% and 35%, depending on how long "
              "the money would last. Their early losses reduce later tax."),
        ("p", "Some companies cannot be valued this way at all. If the forecast never earns "
              "more than the company owes, or the accounts are too thin, VALUS says **Not valued** and does not "
              "make up a number."),
    ]),
    ("range", "The range, and the odds", [
        ("p", "One number looks more certain than it is, so every estimate has a range. Each company gets its "
              "own typical miss for each assumption, based on how much its sales and margins have moved in the "
              "past. The low case moves all four half a miss the wrong way at once, and the high case half a "
              "miss the right way. A steady company gets a narrow range."),
        ("p", f"The odds come from running the model {v.DRAWS:,} times with the four assumptions moved at random "
              "around the middle case. They describe the model, not the future: they cannot allow for things "
              "the model does not know about."),
    ]),
    ("price", "What today's price needs", [
        ("p", "VALUS also runs the model backwards. It keeps everything else the same and finds the sales growth "
              "that would make the fair value equal today's price. If the price needs 17% a year and the "
              "company has been growing at 6%, that is worth knowing whether or not you trust the estimate."),
        ("p", f"Sometimes no growth rate is enough. Then VALUS also gives the company a {v.GREAT_MARGIN:.0%} profit "
              "margin, close to what Apple makes, and asks again. That is the sanity check on "
              "the stock page: today, what VALUS expects, and what the price needs, side by side. It does not say "
              "the price is wrong. It says what has to come true for the price to be right."),
    ]),
    ("parts", "What the price is made of", [
        ("p", "Every share price is split into three parts that add up to it."),
        ("list", [
            "**The business as it is today.** The same model with today's profit margin and no growth at all, ever, "
            "not even to keep up with rising prices.",
            "**The growth VALUS expects.** What the four assumptions add on top of that.",
            "**The rest.** Whatever is left of today's price. If it is large, people are paying for something "
            "VALUS does not expect. If the price is below the estimate, there is no rest.",
        ]),
        ("p", "Growing is not always worth it. When a business earns less on new money than the risk calls for, "
              "growth adds nothing, and the page says so."),
        ("p", "The stock page also shows which assumption matters most. Each one is moved by its own typical "
              "miss with the other three left alone, and the one that moves the value furthest comes first."),
    ]),
    ("verdict", "Verdicts", [
        ("table", ["Verdict", "When it is used"], [
            ["Fairly Valued", "The price is inside the range"],
            ["Undervalued", "The price is below the range"],
            ["Deeply Undervalued", "The price is below the range, and the estimate is at least 40% above the price"],
            ["Modestly Overvalued", "The price is above the range, and the estimate is up to 25% below the price"],
            ["Overvalued", "The estimate is 25% to 50% below the price"],
            ["Deeply Overvalued", "The estimate is more than 50% below the price"],
            ["Not valued", "The model cannot give an honest number"],
        ]),
        ("p", "When confidence is low, neither of the two \"deeply\" verdicts is used."),
    ]),
    ("confidence", "Confidence", [
        ("p", "High, moderate or low. A company starts with full marks and loses some for each of these:"),
        ("list", [
            "The range is wide.",
            "It is not solidly profitable today.",
            "There are fewer than three years of accounts.",
            "The estimate already needs the profit margin to at least double from today.",
            "The estimate is less than half the price, or more than double it. The market can be wrong, but "
            "by that much it more often knows something the accounts do not show yet. It loses more marks "
            "below 25% or above 400%.",
            "No analyst has published a sales forecast.",
        ]),
        ("p", "Low confidence does not mean the estimate is a mistake. It means the accounts alone "
              "cannot settle what this company is worth."),
    ]),
    ("missing", "What it gets wrong", [
        ("list", [
            "It reads accounts, so it is slow to see a new product, a lawsuit or a change of boss.",
            "It is usually too low for companies building something that does not earn money yet.",
            "It is weak on businesses changing shape, such as after a large merger or sale.",
            "Small changes to the discount rate or long-run growth move every estimate a lot. Try it with "
            "the sliders.",
            "Figures come from Yahoo Finance and company filings and are sometimes late or wrong.",
        ]),
        ("p", "Use it to test an idea, not to make a decision for you. VALUS is for learning and is not "
              "financial advice."),
    ]),
    ("changes", "What changed in version 3", [
        ("list", [
            "Version 3.2 splits every price into the business as it is, the growth VALUS expects and the rest, "
            "and shows which assumption matters most. No estimate changed.",
            "One model now makes every number on the page. Earlier versions mixed several methods and then "
            "adjusted the result, so parts of a page could disagree.",
            "Growth has to be paid for. Before, faster growth was free, which flattered fast growers.",
            "Banks, insurers, utilities and property trusts each get a method that suits them.",
            "Every estimate has a range and odds.",
            "The bonuses and limits by sector are gone, and so is the pull towards the share price.",
            "Some companies that used to get a number are now shown as Not valued.",
        ]),
    ]),
]


_LINK = re.compile(r"\[([^\]]+)\]\((/[^)\s]*)\)")
_BOLD = re.compile(r"\*\*([^*]+)\*\*")


def inline(text):
    """The two bits of inline markup, as safe HTML."""
    s = str(escape(text))
    s = _LINK.sub(r'<a href="\2">\1</a>', s)
    return Markup(_BOLD.sub(r"<strong>\1</strong>", s))


def _md_table(head, rows):
    cell = lambda c: str(c).replace("|", "\\|")
    return "\n".join(["| " + " | ".join(map(cell, head)) + " |", "|" + " --- |" * len(head)]
                     + ["| " + " | ".join(map(cell, r)) + " |" for r in rows])


def markdown(sections=METHOD, level=2, base=""):
    """The same text as Markdown. `base` makes the links absolute."""
    out = []
    for _id, title, blocks in sections:
        out.append("#" * level + " " + title)
        for kind, *rest in blocks:
            if kind == "p":
                out.append(rest[0])
            elif kind == "list":
                out.append("\n".join("- " + x for x in rest[0]))
            elif kind == "code":
                out.append("```\n" + rest[0] + "\n```")
            elif kind == "table":
                out.append(_md_table(rest[0], rest[1]))
    text = "\n\n".join(out) + "\n"
    return _LINK.sub(lambda m: f"[{m[1]}]({base}{m[2]})", text) if base else text
