"""Draw the README banner from the demo results, so its rows and numbers are real.

Run `safetoswitch demo` first, then `.venv/bin/python docs/banner.py`.
"""

import json
from pathlib import Path

import pandas as pd

HERE = Path(__file__).parent
DEMO = HERE.parent / "out/regional_feed"
LOOP = 15  # seconds
# The card has its own background, so it reads the same on GitHub's light and dark pages.
CARD, EDGE, ROW, INK, MUTED = "#111a24", "#2b3947", "#1b2733", "#f0f3f6", "#a3aeb9"
GOOD, BAD, BAD_ROW, CHIP = "#56c4a9", "#ff7a6e", "#46201f", "#d13a30"
OLD_X, NEW_X, WIDTH, TOP, HEIGHT, STEP = 410, 662, 190, 90, 34, 38


def sample(column: dict) -> tuple[list, int]:
    """Five real customers in ID order: the certificate's first example of an error, and four that match."""
    bad = int(column["examples"][0]["key"])
    old = pd.read_parquet(DEMO / "customer_activity.parquet").drop_duplicates("cust_id", keep=False)
    new = pd.read_parquet(DEMO / "customer_activity_v2.parquet")
    both = old.merge(new, left_on="cust_id", right_on="customer_id").sort_values("customer_id")
    both = both.assign(id=both["customer_id"].astype(int), minutes=both["watch_minutes_30d"].astype(float))
    both["hours"] = both["watch_hours_30d"].astype(float)
    fine = both[((both["minutes"] - both["hours"] * 60).abs() < 0.01) & both["minutes"].between(300, 3000)]
    rows = pd.concat([fine[fine["id"] < bad].tail(3), both[both["id"] == bad], fine[fine["id"] > bad].head(1)])
    assert len(rows) == 5
    return list(rows[["id", "minutes", "hours"]].itertuples(index=False, name=None)), 3


def show(name: str, start: float, hidden: str = "opacity:0", shown: str = "opacity:1") -> str:
    """Appear at `start` percent of the loop, stay, and reset together with everything else."""
    return f"@keyframes {name}{{0%,{start:g}%{{{hidden}}}{start + 3:g}%,96%{{{shown}}}100%{{{hidden}}}}}.{name}{{animation:{name} {LOOP}s ease infinite}}"


def banner(cert: dict) -> str:
    column = next(col for col in cert["columns"] if col["name"] == "watch_minutes")
    worst = max(s["unexplained"] / s["rows"] for s in column["segments"] if s["segment"] == "region")
    match = 1 - column["unexplained"] / column["rows"]
    changed = next(int(w) for w in cert["summary"].split("would change ")[1].split() if w.isdigit())
    assert cert["verdict"] == "BLOCK" and cert["simple_match_test"] == "pass"
    rows, wrong = sample(column)

    css, body = [], []
    for i, (key, minutes, hours) in enumerate(rows):
        y, mid, at = TOP + i * STEP, TOP + i * STEP + HEIGHT / 2, 4 + 4 * i
        bad = i == wrong
        color = BAD if bad else GOOD
        css.append(show(f"m{i}", at))
        body.append(f'<g class="{"" if bad else "fine"}">')
        for x, value in ((OLD_X, f"{minutes:,.0f} min"), (NEW_X, f"{hours:.2f} h" if bad else f"{hours:.1f} h")):
            hot = bad and x == NEW_X
            body.append(f'<rect x="{x}" y="{y}" width="{WIDTH}" height="{HEIGHT}" rx="5" fill="{ROW}"/>')
            if hot:
                body.append(f'<rect class="m{i}" x="{x}" y="{y}" width="{WIDTH}" height="{HEIGHT}" rx="5" fill="{BAD_ROW}" stroke="{BAD}" stroke-width="1.5"/>')
            body.append(f'<text class="id" x="{x + 12}" y="{y + 22}">{key}</text>')
            body.append(f'<text class="value" x="{x + WIDTH - 12}" y="{y + 22}" text-anchor="end">{value}</text>')
        center = (OLD_X + WIDTH + NEW_X) / 2
        mark = "M-4 -4L4 4M4 -4L-4 4" if bad else "M-5 0L-1.5 4L5 -4"
        body.append(
            f'<g class="m{i}"><path d="M{OLD_X + WIDTH + 4} {mid}H{NEW_X - 4}" stroke="{color}" stroke-width="2"/>'
            f'<circle cx="{center:g}" cy="{mid}" r="11" fill="{CARD}" stroke="{color}" stroke-width="2"/>'
            f'<path transform="translate({center:g} {mid})" d="{mark}" fill="none" stroke="{color}" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"/></g></g>'
        )

    steps = [(36, 30, GOOD), (316, 44, BAD), (596, 60, BAD)]  # x, start %, color
    for i, (x, at, color) in enumerate(steps):
        css.append(show(f"s{i}", at))
        css.append(show(f"l{i}", at - 2, "transform:scaleX(0)", "transform:scaleX(1)"))
        body.append(f'<rect x="{x}" y="318" width="256" height="2" fill="{EDGE}"/>')
        body.append(f'<rect class="line l{i}" x="{x}" y="318" width="256" height="2" fill="{color}"/>')
    css.append(show("dim", 42, "opacity:1", "opacity:.6").replace(".dim{", ".fine{"))

    key, minutes, hours = rows[wrong]
    alt = f"SafeToSwitch. Five customers are compared between an old and a new table. {match:.2%} of all rows match, but {worst:.2%} are wrong in one region, so the switch is blocked."
    # Without animation support, or with reduced motion, the picture shows the finished state.
    return f"""<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 888 416" role="img" aria-label="{alt}">
<style>
text{{font-family:-apple-system,BlinkMacSystemFont,"Segoe UI","Noto Sans",Helvetica,Arial,sans-serif;fill:{INK}}}
.name{{font-size:56px;font-weight:700;letter-spacing:-1.8px}}
.tag{{font-size:21px}}
.head{{font-size:16px;font-weight:600}}
.small{{font-size:13px;fill:{MUTED}}}
.id{{font-size:14px;fill:{MUTED};font-variant-numeric:tabular-nums}}
.value{{font-size:16px;font-variant-numeric:tabular-nums}}
.note{{font-size:16px;fill:{BAD}}}
.big{{font-size:31px;font-weight:650;letter-spacing:-.5px}}
.sub{{font-size:16px;fill:{MUTED}}}
.fine{{opacity:.6}}
.line{{transform-box:fill-box;transform-origin:left}}
@media (prefers-reduced-motion:no-preference){{
{chr(10).join(css)}
}}
</style>
<rect x=".5" y=".5" width="887" height="415" rx="12" fill="{CARD}" stroke="{EDGE}"/>
<text class="name" x="33" y="84">SafeToSwitch</text>
<text class="tag" x="36" y="124">Prove that a rebuilt table</text>
<text class="tag" x="36" y="152">is safe for the models that</text>
<text class="tag" x="36" y="180">depend on it, before you switch.</text>
<g class="s1"><text class="note" x="36" y="238">Customer {key} watched {minutes / 60:.1f} hours.</text><text class="note" x="36" y="261">The new table says {hours:.2f}.</text></g>
<text class="head" x="{OLD_X}" y="52">Old table</text><text class="head" x="{NEW_X}" y="52">New table</text>
<text class="small" x="{OLD_X + 12}" y="78">customer</text><text class="small" x="{OLD_X + WIDTH - 12}" y="78" text-anchor="end">watch time</text>
<text class="small" x="{NEW_X + 12}" y="78">customer</text><text class="small" x="{NEW_X + WIDTH - 12}" y="78" text-anchor="end">watch time</text>
{chr(10).join(body)}
<text class="small" x="{NEW_X + WIDTH}" y="300" text-anchor="end">5 of {column["rows"]:,} customers shown</text>
<g class="s0"><text class="big" x="36" y="359" style="fill:{GOOD}">{match:.2%} match</text><text class="sub" x="36" y="387">A simple 99% test says go</text></g>
<g class="s1"><text class="big" x="316" y="359" style="fill:{BAD}">{worst:.2%} wrong</text><text class="sub" x="316" y="387">in one region with a broken feed</text></g>
<g class="s2"><rect x="596" y="329" width="122" height="36" rx="5" fill="{CHIP}"/><text class="big" x="657" y="357" text-anchor="middle" style="fill:#fff;font-size:27px;letter-spacing:1px">BLOCK</text><text class="sub" x="596" y="387">{changed} customer offers would change</text></g>
</svg>
"""


if __name__ == "__main__":
    path = HERE / "banner.svg"
    path.write_text(banner(json.loads((DEMO / "certificate.json").read_text())))
    print(path, path.stat().st_size, "bytes")
