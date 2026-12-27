"""Draw the README banner from the demo certificate, so its numbers are real.

Run `cutovercert demo` first, then `.venv/bin/python docs/banner.py`.
"""

import json
from pathlib import Path

HERE = Path(__file__).parent
CERTIFICATE = HERE.parent / "out/regional_feed/certificate.json"
NAMES = {"NE": "Northeast", "SE": "Southeast", "MW": "Midwest", "W": "West", "SW": "Southwest", "MTN": "Mountain"}
THEMES = {
    "dark": dict(ink="#f0f3f6", muted="#9da7b3", idle="#2a323c", ok="#2f8576", good="#56c4a9", bad="#ff6b5e", chip="#d13a30"),
    "light": dict(ink="#17212b", muted="#56616d", idle="#dde3e8", ok="#7dbcae", good="#14705c", bad="#d0342b", chip="#c02a22"),
}
LOOP = 15  # seconds
PER_SQUARE, ROWS, PITCH, SIZE, GAP, TOP = 100, 8, 12.5, 9.5, 13, 186


def squares(segments: dict) -> tuple[str, float, float]:
    """One square per 100 customers, grouped by region. Returns the start and end of the last region."""
    out, x = [], 0.0
    for code, name in NAMES.items():
        total = round(segments[code]["rows"] / PER_SQUARE)
        wrong = round(segments[code]["unexplained"] / PER_SQUARE)
        bad = {(5 + 11 * i) % total for i in range(wrong)}
        start, columns = x, -(-total // ROWS)
        out.append(f'<g class="{"hot" if wrong else "rest"}">')
        for c in range(columns):
            out.append(f'<g style="--d:{0.4 + (x / 880) * 2.4:.2f}s">')
            for n in range(c * ROWS, min((c + 1) * ROWS, total)):
                y = TOP + (n % ROWS) * PITCH
                kind = "b" if n in bad else "k"
                out.append(f'<rect class="{kind}" x="{x:g}" y="{y:g}" width="{SIZE}" height="{SIZE}" rx="2"/>')
            out.append("</g>")
            x += PITCH
        out.append("</g>")
        end = x - PITCH + SIZE
        place = f'x="{end:g}" text-anchor="end"' if wrong else f'x="{start:g}"'
        out.append(f'<text class="small" {place} y="308">{name}</text>')
        x += GAP
    return "\n".join(out), start, end


def banner(cert: dict, c: dict) -> str:
    column = next(col for col in cert["columns"] if col["name"] == "watch_minutes")
    segments = {s["value"]: s for s in column["segments"] if s["segment"] == "region"}
    match = 1 - column["unexplained"] / column["rows"]
    worst = segments["MTN"]["unexplained"] / segments["MTN"]["rows"]
    changed = next(int(w) for w in cert["summary"].split("would change ")[1].split() if w.isdigit())
    assert cert["verdict"] == "BLOCK" and cert["simple_match_test"] == "pass"
    grid, left, right = squares(segments)

    steps = [(0, 22, c["good"]), (305, 42, c["bad"]), (610, 58, c["bad"])]  # x, start %, color
    frames = "".join(
        f"@keyframes s{i}{{0%,{p}%{{opacity:0}}{p + 4}%,96%{{opacity:1}}100%{{opacity:0}}}}"
        f"@keyframes l{i}{{0%,{p - 3}%{{transform:scaleX(0)}}{p + 4}%,96%{{transform:scaleX(1);opacity:1}}100%{{transform:scaleX(1);opacity:0}}}}"
        for i, (_, p, _) in enumerate(steps)
    )
    lines = "".join(
        f'<rect x="{x}" y="334" width="270" height="2" fill="{c["idle"]}"/>'
        f'<rect class="line l{i}" x="{x}" y="334" width="270" height="2" fill="{color}"/>'
        for i, (x, _, color) in enumerate(steps)
    )
    text = (
        "CutoverCert. Prove that a rebuilt table is safe for the models that depend on it, before you switch. "
        f"In the demo {match:.2%} of rows match, which passes a 99% test, but {worst:.2%} are wrong in one region, "
        f"so the switch is blocked."
    )
    # Without animation support, or with reduced motion, the picture shows the finished state.
    return f"""<svg xmlns="http://www.w3.org/2000/svg" viewBox="-4 0 888 412" role="img" aria-label="{text}">
<style>
text{{font-family:-apple-system,BlinkMacSystemFont,"Segoe UI","Noto Sans",Helvetica,Arial,sans-serif;fill:{c["ink"]}}}
.name{{font-size:64px;font-weight:700;letter-spacing:-2px}}
.tag{{font-size:22px}}
.small{{font-size:14px;fill:{c["muted"]}}}
.big{{font-size:32px;font-weight:650;letter-spacing:-.5px}}
.sub{{font-size:16px;fill:{c["muted"]}}}
.k{{fill:{c["ok"]}}}.b{{fill:{c["bad"]}}}
.rest{{opacity:.45}}
.line{{transform-box:fill-box;transform-origin:left}}
.chip{{transform-box:fill-box;transform-origin:left center}}
@media (prefers-reduced-motion:no-preference){{
.k{{animation:k {LOOP}s linear var(--d) infinite backwards}}
.b{{animation:b {LOOP}s linear var(--d) infinite backwards}}
.rest{{animation:rest {LOOP}s ease infinite}}
.scan{{animation:scan {LOOP}s linear infinite}}
.box{{animation:s1 {LOOP}s ease infinite}}
{"".join(f".s{i}{{animation:s{i} {LOOP}s ease infinite}}.l{i}{{animation:l{i} {LOOP}s ease infinite}}" for i in range(3))}
.chip{{animation:chip {LOOP}s cubic-bezier(.2,.8,.3,1) infinite}}
}}
@keyframes k{{0%{{fill:{c["idle"]}}}2%,95%{{fill:{c["ok"]}}}97%,100%{{fill:{c["idle"]}}}}}
@keyframes b{{0%{{fill:{c["idle"]}}}2%,95%{{fill:{c["bad"]}}}97%,100%{{fill:{c["idle"]}}}}}
@keyframes rest{{0%,40%{{opacity:1}}45%,96%{{opacity:.45}}100%{{opacity:1}}}}
@keyframes scan{{0%,2.6%{{transform:translateX(0);opacity:0}}3%{{opacity:1}}18%{{opacity:1}}18.7%,100%{{transform:translateX(880px);opacity:0}}}}
@keyframes chip{{0%,58%{{transform:scale(1.18)}}62%,100%{{transform:scale(1)}}}}
{frames}
</style>
<text class="name" x="-3" y="60">CutoverCert</text>
<text class="tag" x="0" y="100">Prove that a rebuilt table is safe for the models</text>
<text class="tag" x="0" y="129">that depend on it, before you switch.</text>
<text class="small" x="0" y="172">Old table compared with new: {column["rows"]:,} customers, one square per {PER_SQUARE}</text>
{grid}
<rect class="scan" x="-2" y="{TOP - 6}" width="2" height="{ROWS * PITCH + 9:g}" fill="{c["ink"]}" opacity="0"/>
<rect class="box" x="{left - 5:g}" y="{TOP - 5}" width="{right - left + 10:g}" height="{ROWS * PITCH + 7:g}" rx="5" fill="none" stroke="{c["bad"]}" stroke-width="2"/>
{lines}
<g class="s0"><text class="big" x="0" y="374" style="fill:{c["good"]}">{match:.2%} match</text><text class="sub" x="0" y="400">Passes the usual 99% test</text></g>
<g class="s1"><text class="big" x="305" y="374" style="fill:{c["bad"]}">{worst:.2%} wrong</text><text class="sub" x="305" y="400">Inside one region: Mountain</text></g>
<g class="s2"><g class="chip"><rect x="610" y="343" width="122" height="36" rx="5" fill="{c["chip"]}"/><text class="big" x="671" y="371" text-anchor="middle" style="fill:#fff;font-size:28px;letter-spacing:1px">BLOCK</text></g><text class="sub" x="610" y="400">{changed} customer offers would change</text></g>
</svg>
"""


if __name__ == "__main__":
    certificate = json.loads(CERTIFICATE.read_text())
    for theme, colors in THEMES.items():
        path = HERE / f"banner-{theme}.svg"
        path.write_text(banner(certificate, colors))
        print(path, path.stat().st_size, "bytes")
