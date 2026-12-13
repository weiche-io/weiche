"""Index completed local artifacts without publishing or replacing their records."""

from html import escape
import json
from pathlib import Path
import shutil
import sys
from urllib.parse import quote

from comparison import audit
from overview import versions
from page import NAMES

TITLES = {"sweep": "HTTP/2 load sweep", "smoke": "Protocol and burst checks",
          "pilot": "Extended pilot"}


def entry(root, folder):
    plan = json.loads((folder / "manifest.json").read_text())
    report = json.loads((folder / "summary.json").read_text())
    if plan["Schema"] != "weiche.bench.v2":
        return
    config = json.loads((folder / "config.json").read_text())
    audit(plan, config)
    if (report["id"] != plan["ID"] or report["schema"] != "weiche.bench.summary.v2"
            or report["runtime"] != config["runtime"]):
        raise ValueError(f"mismatched artifact in {folder}")
    path = quote(folder.relative_to(root).as_posix())
    report_url = f"{path}/index.html"
    names = plan["Candidates"]
    labels = versions(config)
    scenarios = {t["Scenario"]["Name"] for t in plan["Trials"]}
    jumps = "".join(f'<a href="{report_url}#{key}">{title}</a>'
                    for key, title in NAMES.items() if key in scenarios)
    rates = " / ".join(f"{rate:,}" for rate in plan["Rates"])
    valid = report["valid_trials"]
    total = len(report["trials"])
    problems = report["issues"]
    status = f"{valid}/{total} valid trials"
    badge = "warn" if problems else "ok"
    extra = escape(" · ".join(s for s in problems if not s.endswith("invalid trials")))
    counts = report["totals"]
    title = TITLES[plan["Profile"]]
    if plan["Profile"] == "sweep":
        spec = plan["Trials"][0]["Scenario"]
        title += f' · {spec["Lanes"]} × {spec["Streams"]} in flight'
        rates = f'{rates} offered'

    html = f"""<section>
    <p class="stamp">{escape(plan['Recorded'][:19].replace('T', ' '))} UTC · {len(names)} gateways · {plan['Blocks']} rounds</p>
    <h2><a href="{report_url}">{title} ↗</a></h2>
    <p class="config">{labels}</p>
    <p>{rates} requests/s · {counts['scheduled']:,} scheduled ·
    <b class="{badge}">{status}</b></p>
    {f'<p class="warn">{extra}</p>' if extra else ''}
    <nav>{jumps}<a href="{report_url}#files">Evidence ↓</a></nav></section>"""
    return plan["Recorded"], plan["Profile"], html


def catalog(root):
    # Only consider an explicit collection of unpacked reports. Do not
    # traverse private build trees, credentials or unrelated working files.
    folders = [p.parent for p in (root / "runs").glob("*/summary.json")]
    entries = sorted(filter(None, (entry(root, f) for f in folders)), reverse=True)
    if not entries:
        sys.exit("no benchmark reports")
    # Start with the most recent protocol check, then preserve the full
    # history in descending order including every overload run.
    first = next((item for item in entries if item[1] == "smoke"), entries[0])
    entries.remove(first)
    entries.insert(0, first)
    index = f"""<!doctype html>
<html lang="en">
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Gateway benchmarks · bench.weiche.io</title><link rel="stylesheet" href="style.css"></head>
<body>
<header><strong>bench<span>.weiche.io</span></strong>
<nav><a href="#protocol">Measurement protocol</a></nav></header>
<main>
<p class="tag">Kubernetes Gateway API · Experiment archive</p>
<h1>HTTPS gateway benchmarks</h1>
<p class="intro">Compare timely responses, tail latency and CPU cost at the same offered load.</p>
<p class="note"><b>Diagnostic runs.</b> These short observations test the measurement process.
They do not establish product rankings or sustainable capacity.</p>
{''.join(html for _, _, html in entries)}
<section id="protocol"><h2>Measurement protocol</h2>
<p>The request clock starts at the scheduled arrival. Each response must match its route,
origin, protocol and unique payload. The budget is 20 ms on persistent connections and
100 ms for a fresh TLS handshake.</p>
<p>Each run keeps its own schedule and deployment details. Inspect per-round results and
missed slots before drawing conclusions. Ranges are observed extremes across complete rounds.</p>
</section></main></body></html>"""
    shutil.copyfile(Path(__file__).with_name("style.css"), root / "style.css")
    (root / "index.html").write_text(index)


if __name__ == "__main__":
    catalog(Path(sys.argv[1]))
