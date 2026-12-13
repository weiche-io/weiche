"""Render a portable, script-free report with a separate row per observation."""

from html import escape
from itertools import groupby

from overview import overview, versions

NAMES = {
    "persistent-h1": "HTTP/1.1 keep-alive",
    "persistent-h2": "HTTP/2 multiplexing",
    "full-handshake-h1": "Fresh TLS handshakes",
    "step-recovery-h2": "Burst and recovery",
}


def fmt(value, digits=1):
    return "—" if value is None else f"{value:,.{digits}f}"


def row(r):
    gateway = r["gateway"].lower()
    valid = r["valid"]
    p99 = r["correct_us"].get("total", {}).get("p99")
    cost = r["resources"].get(gateway, {}).get("cpu_per_million")
    issues = ", ".join(r["issues"])
    label = "Invalid" if not valid else "Wrong" if r["wrong"] else "Met" if r["qualified"] else "Below"
    state = "ok" if label == "Met" else "warn"
    details = escape(issues or str(r["outcomes"]))
    complete = r["recorded"] == r["scheduled"]
    recovery = ""
    if "recovery_seconds" in r:
        duration = r["recovery_seconds"]
        value = f"{duration} s" if duration is not None else "Censored"
        recovery = f'<td>{value if valid else "—"}</td>'
    return f"""<tr id="t{r['trial']}">
    <th scope="row"><a href="#t{r['trial']}">{r['trial']:02d}</a>
    <i class="{gateway}"></i>{escape(r['gateway'])}</th><td>{r['block']}</td>
    <td>{r['rate']:,}</td><td><b>{fmt(r['goodput'] if complete else None)}</b></td>
    <td>{fmt(p99 / 1000 if p99 is not None else None, 2)}</td>
    <td>{r['timely']:,} / {r['scheduled']:,}</td><td>{r['missed']:,}</td>
    <td>{r['errors']:,}</td><td>{fmt(cost)}</td>{recovery}
    <td><span class="{state}" title="{details}">{label}</span></td></tr>"""


def chart(r, phases):
    """Use the same y axis for all candidates at a given offered load."""
    base, burst, recovery = phases[1:]
    total = sum(p["Seconds"] for p in phases[1:])
    start, stop = (500 * t / total for t in
                   (base["Seconds"], base["Seconds"] + burst["Seconds"]))
    series = r["goodput_series"]
    scale = burst["Rate"] * 1.2
    def y(rate):
        return 116 - 100 * rate / scale
    points = " ".join(f"{(i + 0.5) * 500 / len(series):.1f},{y(v):.1f}" for i, v in enumerate(series))
    offered = (f'M0 {y(base["Rate"])} H{start} V{y(burst["Rate"])} '
               f'H{stop} V{y(base["Rate"])} H500')
    return f"""<figure>
    <figcaption><i class="{r['gateway'].lower()}"></i>{r['gateway']} · round {r['block']}
    <small>{base['Rate']:,} → {burst['Rate']:,} → {base['Rate']:,} req/s</small></figcaption>
    <svg viewBox="-2 0 504 140" role="img" aria-label="Timely throughput per 100 milliseconds over {total} seconds">
    <rect x="{start}" width="{stop-start}" y="5" height="111"/>
    <path class="axis" d="M0 116H500"/>
    <path class="target" d="{offered}"/>
    <polyline class="{r['gateway'].lower()}" points="{points}"/>
    <text x="0" y="135">0 s</text><text x="{start}" text-anchor="middle" y="135">{base['Seconds']} s</text>
    <text x="{stop}" text-anchor="middle" y="135">{total-recovery['Seconds']} s</text>
    <text x="500" text-anchor="end" y="135">{total} s</text></svg></figure>"""


def breakdown(r):
    times = r["correct_us"]
    p99 = [fmt(times.get(k, {}).get("p99"), 0) for k in
           ("lag", "connect", "tls", "acquire", "first_byte", "service")]
    host = r["resources"].get("client_host", {}).get("cpu_seconds")
    return f"""<tr><th scope="row">{r['trial']:02d} · {r['gateway']}</th>
    <td>{r['started']:,}</td><td>{r['writes']:,}</td><td>{fmt(r['attempts'], 0)}</td>
    <td>{r['handshakes']:,}</td><td>{r['reused']:,}</td>
    {''.join(f'<td>{value}</td>' for value in p99)}<td>{fmt(host, 2)}</td></tr>"""


def pressure(r):
    """Expose load generator and proxy limits separately, including invalid runs."""
    resources = r["resources"]
    proxy = resources.get(r["gateway"].lower(), {})
    counters = proxy.get("delta", {})
    throttle = counters.get("throttled_usec")
    memory = proxy.get("peak_sampled_bytes")
    client = resources.get("client", {}).get("mean_cores")
    origin = resources.get("origin", {}).get("mean_cores")
    return f"""<tr><th scope="row">{r['trial']:02d} · {r['gateway']}</th>
    <td>{r['rate']:,}</td><td>{r['peak_inflight']}</td>
    <td>{r['outcomes'].get('missed_lag', 0):,}</td><td>{r['outcomes'].get('missed_full', 0):,}</td>
    <td>{fmt(client, 2)}</td><td>{fmt(origin, 2)}</td><td>{fmt(proxy.get('mean_cores'), 2)}</td>
    <td>{fmt(throttle / 1000 if throttle is not None else None)}</td>
    <td>{fmt(memory / 2**20 if memory is not None else None)}</td></tr>"""


def section(number, case, trials, specs, points):
    s = specs[trials[0]["trial"]]["Scenario"]
    step = "recovery_seconds" in trials[0]
    desc = "New connection per POST · No resumption" if s["Fresh"] else (
        f'{s["Lanes"]} connections · {s["Streams"]} in flight per connection')
    graphs = ""
    if step:
        graphs = '<p>Timely responses per second in 100 ms windows. The dashed line shows the offered rate.</p><aside>'
        for r in sorted(trials, key=lambda x: (x["rate"], x["block"], x["gateway"])):
            if r["valid"]:
                graphs += chart(r, specs[r["trial"]]["Phases"])
        graphs += "</aside>"
    faults = "".join(f'<li>Trial {r["trial"]} · {escape(str(dict(r["transport_errors"])))}</li>'
                     for r in trials if r["transport_errors"])
    problems = "".join(f'<li>Trial {r["trial"]} · {escape(", ".join(r["issues"]))}</li>'
                       for r in trials if r["issues"])
    return f"""<section id="{case}">
    <h2><small>0{number}</small>{NAMES[case]}</h2>
    <p>{desc} · {s['DeadlineMS']} ms budget</p>
    {overview(points, step)}
    <details><summary>All {len(trials)} trials in execution order</summary>
    <article><table><thead><tr><th>Trial / gateway</th><th>Round</th><th>Base/s</th>
    <th>Timely/s</th><th>p99 ms</th><th>Timely / planned</th><th>Missed</th>
    <th>Errors</th><th>CPU s/M</th>{'<th>Recovery</th>' if step else ''}<th>Target</th>
    </tr></thead><tbody>{''.join(row(r) for r in trials)}</tbody></table></article>
    {f'<ul>{problems}{faults}</ul>' if problems or faults else ''}{graphs}</details>
    <details><summary>Transport and timing details</summary>
    <p>Stage p99s in µs for correct requests. Stages overlap.
    Host CPU includes every process on the client host during the trial and drain.</p>
    <article><table><thead><tr><th>Trial / gateway</th><th>Started</th><th>Writes</th>
    <th>Origin</th><th>Handshakes</th><th>Reused</th><th>Lag</th><th>TCP</th><th>TLS</th>
    <th>Acquire</th><th>First byte</th><th>After start</th><th>Host CPU s</th></tr></thead>
    <tbody>{''.join(breakdown(r) for r in trials)}</tbody></table></article></details>
    <details><summary>Load limits and resource use</summary>
    <p>Missed slots split by scheduler lag and occupied lanes. CPU columns show mean cores
    through drain. Throttling and peak sampled memory refer to the proxy container.</p>
    <article><table><thead><tr><th>Trial / gateway</th><th>Base/s</th><th>Peak in flight</th>
    <th>Lag misses</th><th>Full misses</th><th>Client CPU</th><th>Origin CPU</th>
    <th>Proxy CPU</th><th>Throttle ms</th><th>Peak MiB</th></tr></thead>
    <tbody>{''.join(pressure(r) for r in trials)}</tbody></table></article></details></section>"""


def render(plan, config, data, root):
    specs = {s["ID"]: s for s in plan["Trials"]}
    grouped = groupby(sorted(data["trials"], key=lambda r: list(NAMES).index(r["scenario"])),
                      lambda r: r["scenario"])
    sections = "".join(section(i, name, list(rows), specs,
                               [p for p in data["points"] if p["scenario"] == name])
                       for i, (name, rows) in enumerate(grouped, 1))
    totals = data["totals"]
    labels = versions(config)
    relays = ", ".join(escape(w["relay"]) + (" (fallback)" if w["fallback"] else "")
                       for w in config["runtime"]["workers"])
    nav = ('<a href="#step-recovery-h2">Recovery</a>' if "step-recovery-h2" in sections
           else '<a href="#persistent-h2">Rates</a>')
    status = "Recorder checks passed" if not data["issues"] else escape(" · ".join(data["issues"]))
    files = ["method.md", "manifest.json", "config.json", "trials.jsonl", "boundaries.jsonl",
             "requests.jsonl.zst", "histograms.jsonl.zst", "resources.jsonl", "windows.jsonl",
             "summary.json", "kind.yaml", "weiche.yaml", "traefik.yaml", "envoy.yaml", "nginx.yaml",
             "proxy.yaml", "routes.yaml", "complete"]
    # Summary is written before rendering. No remote dependencies are needed
    # to read a report opened directly from a downloaded artifact.
    links = "".join(f'<a href="{f}" download>{f}</a>' for f in files if (root / f).is_file())
    topology = config["topology"]
    return f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>HTTPS gateway comparison · bench.weiche.io</title>
<link rel="stylesheet" href="style.css">
</head>
<body>
<header><strong>bench<span>.weiche.io</span></strong>
<nav>{nav}<a href="#method">Method</a><a href="#files">Data ↓</a></nav></header>
<main>
<p class="tag">{escape(plan['Profile'])} · {escape(plan['Recorded'][:10])} · {plan['Blocks']} balanced rounds</p>
<h1>HTTPS gateway comparison</h1>
<p class="intro">How many requests finish correctly within the latency budget?</p>
<p class="config">{labels}</p>
<p>2 vCPU · 1 GiB per proxy · TLS 1.3 · 1 KiB · HTTP/1.1 upstream</p>
<p class="note"><b>Diagnostic run only.</b> {status}. These observations cannot establish capacity or a ranking.</p>
<dl>{''.join(f'<dt>{name}</dt><dd>{totals[key]:,}</dd>' for name, key in
             [('Scheduled','scheduled'), ('On time','timely'), ('Late','late'), ('Missed','missed'), ('Errors','errors')])}</dl>
<p class="key">Ranges show the lowest and highest trial values. Each column starts at zero and
uses one scale per load. Counts cover all rounds. Incomplete points have no range.</p>
{sections}
<section id="method">
<h2>How to read a trial</h2>
<p>Weiche terminates HTTPS on two Stellio workers. Their TCP relay drivers were {relays}.
The HTTPRoute workload does not exercise transparent TCP forwarding.</p>
<p>{escape(topology[0].upper() + topology[1:])}. Each gateway receives the same open-loop schedule.
The client validates status, ALPN, route, upstream protocol, origin and the full request-specific body.</p>
<p>Timely/s divides correct responses inside the budget by the scheduled duration, including all burst phases.
The p99 covers correct responses from intended arrival through verification. A trial meets the target with at least
99% timely, at most 0.1% errors among started requests, no wrong responses and no missed slots.</p>
<p>CPU s/M measures proxy container CPU seconds per million timely responses through drain.
Traefik includes its controller. Other controllers, host and origin counters are recorded separately.
The client records each trial independently. The p99 range describes variation across trials, with no confidence claim.
Recovery starts at the first of five consecutive qualifying seconds after the burst.
Censored trials did not establish a recovery time within the observation period.
A dash indicates unavailable evidence.</p>
</section>
<section id="files"><h2>Evidence</h2>
<p>Run {escape(plan['ID'])} · Revision {escape(plan['Revision'][:12])}</p><nav>{links}</nav></section>
</main></body></html>"""
