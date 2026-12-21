"""Render an offline comparison with the evidence for every trial."""

from html import escape
from shlex import join

from comparison import UPSTREAMS
from overview import overview, versions


def title(s):
    if s["Name"] == "fresh-h1":
        return "HTTP/1.1 · one request per connection"
    if s["ALPN"] == "http/1.1":
        return "HTTP/1.1 · keep-alive"
    return f'HTTP/2 · {s["Clients"]} clients · stream limit {s["Streams"]}'


def fmt(value, digits=1):
    return "—" if value is None else f"{value:,.{digits}f}"


def row(t, root):
    stem = f'trial-{t["trial"]:04d}'
    files = " ".join(f'<a href="{stem}.{ext}" download>{ext}</a>'
                     for ext in ("txt", "tsv") if (root / f"{stem}.{ext}").is_file())
    state = "Passed" if t["passed"] else "Failed" if t["valid"] else "Invalid"
    errors = [f'{code} × {n:,}' for code, n in t["status"].items() if code != 200]
    return f"""<tr id="t{t['trial']}"><th scope="row">{t['trial']:02d} · {t['gateway']}</th>
    <td>{t['block']}</td><td class="{'ok' if t['passed'] else 'warn'}">{state}</td>
    <td>{t['http200']:,} / {t['requested']:,}</td>
    <td>{fmt(t.get('unstarted'), 0)}</td><td>{', '.join(errors) or '—'}</td>
    <td>{fmt(t['attempts'], 0)}</td><td>{fmt(t.get('rps'), 0)}</td>
    <td>{fmt(t['p50_ms'], 2)}</td><td>{fmt(t['p99_ms'], 2)}</td>
    <td>{fmt(t['mean_overlap'])}</td><td>{fmt(t['cpu_per_million'])}</td><td>{files}</td></tr>"""


def pressure(t):
    roles = t["resources"]
    proxy = roles.get(t["gateway"].lower(), {})
    return f"""<tr><th scope="row">{t['trial']:02d} · {t['gateway']}</th>
    <td>{fmt(t.get('process_seconds'), 3)}</td><td>{fmt(t.get('client_cpu_seconds'), 3)}</td>
    <td>{fmt(proxy.get('cpu_seconds'), 3)}</td>
    <td>{fmt(roles.get('origin', {}).get('cpu_seconds'), 3)}</td>
    <td>{fmt(roles.get('client_host', {}).get('cpu_seconds'), 2)}</td>
    <td>{fmt(proxy['throttled_us'] / 1000 if proxy else None)}</td>
    <td>{fmt(proxy['peak_sampled_bytes'] / 2**20 if proxy else None)}</td></tr>"""


def section(i, group, trials, specs, root):
    s = specs[0]["Scenario"]
    problems = "".join(f'<li>Trial {t["trial"]} · {escape(", ".join(t["issues"]))}</li>'
                       for t in trials if t["issues"])
    commands = "\n".join(escape(join(t["Command"])) for t in specs)
    return f"""<section id="{s['Name']}-{group['upstream']}">
    <h2><small>{i:02d}</small>{title(s)} → {UPSTREAMS[group['upstream']]} upstream</h2>
    <p>{s['Requests']:,} requests per trial · {s['Clients']} clients ·
    {s['Clients'] * s['Streams']:,} maximum in flight · {sum(t['passed'] for t in trials)}/{len(trials)} passed</p>
    {overview(group)}
    <details {'' if group['paired'] else 'open'}><summary>Trials in execution order and original logs</summary>
    <article><table><thead><tr><th>Trial / gateway</th><th>Round</th><th>Result</th><th>200 / planned</th>
    <th>Unstarted</th><th>Other status</th><th>Origin</th><th>Req/s</th><th>p50 ms</th><th>p99 ms</th><th>Mean in flight</th>
    <th>CPU s/M</th><th>Logs</th></tr></thead><tbody>{''.join(row(t, root) for t in trials)}</tbody></table></article>
    {f'<ul>{problems}</ul>' if problems else ''}</details>
    <details><summary>Resource use during h2load</summary>
    <article><table><thead><tr><th>Trial / gateway</th><th>Wall s</th><th>Client CPU s</th>
    <th>Proxy CPU s</th><th>Origin CPU s</th><th>Host CPU s</th><th>Throttled ms</th>
    <th>Proxy MiB</th></tr></thead><tbody>{''.join(map(pressure, trials))}</tbody></table></article></details>
    <details><summary>Exact h2load commands</summary>
    <p>Use the original cluster and post.txt in a fresh directory. Log files append on reuse.</p>
    <pre>{commands}</pre></details></section>"""


def render(plan, config, data, root):
    sections = ""
    for i, group in enumerate(data["groups"], 1):
        key = group["name"], group["upstream"]
        specs = [t for t in plan["Trials"] if (t["Scenario"]["Name"], t["Upstream"]) == key]
        trials = [t for t in data["trials"] if (t["scenario"], t["upstream"]) == key]
        sections += section(i, group, trials, specs, root)
    totals = data["totals"]
    files = ["method.md", "manifest.json", "config.json", "post.txt", "observations.jsonl",
             "resources.jsonl", "summary.json", "kind.yaml", "weiche.yaml", "traefik.yaml",
             "envoy.yaml", "nginx.yaml", "proxy.yaml", "routes.yaml", "complete"]
    links = "".join(f'<a href="{f}" download>{f}</a>' for f in files if (root / f).is_file())
    status = escape(" · ".join(data["issues"]) or "All checks passed")
    return f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>HTTPS gateway comparison · bench.weiche.io</title><link rel="stylesheet" href="style.css">
</head>
<body>
<header><strong>bench<span>.weiche.io</span></strong>
<nav><a href="#method">Method</a><a href="#files">Data ↓</a></nav></header>
<main>
<p class="tag">{escape(plan['Profile'])} · {escape(plan['Recorded'][:10])} · {plan['Blocks']} balanced rounds</p>
<h1>HTTPS gateway comparison</h1>
<p class="intro">{escape(plan['H2load'])} · Fixed request counts · Closed loop</p>
<p class="config">{versions(config)}</p>
<p>2 vCPU · 1 GiB per proxy · TLS 1.3 · 1 KiB · HTTP/1.1 and HTTP/2 (h2c) upstreams</p>
<p class="note"><b>Diagnostic only.</b> {status}. Shared host results cannot establish capacity or product rankings.</p>
<dl>{''.join(f'<dt>{label}</dt><dd>{totals[key]:,}</dd>' for label, key in
    [('Planned','requested'), ('Logged','recorded'), ('HTTP 200','http200'), ('Valid trials','valid'), ('Passed trials','passed')])}</dl>
<p class="key">Ranges span all rounds at one workload. Each scale starts at zero.
Only fully paired, successful workloads have comparison ranges.</p>
{sections}
<section id="method"><h2>How to read a trial</h2>
<p>{escape(config['topology'])}. Weiche runs two Stellio workers. HTTP routing with TLS termination
does not exercise transparent TCP relay.</p>
<p>One separate preflight verifies the certificate, protocol, route, origin and full response.
The origin checks the upstream protocol on each POST. Under load we check HTTP status, aggregate body size
and origin attempts. Status −1 means stream failure.</p>
<p>Requests/s comes from h2load. Percentiles use logged HTTP 200 durations, excluding connection setup.
Mean in flight estimates aggregate overlap from client timestamps. The log does not identify individual connections.</p>
<p>CPU s/M counts proxy container CPU seconds per million HTTP 200 responses across the h2load process.
Traefik includes its controller. Host totals include all processes. Proxy memory is the maximum sample.</p></section>
<section id="files"><h2>Evidence</h2>
<p>Run {escape(plan['ID'])} · Revision {escape(plan['Revision'][:12])}</p><nav>{links}</nav></section>
</main></body></html>"""
