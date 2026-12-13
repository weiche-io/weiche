"""Small multiples of observed trial ranges for a single workload at a time."""

from html import escape
from itertools import groupby

from comparison import GATEWAYS

PRODUCT = {"Weiche": "Weiche", "Traefik": "Traefik Proxy",
           "Envoy": "Envoy Gateway", "NGINX": "NGINX Gateway Fabric"}


def versions(config):
    runtime = config["runtime"]
    pods = config["pods"]
    parts = []
    for name in GATEWAYS:
        role = name.lower()
        image = pods[role]["image"].split(":")[-1].removeprefix("v")
        if role == "weiche":
            image = f"{runtime['weiche'][:12]} · Stellio {runtime['stellio'][:12]}"
        elif role == "envoy":
            control = pods["envoy-controller"]["image"].split(":")[-1].removeprefix("v")
            image = f"{control} / Envoy {image.removeprefix('distroless-v')}"
        parts.append(f'<span><i class="{role}"></i>{PRODUCT[name]} {escape(image)}</span>')
    return "".join(parts)


def interval(bounds, decimals=1):
    if not bounds:
        return "—"
    low, high = (f"{v:,.{decimals}f}" for v in bounds)
    return low if low == high else f"{low} – {high}"


def strip(point, metric, maximum, decimals=1):
    """The thin line shows min to max, never a confidence interval."""
    values = point.get(metric)
    if values is None:
        return "<td>—</td>"
    low, high = (round(108 * v / maximum, 2) if maximum else 0 for v in values)
    return f"""<td class="range">{interval(values, decimals)}
    <svg class="{point['gateway'].lower()}" viewBox="-3 0 114 8" aria-hidden="true">
    <path d="M0 4H108" class="axis"/><path d="M{low} 4H{high}" class="spread"/>
    <circle cx="{low}" cy="4" r="2.5"/><circle cx="{high}" cy="4" r="2.5"/></svg></td>"""


def overview(points, step):
    tables = []
    ordered = sorted(points, key=lambda p: (p["rate"], GATEWAYS.index(p["gateway"])))
    for rate, group in groupby(ordered, key=lambda p: p["rate"]):
        rows = list(group)
        latency = max((p.get("p99_ms") or [0, 0])[1] for p in rows)
        cpu = max((p.get("cpu_per_million") or [0, 0])[1] for p in rows)
        body = ""
        for p in rows:
            name = p["gateway"]
            status = "ok" if p["met"] == p["rounds"] else "warn"
            recovery = ""
            if step:
                observed = interval(p.get("recovery_seconds"), 0)
                if p.get("unconfirmed"):
                    observed = f'{p["unconfirmed"]} censored'
                recovery = f'<td>{observed}</td>'
            body += f"""<tr><th scope="row"><i class="{name.lower()}"></i>{PRODUCT[name]}</th>
            <td><b>{interval(p.get("goodput"))}</b></td>{strip(p, "p99_ms", latency, 2)}
            {strip(p, "cpu_per_million", cpu)}<td>{p['late']:,}</td><td>{p['errors']:,}</td>
            <td>{p['missed']:,}</td>{recovery}<td>{p['valid']}/{p['rounds']}</td>
            <td class="{status}">{p['met']}/{p['rounds']}</td></tr>"""
        tables.append(f"""<article><table><caption>{rate:,} requests/s{' baseline' if step else ''}</caption>
        <thead><tr><th>Gateway</th><th>Timely/s</th><th>p99 ms</th><th>CPU s/M</th>
        <th>Late</th><th>Errors</th><th>Missed</th>{'<th>Recovery s</th>' if step else ''}
        <th>Valid</th><th>Met</th></tr></thead><tbody>{body}</tbody></table></article>""")
    return "".join(tables)
