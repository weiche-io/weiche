"""Small multiples of observed trial ranges for a single workload at a time."""

from html import escape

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


def overview(group):
    if not group["paired"]:
        return ('<p class="note">Comparison withheld. The run must pass its final check and '
                'all four gateways must complete every round with HTTP 200. See the trial logs below.</p>')
    rows = group["points"]
    metrics = ("rps", "p99_ms", "cpu_per_million")
    maxima = {m: max(p[m][1] for p in rows) for m in metrics}
    body = ""
    for p in rows:
        name = p["gateway"]
        body += f"""<tr><th scope="row"><i class="{name.lower()}"></i>{PRODUCT[name]}</th>
        {strip(p, 'rps', maxima['rps'], 0)}{strip(p, 'p99_ms', maxima['p99_ms'], 2)}
        {strip(p, 'cpu_per_million', maxima['cpu_per_million'])}
        <td>{interval(p['mean_overlap'])}</td><td>{p['passed']}/{p['rounds']}</td></tr>"""
    return f"""<article><table><thead><tr><th>Gateway</th><th>Requests/s</th>
    <th>p99 ms</th><th>CPU s/M</th><th>Mean in flight</th><th>Passed</th>
    </tr></thead><tbody>{body}</tbody></table></article>"""
