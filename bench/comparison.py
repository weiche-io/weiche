"""Audit workload pairing and control which results may appear side by side."""

from collections import Counter, defaultdict
from itertools import permutations, product

from cluster import check_workers

PORTS = {"Weiche": 30081, "Traefik": 30082, "Envoy": 30084, "NGINX": 30085}
GATEWAYS = list(PORTS)
SCHEMA = "weiche.bench.h2load.v2"
SUMMARY_SCHEMA = "weiche.bench.h2load.summary.v2"
UPSTREAMS = {"h1": "HTTP/1.1", "h2": "HTTP/2 (h2c)"}


def audit(plan, config):
    runtime = config["runtime"]
    if plan["Schema"] != SCHEMA or not plan["H2load"].startswith("h2load nghttp2/"):
        raise ValueError("expected an h2load artifact")
    if not runtime["stellio"] or (runtime["weiche"], runtime["stellio"]) != (
        plan["Revision"], plan["StellioRevision"]
    ):
        raise ValueError("manifest and deployment revisions differ")
    check_workers(config["pods"], plan["Revision"], runtime["workers"])
    if plan["Candidates"] != GATEWAYS or any(g.lower() not in config["pods"] for g in GATEWAYS):
        raise ValueError("incomplete gateway set")
    count = len(GATEWAYS)
    blocks = plan["Blocks"]
    if blocks < count or blocks % count:
        raise ValueError("incomplete order cycle")
    required = {
        "protocol-matrix": {"persistent-h1", "persistent-h2", "parallel-h2", "fresh-h1"},
        "http2-stream-limits": {"h2-m1", "h2-m4", "h2-m16", "h2-m64"},
    }[plan["Profile"]]
    cells = defaultdict(lambda: defaultdict(list))
    shapes = {}
    for i, t in enumerate(plan["Trials"], 1):
        s = t["Scenario"]
        name = s["Name"]
        if shapes.setdefault(name, s) != s:
            raise ValueError(f"unmatched workloads at {name}")
        upstream = t["Upstream"]
        cells[name, upstream][t["Block"]].append(t["Gateway"])
        # Bind each log to the advertised parameters, endpoint and POST.
        stem = f"trial-{i:04d}"
        protocol = {"http/1.1": "--h1", "h2": "--alpn-list=h2"}[s["ALPN"]]
        if t["ID"] != i or t["Command"] != [
            "h2load", "-t", "1", "-c", str(s["Clients"]), "-m", str(s["Streams"]),
            "-n", str(s["Requests"]), protocol, f'--connect-to=127.0.0.1:{PORTS[t["Gateway"]]}',
            "-d", "post.txt", f"--log-file={stem}.tsv", f"https://bench.example.test/{upstream}/echo/{stem}",
        ]:
            raise ValueError(f"command and workload differ for {stem}")
    if set(cells) != set(product(required, UPSTREAMS)):
        raise ValueError("incomplete scenario grid")
    for name in required:
        if cells[name, "h1"] != cells[name, "h2"]:
            raise ValueError(f"unmatched gateway order between upstreams at {name}")
    repeats = blocks // count
    for point, rows in cells.items():
        if set(rows) != set(range(1, blocks + 1)) or any(
                sorted(row) != sorted(GATEWAYS) for row in rows.values()):
            raise ValueError(f"unpaired trials at {point}")
        predecessors = Counter(pair for row in rows.values() for pair in zip(row, row[1:]))
        if predecessors != Counter({pair: repeats for pair in permutations(GATEWAYS, 2)}):
            raise ValueError(f"unbalanced predecessor order at {point}")
        for column in zip(*rows.values()):
            if Counter(column) != Counter(dict.fromkeys(GATEWAYS, repeats)):
                raise ValueError(f"unbalanced position at {point}")


def compare(trials, verified):
    """A missing final deployment check or one broken pair withholds all four ranges."""
    groups = defaultdict(list)
    for trial in trials:
        groups[trial["scenario"], trial["upstream"]].append(trial)
    for (name, upstream), rows in groups.items():
        paired = verified and all(t["passed"] for t in rows)
        points = []
        for gateway in GATEWAYS:
            group = [t for t in rows if t["gateway"] == gateway]
            p = dict(gateway=gateway, rounds=len(group), passed=sum(t["passed"] for t in group))
            if paired:
                for key in ("rps", "p99_ms", "cpu_per_million", "mean_overlap"):
                    values = [t[key] for t in group]
                    p[key] = [min(values), max(values)]
            points.append(p)
        yield dict(name=name, upstream=upstream, paired=paired, points=points)
