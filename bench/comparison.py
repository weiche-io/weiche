"""Audit paired workloads and describe each rate without pooling percentiles."""

from collections import Counter, defaultdict
from itertools import permutations

from cluster import check_workers

GATEWAYS = ["Weiche", "Traefik", "Envoy", "NGINX"]
PROFILES = {"persistent-h1", "persistent-h2", "full-handshake-h1", "step-recovery-h2"}


def audit(plan, config):
    """A complete looking archive may still omit a gateway or change the workload."""
    runtime = config["runtime"]
    if not runtime["stellio"] or (runtime["weiche"], runtime["stellio"]) != (
        plan["Revision"], plan["StellioRevision"]
    ):
        raise ValueError("manifest and deployment revisions differ")
    check_workers(config["pods"], plan["Revision"], runtime["workers"])
    candidates = plan["Candidates"]
    if candidates != GATEWAYS:
        raise ValueError("unknown candidate set")
    count = len(candidates)
    blocks = plan["Blocks"]
    if not blocks or blocks % count:
        raise ValueError("incomplete order cycle")
    rates = plan["Rates"]
    required = {"persistent-h2"} if plan["Profile"] == "sweep" else PROFILES
    cells = defaultdict(lambda: defaultdict(list))
    shapes = {}
    for t in plan["Trials"]:
        point = t["Scenario"]["Name"], t["Phases"][0]["Rate"]
        shape = t["Scenario"], t["Phases"]
        if shapes.setdefault(point, shape) != shape:
            raise ValueError(f"unmatched workloads at {point}")
        cells[point][t["Block"]].append(t["Gateway"])
    if set(cells) != {(case, rate) for case in required for rate in rates}:
        raise ValueError("incomplete rate grid")
    repeats = blocks // count
    for point, rows in cells.items():
        if set(rows) != set(range(1, blocks + 1)) or any(
                sorted(row) != sorted(candidates) for row in rows.values()):
            raise ValueError(f"unpaired trials at {point}")
        predecessors = Counter(pair for row in rows.values() for pair in zip(row, row[1:]))
        if predecessors != Counter({pair: repeats for pair in permutations(candidates, 2)}):
            raise ValueError(f"unbalanced predecessor order at {point}")
        for column in zip(*rows.values()):
            if Counter(column) != Counter(dict.fromkeys(candidates, repeats)):
                raise ValueError(f"unbalanced position at {point}")
    if not all(name.lower() in config["pods"] for name in candidates):
        raise ValueError("missing candidate deployment")


def span(values):
    if not values or None in values:
        return None
    return [min(values), max(values)]


def compare(plan, trials):
    """Only show ranges over complete matched blocks, retaining every raw trial."""
    groups = defaultdict(list)
    for t in trials:
        groups[t["scenario"], t["rate"], t["gateway"]].append(t)
    points = []
    for (case, rate, name), rows in groups.items():
        n = len(rows)
        valid = sum(t["valid"] for t in rows)
        complete = valid == n == plan["Blocks"] and not any(t["wrong"] for t in rows)
        costs = [t["resources"].get(name.lower(), {}) for t in rows]
        recovery = [t["recovery_seconds"] for t in rows if "recovery_seconds" in t]
        reasons = Counter()
        for t in rows:
            reasons.update(t["outcomes"])
        point = dict(scenario=case, rate=rate, gateway=name, rounds=n,
                     valid=valid, met=sum(t["qualified"] for t in rows),
                     trials=[t["trial"] for t in rows], outcomes=dict(reasons),
                     missed=sum(t["missed"] for t in rows), errors=sum(t["errors"] for t in rows),
                     late=sum(t["late"] for t in rows), complete=complete)
        if complete:
            point.update(
                goodput=span([t["goodput"] for t in rows]),
                p99_ms=span([v / 1000 if v is not None else None for v in
                             (t["correct_us"].get("total", {}).get("p99") for t in rows)]),
                cpu_per_million=span([c.get("cpu_per_million") for c in costs]),
                recovery_seconds=span(recovery),
                unconfirmed=recovery.count(None),
            )
        points.append(point)
    return points
