"""Join each planned command to the raw h2load and observer files."""

from collections import defaultdict
import json

from metrics import output, requests, resources


def records(path, ids):
    groups = defaultdict(list)
    if path.exists():
        with path.open() as stream:
            for line in stream:
                row = json.loads(line)
                if row["Trial"] not in ids:
                    raise ValueError(f"unexpected trial in {path.name}")
                groups[row["Trial"]].append(row)
    return groups


def replay(root, plan, config):
    ids = range(1, len(plan["Trials"]) + 1)
    observations = records(root / "observations.jsonl", ids)
    samples = records(root / "resources.jsonl", ids)
    for spec in plan["Trials"]:
        tid, gateway, scenario = spec["ID"], spec["Gateway"], spec["Scenario"]
        stem = f"trial-{tid:04d}"
        issues = set()
        result = requests(root / f"{stem}.tsv", issues)
        # The origin rejects fallback with 505. This invalidates even a stream limit trial.
        if 505 in result["status"]:
            issues.add("unexpected upstream protocol (HTTP 505)")
        output(root / f"{stem}.txt", scenario, plan["PayloadBytes"], result, issues)
        costs = resources(samples[tid], config["pods"], plan["TicksPerSecond"], issues)
        attempts = None
        obs = observations[tid]
        if len(obs) != 1:
            issues.add("missing or duplicate observation")
        else:
            o = obs[0]
            if o["Failure"]:
                issues.add(o["Failure"])
            if o["OriginStart"] < 0 or o["OriginStop"] < 0:
                issues.add("origin counter unavailable")
            else:
                attempts = o["OriginStop"] - o["OriginStart"]
                if not result["http200"] <= attempts <= result.get("started", scenario["Requests"]):
                    issues.add("origin attempt mismatch")
            if o["ElapsedNS"] <= 0:
                issues.add("no h2load process interval")
            else:
                result.update(client_cpu_seconds=o["ClientCPUUS"] / 1e6,
                              client_peak_kib=o["ClientMaxRSSKiB"], process_seconds=o["ElapsedNS"] / 1e9)
        proxy = costs.get(gateway.lower())
        ok = result["http200"]
        result.update(trial=tid, gateway=gateway, block=spec["Block"], scenario=scenario["Name"],
                      upstream=spec["Upstream"], requested=scenario["Requests"], attempts=attempts, resources=costs,
                      cpu_per_million=proxy["cpu_seconds"] * 1e6 / ok if proxy and ok else None,
                      valid=not issues, issues=sorted(issues), passed=not issues and ok == scenario["Requests"])
        yield result
