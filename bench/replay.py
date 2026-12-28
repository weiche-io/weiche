"""Join each planned command to the raw h2load and observer files."""

from collections import defaultdict
import json

from comparison import GROUP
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
        result["preflight_group"] = ""
        if len(obs) != 1:
            issues.add("missing or duplicate observation")
        else:
            o = obs[0]
            result["preflight_group"] = o.get("PreflightGroup", "")
            if result["preflight_group"] != GROUP:
                issues.add("missing or unexpected TLS key exchange in preflight")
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
        proxy = costs.get(gateway.lower(), {})
        ok = result["http200"]
        status = result.pop("status")
        result.update(trial=tid, gateway=gateway, block=spec["Block"], scenario=scenario["Name"],
                      gateway_image=config["pods"][gateway.lower()]["image"],
                      client_alpn=scenario["ALPN"], clients=scenario["Clients"], streams=scenario["Streams"],
                      upstream=spec["Upstream"], requested=scenario["Requests"], origin_attempts=attempts,
                      stream_errors=status.get(-1, 0),
                      other_http_statuses=" ".join(f"{k}={n}" for k, n in sorted(status.items()) if k not in (-1, 200)),
                      proxy_cpu_seconds=proxy.get("cpu_seconds"), proxy_throttled_us=proxy.get("throttled_us"),
                      proxy_peak_sampled_bytes=proxy.get("peak_sampled_bytes"),
                      origin_cpu_seconds=costs.get("origin", {}).get("cpu_seconds"),
                      host_cpu_seconds=costs.get("client_host", {}).get("cpu_seconds"),
                      cpu_per_million=proxy["cpu_seconds"] * 1e6 / ok if proxy and ok else None,
                      valid=not issues, issues=sorted(issues), passed=not issues and ok == scenario["Requests"])
        yield result
