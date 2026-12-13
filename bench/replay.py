"""Reconstruct trial windows from the frozen schedule and its terminal records."""

from collections import Counter
from itertools import groupby
import json
import subprocess

from metrics import MISS, OUTCOMES, SECOND, Stats, recovery, resources


def rows(path):
    if path.exists():
        with path.open() as stream:
            for line in stream:
                yield json.loads(line)


def reduce_trial(spec, edge, records, samples, plan, hist, windows):
    tid = spec["ID"]
    case = spec["Scenario"]
    step = case["Name"] == "step-recovery-h2"
    interval = 100 if step else 1000
    deadline = case["DeadlineMS"]
    reasons = set()
    seconds = sum(p["Seconds"] for p in spec["Phases"][1:])
    slots = sum(p["Seconds"] * p["Rate"] for p in spec["Phases"])
    warm = spec["Phases"][0]
    scheduled = slots - warm["Rate"] * warm["Seconds"]
    bins = [Stats() for _ in range(seconds * 1000 // interval)]
    phases = []
    start = edge.get("Start", 0)
    offset = index = 0
    for p in spec["Phases"]:
        count = p["Seconds"] * p["Rate"]
        base = edge.get("Warmup", 0) if p is warm else start + offset * SECOND
        phases.append((index, index + count, base, p))
        if p is not warm:
            offset += p["Seconds"]
        index += count
    seen = bytearray(slots + case["Lanes"])
    # A missing or duplicate end snapshot invalidates the CPU cost even if
    # the client saw all its responses.
    if samples and ([s["Event"] for s in samples] !=
                    ["start"] + ["tick"] * (len(samples) - 2) + ["drained"]
                    or samples[0]["To"] > start
                    or samples[-1]["From"] < edge.get("Drained", 0)):
        reasons.add("invalid resource interval")
    checks = Counter()
    if not edge or edge.get("Failure"):
        reasons.add(edge.get("Failure") or "missing trial boundaries")
    if edge.get("WriterBlocked"):
        reasons.add("recorder stalled")
    stop = start + seconds * SECOND
    if not start or edge.get("Stop") != stop or edge.get("Drained", 0) < stop:
        reasons.add("incomplete exposure or drain")

    for r in records:
        i = r["Seq"]
        if not -case["Lanes"] <= i < slots or seen[i]:
            reasons.add("duplicate or unknown slot")
            continue
        seen[i] = 1
        outcome = r["Outcome"]
        if outcome not in OUTCOMES:
            reasons.add("unknown outcome")
            continue
        if i < 0:
            if r["Phase"] != "preflight" or r["Lane"] != -1 - i or outcome != "correct":
                reasons.add("preflight failed")
            continue
        first, _, base, phase = next(p for p in phases if p[0] <= i < p[1])
        due = base + (i - first) * SECOND // phase["Rate"]
        if due != r["Due"] or phase["Name"] != r["Phase"]:
            reasons.add("arrival plan mismatch")
            continue
        if outcome in MISS:
            if r["Start"] or r["End"]:
                reasons.add("started slot marked missed")
        elif not (due <= r["Start"] <= r["End"] <= edge.get("Drained", 0)):
            reasons.add("invalid timing")
        elif not 0 <= r["Lane"] < case["Lanes"] or r["Start"] - due > plan["LagLimitNS"]:
            reasons.add("invalid client admission")
        if outcome == "correct" and (
                r["Status"] != 200 or r["Bytes"] != plan["PayloadBytes"]
                or r["ALPN"] != case["ALPN"] or r["Writes"] != 1 or r["Resumed"]
                or (case["Fresh"] and (r["Reused"] or r["Handshakes"] != 1))):
            reasons.add("client contract broken")
        if phase is warm:
            checks[outcome] += 1
            continue
        t = due - start
        bins[t // (interval * 1_000_000)].add(r, deadline)

    if not all(seen):
        reasons.add("missing records")
    if set(checks) != {"correct"}:
        reasons.add("warmup incomplete or failed")
    total = Stats.merge(bins)
    result = total.summary(seconds, plan)
    if result["missed"]:
        reasons.add("client missed arrivals")
    if result["recorded"] != scheduled:
        reasons.add("schedule incomplete")
    attempts = None
    if min(edge.get("OriginStart", -1), edge.get("OriginStop", -1)) < 0:
        reasons.add("origin unavailable")
    else:
        attempts = edge["OriginStop"] - edge["OriginStart"]
        if attempts < total.counts["correct"] or attempts > result["started"]:
            reasons.add("upstream attempt mismatch")
    timeline = []
    for i, bucket in enumerate(bins):
        ms = i * interval
        w = bucket.summary(interval / 1000, plan)
        _, _, base, phase = next(p for p in phases[1:] if
                                 p[2] <= start + ms * 1_000_000 < p[2] + p[3]["Seconds"] * SECOND)
        # Round slot counts at each boundary, not the per-window rate.
        elapsed = ms - (base - start) // 1_000_000
        n = ((elapsed + interval) * phase["Rate"] + 999) // 1000 - (elapsed * phase["Rate"] + 999) // 1000
        if n != w["recorded"]:
            reasons.add("incomplete window")
        windows.write(json.dumps(dict(trial=tid, phase=phase["Name"], scheduled=n,
                                      offset_ms=ms, **w)) + "\n")
        timeline.append(w["goodput"])
        for h in bucket.histograms(tid, ms, interval):
            hist.write((json.dumps(h) + "\n").encode())
    if step:
        recovery_s = spec["Phases"][-1]["Seconds"]
        per_second = 1000 // interval
        secs = [Stats.merge(bins[i:i + per_second]).summary(1, plan)
                for i in range(len(bins) - recovery_s * per_second, len(bins), per_second)]
        result["recovery_seconds"] = recovery(secs, plan["RecoveryWindows"])
        result["recovery_observed"] = recovery_s
    costs = resources(samples, plan, result["timely"], reasons)
    result.update(trial=tid, gateway=spec["Gateway"], block=spec["Block"],
                  scenario=case["Name"], rate=warm["Rate"], deadline_ms=deadline,
                  scheduled=scheduled, attempts=attempts, warmup=dict(checks),
                  boundaries=edge, retry_writes=total.retry_writes,
                  valid=not reasons, issues=sorted(reasons), resources=costs,
                  correct=result["wrong"] == 0 and total.counts["correct"] == scheduled,
                  qualified=result["meets"] and not reasons,
                  interval_ms=interval, goodput_series=timeline)
    return result


def replay(root, plan):
    edges = {}
    ids = [s["ID"] for s in plan["Trials"]]
    if not ids or ids != list(range(1, len(ids) + 1)):
        raise ValueError("missing or misnumbered trial plan")
    for edge in rows(root / "boundaries.jsonl"):
        if edge["Trial"] in edges or edge["Trial"] not in ids:
            raise ValueError("duplicate or unknown trial boundary")
        edges[edge["Trial"]] = edge
    samples = {}
    for s in rows(root / "resources.jsonl"):
        samples.setdefault(s["Trial"], []).append(s)
    results = []
    with (root / "windows.jsonl").open("w") as windows, \
         subprocess.Popen(["zstd", "-qdc", root / "requests.jsonl.zst"], stdout=subprocess.PIPE) as raw, \
         subprocess.Popen(["zstd", "-qf", "-o", root / "histograms.jsonl.zst"], stdin=subprocess.PIPE) as hist:
        groups = groupby(map(json.loads, raw.stdout), lambda r: r["Trial"])
        current, records = next(groups, (None, ()))
        for spec in plan["Trials"]:
            tid = spec["ID"]
            run = reduce_trial(spec, edges.get(tid, {}), records if current == tid else (),
                               samples.get(tid, []), plan, hist.stdin, windows)
            results.append(run)
            if current == tid:
                current, records = next(groups, (None, ()))
        if current is not None:
            raise ValueError("unexpected or out-of-order trial")
        hist.stdin.close()
        if hist.wait() or raw.wait():
            raise ValueError("failed to read or compress the full archive")
    return results
