"""Reduce h2load's per-request log and the independent resource snapshots."""

from collections import Counter
import re

from comparison import CIPHER


def requests(path, issues):
    """Use the documented first three TSV fields. Later releases can add columns."""
    rows = []
    if not path.exists():
        issues.add("request log missing")
    else:
        with path.open("rb") as stream:
            for line in stream:
                try:
                    start, status, elapsed = map(int, line.split(b"\t")[:3])
                    if (start <= 0 or elapsed < 0 or not line.endswith(b"\n")
                            or (status != -1 and not 100 <= status <= 599)):
                        raise ValueError
                except ValueError:
                    issues.add("invalid request log row")
                    continue
                rows.append((start, status, elapsed))

    # These intervals use client wall-clock starts and elapsed microseconds.
    # The TSV has no connection or stream IDs. Only estimate aggregate overlap.
    span = max((start + duration for start, _, duration in rows), default=0) - min(
        (start for start, _, _ in rows), default=0)
    overlap = sum(us for _, _, us in rows) / span if span else None
    if overlap is None:
        issues.add("no measurable request interval")
    status = Counter(code for _, code, _ in rows)
    times = sorted(us for _, code, us in rows if code == 200)
    result = dict(recorded=len(rows), status=dict(status), http200=len(times), mean_overlap=overlap)
    for q in (50, 95, 99):
        result[f"p{q}_ms"] = times[(len(times) * q - 1) // 100] / 1000 if times else None
    return result


def output(path, scenario, payload, result, issues):
    """A successful h2load process can still report HTTP and transport failures."""
    text = path.read_text(errors="replace") if path.exists() else ""
    lines = text.splitlines()
    if "TLS Protocol: TLSv1.3" not in lines or f'Application protocol: {scenario["ALPN"]}' not in lines:
        issues.add("unexpected or missing TLS / ALPN")
    if f"Cipher: {CIPHER}" not in lines:
        issues.add("unexpected or missing TLS cipher")
    stats = re.search(r"^requests: (\d+) total, (\d+) started, (\d+) done, (\d+) succeeded, "
                      r"(\d+) failed, (\d+) errored, (\d+) timeout", text, re.M)
    speed = re.search(r"^finished in [^,]+, (\d+(?:\.\d+)?) req/s,", text, re.M)
    data = re.search(r"^traffic: .*\((\d+)\) data", text, re.M)
    if not (stats and speed and data):
        issues.add("h2load summary missing")
        return
    total, started, done, succeeded, failed, errored, timeout = map(int, stats.groups())
    result.update(rps=float(speed[1]), body_bytes=int(data[1]), started=started, done=done,
                  succeeded=succeeded, failed=failed, errored=errored, timeout=timeout)
    # A closed connection may leave planned work unstarted. h2load includes
    # that work in its failed count, but only finished streams produce TSV rows.
    result["unstarted"] = total - started
    # h2load counts redirects as successful. The gateway contract requires 200.
    logged_success = sum(n for code, n in result["status"].items() if 200 <= code < 400)
    if not (scenario["Requests"] == total >= started == done == result["recorded"]
            and succeeded + failed == total and succeeded == logged_success
            and failed >= errored >= timeout):
        issues.add("h2load request count mismatch")
    if result["http200"] == total:
        if result["body_bytes"] != total * payload:
            issues.add("response byte count mismatch")
        if failed or errored or timeout:
            issues.add("h2load errors despite HTTP 200 log")


def resources(samples, roles, ticks, issues):
    if len(samples) < 2 or [s["Event"] for s in samples] != (
            ["start"] + ["tick"] * (len(samples) - 2) + ["exit"]):
        issues.add("resource boundaries missing")
        return {}
    result = {}
    elapsed = sum(samples[-1][k] - samples[0][k] for k in ("From", "To")) / 2e9
    if elapsed <= 0:
        issues.add("nonpositive resource interval")
        return {}
    for role in sorted({"client_host", *roles}):
        if any(role not in s["Roles"] for s in samples):
            issues.add(f"missing {role} telemetry")
            continue
        values = [s["Roles"][role] for s in samples]
        key, scale = ("busy_ticks", ticks) if role == "client_host" else ("usage_usec", 1e6)
        if any(key not in v for v in values) or any(a[key] > b[key] for a, b in zip(values, values[1:])):
            issues.add(f"{role} CPU counter missing or reset")
            continue
        cpu = (values[-1][key] - values[0][key]) / scale
        result[role] = dict(cpu_seconds=cpu, elapsed_seconds=elapsed, mean_cores=cpu / elapsed,
                            throttled_us=values[-1].get("throttled_usec", 0) - values[0].get("throttled_usec", 0),
                            peak_sampled_bytes=max(v.get("memory_bytes", 0) for v in values))
    return result
