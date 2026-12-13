"""Reduce terminal records without averaging per-window quantiles."""

from collections import Counter, defaultdict
from math import ceil

SECOND = 1_000_000_000
MISS = {"missed_lag", "missed_full"}
WRONG = {"wrong_body", "wrong_route", "wrong_origin", "protocol",
         "upstream_protocol", "transport_contract"}
OUTCOMES = WRONG | MISS | {"correct", "timeout", "rejected", "http_error",
                           "connect_error", "io_error", "tls_error", "refused"}


def quantiles(hist):
    """Nearest rank, in integer microseconds rounded up."""
    count = sum(hist.values())
    pending = [("p50", .50), ("p95", .95), ("p99", .99), ("p999", .999)]
    result = {}
    seen = 0
    for bound, n in sorted(hist.items()):
        seen += n
        while pending and seen >= ceil(pending[0][1] * count):
            result[pending.pop(0)[0]] = bound
    return result


class Stats:
    def __init__(self):
        self.counts = Counter()
        self.status = Counter()
        self.transport_errors = Counter()
        self.times = defaultdict(Counter)
        self.timely = self.peak = self.writes = self.handshakes = 0
        self.reused = self.resumed = self.good_bytes = self.retry_writes = 0

    def add(self, r, deadline):
        outcome = r["Outcome"]
        self.counts[outcome] += 1
        self.peak = max(self.peak, r["Inflight"])
        if outcome in MISS:
            if r.get("Decision"):
                self.times[outcome, "lag"][(r["Decision"] - r["Due"] + 999) // 1000] += 1
            return
        if outcome == "io_error":
            self.transport_errors[r.get("TransportError", "unspecified")] += 1
        if r["Status"]:
            self.status[r["Status"]] += 1
        self.writes += r["Writes"]
        self.retry_writes += max(0, r["Writes"] - 1)
        self.handshakes += r["Handshakes"]
        self.reused += r["Reused"]
        self.resumed += r["Resumed"]
        if outcome == "correct":
            self.good_bytes += r["Bytes"]
            self.timely += r["End"] - r["Due"] <= deadline * 1_000_000
        for metric, a, b in (("lag", "Start", "Due"), ("connect", "Connected", "Connect"),
                             ("tls", "Handshake", "TLS"), ("acquire", "Acquired", "Start"),
                             ("first_byte", "First", "Due"), ("service", "End", "Start"),
                             ("total", "End", "Due")):
            if r[a] and (r[b] or b == "Due") and r[a] >= r[b]:
                self.times[outcome, metric][(r[a] - r[b] + 999) // 1000] += 1

    @classmethod
    def merge(cls, buckets):
        """Pool disjoint windows using counts, never per-window percentiles."""
        total = cls()
        for b in buckets:
            total.counts.update(b.counts)
            total.status.update(b.status)
            total.transport_errors.update(b.transport_errors)
            for k, histogram in b.times.items():
                total.times[k].update(histogram)
            total.peak = max(total.peak, b.peak)
            total.timely += b.timely
            total.writes += b.writes
            total.handshakes += b.handshakes
            total.reused += b.reused
            total.resumed += b.resumed
            total.good_bytes += b.good_bytes
            total.retry_writes += b.retry_writes
        return total

    def summary(self, seconds, plan):
        n = sum(self.counts.values())
        missed = sum(self.counts[x] for x in MISS)
        started = n - missed
        errors = started - self.counts["correct"]
        wrong = sum(self.counts[x] for x in WRONG)
        timely = self.timely / n if n else None
        error_rate = errors / started if started else None
        meets = bool(started and not missed and not wrong and
                     timely >= plan["MinTimely"] and error_rate <= plan["MaxError"])
        return dict(seconds=seconds, recorded=n, started=started, missed=missed,
                    outcomes=dict(self.counts), status=dict(self.status), timely=self.timely,
                    transport_errors=dict(self.transport_errors),
                    timely_fraction=timely, late=self.counts["correct"] - self.timely,
                    errors=errors, error_fraction=error_rate, wrong=wrong,
                    goodput=self.timely / seconds, meets=meets,
                    peak_inflight=self.peak, writes=self.writes, handshakes=self.handshakes,
                    reused=self.reused, resumed=self.resumed, correct_bytes=self.good_bytes,
                    correct_us={metric: quantiles(hist) for (outcome, metric), hist
                                in self.times.items() if outcome == "correct"})

    def histograms(self, trial, offset, duration):
        for (outcome, metric), hist in sorted(self.times.items()):
            yield dict(trial=trial, offset_ms=offset, duration_ms=duration,
                       outcome=outcome, metric=metric, unit="us", precision=1,
                       overflow=0, buckets=sorted(hist.items()))


def recovery(windows, count):
    """The first qualifying second is the start, not the confirmation time."""
    streak = 0
    for i, w in enumerate(windows):
        streak = streak + 1 if w["meets"] else 0
        if streak == count:
            return i + 1 - count
    return None


def resources(samples, plan, timely, reasons):
    if not samples or samples[0]["Event"] != "start" or samples[-1]["Event"] != "drained":
        reasons.add("resource boundaries missing")
        return {}
    result = {}
    # Use elapsed time between snapshot midpoints, including the drain.
    # A throttled second is accumulated across tasks and is not wall time.
    duration = sum(samples[-1][k] - samples[0][k] for k in ("From", "To")) / (2 * SECOND)
    if duration <= 0:
        reasons.add("nonpositive resource interval")
        return {}
    expected = {"client_host", "client", "controller", "origin", "weiche", "traefik",
                "envoy", "envoy-shutdown", "envoy-controller", "nginx", "nginx-controller"}
    for role in sorted(expected):
        if not all(role in s["Roles"] for s in samples):
            reasons.add(f"missing {role} telemetry")
            continue
        values = [s["Roles"][role] for s in samples]
        key, scale = ("busy_ticks", plan["TicksPerSecond"]) if role == "client_host" else ("usage_usec", 1e6)
        delta = {k: v - values[0][k] for k, v in values[-1].items()
                 if k in values[0] and k not in ("memory_bytes", "peak_rss_kib", "CurrEstab",
                                                 "MemAvailable_kib", "MemTotal_kib")}
        if any(change < 0 for change in delta.values()):
            reasons.add(f"{role} counter reset")
            continue
        cpu = delta[key] / scale
        result[role] = dict(cpu_seconds=cpu, elapsed_seconds=duration, mean_cores=cpu / duration,
                            cpu_per_million=cpu * 1e6 / timely if timely else None,
                            peak_sampled_bytes=max((v.get("memory_bytes") for v in values), default=None)
                            if "memory_bytes" in values[0] else None, delta=delta)
    return result
