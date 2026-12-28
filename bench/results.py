"""Audit one h2load run and write one CSV row per planned trial."""

import csv
import json
from pathlib import Path
import sys

from comparison import audit
from replay import replay


COLUMNS = """
run_id recorded_at profile weiche_revision stellio_revision h2load
nginx_worker_connections nginx_upstream_keepalive
trial block gateway gateway_image scenario client_alpn preflight_group upstream clients streams
verified valid passed paired issues
requested started unstarted done recorded http200 other_http_statuses stream_errors
succeeded failed errored timeout origin_attempts body_bytes
rps p50_ms p95_ms p99_ms mean_overlap process_seconds
proxy_cpu_seconds cpu_per_million proxy_throttled_us proxy_peak_sampled_bytes
origin_cpu_seconds host_cpu_seconds client_cpu_seconds client_peak_kib
""".split()


def export(root):
    plan = json.loads((root / "manifest.json").read_text())
    config = json.loads((root / "config.json").read_text())
    audit(plan, config)
    issues = []
    marker = root / "complete"
    if not marker.is_file() or marker.read_text().strip() != plan["ID"]:
        issues.append("final deployment check missing")
    post = root / "post.txt"
    if not post.is_file() or post.read_bytes() != b"!":
        issues.append("missing or incorrect POST data")

    run = dict(run_id=plan["ID"], recorded_at=plan["Recorded"], profile=plan["Profile"],
               weiche_revision=plan["Revision"], stellio_revision=plan["StellioRevision"],
               nginx_worker_connections=config["nginx"].get("workerConnections"),
               nginx_upstream_keepalive=config.get("nginx_upstream", {}).get("keepAlive", {}).get("connections"),
               h2load=plan["H2load"], verified=not issues)
    trials = list(replay(root, plan, config))
    # A failed trial disqualifies its entire four-gateway comparison.
    unpaired = {(t["scenario"], t["upstream"]) for t in trials if not t["passed"]}
    with (root / "results.csv").open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=COLUMNS)
        writer.writeheader()
        for trial in trials:
            key = trial["scenario"], trial["upstream"]
            trial["paired"] = not issues and key not in unpaired
            trial["issues"] = " | ".join(issues + trial["issues"])
            writer.writerow(run | trial)

    # Keep the CSV on failure. Only the stream limit experiment permits documented overload.
    invalid = sum(not t["valid"] for t in trials)
    failed = sum(t["valid"] and not t["passed"] for t in trials)
    if invalid:
        issues.append(f"{invalid} incomplete or inconsistent trials")
    if failed and plan["Profile"] == "protocol-matrix":
        issues.append(f"{failed} trials with request failures")
    if issues:
        sys.exit(", ".join(issues))


if __name__ == "__main__":
    export(Path(sys.argv[1]))
