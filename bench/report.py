"""Build a portable h2load report exclusively from one run's evidence."""

import json
from pathlib import Path
import shutil
import sys

from comparison import SUMMARY_SCHEMA, UPSTREAMS, audit, compare
from page import render
from replay import replay


def summary(root):
    plan = json.loads((root / "manifest.json").read_text())
    config = json.loads((root / "config.json").read_text())
    audit(plan, config)
    issues = []
    marker = root / "complete"
    if not marker.is_file() or marker.read_text().strip() != plan["ID"]:
        issues.append("Final deployment check missing")
    post = root / "post.txt"
    if not post.is_file() or post.read_bytes() != b"!":
        issues.append("Missing or incorrect POST data")
    verified = not issues
    trials = list(replay(root, plan, config))
    totals = {field: sum(t[field] for t in trials) for field in
              ("requested", "recorded", "http200", "valid", "passed")}
    if totals["valid"] < len(trials):
        issues.append(f'{len(trials) - totals["valid"]} incomplete or inconsistent trials')
    if totals["passed"] < totals["valid"]:
        issues.append(f'{totals["valid"] - totals["passed"]} trials with request failures')
    # Only the stream limit experiment permits documented overload.
    failed = not verified or totals["valid"] != len(trials) or (
        plan["Profile"] == "protocol-matrix" and totals["passed"] != len(trials))
    groups = list(compare(trials, verified))
    data = dict(schema=SUMMARY_SCHEMA, runtime=config["runtime"], id=plan["ID"],
                profile=plan["Profile"], verified=verified, issues=issues, totals=totals,
                groups=groups, trials=trials)
    (root / "summary.json").write_text(json.dumps(data, indent=2) + "\n")
    (root / "index.html").write_text(render(plan, config, data, root))
    shutil.copyfile(Path(__file__).with_name("style.css"), root / "style.css")

    counts = (f'{totals["passed"]}/{len(trials)} trials passed. '
              f'{totals["http200"]:,} HTTP 200 responses for {totals["requested"]:,} requests.')
    lines = [f'## HTTPS gateway diagnostics · {plan["Profile"]}', "",
             f'{plan["H2load"]} · Weiche {plan["Revision"][:12]} · Stellio {plan["StellioRevision"][:12]}',
             "", counts, "", "| Client workload | Upstream | Paired | Passed |", "|---|---|---|---|"]
    for group in groups:
        n = sum(p["passed"] for p in group["points"])
        lines.append(f'| {group["name"]} | {UPSTREAMS[group["upstream"]]} | '
                     f'{"yes" if group["paired"] else "withheld"} | '
                     f'{n}/{sum(p["rounds"] for p in group["points"])} |')
    unstarted = sum(t.get("unstarted", 0) for t in trials)
    lines += ["", f"{unstarted:,} requests reported unstarted by h2load.",
              "Download the artifact and open index.html for raw logs and trial details.", ""]
    lines += [f"- {problem}" for problem in issues]
    (root / "summary.md").write_text("\n".join(lines) + "\n")
    print(counts)
    if failed:
        sys.exit(", ".join(issues))
    if issues:
        print(", ".join(issues))


if __name__ == "__main__":
    summary(Path(sys.argv[1]))
