"""Build a portable static preview exclusively from one run's evidence."""

from pathlib import Path
import json
import shutil
import sys

from comparison import audit, compare
from page import render
from replay import replay


def summary(root):
    plan = json.loads((root / "manifest.json").read_text())
    if plan["Schema"] != "weiche.bench.v2":
        raise ValueError("unknown benchmark schema")
    config = json.loads((root / "config.json").read_text())
    audit(plan, config)
    issues = []
    marker = root / "complete"
    if not marker.is_file() or marker.read_text().strip() != plan["ID"]:
        issues.append("Run or final deployment check did not finish")
    results = replay(root, plan)
    with (root / "trials.jsonl").open("w") as trials:
        for row in results:
            trials.write(json.dumps(row) + "\n")

    # Sanity gates validate the recorder and correctness. A slow response
    # remains usable evidence. A hosted smoke run never awards a ranking.
    totals = {field: sum(r[field] for r in results) for field in
              ("scheduled", "recorded", "started", "missed", "errors", "timely", "late", "wrong")}
    valid = sum(r["valid"] for r in results)
    if valid != len(results):
        issues.append(f"{len(results) - valid} invalid trials")
    if totals["wrong"]:
        issues.append("Incorrect responses detected")
    if plan["Profile"] == "smoke" and totals["errors"]:
        issues.append("Request failures during smoke")
    data = dict(schema="weiche.bench.summary.v2", runtime=config["runtime"], id=plan["ID"], profile=plan["Profile"],
                valid_trials=valid, issues=issues, totals=totals, ranked=False, points=compare(plan, results), trials=results)
    (root / "summary.json").write_text(json.dumps(data, indent=2) + "\n")
    (root / "index.html").write_text(render(plan, config, data, root))
    shutil.copyfile(Path(__file__).with_name("style.css"), root / "style.css")

    counts = (f"{valid} of {len(results)} trials valid. {totals['timely']:,} timely responses "
              f"out of {totals['scheduled']:,} scheduled.")
    lines = ["## HTTPS gateway comparison", "",
             f"Weiche {plan['Revision'][:12]} · Stellio {plan['StellioRevision'][:12]}", "",
             "**Diagnostic run only.** Open index.html from the artifact for timelines and raw data.", "",
             counts, "",
             "| Trial | Gateway | Scenario | Timely / scheduled | Missed | Errors | Evidence |",
             "|---|---|---|---:|---:|---:|---|"]
    for r in results:
        reasons = ", ".join(r["issues"]) or "complete"
        lines.append(f"| {r['trial']} | {r['gateway']} | {r['scenario']} | "
                     f"{r['timely']} / {r['scheduled']} | {r['missed']} | {r['errors']} | {reasons} |")
    lines += [""] + [f"- {problem}" for problem in issues]
    (root / "summary.md").write_text("\n".join(lines) + "\n")
    print(counts)
    if issues:
        sys.exit(", ".join(issues))


if __name__ == "__main__":
    summary(Path(sys.argv[1]))
