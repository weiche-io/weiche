"""Index offline h2load reports without changing individual runs."""

from html import escape
import json
from pathlib import Path
import shutil
import sys
from urllib.parse import quote

from comparison import SCHEMA, SUMMARY_SCHEMA, audit
from overview import versions


def entry(root, folder):
    plan = json.loads((folder / "manifest.json").read_text())
    if plan["Schema"] != SCHEMA:
        return
    config = json.loads((folder / "config.json").read_text())
    audit(plan, config)
    report = json.loads((folder / "summary.json").read_text())
    if (report["id"] != plan["ID"] or report["schema"] != SUMMARY_SCHEMA
            or report["runtime"] != config["runtime"] or not (folder / "index.html").is_file()):
        raise ValueError(f"mismatched artifact in {folder}")
    path = quote(folder.relative_to(root).as_posix())
    title = {"protocol-matrix": "HTTP protocol matrix",
             "http2-stream-limits": "HTTP/2 stream limits"}[plan["Profile"]]
    totals = report["totals"]
    paired = sum(group["paired"] for group in report["groups"])
    issues = escape(" · ".join(report["issues"]))
    return plan["Recorded"], f"""<section>
    <p class="stamp">{escape(plan['Recorded'][:19].replace('T', ' '))} UTC · {escape(plan['H2load'])} · {plan['Blocks']} rounds</p>
    <h2><a href="{path}/index.html">{title} ↗</a></h2>
    <p class="config">{versions(config)}</p>
    <p>{totals['http200']:,}/{totals['requested']:,} HTTP 200 · {totals['passed']}/{len(report['trials'])} trials passed ·
    {paired}/{len(report['groups'])} workloads paired</p>
    {f'<p class="warn">{issues}</p>' if issues else ''}</section>"""


def catalog(root):
    folders = [p.parent for p in (root / "runs").glob("*/summary.json")]
    entries = sorted(filter(None, (entry(root, f) for f in folders)), reverse=True)
    if not entries:
        sys.exit("no h2load reports")
    index = f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Gateway benchmarks · bench.weiche.io</title><link rel="stylesheet" href="style.css"></head>
<body>
<header><strong>bench<span>.weiche.io</span></strong></header>
<main>
<p class="tag">Kubernetes Gateway API · Experiment archive</p>
<h1>HTTPS gateway benchmarks</h1>
<p class="intro">h2load workloads with HTTP/1.1 and HTTP/2 upstreams.</p>
<p class="note"><b>Diagnostic runs.</b> Closed-loop observations on a shared host cannot establish sustainable capacity or rankings.</p>
{''.join(html for _, html in entries)}
</main></body></html>"""
    shutil.copyfile(Path(__file__).with_name("style.css"), root / "style.css")
    (root / "index.html").write_text(index)


if __name__ == "__main__":
    catalog(Path(sys.argv[1]))
