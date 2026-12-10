"""Publish crawler directives, canonical URLs and metadata from the rendered site."""

import json
import re
import sys
from html import escape, unescape
from pathlib import Path
from subprocess import DEVNULL, PIPE, run
from urllib.parse import urljoin
from xml.etree.ElementTree import Element, ElementTree, SubElement, indent


def publish_page(page, home, lastmod):
    html = page.read_text(encoding="utf-8")
    head, body = html.split("</head>", 1)
    url = unescape(re.search(r'<link rel="canonical" href="([^"]+)">', head)[1])
    meta = {
        key: unescape(value)
        for key, value in re.findall(r'<meta property="og:(\w+)" content="([^"]*)">', head)
    }
    schema = {
        "@context": "https://schema.org",
        "@type": "WebSite" if home else "TechArticle",
        "url": url,
        "inLanguage": re.search(r'<html lang="([^"]+)">', head)[1],
        "description": meta["description"],
        ("name" if home else "headline"): meta["site_name"] if home else meta["title"],
    }
    if lastmod:
        schema["dateModified"] = lastmod
    data = json.dumps(schema).replace("<", "\\u003c")
    tags = (
        '<meta name="robots" content="index, follow">'
        '<meta name="twitter:card" content="summary">'
        f'<meta name="twitter:title" content="{escape(meta["title"])}">'
        f'<meta name="twitter:description" content="{escape(meta["description"])}">'
        f'<script type="application/ld+json">{data}</script>'
    )
    head = re.sub(r"<!-- seo -->.*?<!-- /seo -->", "", head, flags=re.S)
    updated = f"{head}<!-- seo -->{tags}<!-- /seo --></head>{body}"
    if updated != html:
        page.write_text(updated, encoding="utf-8")
    return url


source, build = map(Path, sys.argv[1:3])
home_page = build / "index.html"
sitemap = Element("urlset", xmlns="http://www.sitemaps.org/schemas/sitemap/0.9")
for filename in sys.argv[3:]:
    page = Path(filename)
    home = page == home_page
    content = source / page.relative_to(build).with_suffix(".typ")
    lastmod = run(
        ["git", "log", "-1", "--format=%cI", "--", content if home else content.parent],
        stdout=PIPE,
        stderr=DEVNULL,
        text=True,
    ).stdout.strip()
    url = publish_page(page, home, lastmod)
    entry = SubElement(sitemap, "url")
    SubElement(entry, "loc").text = url
    if lastmod:
        SubElement(entry, "lastmod").text = lastmod
    if home:
        sitemap_url = urljoin(url, "sitemap.xml")

indent(sitemap)
ElementTree(sitemap).write(build / "sitemap.xml", encoding="utf-8", xml_declaration=True)
(build / "robots.txt").write_text(
    f"User-agent: *\nAllow: /\nSitemap: {sitemap_url}\n", encoding="utf-8"
)
