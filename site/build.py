#!/usr/bin/env python3
"""Builds the GraphAr v2 proposal site into site/_site (or the directory given as argv[1]).

Pages are HTML fragments in site/pages/ plus two rendered markdown files that live elsewhere
in the repository, so they stay the single source of truth:
  - the spec draft: incubator-graphar/docs/specification/v2-transactions.md
  - the POC how-to: poc/README.md
Requires: pip install markdown
"""
import datetime
import html
import os
import re
import shutil
import sys
from pathlib import Path

import markdown

SITE = Path(__file__).resolve().parent
ROOT = SITE.parent
OUT = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else SITE / "_site"
REPO = os.environ.get("GITHUB_REPOSITORY", "SemyonSinchenko/ladybug-graphar")
REPO_URL = f"https://github.com/{REPO}"

# (output file, nav label, page title, source kind, source path)
PAGES = [
    ("index.html", "1 · v1 layout", "GraphAr v1 today: the files on disk", "html", SITE / "pages/v1-layout.html"),
    ("v2-layout.html", "2 · v2 layout", "GraphAr v2 (proposed): the files on disk", "html", SITE / "pages/v2-layout.html"),
    ("how-it-works.html", "3 · Why & how", "v2: motivation and how it works", "html", SITE / "pages/how-it-works.html"),
    ("spec.html", "4 · Specification", "v2 specification (draft)", "md",
     ROOT / "incubator-graphar/docs/specification/v2-transactions.md"),
    ("poc.html", "5 · POC how-to", "The POC: build, run, inspect", "md", ROOT / "poc/README.md"),
    ("other.html", "6 · Other topics", "Changes, compatibility, what is left", "html", SITE / "pages/other.html"),
    ("v1-compat.html", "7 · v1 compatibility", "v1 compatibility: a v1 view of a compacted v2 snapshot", "html",
     SITE / "pages/v1-compat.html"),
    ("compaction.html", "8 · Compaction", "Compaction: open questions", "html", SITE / "pages/compaction.html"),
]

TEMPLATE = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{title} · GraphAr v2 proposal</title>
<link rel="stylesheet" href="assets/style.css">
</head>
<body>
<header class="top">
  <div class="brand"><a href="index.html">GraphAr v2</a><span class="tag">proposal · draft · POC</span></div>
  <nav>{nav}</nav>
</header>
<div class="layout{layout_cls}">
{toc}
<main>
<h1 class="page-title">{title}</h1>
{body}
<div class="pager">{pager}</div>
</main>
</div>
<footer>
  A draft for discussion in the Apache GraphAr (incubating) community; not an official Apache GraphAr page or release.
  Sources: <a href="{repo_url}">{repo}</a> · built {date}
</footer>
</body>
</html>
"""


def md_to_html(path: Path):
    text = path.read_text(encoding="utf-8")
    # Docusaurus front matter
    if text.startswith("---\n"):
        end = text.index("\n---\n", 4)
        text = text[end + 5:]
    # Docusaurus admonitions -> divs (md_in_html renders their content)
    text = re.sub(
        r"^:::(\w+)\s*\n(.*?)\n:::\s*$",
        lambda m: f'<div class="admonition {m.group(1)}" markdown="1">\n\n{m.group(2).strip()}\n\n</div>',
        text,
        flags=re.S | re.M,
    )
    md = markdown.Markdown(
        extensions=["extra", "toc", "sane_lists"],
        extension_configs={"toc": {"permalink": "#", "toc_depth": "2-3"}},
    )
    body = md.convert(text)
    # A leading H1 duplicates the page title.
    body = re.sub(r"^\s*<h1[^>]*>.*?</h1>", "", body, count=1, flags=re.S)
    toc = f'<aside class="toc"><div class="toc-title">On this page</div>{md.toc}</aside>'
    return body, toc


def main():
    if OUT.exists():
        shutil.rmtree(OUT)
    (OUT / "assets").mkdir(parents=True)
    for f in (SITE / "assets").iterdir():
        shutil.copy(f, OUT / "assets" / f.name)

    date = datetime.date.today().isoformat()
    for i, (out, label, title, kind, src) in enumerate(PAGES):
        nav = "".join(
            f'<a href="{o}"{" class=active" if o == out else ""}>{html.escape(l)}</a>' for o, l, *_ in PAGES
        )
        if kind == "md":
            body, toc = md_to_html(src)
            body = (f'<p class="source-note">Rendered from <code>{src.relative_to(ROOT)}</code>.</p>\n') + body
            layout_cls = " with-toc"
        else:
            body, toc, layout_cls = src.read_text(encoding="utf-8"), "", ""
        prev_link = f'<a href="{PAGES[i-1][0]}">← {html.escape(PAGES[i-1][1])}</a>' if i > 0 else "<span></span>"
        next_link = (f'<a href="{PAGES[i+1][0]}">{html.escape(PAGES[i+1][1])} →</a>'
                     if i + 1 < len(PAGES) else "<span></span>")
        page = TEMPLATE.format(
            title=html.escape(title), nav=nav, body=body, toc=toc, layout_cls=layout_cls,
            pager=prev_link + next_link, repo=REPO, repo_url=REPO_URL, date=date,
        ).replace("{{REPO_URL}}", REPO_URL)
        (OUT / out).write_text(page, encoding="utf-8")
    (OUT / ".nojekyll").write_text("")
    print(f"site written to {OUT}")


if __name__ == "__main__":
    main()
