#!/usr/bin/env python3
"""Check the rendered GitHub Pages artifact, not the Markdown source links."""
import json
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import unquote, urljoin, urlsplit

ROOT = Path(__file__).resolve().parent.parent
SOURCE = ROOT / "docs"
ARTIFACT = ROOT / "_site"
PAGES_URL = "https://jeanvydes.github.io/RAEP/"


class Page(HTMLParser):
    def __init__(self):
        super().__init__()
        self.tags = set()
        self.links = []

    def handle_starttag(self, tag, attrs):
        self.tags.add(tag)
        if tag in ("a", "link"):
            self.links.extend(value for name, value in attrs if name == "href" and value)


def check_page(path):
    relative = path.relative_to(ARTIFACT)
    page = Page()
    page.feed(path.read_text(encoding="utf-8"))
    page.close()
    if not {"html", "body", "h1"}.issubset(page.tags):
        raise ValueError(f"{relative}: missing rendered HTML or heading")

    origin = urlsplit(PAGES_URL)
    page_url = urljoin(PAGES_URL, relative.as_posix())
    targets = set()
    for link in page.links:
        dest = urlsplit(urljoin(page_url, link))
        if (dest.scheme, dest.netloc) != (origin.scheme, origin.netloc):
            continue
        url_path = unquote(dest.path)
        if not url_path.startswith(origin.path):
            raise ValueError(f"{relative}: link escapes the Pages site: {link}")
        target = ARTIFACT / url_path.removeprefix(origin.path)
        if url_path.endswith("/"):
            target /= "index.html"
        if not target.resolve().is_relative_to(ARTIFACT) or not target.is_file():
            raise ValueError(f"{relative}: missing artifact link target: {link}")
        if target.suffix == ".md":
            raise ValueError(f"{relative}: link points to raw Markdown: {link}")
        targets.add(target)
    return targets


def main():
    if any(path.is_symlink() for path in ARTIFACT.rglob("*")):
        raise ValueError("Pages artifact contains symlinks")
    pages = sorted(SOURCE.rglob("*.md"))
    index = ARTIFACT / "index.html"
    wire = ARTIFACT / "frame-index.html"
    if wire not in check_page(index):
        raise ValueError("Pages index does not link to the rendered wire reference")
    for source in pages:
        output = ARTIFACT / source.relative_to(SOURCE).with_suffix(".html")
        if output != index:
            check_page(output)

    samples = sorted(SOURCE.rglob("*.json"))
    for source in samples:
        payload = (ARTIFACT / source.relative_to(SOURCE)).read_bytes()
        if payload != source.read_bytes():
            raise ValueError(f"{source.relative_to(SOURCE)}: published JSON changed")
        json.loads(payload)
    print(f"Verified {len(pages)} HTML pages, internal links, and {len(samples)} JSON files")


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError) as error:
        raise SystemExit(f"Pages artifact: {error}") from None
