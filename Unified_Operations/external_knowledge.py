import re
import sys
from datetime import datetime, timezone
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import urlparse
import requests
HERE = Path(__file__).parent
SOURCES_FILE = HERE / "approved_sources.txt"
OUT_DIR = HERE / "knowledge" / "external"
ALLOWED_DOMAINS = ("docs.ansible.com", "docs.redhat.com", "help.splunk.com", "docs.appdynamics.com",
                  "knowledge.broadcom.com", "techdocs.broadcom.com", "docs.vmware.com", "docs.servicenow.com",
                  "www.servicenow.com", "kafka.apache.org", "www.mongodb.com", "docs.splunk.com")
MAX_CHARS = 60000          # per page, so one huge page cannot flood the knowledge base

class _TextExtractor(HTMLParser):
   """Keeps headings, paragraphs, list items, table cells and code blocks; skips menus, scripts and footers."""
   SKIP = {"script", "style", "nav", "header", "footer", "aside", "noscript", "svg", "form", "button"}
   BLOCK = {"p", "li", "pre", "td", "th", "dd", "dt", "blockquote", "div", "section", "article", "br"}
   def __init__(self):
       super().__init__()
       self.out, self.skip, self.heading = [], 0, None
   def handle_starttag(self, tag, attrs):
       if tag in self.SKIP:
           self.skip += 1
       elif tag in ("h1", "h2", "h3", "h4"):
           self.heading = tag
           self.out.append("\n\n" + "#" * int(tag[1]) + " ")
       elif tag in self.BLOCK:
           self.out.append("\n")
   def handle_endtag(self, tag):
       if tag in self.SKIP and self.skip:
           self.skip -= 1
       elif tag == self.heading:
           self.heading = None
           self.out.append("\n")
   def handle_data(self, data):
       if not self.skip and data.strip():
           self.out.append(" ".join(data.split()) + " ")

def html_to_markdown(html):
   p = _TextExtractor()
   p.feed(html)
   text = "".join(p.out)
   text = re.sub(r"[ \t]+\n", "\n", text)
   text = re.sub(r"\n{3,}", "\n\n", text).strip()
   return text[:MAX_CHARS]

def read_sources():
   if not SOURCES_FILE.exists():
       return []
   urls = []
   for line in SOURCES_FILE.read_text(encoding="utf-8").splitlines():
       line = line.strip()
       if line.startswith("http"):            # lines starting with # are comments
           urls.append(line.split()[0])
   return urls

def file_name(url):
   u = urlparse(url)
   slug = re.sub(r"[^a-zA-Z0-9]+", "_", (u.netloc + u.path).strip("/"))[-90:].strip("_")
   return f"{slug or 'page'}.md"

def fetch(url):
   host = urlparse(url).netloc.lower()
   if not any(host == d or host.endswith("." + d) for d in ALLOWED_DOMAINS):
       return None, f"skipped - domain {host} is not in the allow-list"
   try:
       r = requests.get(url, timeout=40, headers={"User-Agent": "IO-ServiceHealth-POC/1.0 (documentation fetch)"})
       r.raise_for_status()
   except requests.RequestException as e:
       return None, f"failed - {type(e).__name__}: {str(e)[:120]}"
   text = html_to_markdown(r.text) if "html" in r.headers.get("Content-Type", "html") else r.text[:MAX_CHARS]
   if len(text) < 200:
       return None, "failed - page has almost no readable text (it may need JavaScript)"
   return text, "ok"

def main():
   OUT_DIR.mkdir(parents=True, exist_ok=True)
   if "--list" in sys.argv:
       for f in sorted(OUT_DIR.glob("*.md")):
           print(f"{f.name}  ({f.stat().st_size // 1024} KB)")
       return
   urls = read_sources()
   if not urls:
       print(f"[EXT]    no URLs in {SOURCES_FILE}")
       return
   now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
   for url in urls:
       text, status = fetch(url)
       if text:
           out = OUT_DIR / file_name(url)
           out.write_text(f"Source: {url}\nFetched: {now}\n\n{text}\n", encoding="utf-8")
           print(f"[EXT]    ok      {url}\n         -> {out.name} ({len(text) // 1000} k chars)")
       else:
           print(f"[EXT]    {status}  {url}")
   print("[EXT]    done - restart the dashboard (or run: python -c \"import rag; print(rag.build())\") "
         "to add the documents to the RAG index")

if __name__ == "__main__":
   main()