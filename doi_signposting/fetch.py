import requests,logging,time,os,json,re,sys
from urllib.request import Request, urlopen
from urllib.parse import quote, urlparse,urljoin
from psycopg2.extras import DictCursor
from datetime import date
from dotenv import load_dotenv
import logging
import traceback
import asyncio
import databases
from remotezip import RemoteZip
from html.parser import HTMLParser


# import tracemalloc
# tracemalloc.start()

# Load environment variables from .env file
load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)

logger = logging.getLogger(__name__)

host = os.environ.get("POSTGRES_HOST",'')
port = os.environ.get("POSTGRES_PORT",'')
dbname=os.environ.get("POSTGRES_DB",'')
user = quote(os.environ.get("POSTGRES_USER",''))
password = quote(os.environ.get("POSTGRES_PASSWORD",''))
DATABASE_URL = os.getenv('DATABASE_URL') or f"postgresql://{user}:{password}@{host}:{port}/{dbname}"
database = databases.Database(DATABASE_URL)


# below domains are identified by which-servers.py, they can also be inserted via env
sp_domains = "10.5281,10.1594,10.5683,10.17026,10.3929,10.18167,10.20372,10.48336,10.15159,10.7939,10.71781,10.17605,10.5821,10.48436,10.26216,10.7488,10.57903,10.20381,10.25675,10.18710,10.34810,10.23728,10.13016,10.33540,10.5075,10.57033,10.34616,10.11575,10.82570,10.15488,10.71782,10.34657,10.14279,10.18452,10.35662,10.26083,10.48323,10.14428,10.23673,10.58032,10.60493,10.48035,10.21223"
SIGNPOSTINGDOMAINS = os.getenv('SIGNPOSTINGDOMAINS',sp_domains).split(',')

# -----------------------------
# Helpers
# -----------------------------
async def get_records():
    return await database.fetch_all("""SELECT identifier FROM metadata.records 
                       WHERE identifier like '10.%'
                       AND identifier not in (
                         SELECT record_id FROM metadata.augment_status
                         WHERE process='doi-signposting'
                         AND date > NOW() - INTERVAL '30 DAYS')
                       LIMIT :limit""", values={"limit":int(os.getenv('SP_LIMIT','50'))})


# Parse comma-separated HTTP Link values, respecting quoted strings.
def parse_links(value):
    parts = []
    start = 0
    quoted = False
    escaped = False
    inside_uri = False

    for i, char in enumerate(value):
        if escaped:
            escaped = False
            continue

        if char == "\\" and quoted:
            escaped = True
        elif char == '"':
            quoted = not quoted
        elif not quoted:
            if char == "<":
                inside_uri = True
            elif char == ">":
                inside_uri = False
            elif char == "," and not inside_uri:
                parts.append(value[start:i].strip().rstrip("\\"))
                start = i + 1

    parts.append(value[start:].strip().rstrip("\\"))

    links = []

    for part in parts:
        match = re.match(r"\s*<([^>]*)>(.*)", part)
        if not match:
            continue

        href, params = match.groups()
        attributes = {}

        for param in re.finditer(
            r';\s*([\w!#$%&\'*+.^_`|~-]+)\s*=\s*'
            r'(?:"((?:\\.|[^"])*)"|([^;\s,]*))',
            params
        ):
            key = param.group(1).lower()
            val = param.group(2) if param.group(2) is not None else param.group(3)

            if val is not None:
                val = re.sub(r"\\(.)", r"\1", val)
                attributes[key] = val

        links.append((href, attributes))

    return links

# -----------------------------
# Main logic
# -----------------------------
def process_record(id):
    # this method extracts link references from a doi using signposting.org
    
    # logic to parse html and retrieve <link rel="linkset"> elements
    class LinkParser(HTMLParser):
        def __init__(self):
            super().__init__()
            self.in_head = False
            self.linkset = None

        def handle_starttag(self, tag, attrs):
            attrs = dict(attrs)

            if tag == "head":
                self.in_head = True
            elif tag == "body":
                self.in_head = False
            elif tag == "link" and self.in_head:
                if "linkset" in attrs.get("rel", "").lower().split():
                    self.linkset = (
                        attrs.get("href"),
                        attrs.get("type", "")
                    )

        def handle_endtag(self, tag):
            if tag == "head":
                self.in_head = False
    

    doi_url = f"https://doi.org/{id}"

    # Resolve DOI and find Link Set
    request = Request(doi_url, 
        method="HEAD",
        headers={"User-Agent": "SoilWise-Signposting-Client/1.0"})
    with urlopen(request, timeout=3) as response:
        landing_url = response.url
        link_header = response.headers.get("Link", "")

    linkset_url = None
    linkset_type = None
    for href, attrs in parse_links(link_header):
        if "linkset" in attrs.get("rel", "").lower().split():
            linkset_url = urljoin(landing_url, href)
            linkset_type = attrs.get("type", "")
            break

    # special osf.io case
    if id.split('/')[0] == '10.17605':
        linkset_url = f"https://osf.io/metadata/{id.split('/').pop()}/?format=linkset-json"
        linkset_type = "json"

    # If not found in the HTTP header, inspect HTML <head>.
    if not linkset_url:
        request = Request(doi_url, headers={"Accept": "text/html"})
        with urlopen(request, timeout=3) as response:
            content_type = response.headers.get("Content-Type", "").lower()
            html = response.read().decode(
                response.headers.get_content_charset() or "utf-8",
                errors="replace"
            )

        parser = LinkParser()
        parser.feed(html)

        if parser.linkset:
            href, linkset_type = parser.linkset
            linkset_url = urljoin(doi_url, parser.linkset)

    if not linkset_url:
        return []

    # Retrieve the Link Set.
    accept = (
        "application/linkset+json"
        if "json" in linkset_type
        else "application/linkset"
    )

    request = Request(
        linkset_url,
        headers={"Accept": accept}
    )

    with urlopen(request, timeout=3) as response:
        content_type = response.headers.get("Content-Type", "").lower()
        body = response.read().decode(
            response.headers.get_content_charset() or "utf-8",
            errors="replace"
        )

    # Parse JSON Link Set.
    if "json" in content_type or "json" in linkset_type:
        linkset = json.loads(body)

        return [
            link
            for context in linkset.get("linkset", [])
            for link in context.get("item", [])
        ]

    # Parse text-based application/linkset.
    return [
        {'href': href}
        for href, attrs in parse_links(body)
        if "item" in attrs.get("rel", "").lower().split()
    ]

def expand_zip(links):
    # method to extract individual files from a zip archive    
    for l in links:
        if l.get('href','').startswith('http'):
            parsed = urlparse(l['href'])
            _, ext = os.path.splitext(parsed.path)
            if ext.lower() == ".zip":
                try:
                    with RemoteZip(l['href']) as zip:
                        l['description'] = [{
                            "name": f.filename,
                            "size": f.file_size
                            } for f in zip.infolist() if hasattr(f,'file_size') and f.file_size > 0]
                        l['type'] = "application/zip"
                except Exception as e:
                    print('Can not parse',l['href'],str(e))

    return links

async def main():

    await database.connect()
    records = await get_records()

    if records:
        for record in records:
            try:
                # only domains which are known to have signposting (run which_servers.py to identify them)
                if record["identifier"].split('/')[0] in SIGNPOSTINGDOMAINS:
                    print(f"Processing record {record["identifier"]}")
                    lnks = process_record(record["identifier"])
                    lnks = expand_zip(lnks)
                    lnks = {('url' if k == 'href' else k): v for k, v in my_dict.items()} # distribution expects l['url']
                    if lnks:
                        await database.fetch_one("""INSERT INTO metadata.augment_status(
                            record_id, status, process, date)
                            VALUES (:id, :status, :process, NOW())""", values={
                                "id": record["identifier"],
                                "status": 'True',
                                "process": 'doi-signposting'})
                        await database.fetch_one("""INSERT INTO metadata.augments(
                            record_id, property, value, process, date)
                            VALUES (:id, :prop, :links, :process, NOW())""", values={
                                "id": record["identifier"], 
                                "prop": 'distribution', 
                                "links": json.dumps(lnks), 
                                "process": 'doi-signposting'}) 
                    else:
                        raise Exception('No links in record')    
            except Exception as e:
                await database.fetch_one("""INSERT INTO metadata.augment_status(
                    record_id, status, process, date, details)
                    VALUES (:id, :status, :proces, NOW(), :trace)""", values={
                        "id": record["identifier"], 
                        "status": 'False', 
                        "proces": 'doi-signposting', 
                        "trace": str(e)})

    await database.disconnect()

if __name__ == "__main__":
    asyncio.run(main())