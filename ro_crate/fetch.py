import requests,logging,time,os,json,re,sys
from urllib.request import Request, urlopen
from urllib.parse import quote, urlparse
from psycopg2.extras import DictCursor
from datetime import date
from dotenv import load_dotenv
import logging
import traceback
import asyncio
import databases
from remotezip import RemoteZip

import tracemalloc
tracemalloc.start()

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

# -----------------------------
# Helpers
# -----------------------------
async def get_records():
    # fetch those records which have a ro-crate metadata file
    # todo: also include the files extracted using augmentation
    # todo: besides ro-crate also allow the OBS-tab metadata files
    return await database.fetch_all("""SELECT *
                    FROM (
                        SELECT url, record_id as identifier 
                        FROM metadata.distributions 
                        WHERE url like '%ro-crate-metadata.json'
                    UNION
                        SELECT
                            t.record_id as identifier,
                            f->>'url' AS url
                        FROM metadata.augments t
                        CROSS JOIN LATERAL json_array_elements(value::json) AS f
                        WHERE process='doi-signposting'
                        AND value like '%ro-crate-metadata.json%'
                    )
                    WHERE identifier not in (
                         SELECT record_id FROM metadata.augment_status
                         WHERE process='ro-crate'
                         AND date > NOW() - INTERVAL '30 DAYS')
                    LIMIT :limit""", values={"limit":int(os.getenv('SP_LIMIT','50'))})



# -----------------------------
# Main logic
# -----------------------------
def process_rocrate(url, id):
    # extract ro-crate metadata and ingest
    print(f"Processing ro-crate {url} for record {id}")

    # Resolve crate
    request = Request(url, 
        method="GET",
        headers={"User-Agent": "SoilWise-RO-Crate-Client/1.0"})
    with urlopen(request, timeout=3) as response:
        crate = json.load(response)

    if not crate:
        raise RuntimeError(f"RO-Crate '{url}' not found for {id}")

    # process crate (extract files, attributes, ...?)

    return crate

async def main():

    await database.connect()
    records = await get_records()

    if records:
        for record in records:
            try:
                crate = process_rocrate(record['url'],record["identifier"])
                if crate:
                    await database.fetch_one("""INSERT INTO metadata.augment_status(
                        record_id, status, process, date)
                        VALUES (:id, :status, :process, NOW())""", values={
                            "id": record["identifier"],
                            "status": 'True',
                            "process": 'ro-crate'})
                    await database.fetch_one("""INSERT INTO metadata.augments(
                        record_id, property, value, process, date)
                        VALUES (:id, :prop, :links, :process, NOW())""", values={
                            "id": record["identifier"], 
                            "prop": 'distribution', 
                            "links": json.dumps(crate), 
                            "process": 'ro-crate'}) 
                else:
                    raise Exception('No links in record')    
            except Exception as e:
                await database.fetch_one("""INSERT INTO metadata.augment_status(
                    record_id, status, process, date, details)
                    VALUES (:id, :status, :proces, NOW(), :trace)""", values={
                        "id": record["identifier"], 
                        "status": 'False', 
                        "proces": 'ro-crate', 
                        "trace": f"crate: {record['url']}, error: {str(e)}"})

    await database.disconnect()

if __name__ == "__main__":
    asyncio.run(main())