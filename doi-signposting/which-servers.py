
import requests,logging,time,os,json,re,sys
from urllib.request import Request, urlopen
from urllib.parse import quote, urlparse
from datetime import date
from dotenv import load_dotenv
import logging
import traceback
import asyncio
import databases
from fetch import process_record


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

async def main():

    await database.connect()

    has_support = []

    recs = await database.fetch_all("""SELECT 
                                    max(identifier) as id,
                                    split_part(identifier, '/', 1) AS domain, 
                                    COUNT(*) as cnt
                                FROM metadata.records
                                where identifier like '10.%/%'
                                GROUP BY split_part(identifier, '/', 1)
                                ORDER BY count(*) desc""")

    for r in recs:
        try:
            print('Process',r['id'],'for',r['domain'],'count:',r['cnt'])
            lnk = process_record(r['id'])
            if lnk:
                has_support.append(r['domain'])
                continue
        except Exception as e:
            print(e)
        
    await database.disconnect()

    print(",".join(has_support))

if __name__ == "__main__":
    asyncio.run(main())