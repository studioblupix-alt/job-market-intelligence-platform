import csv
import os
import io
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

import boto3

s3 = boto3.client("s3")
BUCKET = os.environ["BUCKET_NAME"]
API = "https://data.cityofnewyork.us/resource/erm2-nwe9.csv"
PAGE_SIZE = 5000
MAX_PAGES = 40          # safety cap per pass: 400,000 rows
LOOKBACK_DAYS = 8       # 7 days + 1 day overlap, so one missed run does not lose changes
# Three simple queries are lighter on the API than one big OR query
DATE_COLUMNS = ["created_date", "closed_date", "resolution_action_updated_date"]


def http_get(url, retries=4):
    """GET with retries and backoff for temporary API problems (429, 5xx, timeouts)."""
    for attempt in range(retries + 1):
        try:
            with urllib.request.urlopen(url, timeout=120) as resp:
                return resp.read().decode("utf-8")
        except urllib.error.HTTPError as e:
            if e.code in (429, 500, 502, 503, 504) and attempt < retries:
                time.sleep(2 ** (attempt + 1))      # 2, 4, 8, 16 seconds
                continue
            raise
        except (urllib.error.URLError, TimeoutError):
            if attempt < retries:
                time.sleep(2 ** (attempt + 1))
                continue
            raise


def fetch_page(where, last_key):
    """Keyset paging: ask for the next rows after the last unique_key we saw (no OFFSET)."""
    cond = where if last_key is None else f"({where}) AND unique_key > '{last_key}'"
    params = {"$where": cond, "$order": "unique_key", "$limit": str(PAGE_SIZE)}
    text = http_get(API + "?" + urllib.parse.urlencode(params))
    return list(csv.reader(io.StringIO(text)))


def lambda_handler(event, context):
    now = datetime.now(timezone.utc)
    since = (now - timedelta(days=LOOKBACK_DAYS)).date()
    ts = f"'{since}T00:00:00'"

    out = io.StringIO()
    writer = csv.writer(out, lineterminator="\n")
    header = None
    key_idx = None
    seen = set()            # a request can match several passes; write it only once
    by_pass = {}

    for col in DATE_COLUMNS:                     # incremental: created, closed or updated since the watermark
        where = f"{col} >= {ts}"
        last_key = None
        written = 0
        for page in range(MAX_PAGES):
            rows = fetch_page(where, last_key)
            if len(rows) <= 1:                   # empty page = no more data
                break
            if header is None:
                header = rows[0]
                key_idx = header.index("unique_key")
                writer.writerow(header)
            elif rows[0] != header:
                raise Exception(f"Column layout changed between pages ({col})")
            data = rows[1:]
            new_last = data[-1][key_idx]
            if new_last == last_key:             # no progress: stop instead of looping forever
                raise Exception("Paging made no progress; check the API response")
            last_key = new_last
            for r in data:
                if r[key_idx] not in seen:
                    seen.add(r[key_idx])
                    writer.writerow(r)
                    written += 1
        else:
            raise Exception(f"Hit MAX_PAGES ({MAX_PAGES}) on {col}; data may be incomplete")
        by_pass[col] = written

    if header is None:
        raise Exception("API returned no data for the window")

    # Unique name per run, so a re-run never overwrites a different version
    key = f"nyc_311_requests_{now:%Y%m%dT%H%M%S}.csv"
    s3.put_object(Bucket=BUCKET, Key=key, Body=out.getvalue().encode("utf-8"),
                  ContentType="text/csv")
    return {"key": key, "rows": len(seen), "new_rows_by_pass": by_pass,
            "changed_since": str(since)}
