import pandas as pd
import yfinance as yf
from supabase import create_client
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo
import argparse
import os
from dotenv import load_dotenv
import json

from idx_fetch import idx_get

load_dotenv()

import logging
from importlib import reload
logging.basicConfig(level=logging.ERROR)

def initiate_logging(LOG_FILENAME):
    reload(logging)

    formatLOG = '%(asctime)s - %(levelname)s: %(message)s'
    logging.basicConfig(filename=LOG_FILENAME,level=logging.INFO, format=formatLOG)
    logging.info('Program started')

LOG_FILENAME = 'scrapper.log'
initiate_logging(LOG_FILENAME)

load_dotenv()

parser = argparse.ArgumentParser()
parser.add_argument("--dry-run", action="store_true", help="build the rows and print them; skip the Supabase upsert")
parser.add_argument("--payload-json", help="read the GetIndexSummary payload from this file instead of calling IDX (local testing)")
parser.add_argument("--backfill-from", type=date.fromisoformat, metavar="YYYY-MM-DD",
                    help="one-off: load the US indices (market 'us' in index_name.csv) from this date; skips IDX, KLSE and FTSE")
parser.add_argument("--out-csv", help="also write the rows that would be upserted to this CSV")
args = parser.parse_args()

index_df = pd.read_csv("index_name.csv")

# Fetch KLSE, FTSE from yf (IDX levels come from GetIndexSummary below).
# STI is deliberately absent: it is SGX-owned and loaded by
# sectors_sg_my_data_updater/sgx_scrape/sgx_index_daily.py, so writing it here too
# just races that series on the (date, index_code) key.
indices = ["^KLSE","WIIDN.FGI"]#["^JKLQ45","IDX30.JK","IDXHIDIV20.JK",'IDXBUMN20.JK',"IDXV30.JK","IDXG30.JK",'IDXQ30.JK','IDXESGL.JK',"SRI-KEHATI.JK","SMINFRA18.JK",'JII70.JK',"KOMPAS100.JK","^JKSE","ECONOMIC30.JK","IDXVESTA28.JK"]

# US indices (^GSPC, ^NDX) are every `us` row of index_name.csv. They are not
# fetched with period="1d": at 11:00 UTC the newest bar is the previous New York
# session, and a run that fails, is skipped or lands on an IDX-only holiday would lose
# that day for good. Re-pull a short window instead; the upsert on (date, index_code)
# makes the overlap idempotent.
US = ZoneInfo("America/New_York")
US_LOOKBACK_DAYS = 10
us_indices = index_df.loc[index_df["market"] == "us", "index_code_yf"].tolist()

def yf_rows(ticker: str, **history) -> pd.DataFrame:
    """One row per completed session: yfinance stamps daily bars with the exchange's
    local trading date, and exchange holidays simply have no bar. Drop NaN closes and
    anything dated today in New York (a session that has not closed yet)."""
    data = yf.download(ticker, auto_adjust=False, progress=False, **history).reset_index()[["Date","Close"]]
    data.columns = ["date",'price']
    data["date"] = pd.to_datetime(data["date"]).dt.tz_localize(None).dt.normalize()
    data = data.dropna(subset=["price"])
    if ticker in us_indices:
        data = data[data["date"].dt.date < datetime.now(US).date()]
    data['index_code_yf'] = ticker
    return data

if args.backfill_from:
    yf_jobs = [(i, {"start": args.backfill_from.isoformat()}) for i in us_indices]
else:
    us_start = (datetime.now(US).date() - timedelta(days=US_LOOKBACK_DAYS)).isoformat()
    yf_jobs = [(i, {"period": "1d"}) for i in indices] + [(i, {"start": us_start}) for i in us_indices]

scrape_daily = pd.concat([yf_rows(i, **history) for i, history in yf_jobs])

scrape_daily["price"] = round(scrape_daily["price"],2)

# index_name.csv is the registry for both halves of the batch (yf tickers + IDX codes),
# so a missing column or an unregistered ticker must fail loud instead of silently
# dropping an index or writing rows with no market.
missing_columns = {"index_code", "index_name", "index_code_yf", "market"} - set(index_df.columns)
if missing_columns:
    raise SystemExit(f"index_name.csv is missing column(s) {sorted(missing_columns)}")
unregistered = set(indices) - set(index_df["index_code_yf"])
if unregistered:
    raise SystemExit(f"index_name.csv has no row for yf ticker(s) {sorted(unregistered)}")

scrape_daily = scrape_daily.merge(index_df, on="index_code_yf").drop('index_code_yf',axis=1)

scrape_daily["date"] = scrape_daily["date"].astype('str')

# Fetch Indonesian index from idx
# IDX publishes WIB dates, so ask for "today in Jakarta" instead of reusing a
# yfinance row date: a stale ^KLSE (Malaysian holiday while IDX trades) used to pin the
# request to the previous day and silently skip that day's IDX close. The walk-back in
# latest_index_summary already covers a pre-publication or holiday run.
WIB = timezone(timedelta(hours=7))
requested_date = datetime.now(WIB).strftime("%Y%m%d")

proxy = os.environ.get("proxy")
PROXIES = {"http": proxy, "https": proxy} if proxy else None
LOOKBACK_DAYS = 7

def fetch_index_summary(day: str) -> list[dict]:
    if args.payload_json:
        with open(args.payload_json) as handle:
            return json.load(handle).get("data") or []
    url = f"https://www.idx.co.id/primary/TradingSummary/GetIndexSummary?date={day}&length=9999&start=0"
    return json.loads(idx_get(url, proxies=PROXIES)).get("data") or []

def latest_index_summary(day: str, lookback: int = LOOKBACK_DAYS) -> tuple[str, list[dict]]:
    """IDX only publishes a day's summary after the close, so a run that lands before
    publication (or on a holiday) gets an empty `data` list. Walk back to the newest day
    that does have one instead of crashing on an empty DataFrame."""
    requested = datetime.strptime(day, "%Y%m%d")
    for back in range(lookback + 1):
        candidate = (requested - timedelta(days=back)).strftime("%Y%m%d")
        rows = fetch_index_summary(candidate)
        if rows:
            if back:
                message = f"IDX has no index summary for {day}; falling back to {candidate} ({len(rows)} rows)"
                print(message)
                logging.warning(message)
            return candidate, rows
        if args.payload_json:
            break
    return day, []

if not args.backfill_from:
    index_day, index_rows = latest_index_summary(requested_date)
    if not index_rows:
        message = f"IDX has no index summary for {requested_date} or the {LOOKBACK_DAYS} days before it; nothing to write"
        print(message)
        logging.warning(message)
        raise SystemExit(0)

    df = pd.DataFrame(index_rows)

    df = df[(df['IndexCode'].isin(index_df['index_code']))|(df['IndexCode'] == "COMPOSITE")].reset_index()

    df = df[['IndexCode', 'Date','Close']]

    df.columns = ["index_code", 'date',"price"]

    df["index_code"] = df["index_code"].apply(lambda x: "IHSG" if x == "COMPOSITE" else x)

    df['date'] = pd.to_datetime(df['date'])

    df = df.merge(index_df[["index_code", 'index_name', 'market']], on="index_code")

    scrape_daily = pd.concat([scrape_daily,df])

# `market` comes from index_name.csv (the yf tickers and the IDX summary merge both
# carry it). Refuse to write a row without one: an unlabelled row is what let SGX and
# KLSE levels masquerade as IDX ones on /v2/index-daily/.
# Keep this in step with the index_daily_data_market_check constraint in the database:
# a market the constraint does not allow makes Postgres reject the whole upsert.
MARKETS = {"idx", "sgx", "klse", "us"}
unlabelled = scrape_daily[~scrape_daily["market"].isin(MARKETS)]
if not unlabelled.empty:
    raise SystemExit(
        f"index_name.csv is missing a valid market for {sorted(unlabelled['index_code'].unique())}; "
        f"expected one of {sorted(MARKETS)}"
    )

scrape_daily['date'] = pd.to_datetime(scrape_daily['date'])

scrape_daily["date"] = scrape_daily["date"].astype('str')

# Push to database. upsert, not insert: re-running a date already loaded must update
# instead of conflicting on every row (the old per-row insert swallowed the error).
# A duplicate (index_code, date) pair would make Postgres reject the whole batch
# (ON CONFLICT cannot affect a row twice).
scrape_daily = scrape_daily.drop_duplicates(subset=['index_code', 'date'])
records = scrape_daily.to_dict(orient='records')
if args.out_csv:
    scrape_daily.sort_values(["index_code", "date"]).to_csv(args.out_csv, index=False)
if args.dry_run:
    dates = scrape_daily["date"].str[:10]
    print(f"[dry-run] would upsert {len(records)} rows for {dates.min()}..{dates.max()}: "
          f"{sorted(scrape_daily['index_code'].unique())}")
else:
    # Configure supabase client
    supabase = create_client(os.environ.get("SUPABASE_URL"), os.environ.get("SUPABASE_KEY"))
    # Chunked so the one-off backfill (a few thousand rows) stays within request limits;
    # the daily batch is a single chunk.
    CHUNK = 1000
    for start in range(0, len(records), CHUNK):
        chunk = records[start:start + CHUNK]
        try:
            supabase.table("index_daily_data").upsert(chunk).execute()
        except Exception as error:
            logging.error(f"Failed to upsert {len(chunk)} rows: {error}")
            raise

# Completeness check, after the upsert so the rows that did load stay. Without it a code
# absent from the IDX payload (dropped by the isin filter) or a stale yfinance bar leaves a
# hole while the run exits 0. IDX-published codes must have a row on the IDX trading day.
# yfinance codes (KLSE, FTSE, US) follow their own calendars, so they only have to be
# fresh: latest bar within YF_MAX_AGE_DAYS of today in Jakarta.
YF_MAX_AGE_DAYS = 4
if not args.backfill_from:
    trading_day = datetime.strptime(index_day, "%Y%m%d").date()
    today = datetime.strptime(requested_date, "%Y%m%d").date()
    yf_codes = set(index_df.loc[index_df["index_code_yf"].isin(indices + us_indices), "index_code"])
    latest = {code: date.fromisoformat(day[:10]) for code, day in scrape_daily.groupby("index_code")["date"].max().items()}
    missing = sorted(code for code in set(index_df["index_code"]) - yf_codes if latest.get(code) != trading_day)
    stale = sorted(code for code in yf_codes if code not in latest or (today - latest[code]).days > YF_MAX_AGE_DAYS)
    if missing or stale:
        message = (f"index_daily_data incomplete: no row for IDX trading day {trading_day}: {missing}; "
                   f"latest bar older than {YF_MAX_AGE_DAYS} days: {stale}")
        print(message)
        logging.error(message)
        raise SystemExit(1)
