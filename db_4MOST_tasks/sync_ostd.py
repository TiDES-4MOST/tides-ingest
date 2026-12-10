#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
sync_ostd.py

This script provides a Prefect flow ("tides-ostd-sync", deployment 'spo_4most-ostd-sync') to
synchronize OSTD target IDs (ostd_targ_id, ostd_u_obj_id) and ingestion dates (date_ingested) from
the 4MOST transients database (via the API) into the local database:

  S10 (tides_master)  with the S10 key, subsurvey tides-sn
  S16 (s16.targets)   with the S16 key, subsurveys T_TDE and T_TDEHOST (skipped if FOURMOST_S16_* is not set)

Each 4FS_WI key only sees its own survey's targets. Afterwards it checks that every linked S10/S16
pair ended up with the same ostd_u_obj_id (fourmost_links.check_linked_objects).
It only READS from 4MOST. Run it daily after OpSys's ingestion (ca. 15:00 German local time).

The 4FS_WI API sends ostd_u_obj_id (a 64-bit integer) as a string; every id is converted with
int() before it is written, and never passes through a float.
"""

import os
import sys
import sqlalchemy
import pandas as pd
from datetime import datetime, timezone
from dotenv import load_dotenv, find_dotenv
from prefect import flow, task
from prefect.cache_policies import NO_CACHE

# Add the root and tides_flows directories to sys.path so we can import submit_transients, tides_db
ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.append(ROOT_DIR)
sys.path.append(os.path.join(ROOT_DIR, 'tides_flows'))

import submit_transients as st
import tides_db
import fourmost_links
import fourmost_sync
from tides_db import TIDES_RUN_LOCK_KEY   # noqa: F401  (the same lock as the ingest flow)

# Re-read the last few days every time (the update is idempotent): a target adopted after an
# 'ambiguous' POST can get its pk_4most after the watermark has already moved past its date_ingested.
RESCAN_DAYS = 3
MAX_PAGES = 1000          # safety stop for the pagination loop (a 4MOST bug must not loop forever)

@task(cache_policy=NO_CACHE, log_prints=True)
def load_4most_credentials():
    """
    Loads the 4MOST settings via submit_transients.configure_from_env() (this sets st.URL_SCHEMA)
    and returns the per-survey keys. This flow only reads from 4MOST, so FOURMOST_MODE does not
    matter here.
    """
    load_dotenv(find_dotenv())
    st.configure_from_env()
    keys = st.survey_keys_from_env()
    for key in keys.values():
        print(key)                         # SurveyKey.__repr__ never shows the secret
    if not keys['s10'].has_credentials:
        print("Warning: no S10 4MOST credentials set in environment.")
    return keys

@task(cache_policy=NO_CACHE, log_prints=True)
def get_db_engine():
    """
    Connects to the local database and returns an SQLAlchemy engine.
    Ensures that the date_ingested column exists in tides_master.
    """
    load_dotenv(find_dotenv())

    if not all([os.getenv('TIDES_DB_USER'), os.getenv('TIDES_DB_DATABASE')]):
        raise ValueError("Missing database credentials (TIDES_DB_USER or TIDES_DB_DATABASE) in .env file.")

    # Same engine settings as the ingest flow (timeouts, keepalives, application_name)
    engine = tides_db.make_engine('tides-ostd-sync')
    # (The inline ALTER TABLE that used to be here is in the baseline schema / migrations now.)
    return engine

@task(cache_policy=NO_CACHE, log_prints=True)
def get_last_sync_timestamp(engine, outbox=fourmost_sync.S10, force_full_sync=False):
    """
    Queries the outbox table for the maximum date_ingested value, minus RESCAN_DAYS.
    If force_full_sync is True, returns None.
    """
    if force_full_sync:
        print("Force full sync enabled. Ignoring previous sync timestamps.")
        return None
        
    with engine.connect() as conn:
        result = conn.execute(sqlalchemy.text(
            f"SELECT MAX(date_ingested) - make_interval(days => :d) FROM {outbox.table};"),
            {'d': RESCAN_DAYS}).scalar()
        
    if result:
        print(f"Last synchronized target ingestion timestamp: {result}")
        return result
    else:
        print("No previously synchronized target ingestion timestamp found.")
        return None

@task(cache_policy=NO_CACHE, log_prints=True)
def fetch_newly_ingested_targets(last_timestamp, key=None, subsurvey='tides-sn'):
    """
    Queries the 4MOST API, with one survey's key, for that survey's targets that have been ingested.
    Filters to only fetch targets ingested since last_timestamp (if provided).
    """
    if last_timestamp is not None:
        # Convert timestamp to UTC and format without timezone offset to avoid URL parsing issues
        utc_time = last_timestamp.astimezone(timezone.utc)
        time_str = utc_time.strftime('%Y-%m-%dT%H:%M:%S.%f') + 'Z'
        flt = f"date_ingested__gt={time_str}"
    else:
        # Django filters on the 4MOST side may not support isnull=False on timezone-aware fields properly,
        # so we query since a default historical starting point.
        flt = "date_ingested__gt=2026-08-01" # This is some arbitrary date at the start of the survey
    # Survey 15 is shared with another programme: only ask for our own subsurvey.
    flt += f"&subsurvey={subsurvey}"

    print(f"Fetching targets from 4MOST transients list with filter: {flt}")
    response = st.get_list(flt=flt, limit=None, creds=key)
    
    if isinstance(response, str):
        print(f"Error returned from 4MOST API: {response}")
        return []
        
    targets = []
    if isinstance(response, list):
        if len(response) == 1 and isinstance(response[0], dict) and 'results' in response[0]:
            # Response is a paginated dictionary wrapped in a list
            results_dict = response[0]
            targets = results_dict.get('results', [])
            next_url = results_dict.get('next')
            
            pages = 1
            while next_url:
                pages += 1
                if pages > MAX_PAGES:
                    raise RuntimeError(f"More than {MAX_PAGES} pages from 4MOST: stopping (pagination loop?)")
                print(f"Fetching next page: {next_url}")
                username, password, token = st.credentials(key)
                session = st.get_session(username=username, password=password, token=token)
                r = session.get(next_url, timeout=15)
                page_data = st.check_request(request=r, caller="get_list_page()")
                if isinstance(page_data, list) and len(page_data) == 1 and isinstance(page_data[0], dict):
                    page_dict = page_data[0]
                    targets.extend(page_dict.get('results', []))
                    next_url = page_dict.get('next')
                else:
                    break
        else:
            targets = response
    elif isinstance(response, dict):
        if 'results' in response:
            targets = response['results']
        else:
            targets = [response]
            
    print(f"Retrieved {len(targets)} targets from 4MOST transients API.")
    return targets

def as_int(value):
    """4MOST ids arrive as int or (ostd_u_obj_id, 64-bit) as str: exact int, or None."""
    if value is None or value == '':
        return None
    return int(value)


@task(cache_policy=NO_CACHE, log_prints=True)
def update_local_tides_master(engine, targets, outbox=fourmost_sync.S10):
    """
    Updates the outbox table (tides_master or s16.targets) with ostd_targ_id, ostd_u_obj_id,
    and date_ingested for all matching pk_4most IDs.
    """
    if not targets:
        print(f"No {outbox.key} targets to synchronize.")
        return 0

    # no "updated = CURRENT_TIMESTAMP" on tides_master: this is bookkeeping, not a detection
    update_q = sqlalchemy.text(f"""
        UPDATE {outbox.table}
        SET ostd_targ_id = :ostd_targ_id,
            ostd_u_obj_id = :ostd_u_obj_id,
            date_ingested = :date_ingested
            {outbox.touch_sql}
        WHERE pk_4most = :pk_4most
    """)

    updated_count = 0
    with engine.connect() as conn, conn.begin():
        for t in targets:
            try:
                pk_4most = as_int(t.get('id'))
                ostd_targ_id = as_int(t.get('ostd_targ_id'))
                ostd_u_obj_id = as_int(t.get('ostd_u_obj_id'))
            except (TypeError, ValueError) as e:
                print(f"Warning: skipping target name='{t.get('name')}': id not an integer ({e})")
                continue
            date_ingested_str = t.get('date_ingested')

            # We must have both the local mapping key and the 4MOST OSTD identifier
            if pk_4most is None or ostd_targ_id is None:
                continue

            date_ingested = None
            if date_ingested_str:
                try:
                    date_ingested = datetime.fromisoformat(str(date_ingested_str).replace('Z', '+00:00'))
                except Exception as e:
                    print(f"Warning: Failed to parse date_ingested timestamp '{date_ingested_str}': {e}")

            res = conn.execute(update_q, {
                'pk_4most': pk_4most,
                'ostd_targ_id': ostd_targ_id,
                'ostd_u_obj_id': ostd_u_obj_id,
                'date_ingested': date_ingested
            })

            if res.rowcount > 0:
                updated_count += res.rowcount
                print(f"Synced {outbox.key} target name='{t.get('name')}' (pk_4most={pk_4most}) -> "
                      f"ostd_targ_id={ostd_targ_id}, ostd_u_obj_id={ostd_u_obj_id}")

    print(f"Successfully synchronized {updated_count} target(s) in {outbox.table}.")
    return updated_count

@flow(name="tides-ostd-sync", log_prints=True, timeout_seconds=1800)
def sync_ostd_flow(force_full_sync=False):
    """
    Main flow to synchronize target ingestion state from 4MOST, for S10 and then S16.
    """
    keys = load_4most_credentials()
    engine = get_db_engine()
    tides_db.wait_for_db(engine)
    updated_rows, failed = 0, []
    with engine.connect() as lock_conn:
        # Same run lock as the ingest flow, so the two never interleave. If an ingest run holds it,
        # skip quietly (the next daily run catches up); if the holder looks stuck, raise.
        if not tides_db.take_run_lock(lock_conn, 'tides-ostd-sync'):
            return 0
        try:
            for outbox in fourmost_sync.OUTBOXES:
                key = keys[outbox.key]
                if outbox is fourmost_sync.S16 and not key.has_credentials:
                    print("No S16 4MOST key (FOURMOST_S16_*): S16 OSTD ids not synced.")
                    continue
                try:
                    last_timestamp = get_last_sync_timestamp(engine, outbox, force_full_sync=force_full_sync)
                    targets = []
                    for subsurvey in outbox.subsurveys:
                        targets += fetch_newly_ingested_targets(last_timestamp, key, subsurvey)
                    updated_rows += update_local_tides_master(engine, targets, outbox)
                except Exception as e:
                    failed.append(outbox.key)
                    print(f"!!! OSTD sync for {outbox.key} FAILED: {e!r}")
            with engine.connect() as conn:
                fourmost_links.check_linked_objects(conn)
        finally:
            tides_db.release_run_lock(lock_conn)
    if failed:
        raise RuntimeError(f"OSTD sync failed for: {failed} (the others completed)")
    return updated_rows

if __name__ == "__main__":
    sync_ostd_flow()
