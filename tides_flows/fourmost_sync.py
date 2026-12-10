"""
fourmost_sync.py

Pushes two "outboxes" to the 4MOST transients API, each with its own 4FS_WI key:

  S10 (TiDES)  tides_master   survey 15, subsurvey tides-sn              key FOURMOST_*
  S16          s16.targets    survey 46, subsurvey T_TDE or T_TDEHOST    key FOURMOST_S16_*
                                         (S16's choice, from its upload)

S10 is always handled first in a run, then S16. Each 4FS_WI key only sees its own survey's targets,
so every request for a row goes through that survey's own FourmostClient. When both surveys have
the same object, the later submission carries linked_targ_id (see fourmost_links.py).

In each outbox:

  sync_pending = TRUE   4MOST still has to hear about this row (new target, or is_active changed)
  pk_4most              the 4MOST id, once 4MOST has confirmed it created the target
  linked_targ_id        what we sent as linked_targ_id (the other survey's pk_4most), or NULL
  mag_4most             (S10 only) the magnitude 4MOST has, for the 18/17/16/15 milestone updates

Rules:
  1. sync_pending is only cleared when 4MOST CLEARLY confirmed the change: HTTP 2xx, a JSON body,
     and (for PATCH) the body shows the value we asked for. An error body is never a success:
     a 2xx with {"err": ...} is 'rejected' (4MOST's message goes into sync_last_error).
  2. A row is marked sync_state='ambiguous' (and committed) BEFORE its POST is sent, and only
     un-marked when 4MOST's answer is clear. So a POST whose outcome we cannot know (timeout,
     connection reset, 5xx, an HTML page with 200, or this process dying mid-request) stays
     'ambiguous' and is looked up by name (+ subsurvey for S10) + position BEFORE it is ever POSTed again.
     That is what stops duplicates (4MOST does not require transient names to be unique).
  3. If a batch POST is rejected (4xx), the items are retried one by one, so one bad row
     cannot block the other 49 forever.
  4. After 3 consecutive network/server failures we stop talking to 4MOST with that key for this
     run, and the flow marks the run Failed (sync_pending_to_4most returns fourmost_down=True).
     One key failing (e.g. an expired S16 token) does not stop the other survey.
  5. A client refuses, before sending, any payload whose uploadedfor_survey_id is not its own
     survey: a row can never be sent with the other survey's key.

sync_state (NULL = normal):
  ambiguous        POST outcome unknown -> looked up by name before any re-POST (automatic)
  waiting_link     the other survey's row for this object is about to get a 4MOST id: we wait
                   (normally one run) so this one can be sent linked to it (automatic)
  failed           4MOST rejected this row (4xx), or answered something unexpected. Needs a human:
                   read sync_last_error, fix, then  UPDATE <table> SET sync_state = NULL ...
  conflict         the name lookup found several 4MOST targets, or one at a different position.
                   Needs a human (look in 4MOST; never auto-deleted).
  not_submittable  the payload builder refused it (e.g. dec > +40). Re-checked every run.
"""

import dataclasses
import math
from urllib.parse import quote

import pandas as pd
import requests
from prefect import task
from prefect.cache_policies import NO_CACHE
from sqlalchemy import text

import fourmost_links
import fourmost_payload as fp
import provenance
import submit_transients as st

BATCH_SIZE = 50
TIMEOUT_SECONDS = 60
MILESTONE_REJECT_BACKOFF_DAYS = 7       # don't repeat a rejected mag PATCH every hour on a shared API
REJECTED_CODES = {400, 404, 409, 422}   # 4MOST looked at THIS item and said no
MATCH_RADIUS_ARCSEC = fourmost_links.MATCH_RADIUS_ARCSEC


def fourmost_error(body):
    """
    4MOST's message when a 2xx JSON body is really an error, else None. 4FS_WI sometimes answers a
    refused POST with HTTP 200 and {"err": "..."} (e.g. tides_4most_log 370, 2026-12-10: a blank
    classification). Assumed: nothing is created then (4FS_WI validates the whole request first), so
    a rejected batch is re-sent item by item. If 4MOST ever creates some items AND answers "err",
    that would duplicate them: check with 4MOST if this changes.
    """
    if isinstance(body, dict) and body.get('err') not in (None, ''):
        return str(body['err'])
    return None


def failure_detail(response, error):
    """What to record when there is no JSON body to show: the exception, or HTTP status + start of the text."""
    if error is not None:
        return repr(error)
    text_start = ' '.join((response.text or '').split())[:300]
    return f"HTTP {response.status_code}: {text_start or '(empty body)'}"


# ---------------------------------------------------------------- the two outboxes

@dataclasses.dataclass(frozen=True)
class Outbox:
    """
    One survey's table of targets for 4MOST. table and id_col are fixed constants (S10, S16 below)
    and are the only identifiers ever formatted into SQL.
    """
    key: str                 # 's10' | 's16': also the name of its st.SurveyKey
    order: int               # run order: S10 first
    table: str
    id_col: str
    subsurveys: tuple        # the 4MOST subsurveys this outbox's rows are sent with
    log_column: str          # the tides_4most_log column for this table's ids
    synced_extra_sql: str    # extra SET items in mark_synced
    touch_sql: str           # extra SET items on every state change

    def build_payload(self, row, survey_id, linked_targ_id=None):
        if self.key == 's10':
            return fp.build_transient_payload(row, survey_id, linked_targ_id)
        return fp.build_s16_payload(row, survey_id, linked_targ_id)

    def log_events(self, conn, rows, event_type, **fixed):
        if self.key == 's10':
            provenance.log_events(conn, rows, event_type, **fixed)
        else:
            provenance.log_s16_events(conn, rows, event_type, **fixed)


S10 = Outbox('s10', 1, 'tides_master', 'tides_id', ('tides-sn',), 'tides_ids',
             synced_extra_sql=", mag_4most = COALESCE(CAST(:mag AS DOUBLE PRECISION), mag_4most)",
             touch_sql="")
S16 = Outbox('s16', 2, 's16.targets', 's16_target_id', fp.S16_SUBSURVEYS, 's16_target_ids',
             synced_extra_sql=(", submitted_at = COALESCE(submitted_at, "
                               "CASE WHEN CAST(:pk AS BIGINT) IS NOT NULL THEN now() END)"),
             touch_sql=", updated_at = now()")
OUTBOXES = (S10, S16)


def other_outbox(outbox):
    return S16 if outbox is S10 else S10


def read_rows(conn, outbox, where, params=None):
    """
    Rows of an outbox as dicts. The 4MOST id columns are read as text and converted to int here,
    so 64-bit ids never pass through pandas' float64 (which rounds above 2**53).
    """
    result = conn.execute(text(f"""
        SELECT *, pk_4most::text AS pk_4most_txt, linked_targ_id::text AS linked_txt,
               ostd_targ_id::text AS ostd_targ_txt, ostd_u_obj_id::text AS ostd_u_obj_txt
        FROM {outbox.table} WHERE {where} ORDER BY {outbox.id_col}"""), params or {})
    rows = []
    for m in result.mappings():
        r = dict(m)
        for col, txt in (('pk_4most', 'pk_4most_txt'), ('linked_targ_id', 'linked_txt'),
                         ('ostd_targ_id', 'ostd_targ_txt'), ('ostd_u_obj_id', 'ostd_u_obj_txt')):
            value = r.pop(txt)
            r[col] = None if value is None else int(value)
        r['row_id'] = int(r[outbox.id_col])
        rows.append(r)
    conn.commit()
    return rows


# ---------------------------------------------------------------- talking to 4MOST

class FourmostClient:
    """
    Sends one survey's requests with that survey's own 4FS_WI key, logs every one to
    tides_4most_log, and stops after repeated failures.
    """

    def __init__(self, conn, mode, survey_key=None, outbox=S10, max_consecutive_failures=3):
        self.conn = conn
        self.mode = mode                       # 'dry_run' or 'live'
        self.key = survey_key if survey_key is not None else st.survey_keys_from_env()[outbox.key]
        self.outbox = outbox
        self.failures = 0
        self.max_failures = max_consecutive_failures

    @property
    def is_down(self):
        return self.failures >= self.max_failures

    def _log(self, ids, method, url, payload, status_code, outcome, response_text):
        provenance.log_4most(self.conn, ids, method, url, payload, status_code, outcome, response_text,
                             survey_id=self.key.survey_id, id_column=self.outbox.log_column)

    def call(self, method, ids, payload=None, pk=None, flt=None):
        """
        Returns (outcome, body). outcome is one of:
          'ok'        2xx with a JSON body (callers still check the body makes sense); DELETE: any 2xx
          'rejected'  4MOST refused this item (400/404/409/422, or 2xx with {"err": ...}) - retrying
                      the same thing won't help; also a POST we refused to send because it is for
                      another survey
          'ambiguous' POST only: it may or may not have been created
          'retry'     nothing changed on 4MOST (or PATCH/GET/DELETE, which are safe to repeat): try next run
          'dry_run'   nothing was sent
        body is the JSON body. When the call did not succeed it is something worth storing in
        sync_last_error instead: 4MOST's "err" message, or (no JSON body) the HTTP status and the
        start of the response text, or the exception.
        """
        url = st.URL_SCHEMA if pk is None else f"{st.URL_SCHEMA.rstrip('/')}/{pk}/"
        if flt:
            url = f"{st.URL_SCHEMA.rstrip('/')}/?{flt}"
        if method == 'POST':
            items = payload if isinstance(payload, list) else [payload]
            wrong = [i.get('uploadedfor_survey_id') for i in items if i.get('uploadedfor_survey_id') != self.key.survey_id]
            if wrong:
                msg = (f"refused before sending: payload for survey {wrong[0]} on the {self.key.name} key "
                       f"(survey {self.key.survey_id})")
                self._log(ids, method, url, payload, None, 'rejected', msg)
                print(f"4MOST POST for {self.outbox.id_col}(s) {list(ids)[:5]}: {msg}")
                return 'rejected', msg
        if self.mode == 'dry_run' and method != 'GET':
            self._log(ids, method, url, payload, None, 'dry_run', None)
            return 'dry_run', None

        response, error = None, None
        common = dict(printout=False, timeout=TIMEOUT_SECONDS, return_mode='response', creds=self.key)
        try:
            if method == 'POST':
                response = st.create_transient(data=payload, **common)
            elif method == 'PATCH':
                response = st.update_transient(pk=pk, data=payload, **common)
            elif method == 'DELETE':
                response = st.delete_transient(pk=pk, **common)
            else:
                response = st.get_list(pk=None if flt else pk, flt=flt, timeout=TIMEOUT_SECONDS,
                                       return_mode='response', creds=self.key)
        except requests.exceptions.InvalidJSONError as e:
            error = e                          # payload could not be encoded: never left this machine
        except requests.exceptions.RequestException as e:
            error = e                          # timeout / connection problem

        body = None
        if response is not None:
            try:
                body = response.json()
            except ValueError:
                body = None                    # e.g. an HTML "Internal error" page, or a 204

        err = fourmost_error(body)
        if isinstance(error, requests.exceptions.InvalidJSONError):
            outcome = 'rejected'
        elif error is not None:
            outcome = 'ambiguous' if method == 'POST' else 'retry'
        elif 200 <= response.status_code < 300 and err is not None:
            outcome = 'rejected'               # 4MOST's own error, sent with a 2xx status
        elif 200 <= response.status_code < 300 and (body is not None or method == 'DELETE'):
            outcome = 'ok'
        elif response.status_code in REJECTED_CODES:
            outcome = 'rejected'
        elif method == 'POST' and response.status_code not in (401, 403, 429):
            outcome = 'ambiguous'              # 5xx, or 2xx with a non-JSON body
        else:
            outcome = 'retry'

        self.failures = self.failures + 1 if outcome in ('ambiguous', 'retry') else 0
        self._log(ids, method, url, payload, None if response is None else response.status_code, outcome,
                  repr(error) if error is not None else response.text)
        if outcome != 'ok':
            status = 'no response' if response is None else response.status_code
            print(f"4MOST {method} ({self.key.name}) for {self.outbox.id_col}(s) {list(ids)[:5]}: "
                  f"{outcome} ({status}) {error or response.text[:200]}")
            if err is not None:
                body = f"4MOST error: {err}"
            elif body is None:
                body = failure_detail(response, error)
        return outcome, body


# ---------------------------------------------------------------- row state updates

def mark_synced(conn, outbox, row_id, pk=None, mag=None, linked=None):
    conn.execute(text(f"""
        UPDATE {outbox.table}
        SET sync_pending = FALSE, sync_state = NULL, sync_last_error = NULL, sync_attempts = 0,
            pk_4most = COALESCE(CAST(:pk AS BIGINT), pk_4most),
            linked_targ_id = COALESCE(CAST(:linked AS BIGINT), linked_targ_id)
            {outbox.synced_extra_sql} {outbox.touch_sql}
        WHERE {outbox.id_col} = :id"""), {'id': int(row_id), 'pk': pk, 'mag': mag, 'linked': linked})


def mark_problem(conn, outbox, row_id, state, error):
    """state=None keeps the current sync_state (used for 'try again next run')."""
    conn.execute(text(f"""
        UPDATE {outbox.table}
        SET sync_state = COALESCE(:state, sync_state), sync_attempts = sync_attempts + 1,
            sync_last_error = left(:err, 1000) {outbox.touch_sql}
        WHERE {outbox.id_col} = :id"""), {'id': int(row_id), 'state': state, 'err': str(error)})


def handle_post_result(conn, outbox, rows, outcome, body):
    """Apply one POST outcome to the rows that were in it. Returns the rows that were created."""
    created = []
    if outcome == 'ok':
        items = body if isinstance(body, list) else [body]
        by_name = {str(i.get('name')): i for i in items if isinstance(i, dict) and i.get('id') is not None}
        for row in rows:
            item = by_name.get(str(row['name']))
            if item is None:
                mark_problem(conn, outbox, row['row_id'], 'ambiguous', '2xx response did not list this name')
                continue
            pk = int(item['id'])
            linked = row['payload'].get('linked_targ_id')
            mark_synced(conn, outbox, row['row_id'], pk=pk, mag=row['payload'].get('mag'), linked=linked)
            details = {'pk_4most': pk}
            if linked is not None:
                details.update(linked_targ_id=linked, link=row.get('link_reason'))
            outbox.log_events(conn, [row], '4most_created', details=details)
            created.append({**row, 'pk_4most': pk, 'linked_targ_id': linked})
    elif outcome in ('rejected', 'ambiguous'):
        for row in rows:
            mark_problem(conn, outbox, row['row_id'], 'failed' if outcome == 'rejected' else 'ambiguous',
                         f"POST {outcome}: {str(body)[:500]}")
    elif outcome == 'retry':                                     # e.g. 401/429: not created
        for row in rows:
            mark_problem(conn, outbox, row['row_id'], None, f"POST not accepted, will retry: {str(body)[:500]}")
            # (stays 'ambiguous' from the write-ahead mark: costs one cheap GET next run)
    conn.commit()
    return created


# ---------------------------------------------------------------- the steps

def angular_sep_arcsec(ra1, dec1, ra2, dec2):
    ra1, dec1, ra2, dec2 = map(math.radians, (ra1, dec1, ra2, dec2))
    h = math.sin((dec2 - dec1) / 2) ** 2 + math.cos(dec1) * math.cos(dec2) * math.sin((ra2 - ra1) / 2) ** 2
    return math.degrees(2 * math.asin(min(1.0, math.sqrt(h)))) * 3600.0


def results_of(body):
    """4MOST list responses are either a list, or a paginated {'count', 'next', 'results'} dict."""
    if isinstance(body, dict):
        return body.get('results', [body]), body.get('next')
    return (body or []), None


def reconcile_ambiguous(client, conn):
    """Step 1: for every 'ambiguous' row, find out whether 4MOST already has it (with this survey's key)."""
    outbox = client.outbox
    for row in read_rows(conn, outbox, "sync_state = 'ambiguous'"):
        if client.is_down:
            break
        # S10 (one subsurvey) also filters by subsurvey: survey 15 is shared with 'source'. S16 looks
        # up by name only (its names are unique), never by the row's stored subsurvey: old rows
        # hold 's16'. Either way every target found must be in one of the outbox's subsurveys.
        flt = f"name={quote(str(row['name']))}"
        if len(outbox.subsurveys) == 1:
            flt += f"&subsurvey={quote(outbox.subsurveys[0])}"
        outcome, body = client.call('GET', [row['row_id']], flt=flt)
        if outcome != 'ok':
            conn.commit()
            continue                                            # still ambiguous; next run
        found, next_page = results_of(body)
        if any(str(f.get('name')) != str(row['name']) or f.get('subsurvey') not in outbox.subsurveys for f in found):
            mark_problem(conn, outbox, row['row_id'], None, 'name lookup returned other targets: filter not applied?')
        elif not found:                                         # never created: POST again below
            conn.execute(text(f"""
                UPDATE {outbox.table} SET sync_state = NULL, sync_last_error = 'lookup: not in 4MOST, will POST again'
                    {outbox.touch_sql}
                WHERE {outbox.id_col} = :id"""), {'id': row['row_id']})
        elif len(found) == 1 and next_page is None and angular_sep_arcsec(
                row['ra'], row['dec'], float(found[0]['ra']), float(found[0]['dec'])) <= MATCH_RADIUS_ARCSEC:
            item = found[0]                                     # it WAS created: adopt its id
            linked = item.get('linked_targ_id')
            linked = None if linked in (None, '') else int(linked)
            adopted_extra = (", mag_4most = :mag" if outbox is S10
                             else ", submitted_at = COALESCE(submitted_at, now())")
            conn.execute(text(f"""
                UPDATE {outbox.table}
                SET pk_4most = :pk, linked_targ_id = CAST(:linked AS BIGINT), sync_state = NULL, sync_last_error = NULL,
                    sync_pending = (active IS DISTINCT FROM :is_active) {adopted_extra} {outbox.touch_sql}
                WHERE {outbox.id_col} = :id"""),
                {'pk': int(item['id']), 'mag': item.get('mag'), 'is_active': bool(item.get('is_active')),
                 'linked': linked, 'id': row['row_id']})
            outbox.log_events(conn, [row], '4most_created', reason='adopted_after_ambiguous_post',
                              details={'pk_4most': int(item['id']), 'linked_targ_id': linked})
        else:
            mark_problem(conn, outbox, row['row_id'], 'conflict',
                         f"{len(found)} 4MOST target(s) named {row['name']} (or wrong position): ids "
                         f"{[f.get('id') for f in found]}")
        conn.commit()


def clear_inactive_unregistered(conn, outbox=S10):
    """Step 2: inactive and never registered (and not ambiguous): nothing to tell 4MOST."""
    conn.execute(text(f"""
        UPDATE {outbox.table} SET sync_pending = FALSE {outbox.touch_sql}
        WHERE sync_pending AND NOT active AND pk_4most IS NULL
          AND (sync_state IS NULL OR sync_state IN ('not_submittable', 'waiting_link'))"""))
    conn.commit()


def post_batches(ready):
    """BATCH_SIZE rows per batch, never two rows with the same name in one batch (responses are matched by name)."""
    batches, batch, names = [], [], set()
    for row in ready:
        if len(batch) == BATCH_SIZE or str(row['name']) in names:
            batches.append(batch)
            batch, names = [], set()
        batch.append(row)
        names.add(str(row['name']))
    if batch:
        batches.append(batch)
    return batches


def post_new_targets(client, conn):
    """
    Step 3: POST new active targets in batches; fall back to one-by-one if a batch is rejected.
    Each row is first matched to the other survey's row for the same object (fourmost_links): it is
    sent linked to it, waits a run for it, or is sent unlinked.
    """
    outbox = client.outbox
    other = other_outbox(outbox)
    rows = read_rows(conn, outbox, """sync_pending AND active AND pk_4most IS NULL
          AND (sync_state IS NULL OR sync_state IN ('not_submittable', 'waiting_link'))""")
    ready = []
    for row in rows:
        partner = fourmost_links.find_partner(conn, other, row.get('ra'), row.get('dec'))
        action, linked, reason = fourmost_links.link_decision(partner, outbox.order)
        if action == 'wait':
            mark_problem(conn, outbox, row['row_id'], 'waiting_link', reason)
            continue
        payload, problem = outbox.build_payload(row, client.key.survey_id, linked)
        if payload is None:
            mark_problem(conn, outbox, row['row_id'], 'not_submittable', problem)
        else:
            ready.append({**row, 'payload': payload, 'link_reason': reason})
    conn.commit()

    created = []
    for batch in post_batches(ready):
        if client.is_down:
            break
        ids = [r['row_id'] for r in batch]
        if client.mode == 'live':
            # Write-ahead: from the moment we send until we know the answer, these rows are
            # 'ambiguous'. If the process dies mid-request they get looked up, never re-POSTed blind.
            conn.execute(text(f"UPDATE {outbox.table} SET sync_state = 'ambiguous' {outbox.touch_sql} "
                              f"WHERE {outbox.id_col} = ANY(:ids)"), {'ids': ids})
            conn.commit()
        outcome, body = client.call('POST', ids, payload=[r['payload'] for r in batch])
        if outcome == 'rejected' and len(batch) > 1:
            for row in batch:                                   # find the bad one(s)
                if client.is_down:
                    break
                one_outcome, one_body = client.call('POST', [row['row_id']], payload=row['payload'])
                created += handle_post_result(conn, outbox, [row], one_outcome, one_body)
        elif outcome != 'dry_run':
            created += handle_post_result(conn, outbox, batch, outcome, body)
        conn.commit()
    return created


def patch_active_flags(client, conn):
    """Step 4: tell 4MOST about is_active changes. Checks that 4MOST echoes the new value."""
    outbox = client.outbox
    done = []
    for row in read_rows(conn, outbox, "sync_pending AND pk_4most IS NOT NULL AND sync_state IS NULL"):
        if client.is_down:
            break
        want = bool(row['active'])
        outcome, body = client.call('PATCH', [row['row_id']], payload={'is_active': want}, pk=row['pk_4most'])
        if outcome == 'ok' and isinstance(body, dict) and body.get('is_active') == want:
            mark_synced(conn, outbox, row['row_id'])
            done.append(row)
        elif outcome == 'ok':
            mark_problem(conn, outbox, row['row_id'], 'failed', f"PATCH is_active={want} not echoed: {str(body)[:500]}")
        elif outcome == 'rejected':
            mark_problem(conn, outbox, row['row_id'], 'failed', f"PATCH rejected: {str(body)[:500]}")
        elif outcome == 'retry':
            mark_problem(conn, outbox, row['row_id'], None, f"PATCH failed, will retry: {str(body)[:500]}")
        conn.commit()
    return done


def patch_mag_milestones(client, conn):
    """
    Step 5 (S10 only): PATCH mag + mag_type when an active target brightened past 18/17/16/15.
    Nothing is stored to say "a milestone is due": it is recomputed from the data every run
    and stops being due as soon as mag_4most is updated. A rejected milestone PATCH is logged
    and does not block is_active updates. It is tried again only after
    MILESTONE_REJECT_BACKOFF_DAYS (4MOST may refuse mag changes after OSTD ingestion; we must not
    repeat the same refused request every hour against the shared production API).
    """
    rows = read_rows(conn, S10, """active AND pk_4most IS NOT NULL AND sync_state IS NULL
          AND (mag_4most IS NULL OR mag_4most > 15)
          AND NOT EXISTS (
              SELECT 1 FROM tides_4most_log l
              WHERE l.tides_ids @> ARRAY[tides_master.tides_id]
                AND l.method = 'PATCH' AND l.outcome = 'rejected' AND l.payload ? 'mag'
                AND l.request_time > now() - make_interval(days => :backoff_days))""",
                     {'backoff_days': MILESTONE_REJECT_BACKOFF_DAYS})
    for row in rows:
        update = fp.milestone_mag_update(row)
        if update is None:
            continue
        if client.is_down:
            break
        outcome, body = client.call('PATCH', [row['tides_id']], payload=update, pk=row['pk_4most'])
        if (outcome == 'ok' and isinstance(body, dict) and fp.is_number(body.get('mag'))
                and abs(float(body['mag']) - update['mag']) < 1e-3):
            conn.execute(text("UPDATE tides_master SET mag_4most = :mag WHERE tides_id = :id"),
                         {'mag': update['mag'], 'id': int(row['tides_id'])})
            provenance.log_events(conn, [row], '4most_mag_update', details=update)
        elif outcome != 'dry_run':
            conn.execute(text("UPDATE tides_master SET sync_last_error = left(:err, 1000) WHERE tides_id = :id"),
                         {'err': f"mag PATCH {outcome}: {str(body)[:500]}", 'id': int(row['tides_id'])})
        conn.commit()


def sync_outbox(client, conn):
    """Steps 1-5 for one survey. Returns (created, patched) as lists of row dicts."""
    if client.mode == 'live':
        reconcile_ambiguous(client, conn)
    clear_inactive_unregistered(conn, client.outbox)
    created = post_new_targets(client, conn)
    patched = patch_active_flags(client, conn)
    if client.outbox is S10:
        patch_mag_milestones(client, conn)
    return created, patched


@task(cache_policy=NO_CACHE)
def sync_pending_to_4most(engine, mode, survey_keys=None):
    """
    Runs steps 1-5 for S10 (tides_master), then for S16 (s16.targets), each with its own key.
    mode: 'off' (do nothing), 'dry_run' (build + log payloads only), 'live'.
    survey_keys: {'s10': SurveyKey, 's16': SurveyKey}; default st.survey_keys_from_env(). Without
    S16 credentials the S16 steps are skipped (its rows stay pending) with a warning.

    Returns (new, updated, deactivated, fourmost_down): three DataFrames of S10 rows for the ingest
    report, and True if a circuit breaker stopped either key (4MOST unreachable, 5xx, or credentials
    refused). Nothing is lost in that case (everything stays pending), but the flow marks the run Failed.
    """
    if mode == 'off':
        print("FOURMOST_MODE=off: not talking to 4MOST.")
        return pd.DataFrame(), pd.DataFrame(), pd.DataFrame(), False
    keys = survey_keys or st.survey_keys_from_env()
    fourmost_down = False
    s10_created, s10_patched = [], []
    with engine.connect() as conn:
        for outbox in OUTBOXES:
            key = keys[outbox.key]
            if outbox is S16 and not key.has_credentials:
                print("No S16 4MOST key (FOURMOST_S16_*): S16 targets are not sent this run; they stay pending.")
                continue
            client = FourmostClient(conn, mode, key, outbox)
            created, patched = sync_outbox(client, conn)
            print(f"4MOST {outbox.key}: {len(created)} created, {len(patched)} is_active updates")
            if outbox is S10:
                s10_created, s10_patched = created, patched
            if client.is_down:
                fourmost_down = True
                print(f"4MOST looks down for the {outbox.key} key (3 consecutive failures): stopped for this run; "
                      "everything stays pending.")
    patched = pd.DataFrame(s10_patched)
    updated = patched[patched['active']] if len(patched) else patched
    deactivated = patched[~patched['active']] if len(patched) else patched
    return pd.DataFrame(s10_created), updated, deactivated, fourmost_down
