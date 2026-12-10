#!/usr/bin/env python
"""
remove_4most_targets.py

Clean up 4MOST targets that should not be there.

Policy (4MOST / TiDES, 2026-12):
  - DEFAULT: deactivate (PATCH is_active=false). This is the only clean-up once OSTD is switched on:
    a mistake in production, e.g. a true duplicate (all fields identical) or two targets at the same
    position that should have been linked, is deactivated, never deleted;
  - --delete: DELETE from the 4FS_WI API. ONLY during the testing period, while OSTD is switched off
    (4FS_WI refuses it anyway once OpSys have ingested a target).

Safe by default:
  - one survey at a time, with that survey's own 4FS_WI key (--survey s10 | s16), and only its own
    subsurveys (S10: tides-sn, tides-host; S16: T_TDE, T_TDEHOST). Survey 15's other programme ('source') can
    never be selected;
  - at least one selection criterion besides --survey; criteria are ANDed;
  - criteria go to 4FS_WI as filters where it has them, and are then ALL re-checked here on what
    came back, so a filter 4FS_WI ignores can never widen the selection;
  - without --yes it only prints what it would do. With --yes you type the number of targets;
  - writes to the production host still need TIDES_ENV=production;
  - every request is logged in tides_4most_log; the local row (tides_master / s16.targets) is
    updated and a 4most_deleted / deactivated event is written.

Examples (from the repo root):
  python qmost_db_utils/remove_4most_targets.py --survey s10 --submitted-after 2026-12-04T10:00
  python qmost_db_utils/remove_4most_targets.py --survey s10 --pk 123 124 --yes                # deactivate
  # testing period only (OSTD off):
  python qmost_db_utils/remove_4most_targets.py --survey s16 --name-startswith TEST- --delete --yes
  python qmost_db_utils/remove_4most_targets.py --survey s10 --since-log 2026-12-04T10:00 --delete --yes
"""

import argparse
import datetime
import os
import sys
from urllib.parse import quote

from dotenv import load_dotenv, find_dotenv
from sqlalchemy import text

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.append(ROOT)
sys.path.append(os.path.join(ROOT, 'tides_flows'))

import submit_transients as st      # noqa: E402
import fourmost_sync as fs          # noqa: E402
import tides_db                     # noqa: E402

MAX_PAGES = 1000


# ---------------------------------------------------------------- arguments

def parse_args(argv):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('--survey', required=True, choices=['s10', 's16'], help="whose targets, with whose 4FS_WI key")
    sel = p.add_argument_group('selection (ANDed; at least one)')
    sel.add_argument('--pk', type=int, nargs='+', help="4FS_WI ids (our pk_4most)")
    sel.add_argument('--name', nargs='+', help="exact names")
    sel.add_argument('--name-startswith')
    sel.add_argument('--name-contains')
    sel.add_argument('--subsurvey', help="one of the survey's own subsurveys (default: all of them)")
    sel.add_argument('--active', choices=['true', 'false'])
    sel.add_argument('--ingested', choices=['true', 'false'], help="whether OSTD has ingested it (date_ingested)")
    sel.add_argument('--submitted-after', help="ISO time, e.g. 2026-12-04T10:00 (UTC if no zone)")
    sel.add_argument('--submitted-before', help="ISO time")
    sel.add_argument('--cone', nargs=3, type=float, metavar=('RA', 'DEC', 'RADIUS_ARCSEC'))
    sel.add_argument('--filter', action='append', default=[],
                     help="raw 4FS_WI filter, e.g. 'mag__gt=20' (repeatable). Cannot be re-checked here, "
                          "so it needs at least one other criterion")
    sel.add_argument('--since-log', help="ISO time: every target our flow created since then (tides_4most_log)")
    sel.add_argument('--local-where', help="SQL condition on our own table (tides_master / s16.targets)")
    act = p.add_argument_group('action')
    act.add_argument('--delete', action='store_true',
                     help="DELETE instead of deactivating. TESTING PERIOD ONLY (OSTD switched off); "
                          "targets OSTD already ingested cannot be deleted")
    act.add_argument('--yes', action='store_true', help="do it (otherwise only print)")
    act.add_argument('--confirm-count', type=int, help="non-interactive confirmation: the number of targets")
    return p.parse_args(argv)


def parse_time(value):
    t = datetime.datetime.fromisoformat(str(value).replace('Z', '+00:00'))
    return t if t.tzinfo else t.replace(tzinfo=datetime.timezone.utc)


CHECKABLE = ('pk', 'name', 'name_startswith', 'name_contains', 'subsurvey', 'active', 'ingested',
             'submitted_after', 'submitted_before', 'cone', 'since_log', 'local_where')


# ---------------------------------------------------------------- selection

def local_pks(conn, outbox, args):
    """pk_4most values from our own database (--since-log, --local-where), or None if not used."""
    pks = None
    if args.since_log:
        rows = conn.execute(text(f"""
            SELECT DISTINCT o.pk_4most FROM tides_4most_log l
            JOIN {outbox.table} o ON o.{outbox.id_col} = ANY(l.{outbox.log_column})
            WHERE l.method = 'POST' AND l.outcome = 'ok' AND l.request_time >= :t AND o.pk_4most IS NOT NULL
            UNION
            SELECT pk_4most FROM {outbox.table}
            WHERE pk_4most IS NOT NULL AND {outbox.id_col} IN (
                SELECT {'tides_id' if outbox is fs.S10 else 's16_target_id'}
                FROM {'tides_events' if outbox is fs.S10 else 's16.events'}
                WHERE event_type = '4most_created' AND event_time >= :t)"""),
            {'t': parse_time(args.since_log)}).scalars().all()
        pks = set(int(x) for x in rows)
    if args.local_where:
        rows = conn.execute(text(f"SELECT pk_4most FROM {outbox.table} "
                                 f"WHERE pk_4most IS NOT NULL AND ({args.local_where})")).scalars().all()
        found = set(int(x) for x in rows)
        pks = found if pks is None else pks & found
    conn.commit()
    return pks


def server_filters(args, subsurvey):
    """The 4FS_WI filter strings for one listing (one per exact name)."""
    base = [f"subsurvey={quote(subsurvey)}"]
    if args.name_startswith:
        base.append(f"name__startswith={quote(args.name_startswith)}")
    if args.name_contains:
        base.append(f"name__contains={quote(args.name_contains)}")
    if args.active:
        base.append(f"is_active={'True' if args.active == 'true' else 'False'}")
    if args.submitted_after:
        base.append(f"date_submitted__gte={quote(parse_time(args.submitted_after).isoformat())}")
    if args.submitted_before:
        base.append(f"date_submitted__lt={quote(parse_time(args.submitted_before).isoformat())}")
    base += args.filter
    if args.name:
        return ["&".join(base + [f"name={quote(n)}"]) for n in args.name]
    return ["&".join(base)]


def list_targets(key, flt):
    """Every target of one filtered listing, following pagination, with this survey's key."""
    response = st.get_list(flt=flt, timeout=60, return_mode='response', creds=key)
    out, pages = [], 0
    while True:
        if response.status_code != 200:
            raise RuntimeError(f"4MOST GET {flt}: HTTP {response.status_code} {response.text[:300]}")
        results, next_url = fs.results_of(response.json())
        out += results
        pages += 1
        if not next_url:
            return out
        if pages > MAX_PAGES:
            raise RuntimeError(f"more than {MAX_PAGES} pages from 4MOST: stopping (pagination loop?)")
        username, password, token = st.credentials(key)
        response = st.get_session(username=username, password=password, token=token).get(next_url, timeout=60)


def exclusion(t, args, key, subsurveys, pks):
    """Why target t does NOT match (re-checked locally), or None if it matches every criterion."""
    if int(t.get('uploadedfor_survey_id', -1)) != key.survey_id:
        return f"survey {t.get('uploadedfor_survey_id')} is not {key.survey_id}"
    if t.get('subsurvey') not in subsurveys:
        return f"subsurvey {t.get('subsurvey')!r} not selectable"
    if pks is not None and int(t['id']) not in pks:
        return "pk not selected"
    name = str(t.get('name'))
    if args.name and name not in args.name:
        return "name"
    if args.name_startswith and not name.startswith(args.name_startswith):
        return "name-startswith"
    if args.name_contains and args.name_contains not in name:
        return "name-contains"
    if args.active and bool(t.get('is_active')) != (args.active == 'true'):
        return "active"
    if args.ingested and bool(t.get('date_ingested')) != (args.ingested == 'true'):
        return "ingested"
    submitted = parse_time(t['date_submitted']) if t.get('date_submitted') else None
    if args.submitted_after and (submitted is None or submitted < parse_time(args.submitted_after)):
        return "submitted-after"
    if args.submitted_before and (submitted is None or submitted >= parse_time(args.submitted_before)):
        return "submitted-before"
    if args.cone and fs.angular_sep_arcsec(args.cone[0], args.cone[1], float(t['ra']), float(t['dec'])) > args.cone[2]:
        return "cone"
    return None


def local_info(conn, outbox, pk):
    """(local row id or None, rows of the other survey whose linked_targ_id is this pk)."""
    row_id = conn.execute(text(f"SELECT {outbox.id_col} FROM {outbox.table} WHERE pk_4most = :pk"),
                          {'pk': pk}).scalar()
    other = fs.other_outbox(outbox)
    linked_from = conn.execute(text(f"SELECT {other.id_col}, pk_4most FROM {other.table} WHERE linked_targ_id = :pk"),
                               {'pk': pk}).all()
    conn.commit()
    return row_id, [(other.key, r[0], r[1]) for r in linked_from]


# ---------------------------------------------------------------- doing it

def clear_local(conn, outbox, row_id, pk, how):
    """The local row after a confirmed DELETE (how='deleted') or deactivation (how='deactivated')."""
    if how == 'deleted':
        conn.execute(text(f"""
            UPDATE {outbox.table}
            SET pk_4most = NULL, linked_targ_id = NULL, ostd_targ_id = NULL, ostd_u_obj_id = NULL,
                date_ingested = NULL, active = FALSE, sync_pending = FALSE, sync_state = NULL,
                sync_last_error = left(:why, 1000) {outbox.touch_sql}
            WHERE {outbox.id_col} = :id"""),
            {'id': row_id, 'why': f"4MOST target {pk} deleted by remove_4most_targets"})
        outbox.log_events(conn, [{outbox.id_col: row_id}], '4most_deleted',
                          reason='remove_4most_targets', details={'pk_4most': pk})
    else:
        conn.execute(text(f"""
            UPDATE {outbox.table} SET active = FALSE, sync_pending = FALSE {outbox.touch_sql}
            WHERE {outbox.id_col} = :id"""), {'id': row_id})
        outbox.log_events(conn, [{outbox.id_col: row_id}], 'deactivated',
                          reason='remove_4most_targets', details={'pk_4most': pk})
    conn.commit()


def main(argv=None, engine=None, confirm=input):
    args = parse_args(argv)
    load_dotenv(find_dotenv())
    st.configure_from_env()                  # URL; refuses a production 'live' setup without TIDES_ENV=production
    key = st.survey_keys_from_env()[args.survey]
    outbox = fs.S10 if args.survey == 's10' else fs.S16
    if not key.has_credentials:
        print(f"No 4MOST credentials for {args.survey}: set FOURMOST_{'' if args.survey == 's10' else 'S16_'}*.")
        return 2
    if not any(getattr(args, c) for c in CHECKABLE):
        print("Refusing: give at least one selection criterion besides --survey "
              "(a raw --filter alone cannot be checked here).")
        return 2
    if args.subsurvey and args.subsurvey not in key.subsurveys:
        print(f"Refusing: --subsurvey must be one of {list(key.subsurveys)} for {args.survey}.")
        return 2
    subsurveys = (args.subsurvey,) if args.subsurvey else key.subsurveys

    engine = engine or tides_db.make_engine('remove_4most_targets')
    with engine.connect() as conn:
        pks = local_pks(conn, outbox, args)
        if args.pk:
            pks = set(args.pk) if pks is None else pks & set(args.pk)

        # 1. Candidates, read from 4MOST with this survey's key
        candidates = {}
        if pks is not None:
            for pk in sorted(pks):
                r = st.get_list(pk=pk, timeout=60, return_mode='response', creds=key)
                if r.status_code == 200:
                    candidates[pk] = r.json()
                else:
                    print(f"  pk {pk}: not visible with the {args.survey} key (HTTP {r.status_code}): skipped")
        else:
            for sub in subsurveys:
                for flt in server_filters(args, sub):
                    for t in list_targets(key, flt):
                        candidates[int(t['id'])] = t

        # 2. Re-check every criterion here
        selected, excluded = [], []
        for pk, t in sorted(candidates.items()):
            why = exclusion(t, args, key, subsurveys, pks)
            (excluded if why else selected).append((t, why))

        # 3. What would happen
        plan = []
        print(f"\n{'pk':>8}  {'name':<22} {'subsurvey':<10} {'active':<6} {'ingested':<8} "
              f"{'local id':>8}  {'linked_to':>9}  {'linked_from':<18} action")
        for t, _ in selected:
            pk = int(t['id'])
            row_id, linked_from = local_info(conn, outbox, pk)
            ingested = bool(t.get('date_ingested'))
            if args.delete:
                action = 'DELETE' if not ingested else 'none (ingested: cannot delete; run without --delete to deactivate)'
            elif t.get('is_active'):
                action = 'DEACTIVATE'
            else:
                action = 'none (already inactive)'
            lf = ", ".join(f"{s} {i}" for s, i, _ in linked_from) or "-"
            print(f"{pk:>8}  {str(t.get('name'))[:22]:<22} {t.get('subsurvey'):<10} {str(t.get('is_active')):<6} "
                  f"{str(ingested):<8} {str(row_id or '-'):>8}  {str(t.get('linked_targ_id') or '-'):>9}  {lf:<18} {action}")
            if action in ('DELETE', 'DEACTIVATE'):
                plan.append((pk, row_id, action, linked_from))
        for t, why in excluded:
            print(f"{int(t['id']):>8}  {str(t.get('name'))[:22]:<22} excluded: {why}")
        print(f"\n{len(plan)} target(s) to change ({sum(a == 'DELETE' for _, _, a, _ in plan)} DELETE, "
              f"{sum(a == 'DEACTIVATE' for _, _, a, _ in plan)} DEACTIVATE), with the {args.survey} key "
              f"on {st.URL_SCHEMA}")
        if not plan:
            return 0
        if not args.yes:
            print("Nothing changed (no --yes).")
            return 0
        if args.delete:
            print("--delete: only for the testing period, while OSTD is switched off. "
                  "Once OSTD is on, deactivate instead (run without --delete).")

        # 4. Confirm, then do it
        answer = args.confirm_count if args.confirm_count is not None else confirm(
            f"Type {len(plan)} to change these {len(plan)} target(s) in 4MOST: ")
        if str(answer).strip() != str(len(plan)):
            print("Not confirmed: nothing changed.")
            return 1
        st.WRITES_ALLOWED = True                 # this run only, after an explicit confirmation
        st.check_writes_allowed(st.URL_SCHEMA)   # still refuses production without TIDES_ENV=production
        client = fs.FourmostClient(conn, 'live', key, outbox)
        failed = 0
        for pk, row_id, action, linked_from in plan:
            ids = [row_id] if row_id else []
            if action == 'DELETE':
                outcome, body = client.call('DELETE', ids, pk=pk)
                ok = outcome == 'ok'
            else:
                outcome, body = client.call('PATCH', ids, payload={'is_active': False}, pk=pk)
                ok = outcome == 'ok' and isinstance(body, dict) and body.get('is_active') is False
            conn.commit()
            if not ok:
                failed += 1
                print(f"  pk {pk}: {action} failed ({outcome}): {str(body)[:200]}")
                continue
            print(f"  pk {pk}: {action} done")
            if row_id:
                clear_local(conn, outbox, row_id, pk, 'deleted' if action == 'DELETE' else 'deactivated')
            if action == 'DELETE' and linked_from:
                print(f"    NB: linked to it (their linked_targ_id = {pk}): "
                      + ", ".join(f"{s} row {i} (pk_4most {p})" for s, i, p in linked_from)
                      + f". Remove those with --survey {linked_from[0][0]} --pk ... if they were test targets too.")
        print(f"\nDone: {len(plan) - failed} changed, {failed} failed.")
        return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
