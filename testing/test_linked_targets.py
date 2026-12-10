#!/usr/bin/env python
"""
test_linked_targets.py

S10 <-> S16 linked targets, two 4FS_WI keys, OSTD id sync and the 64-bit ostd_u_obj_id.
It NEVER talks to the real 4MOST: all traffic goes to testing/fake_4most.py, which emulates one
key per survey (each key only sees its own survey's targets). Run from the repo root:

    python testing/test_linked_targets.py

Needs a LOCAL test database (TIDES_TEST_DB_DATABASE, name containing 'test'): it is emptied.
"""

import json
import os
import sys

from sqlalchemy import text

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.append(ROOT)
sys.path.append(os.path.join(ROOT, 'tides_flows'))
sys.path.append(os.path.join(ROOT, 'db_4MOST_tasks'))
sys.path.append(os.path.join(ROOT, 'testing'))

import test_db                                   # noqa: E402
import fake_4most                                # noqa: E402
import fourmost_sync as fs                       # noqa: E402
import fourmost_links                            # noqa: E402
import submit_transients as st                   # noqa: E402
import sync_ostd                                 # noqa: E402

KEYS = {
    's10': st.SurveyKey('s10', 15, ('tides-sn', 'tides-host'), token='s10-token'),
    's16': st.SurveyKey('s16', 46, ('T_TDE', 'T_TDEHOST'), token='s16-token'),
}
ARCSEC = 1 / 3600.0
FAILURES = []


def check(ok, msg):
    print(("  ok    " if ok else "  FAIL  ") + msg)
    if not ok:
        FAILURES.append(msg)


def add_s10(conn, ra, dec, mag=19.0):
    mags = {'r_lsst': mag} if mag is not None else {}
    mjds = {'r_lsst': 61000.0} if mag is not None else {}
    row = conn.execute(text("""
        INSERT INTO tides_master (ra, dec, latest_mags, latest_mjd, active, sync_pending)
        VALUES (:ra, :dec, CAST(:m AS jsonb), CAST(:j AS jsonb), TRUE, TRUE) RETURNING tides_id, name"""),
        {'ra': ra, 'dec': dec, 'm': str(mags).replace("'", '"'), 'j': str(mjds).replace("'", '"')}).one()
    conn.commit()
    return row.tides_id


def add_s16(conn, ra, dec, name, subsurvey='T_TDE', **extra):
    """subsurvey=None: the upload has no subsurvey at all."""
    upload = conn.execute(text("""
        INSERT INTO s16.uploads (uploaded_by, filename, survey_id) VALUES ('test', 'test.json', 46)
        RETURNING upload_id""")).scalar()
    upload_params = {"template": "s16_template.fits", "ruleset": "s16_rules", "mag": 19.5,
                     "mag_type": "LSST_r_AB", "cadence": 0, "s16_object_id": name}
    if subsurvey is not None:
        upload_params["subsurvey"] = subsurvey
    upload_params.update(extra)
    params = json.dumps(upload_params)
    sid = conn.execute(text("""
        INSERT INTO s16.targets (upload_id, s16_object_id, name, ra, dec, raw_upload_params)
        VALUES (:u, :n, :n, :ra, :dec, CAST(:p AS jsonb)) RETURNING s16_target_id"""),
        {'u': upload, 'n': name, 'ra': ra, 'dec': dec, 'p': params}).scalar()
    conn.commit()
    return sid


def s10(conn, tid):
    return conn.execute(text("SELECT *, ostd_u_obj_id::text AS u_obj FROM tides_master WHERE tides_id = :i"),
                        {'i': tid}).mappings().one()


def s16(conn, sid):
    return conn.execute(text("SELECT *, ostd_u_obj_id::text AS u_obj FROM s16.targets WHERE s16_target_id = :i"),
                        {'i': sid}).mappings().one()


def run(engine, keys=KEYS, mode='live'):
    return fs.sync_pending_to_4most.fn(engine, mode, keys)    # .fn: the plain function, no Prefect task run


def ostd_sync(engine):
    for outbox in fs.OUTBOXES:
        targets = []
        for subsurvey in outbox.subsurveys:
            targets += sync_ostd.fetch_newly_ingested_targets.fn(None, KEYS[outbox.key], subsurvey)
        sync_ostd.update_local_tides_master.fn(engine, targets, outbox)


def test_cleanup_tool(engine, conn, fake, a, b):
    import contextlib
    import io
    sys.path.append(os.path.join(ROOT, 'qmost_db_utils'))
    import remove_4most_targets as rm

    # The tool reads its keys and URL from the environment: point them at the fake.
    os.environ.update(FOURMOST_SCHEMA=fake_4most.FAKE_URL, FOURMOST_MODE='dry_run',
                      FOURMOST_ACCESS_TOKEN='s10-token', FOURMOST_S16_ACCESS_TOKEN='s16-token')

    def tool(*argv, answer=None):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = rm.main(list(argv), engine=engine, confirm=lambda _: answer)
        st.WRITES_ALLOWED = True        # (the tool switches writes on; the fake needs them on anyway)
        return code, out.getvalue()

    before = len(fake.targets)
    code, _ = tool('--survey', 's10')
    check(code == 2, "no criterion -> refused")
    code, _ = tool('--survey', 's10', '--filter', 'mag__gt=1')
    check(code == 2, "only a raw --filter -> refused")
    code, _ = tool('--survey', 's10', '--subsurvey', 'source', '--yes', '--confirm-count', '1')
    check(code == 2, "--subsurvey source -> refused")

    # Fresh, not yet ingested targets; an orphan 4MOST has but we don't; another programme's target
    q = add_s10(conn, 80.0, -10.0)
    r = add_s10(conn, 85.0, -10.0)
    s = add_s16(conn, 85.0, -10.0, 'S16-K')
    run(engine)
    fake.targets[9001] = {'id': 9001, 'name': 'ORPHAN-1', 'uploadedfor_survey_id': 15, 'subsurvey': 'tides-sn',
                          'ra': 1.0, 'dec': -1.0, 'is_active': True, 'date_submitted': '2026-12-04T00:00:00+00:00',
                          'date_ingested': None}
    fake.targets[9002] = {'id': 9002, 'name': 'SOURCE-1', 'uploadedfor_survey_id': 15, 'subsurvey': 'source',
                          'ra': 1.0, 'dec': -1.0, 'is_active': True, 'date_submitted': '2026-12-04T00:00:00+00:00',
                          'date_ingested': None}
    before = len(fake.targets)

    code, out = tool('--survey', 's10', '--submitted-after', '2026-01-01')
    check(code == 0 and len(fake.targets) == before, "without --yes nothing changes")
    check('SOURCE-1' not in out, "'source' target never asked for")
    check('S16-' not in out, "S16 targets not visible with the S10 key")
    fake.ignore_filters = {'subsurvey'}                    # 4MOST returns 'source' anyway...
    code, out = tool('--survey', 's10', '--submitted-after', '2026-01-01')
    fake.ignore_filters = set()
    check("excluded: subsurvey 'source'" in out and 'SOURCE-1' in out, "...and it is excluded here")

    fake.ignore_filters = {'name__startswith'}
    code, out = tool('--survey', 's16', '--name-startswith', 'S16-C')
    fake.ignore_filters = set()
    lines = [l for l in out.splitlines() if 'S16-' in l]
    check(all(('S16-C' in l) != ('excluded: name-startswith' in l) for l in lines) and len(lines) > 1,
          "a filter 4MOST ignored is still applied here")

    code, out = tool('--survey', 's10', '--name', 'ORPHAN-1', '--delete', '--yes', answer='0')
    check(code == 1 and 9001 in fake.targets, "wrong confirmation -> nothing changed")
    code, out = tool('--survey', 's10', '--name', 'ORPHAN-1', '--delete', '--yes', answer='1')
    check(code == 0 and 9001 not in fake.targets, "orphan (not in our DB) deleted with --delete")

    pk_q = s10(conn, q)['pk_4most']
    code, out = tool('--survey', 's10', '--pk', str(pk_q), '--yes', '--confirm-count', '1')
    check(code == 0 and fake.targets[pk_q]['is_active'] is False and not s10(conn, q)['active']
          and s10(conn, q)['pk_4most'] == pk_q, "default action: deactivate (not delete), local row kept")
    code, out = tool('--survey', 's10', '--pk', str(pk_q), '--delete', '--yes', '--confirm-count', '1')
    rq = s10(conn, q)
    check(code == 0 and pk_q not in fake.targets, "S10 test target deleted from 4MOST")
    check(rq['pk_4most'] is None and not rq['active'] and not rq['sync_pending'], "local row cleared")
    n = conn.execute(text("SELECT count(*) FROM tides_events WHERE tides_id = :i AND event_type = '4most_deleted'"),
                     {'i': q}).scalar()
    check(n == 1, "4most_deleted event written")
    logged = conn.execute(text("SELECT count(*) FROM tides_4most_log WHERE method = 'DELETE' AND survey_id = 15"
                               " AND :i = ANY(tides_ids)"), {'i': q}).scalar()
    check(logged == 1, "DELETE logged in tides_4most_log with the S10 survey")

    pk_r = s10(conn, r)['pk_4most']
    code, out = tool('--survey', 's10', '--pk', str(pk_r), '--delete', '--yes', '--confirm-count', '1')
    check('NB: linked to it' in out and f"s16 row {s}" in out, "S16 target linked to a deleted S10 target is reported")

    pk_a = s10(conn, a)['pk_4most']                         # ingested in [J]
    code, out = tool('--survey', 's10', '--pk', str(pk_a), '--delete', '--yes', '--confirm-count', '1')
    check(pk_a in fake.targets and 'cannot delete' in out, "ingested target not deleted")
    code, out = tool('--survey', 's10', '--pk', str(pk_a), '--yes', '--confirm-count', '1')
    check(fake.targets[pk_a]['is_active'] is False and not s10(conn, a)['active'], "ingested target deactivated instead")

    pk_b = s16(conn, b)['pk_4most']
    code, out = tool('--survey', 's10', '--pk', str(pk_b), '--delete', '--yes', '--confirm-count', '1')
    check(pk_b in fake.targets and 'not visible with the s10 key' in out, "S16 target cannot be touched with the S10 key")

    fake.targets[9003] = dict(fake.targets.get(9002), id=9003, name='ORPHAN-2', subsurvey='tides-sn')
    os.environ['FOURMOST_SCHEMA'] = 'https://4most.mpe.mpg.de/QFSwi/targetCat/transients/'
    n_calls = len(fake.calls)          # (the fake answers these too: nothing leaves this machine)
    try:
        tool('--survey', 's10', '--name', 'ORPHAN-2', '--delete', '--yes', '--confirm-count', '1')
        refused = False
    except RuntimeError as e:
        refused = 'PRODUCTION' in str(e)
    os.environ['FOURMOST_SCHEMA'] = fake_4most.FAKE_URL
    st.URL_SCHEMA = fake_4most.FAKE_URL
    check(refused and 9003 in fake.targets, "production URL refused without TIDES_ENV=production")
    prod_calls = fake.calls[n_calls:]
    check(all(m == 'GET' for m, _, _ in prod_calls), "...after read-only GETs only (answered by the fake)")
    del fake.calls[n_calls:]


def main():
    engine = test_db.test_engine()
    test_db.ensure_schema(engine)
    test_db.reset(engine)
    fake = fake_4most.install()
    fake.key_surveys = {'s10-token': 15, 's16-token': 46}
    conn = engine.connect()

    print("\n[A] S10 sent first, S16 uploads the same object later -> S16 links to S10")
    a = add_s10(conn, 10.0, -10.0)
    run(engine)
    b = add_s16(conn, 10.0 + 0.5 * ARCSEC, -10.0, 'S16-A')
    run(engine)
    ra_, rb = s10(conn, a), s16(conn, b)
    check(ra_['pk_4most'] is not None and ra_['linked_targ_id'] is None, "S10 target created unlinked")
    check(rb['pk_4most'] is not None and rb['linked_targ_id'] == ra_['pk_4most'], "S16 linked_targ_id = S10 pk_4most")
    check(fake.targets[rb['pk_4most']].get('linked_targ_id') == ra_['pk_4most'], "4MOST received linked_targ_id")
    check(fake.targets[rb['pk_4most']]['uploadedfor_survey_id'] == 46
          and fake.targets[rb['pk_4most']]['subsurvey'] == 'T_TDE', "S16 target sent as survey 46 / subsurvey T_TDE (as uploaded)")
    check(rb['submitted_at'] is not None, "S16 submitted_at set")

    print("\n[B] S16 first, S10 detects it later -> S10 links to S16")
    c = add_s16(conn, 20.0, -10.0, 'S16-B')
    run(engine)
    d = add_s10(conn, 20.0, -10.0 + 0.3 * ARCSEC)
    run(engine)
    rc, rd = s16(conn, c), s10(conn, d)
    check(rc['linked_targ_id'] is None and rd['linked_targ_id'] == rc['pk_4most'], "S10 linked_targ_id = S16 pk_4most")

    print("\n[C] Both new in the same run -> S10 unlinked, S16 linked to it in that run")
    e = add_s10(conn, 30.0, -10.0)
    f = add_s16(conn, 30.0, -10.0, 'S16-C')
    run(engine)
    re_, rf = s10(conn, e), s16(conn, f)
    check(re_['linked_targ_id'] is None and rf['linked_targ_id'] == re_['pk_4most'], "same-run pair linked, no wait")

    print("\n[D] Partner POST outcome unknown -> wait, then link")
    g = add_s10(conn, 40.0, -10.0)
    fake.fail_mode = 'lose_response'
    run(engine)                                            # g created in 4MOST, but we don't know: ambiguous
    fake.fail_mode = None
    h = add_s16(conn, 40.0, -10.0, 'S16-D')
    fake.forbidden_tokens = {'s10-token'}                  # S10 key refused: g stays ambiguous this run
    _, _, _, down = run(engine)
    check(s10(conn, g)['sync_state'] == 'ambiguous', "S10 row still ambiguous (its key was refused)")
    check(s16(conn, h)['sync_state'] == 'waiting_link' and s16(conn, h)['pk_4most'] is None,
          "S16 row waits (waiting_link), nothing sent")
    fake.forbidden_tokens = set()
    run(engine)
    rg, rh = s10(conn, g), s16(conn, h)
    check(rg['pk_4most'] is not None and rg['sync_state'] is None, "S10 row adopted after lookup")
    check(rh['linked_targ_id'] == rg['pk_4most'] and rh['sync_state'] is None, "S16 row then linked to it")

    print("\n[E] Partner can never be sent -> sent unlinked, reason kept")
    i = add_s10(conn, 50.0, -10.0, mag=None)               # no valid magnitude: not_submittable
    j = add_s16(conn, 50.0, -10.0, 'S16-E')
    run(engine)
    check(s10(conn, i)['sync_state'] == 'not_submittable', "S10 partner not submittable")
    check(s16(conn, j)['pk_4most'] is not None and s16(conn, j)['linked_targ_id'] is None, "S16 sent unlinked")

    print("\n[F] Independence: S16 switches its target off -> only S16's 4MOST target changes")
    conn.execute(text("UPDATE s16.targets SET active = FALSE, sync_pending = TRUE WHERE s16_target_id = :i"), {'i': b})
    conn.commit()
    run(engine)
    check(fake.targets[s16(conn, b)['pk_4most']]['is_active'] is False, "S16 target is_active=false in 4MOST")
    check(fake.targets[s10(conn, a)['pk_4most']]['is_active'] is True, "S10 partner untouched")

    print("\n[G] Keys: every request went with the right survey's key")
    logs = conn.execute(text("""SELECT survey_id, cardinality(tides_ids) AS n10, cardinality(s16_target_ids) AS n16
                                FROM tides_4most_log""")).mappings().all()
    check(all((l['survey_id'] == 15 and l['n16'] == 0) or (l['survey_id'] == 46 and l['n10'] == 0) for l in logs),
          f"tides_4most_log: S10 ids only on survey 15, S16 ids only on survey 46 ({len(logs)} requests)")
    check(all(tok in ('s10-token', 's16-token') for _, _, tok in fake.calls), "no request without a key")
    client = fs.FourmostClient(conn, 'live', KEYS['s16'], fs.S16)
    n_calls = len(fake.calls)
    outcome, _ = client.call('POST', [j], payload={'uploadedfor_survey_id': 15, 'name': 'wrong'})
    check(outcome == 'rejected' and len(fake.calls) == n_calls, "S10 payload on the S16 key refused before sending")

    print("\n[H] No S16 key -> S10 still synced, S16 rows stay pending")
    k = add_s10(conn, 60.0, -10.0)
    m = add_s16(conn, 60.0, -10.0, 'S16-H')
    run(engine, keys={'s10': KEYS['s10'], 's16': st.SurveyKey('s16', 46, ('T_TDE', 'T_TDEHOST'))})
    check(s10(conn, k)['pk_4most'] is not None, "S10 row sent")
    check(s16(conn, m)['pk_4most'] is None and s16(conn, m)['sync_pending'], "S16 row still pending")
    run(engine)
    check(s16(conn, m)['linked_targ_id'] == s10(conn, k)['pk_4most'], "once the key is there, S16 sent linked")

    print("\n[I] An expired S16 key does not stop S10")
    n = add_s10(conn, 70.0, -10.0)
    p = add_s16(conn, 75.0, -10.0, 'S16-I')
    fake.forbidden_tokens = {'s16-token'}
    _, _, _, down = run(engine)
    fake.forbidden_tokens = set()
    check(s10(conn, n)['pk_4most'] is not None, "S10 row sent")
    check(s16(conn, p)['pk_4most'] is None, "S16 row not sent (401)")

    print("\n[L] Linking to an inactive target, and to one that is itself linked (both allowed: 4MOST, 2026-12)")
    q = add_s16(conn, 90.0, -10.0, 'S16-L1')
    run(engine)
    conn.execute(text("UPDATE s16.targets SET active = FALSE, sync_pending = TRUE WHERE s16_target_id = :i"), {'i': q})
    conn.commit()
    run(engine)
    check(fake.targets[s16(conn, q)['pk_4most']]['is_active'] is False, "S16 target switched off in 4MOST")
    r = add_s10(conn, 90.0, -10.0 + 0.4 * ARCSEC)
    run(engine)
    check(s10(conn, r)['linked_targ_id'] == s16(conn, q)['pk_4most'], "new S10 target linked to the inactive S16 one")
    check(fake.targets[s16(conn, q)['pk_4most']]['is_active'] is False, "linking did not switch the S16 one back on")
    s_ = add_s10(conn, 95.0, -10.0)
    run(engine)
    t_ = add_s16(conn, 95.0, -10.0, 'S16-L2')
    run(engine)
    u_ = add_s10(conn, 95.0, -10.0 + 0.4 * ARCSEC)
    run(engine)
    check(s16(conn, t_)['linked_targ_id'] == s10(conn, s_)['pk_4most'], "S16 target linked to the first S10 one")
    check(s10(conn, u_)['linked_targ_id'] == s16(conn, t_)['pk_4most'],
          "second S10 target linked to the S16 one (itself linked)")

    print("\n[M] S16 subsurvey: sent as uploaded (T_TDE / T_TDEHOST); 's16' or none -> not submittable")
    w1 = add_s16(conn, 100.0, -10.0, 'S16-M-OLD', subsurvey='s16')
    w2 = add_s16(conn, 101.0, -10.0, 'S16-M-NONE', subsurvey=None)
    n_calls = len(fake.calls)
    run(engine)
    for sid, label in ((w1, "'s16'"), (w2, "no subsurvey")):
        rw = s16(conn, sid)
        check(rw['sync_state'] == 'not_submittable' and rw['pk_4most'] is None and 'subsurvey' in rw['sync_last_error'],
              f"{label} -> not_submittable ({rw['sync_last_error']})")
    check(not any(m == 'POST' for m, _, _ in fake.calls[n_calls:]), "...and nothing POSTed")
    x = add_s16(conn, 102.0, -10.0, 'S16-M-HOST', subsurvey='T_TDEHOST')
    run(engine)
    rx = s16(conn, x)
    check(rx['pk_4most'] is not None and fake.targets[rx['pk_4most']]['subsurvey'] == 'T_TDEHOST',
          "T_TDEHOST row sent as T_TDEHOST")
    y = add_s16(conn, 103.0, -10.0, 'S16-M-AMB', subsurvey='T_TDEHOST')
    fake.fail_mode = 'lose_response'
    run(engine)                                            # created in 4MOST, response lost
    fake.fail_mode = None
    check(s16(conn, y)['sync_state'] == 'ambiguous', "S16 POST outcome unknown -> ambiguous")
    n_calls = len(fake.calls)
    run(engine)
    ry = s16(conn, y)
    lookups = [u for m, u, _ in fake.calls[n_calls:] if m == 'GET' and 'S16-M-AMB' in u]
    check(ry['sync_state'] is None and ry['pk_4most'] is not None
          and sum(t['name'] == 'S16-M-AMB' for t in fake.targets.values()) == 1,
          "ambiguous T_TDEHOST row adopted by name lookup, no duplicate")
    check(lookups and all('subsurvey=' not in u for u in lookups), "S16 lookup is by name only")

    print("\n[N] 4MOST answers 200 {err} -> rejected with its message; 200 HTML -> ambiguous with status + text")
    fake.validate = lambda item: ("classification: This field may not be blank."
                                  if item.get('classification') == '' else None)
    good = add_s16(conn, 110.0, -10.0, 'S16-N-GOOD', classification='TDE')
    bad = add_s16(conn, 111.0, -10.0, 'S16-N-BLANK', classification='')
    run(engine)
    fake.validate = None
    rgood, rbad = s16(conn, good), s16(conn, bad)
    check(rgood['pk_4most'] is not None and rgood['sync_state'] is None, "good row of the refused batch sent on its own")
    check(rbad['sync_state'] == 'failed' and rbad['pk_4most'] is None
          and 'may not be blank' in (rbad['sync_last_error'] or ''),
          f"200 {{err}} -> failed, 4MOST's message kept ({rbad['sync_last_error']})")
    check(sum(t['name'] in ('S16-N-GOOD', 'S16-N-BLANK') for t in fake.targets.values()) == 1, "...and no duplicate")
    n_log = conn.execute(text("SELECT count(*) FROM tides_4most_log WHERE outcome = 'rejected' AND status_code = 200"
                              " AND :i = ANY(s16_target_ids)"), {'i': bad}).scalar()
    check(n_log >= 1, "logged as 'rejected' with HTTP 200")
    html = add_s16(conn, 112.0, -10.0, 'S16-N-HTML')
    fake.fail_mode = 'html_200'
    run(engine)
    fake.fail_mode = None
    rh = s16(conn, html)
    check(rh['sync_state'] == 'ambiguous' and 'HTTP 200' in (rh['sync_last_error'] or '')
          and 'Internal error 500' in rh['sync_last_error'] and 'None' not in rh['sync_last_error'],
          f"200 HTML -> ambiguous, status + text kept ({rh['sync_last_error']})")
    run(engine)
    check(s16(conn, html)['pk_4most'] is not None, "...then looked up (not there) and sent")

    print("\n[J] OSTD ingestion: ids synced exactly (64-bit), linked pairs share one object")
    run(engine)
    fake.ingest()
    pk_d = s10(conn, d)['pk_4most']
    fake.targets[pk_d]['ostd_u_obj_id'] = str(fake_4most.U_OBJ_BASE + 999)   # a link 4MOST got wrong
    ostd_sync(engine)
    ra_, rb = s10(conn, a), s16(conn, b)
    check(ra_['u_obj'] == fake.targets[ra_['pk_4most']]['ostd_u_obj_id'] and int(ra_['u_obj']) > 2 ** 53,
          f"ostd_u_obj_id stored exactly ({ra_['u_obj']})")
    check(ra_['u_obj'] == rb['u_obj'] and ra_['ostd_targ_id'] != rb['ostd_targ_id'],
          "linked pair: same object, two targets")
    check(s10(conn, r)['u_obj'] == s16(conn, q)['u_obj'], "link to an inactive target: same object")
    check(len({s10(conn, s_)['u_obj'], s16(conn, t_)['u_obj'], s10(conn, u_)['u_obj']}) == 1,
          "chain of links S10 <- S16 <- S10: one object")
    check(s16(conn, x)['ostd_targ_id'] is not None, "OSTD ids synced for a T_TDEHOST target too")
    mism = fourmost_links.check_linked_objects(conn)
    check(len(mism) == 1 and int(mism.iloc[0]['tides_id']) == d, "the wrong link is reported as link_mismatch")
    check(len(fourmost_links.check_linked_objects(conn)) == 0, "a mismatch is reported once")
    n_ev = conn.execute(text("SELECT count(*) FROM s16.events WHERE event_type = 'link_mismatch'")).scalar()
    check(n_ev == 1, "link_mismatch event written for the S16 side")

    print("\n[K] Clean-up tool (qmost_db_utils/remove_4most_targets.py)")
    test_cleanup_tool(engine, conn, fake, a, b)

    conn.close()
    if any('fake4most.local' not in call[1] for call in fake.calls):
        FAILURES.append("a request went somewhere other than the fake 4MOST")
    print()
    if FAILURES:
        print(f"LINKED-TARGETS TEST FAILED: {len(FAILURES)} check(s)")
        for msg in FAILURES:
            print("  -", msg)
        sys.exit(1)
    print("LINKED-TARGETS TEST PASSED")


if __name__ == "__main__":
    main()
