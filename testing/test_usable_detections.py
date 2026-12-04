#!/usr/bin/env python
"""
test_usable_detections.py

Staleness, the faint rule, reactivation and the magnitude sent to 4MOST all use the newest
USABLE (positive-flux, g/r/i/z) detections, never jdmax. jdmax is Lasair's lastDiaSourceMjdTai,
which also moves for NEGATIVE difference detections. Those carry no magnitude, so they used to
keep stale objects active, revive switched-off ones, and leave a months-old magnitude in 4MOST.

  * unit tests of fourmost_payload.latest_detection / milestone_mag_update (no database);
  * database tests of deactivateUnobserved.sql and updateMatchedMasters.sql via the controller.

No 4MOST traffic at all. Run from the repo root:

    python testing/test_usable_detections.py

Needs a LOCAL test database (TIDES_TEST_DB_DATABASE, name containing 'test'): it is emptied.
"""

import json
import os
import sys

import pandas as pd
from sqlalchemy import text

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.append(ROOT)
sys.path.append(os.path.join(ROOT, 'tides_flows'))
sys.path.append(os.path.join(ROOT, 'testing'))
os.chdir(ROOT)                                   # the controller reads ./sql_tasks/

import test_db                                   # noqa: E402
import fourmost_payload as fp                    # noqa: E402
import tides_controller as tc                    # noqa: E402

FAILURES = []
LSST = 1                                         # survey_ids: LSST


def check(ok, msg):
    print(("  ok    " if ok else "  FAIL  ") + msg)
    if not ok:
        FAILURES.append(msg)


# ------------------------------------------------------------------ unit: latest_detection

def unit_tests():
    print("latest_detection / milestone_mag_update")
    # Object 56 (diaObjectId 313756671823315162): the newest point is a negative i detection,
    # which the plugin never stores. The newest usable night is r's.
    d = fp.latest_detection({'g_lsst': 24.065, 'r_lsst': 24.286, 'z_lsst': 22.20},
                            {'g_lsst': 61053.2, 'r_lsst': 61056.2, 'z_lsst': 61030.3})
    check(d == ('r_lsst', 24.286, 61056.2), f"newest usable night wins over an older brighter band: {d}")

    # Several bands on the latest night: the brightest of them, not the last one observed.
    d = fp.latest_detection({'g_lsst': 21.0, 'r_lsst': 20.5, 'i_lsst': 22.0, 'z_lsst': 19.0},
                            {'g_lsst': 61300.10, 'r_lsst': 61300.12, 'i_lsst': 61300.20, 'z_lsst': 61290.1})
    check(d == ('r_lsst', 20.5, 61300.12), f"brightest band on the latest night: {d}")

    # The night boundary is MJD .5 (floor(mjd - 0.5)), the same as survey_nights.
    d = fp.latest_detection({'g_lsst': 19.0, 'r_lsst': 21.0}, {'g_lsst': 61300.45, 'r_lsst': 61300.55})
    check(d == ('r_lsst', 21.0, 61300.55), f"MJD .45 and .55 are different nights: {d}")
    d = fp.latest_detection({'g_lsst': 19.0, 'r_lsst': 21.0}, {'g_lsst': 61300.55, 'r_lsst': 61301.45})
    check(d == ('g_lsst', 19.0, 61300.55), f"MJD .55 and next day .45 are one night: {d}")

    # Equal magnitudes: the later MJD.
    d = fp.latest_detection({'g_lsst': 20.0, 'r_lsst': 20.0}, {'g_lsst': 61300.1, 'r_lsst': 61300.2})
    check(d == ('r_lsst', 20.0, 61300.2), f"tie on magnitude goes to the later MJD: {d}")

    # Not usable: unknown band, placeholder magnitude, no MJD. Nothing left -> None.
    d = fp.latest_detection({'u_lsst': 18.0, 'g_lsst': 56.4, 'r_lsst': 20.0, 'i_lsst': 19.5},
                            {'u_lsst': 61310.1, 'g_lsst': 61310.1, 'r_lsst': 61300.1})
    check(d == ('r_lsst', 20.0, 61300.1), f"u, the 56.4 placeholder and an MJD-less band are skipped: {d}")
    check(fp.latest_detection({}, {}) is None, "no detections -> None")
    check(fp.latest_detection('{"g_lsst": 20.1}', '{"g_lsst": 61300.1}') == ('g_lsst', 20.1, 61300.1),
          "jsonb given as text works")

    # Milestone PATCH uses the same rule: the brightest band of the latest night.
    row = {'latest_mags': {'g_lsst': 17.5, 'r_lsst': 19.0}, 'latest_mjd': {'g_lsst': 61300.1, 'r_lsst': 61300.2},
           'mag_4most': 19.0}
    u = fp.milestone_mag_update(row)
    check(u == {'mag': 17.5, 'mag_type': 'LSST_g_AB'}, f"milestone PATCH from the brightest band that night: {u}")
    row = {'latest_mags': {'g_lsst': 17.5, 'r_lsst': 19.0}, 'latest_mjd': {'g_lsst': 61290.1, 'r_lsst': 61300.2},
           'mag_4most': 19.0}
    u = fp.milestone_mag_update(row)
    check(u is None, f"an older bright band does not trigger a milestone PATCH: {u}")

    # The POST payload carries it too.
    payload, why = fp.build_transient_payload(
        {'name': 'TiDES-test', 'ra': 10.0, 'dec': -20.0,
         'latest_mags': {'g_lsst': 24.065, 'r_lsst': 24.286, 'z_lsst': 22.20},
         'latest_mjd': {'g_lsst': 61053.2, 'r_lsst': 61056.2, 'z_lsst': 61030.3}}, 15)
    check(why is None and payload['mag'] == 24.286 and payload['mag_type'] == 'LSST_r_AB',
          f"POST mag/mag_type: {payload and (payload['mag'], payload['mag_type'])} {why or ''}")


# ------------------------------------------------------------------ database helpers

def add_master(conn, ra, mags, mjds, jdmax, active=True, last_survey_id=LSST):
    """A tides_master row as if earlier runs had built it (sync already done)."""
    return conn.execute(text("""
        INSERT INTO tides_master (ra, dec, jdmin, jdmax, jd_obs_trigger, latest_mags, latest_mjd, n_sources,
                                  active, sync_pending, last_survey_id)
        VALUES (:ra, -30.0, :jdmin, :jdmax, :jdmin, CAST(:m AS jsonb), CAST(:j AS jsonb), '{}'::jsonb,
                :active, FALSE, :s)
        RETURNING tides_id"""),
        {'ra': ra, 'jdmin': min(mjds.values()) if mjds else jdmax, 'jdmax': jdmax,
         'm': json.dumps(mags), 'j': json.dumps(mjds), 'active': active, 's': last_survey_id}).scalar()


def add_nights(conn, first, last, survey_id=LSST):
    conn.execute(text("""INSERT INTO survey_nights (survey_id, night)
                         SELECT :s, g FROM generate_series(CAST(:a AS int), CAST(:b AS int)) g
                         ON CONFLICT DO NOTHING"""), {'s': survey_id, 'a': first, 'b': last})


def master(engine, tid):
    with engine.connect() as conn:
        return conn.execute(text("SELECT * FROM tides_master WHERE tides_id = :i"), {'i': tid}).mappings().one()


def events(engine, tid, kind):
    with engine.connect() as conn:
        return [r.reason for r in conn.execute(text(
            "SELECT reason FROM tides_events WHERE tides_id = :i AND event_type = :k ORDER BY event_id"),
            {'i': tid, 'k': kind})]


def alert(object_id, ra, jdmax, mags, mjds):
    """One contract-format LSST alert, as tides_lsst.get_targets would give it."""
    return pd.DataFrame([{
        'object_id': object_id, 'survey_id': LSST, 'pipeline_id': 1, 'ra': ra, 'dec': -30.0,
        'jdmin': min(list(mjds.values()) + [jdmax]), 'jdmax': jdmax,
        'latest_filter': json.dumps(mjds), 'latest_mag': json.dumps(mags),
        'n_sources': json.dumps({b: 1 for b in mags})}])


# ------------------------------------------------------------------ database: deactivation

def deactivation_tests(engine):
    print("deactivateUnobserved.sql")
    days = int(tc.DEACTIVATE_AFTER_DAYS)
    with engine.begin() as conn:
        # Stale on usable detections: newest usable night 61301, then days+2 observed nights,
        # but a negative detection moved jdmax to 61370.2 (no nights after that).
        stale = add_master(conn, 10.0, {'g_lsst': 21.0, 'r_lsst': 21.2},
                           {'g_lsst': 61300.2, 'r_lsst': 61301.7}, jdmax=61370.2)
        # Recent usable night, few nights since: stays.
        recent = add_master(conn, 11.0, {'r_lsst': 21.0}, {'r_lsst': 61365.2}, jdmax=61370.2)
        # Faint on the latest night, although an older night was bright: faint.
        faint = add_master(conn, 12.0, {'g_lsst': 20.0, 'r_lsst': 23.0, 'i_lsst': 23.4},
                           {'g_lsst': 61360.2, 'r_lsst': 61370.2, 'i_lsst': 61370.25}, jdmax=61370.25)
        # One band on the latest night is bright enough: stays.
        bright = add_master(conn, 13.0, {'g_lsst': 22.0, 'r_lsst': 23.0},
                            {'g_lsst': 61370.3, 'r_lsst': 61370.2}, jdmax=61370.3)
        # Exactly at the limit is not fainter: stays.
        edge = add_master(conn, 14.0, {'r_lsst': tc.FAINT_LIMIT_MAG}, {'r_lsst': 61370.2}, jdmax=61370.2)
        # No usable detection at all: falls back to jdmax for staleness, never "faint".
        nomag = add_master(conn, 15.0, {}, {}, jdmax=61370.2)
        add_nights(conn, 61290, 61301 + days + 2)          # the survey observed every one of these
        add_nights(conn, 61366, 61368)

    gone = tc.deactivateUnobservedTransients.fn(engine)
    reasons = dict(zip(gone['tides_id'], gone['reason'])) if len(gone) else {}
    check(reasons.get(stale) == f'stale_{tc.DEACTIVATE_AFTER_DAYS:g}d',
          f"negative detection does not keep a stale object alive: {reasons.get(stale)}")
    check(recent not in reasons, "recent usable detection stays active")
    check(reasons.get(faint) == 'faint_alert', f"faint on the latest night -> faint_alert: {reasons.get(faint)}")
    check(bright not in reasons, "one bright band on the latest night keeps it active")
    check(edge not in reasons, f"exactly {tc.FAINT_LIMIT_MAG} is not fainter than the limit")
    check(nomag not in reasons, "no usable detection: not faint, and recent jdmax is not stale")
    check(not master(engine, stale)['active'] and master(engine, stale)['sync_pending'],
          "deactivated row is queued for 4MOST (is_active=false)")
    check(events(engine, stale, 'deactivated') == [f'stale_{tc.DEACTIVATE_AFTER_DAYS:g}d'],
          "deactivation logged in tides_events")


# ------------------------------------------------------------------ database: reactivation

def reactivation_tests(engine):
    print("updateMatchedMasters.sql (reactivation)")
    ra, oid = 50.0, '313756671823315162'
    mags, mjds = {'g_lsst': 21.0, 'r_lsst': 21.3}, {'g_lsst': 61340.2, 'r_lsst': 61341.2}
    tc.ingest_survey_targets.fn(engine, alert(oid, ra, 61341.2, mags, mjds), LSST)
    with engine.connect() as conn:
        tid = conn.execute(text("SELECT tides_id FROM tides_master WHERE ra = :ra"), {'ra': ra}).scalar()
        conn.execute(text("UPDATE tides_master SET active = FALSE, sync_pending = FALSE, last_survey_id = NULL "
                          "WHERE tides_id = :i"), {'i': tid})
        conn.commit()
    before = master(engine, tid)

    # A negative i detection: jdmax moves on, the stored positive bands are unchanged.
    tc.ingest_survey_targets.fn(engine, alert(oid, ra, 61370.2, mags, mjds), LSST)
    m = master(engine, tid)
    check(not m['active'] and not m['sync_pending'], "negative-only alert does not reactivate")
    check(m['jdmax'] == 61370.2, f"jdmax still widens: {m['jdmax']}")
    check(m['updated'] == before['updated'] and m['last_survey_id'] is None,
          "negative-only alert does not move updated / last_survey_id")
    check(events(engine, tid, 'activated') == [], "no 'activated' event")

    # A late, older positive detection (a replay or out-of-order alert): still no reactivation.
    tc.ingest_survey_targets.fn(engine, alert(oid, ra, 61370.3, {'i_lsst': 20.0}, {'i_lsst': 61339.2}), LSST)
    m = master(engine, tid)
    check(not m['active'], "an older usable detection does not reactivate")
    check(m['latest_mags'].get('i_lsst') == 20.0, "but its band is still recorded")

    # A new usable detection: reactivated, queued for 4MOST, logged.
    tc.ingest_survey_targets.fn(engine, alert(oid, ra, 61371.2, {'g_lsst': 20.5, 'r_lsst': 21.3},
                                              {'g_lsst': 61371.2, 'r_lsst': 61341.2}), LSST)
    m = master(engine, tid)
    check(m['active'] and m['sync_pending'], "new usable detection reactivates and queues the 4MOST update")
    check(m['last_survey_id'] == LSST, "last_survey_id set by the new detection")
    check(events(engine, tid, 'activated') == ['redetected'], "'activated' event, reason redetected")


def main():
    unit_tests()
    engine = test_db.test_engine()
    test_db.ensure_schema(engine)
    test_db.reset(engine)
    deactivation_tests(engine)
    test_db.reset(engine)
    reactivation_tests(engine)
    print()
    if FAILURES:
        print(f"FAILED: {len(FAILURES)} check(s)")
        sys.exit(1)
    print("PASSED")


if __name__ == '__main__':
    main()
