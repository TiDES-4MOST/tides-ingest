"""
fourmost_links.py

Linking S10 (TiDES, tides_master) and S16 (s16.targets) submissions of the same object.

4MOST OpSys want every S16 submission sent to 4MOST, even when S10 already has the object, and the
other way round. The second submission carries `linked_targ_id`: OSTD then creates a new target for
it but reuses the first target's object (same IAU name, same ostd_u_obj_id, same properties).

The rules (one place, so they are easy to change):

  partner      the other survey's row closest to this one within MATCH_RADIUS_ARCSEC (1"),
               preferring rows that already have a 4MOST id.
  link         partner has a pk_4most  -> send linked_targ_id = link_value(partner).
  wait         partner has a POST in flight ('ambiguous': we'll know next run), or partner is
               about to be POSTed earlier in the run order (S10 goes before S16 in every run)
               -> this row becomes sync_state 'waiting_link' and is tried again next run.
  none         no partner, or the partner will never get an id (failed, not submittable,
               inactive and never sent, ...) -> send without a link.

Why only the earlier survey is waited for: S10 is sent first in every run, so an S16 row can wait
for its S10 partner and link to it in the same run. If S10 also waited for pending S16 rows, two
new rows could wait for each other for ever. 'ambiguous' is always waited for: it resolves by
itself (fourmost_sync.reconcile_ambiguous), whatever the other row does.

ASSUMPTION, NOT YET CONFIRMED BY 4MOST (Chris, 2026-12-04): linked_targ_id takes the partner's
4FS_WI id (`id` in the POST response, our pk_4most), which we get immediately. Jake's email says
"same format as the ostd_targ_id"; if 4MOST answers that it must be the OSTD targ_id, change
link_value() to use ostd_targ_id and make link_decision() wait until the partner has one.
check_linked_objects() is the safety net: after OSTD ingestion both targets of a correct link
share one ostd_u_obj_id.

CONFIRMED BY 4MOST (2026-12): a target may be linked to an inactive target or to one that is itself
linked (link_decision links to any partner with a pk_4most, active or not), and the two targets stay
independent for is_active and mag PATCHes.
"""

import pandas as pd
from sqlalchemy import text

import provenance

MATCH_RADIUS_ARCSEC = 1.0


def find_partner(conn, other, ra, dec):
    """
    The other survey's row for the object at (ra, dec), as a dict, or None.
    `other` is a fourmost_sync.Outbox (its table and id column are fixed constants, never input).
    """
    if ra is None or dec is None or pd.isna(ra) or pd.isna(dec):
        return None
    row = conn.execute(text(f"""
        SELECT {other.id_col} AS row_id, pk_4most, active, sync_pending, sync_state,
               q3c_dist(ra, dec, :ra, :dec) * 3600.0 AS dist_arcsec
        FROM {other.table}
        WHERE q3c_radial_query(ra, dec, :ra, :dec, :radius)
        ORDER BY (pk_4most IS NULL), dist_arcsec
        LIMIT 1"""), {'ra': float(ra), 'dec': float(dec), 'radius': MATCH_RADIUS_ARCSEC / 3600.0}).mappings().first()
    return None if row is None else {**dict(row), 'survey': other.key, 'order': other.order}


def link_value(partner):
    """What we send as linked_targ_id. The one line to change if 4MOST wants the OSTD targ_id."""
    return int(partner['pk_4most'])


def link_decision(partner, this_order):
    """
    ('link', linked_targ_id, reason) | ('wait', None, reason) | ('none', None, reason).
    this_order: the run order of the survey being sent (S10 = 1, S16 = 2).
    """
    if partner is None:
        return 'none', None, None
    who = f"{partner['survey']} row {partner['row_id']}"
    if partner['pk_4most'] is not None and not pd.isna(partner['pk_4most']):
        return 'link', link_value(partner), f"linked to {who} (pk_4most {int(partner['pk_4most'])})"
    if partner['sync_state'] == 'ambiguous':
        return 'wait', None, f"waiting for {who}: its POST outcome is not known yet"
    if (partner['order'] < this_order and partner['active'] and partner['sync_pending']
            and partner['sync_state'] in (None, 'waiting_link')):
        return 'wait', None, f"waiting for {who} to be sent first"
    return 'none', None, f"{who} is at this position but will not get a 4MOST id (sent unlinked)"


def check_linked_objects(conn):
    """
    After sync_ostd: every linked S10/S16 pair must share one ostd_u_obj_id. A pair that does not
    gets a 'link_mismatch' event on both sides (once). Returns the new mismatches as a DataFrame.
    """
    pairs = pd.read_sql(text("""
        WITH pairs AS (
            SELECT t.tides_id, s.s16_target_id, 's16_linked_to_s10' AS direction
            FROM s16.targets s JOIN tides_master t ON s.linked_targ_id = t.pk_4most
            UNION
            SELECT t.tides_id, s.s16_target_id, 's10_linked_to_s16'
            FROM tides_master t JOIN s16.targets s ON t.linked_targ_id = s.pk_4most
        )
        SELECT p.tides_id, p.s16_target_id, p.direction,
               t.ostd_u_obj_id::text AS s10_u_obj_id, s.ostd_u_obj_id::text AS s16_u_obj_id
        FROM pairs p
        JOIN tides_master t ON t.tides_id = p.tides_id
        JOIN s16.targets s ON s.s16_target_id = p.s16_target_id
        WHERE t.ostd_u_obj_id IS NOT NULL AND s.ostd_u_obj_id IS NOT NULL
          AND t.ostd_u_obj_id <> s.ostd_u_obj_id
          AND NOT EXISTS (SELECT 1 FROM tides_events e
                          WHERE e.tides_id = p.tides_id AND e.event_type = 'link_mismatch'
                            AND e.details ->> 's16_target_id' = p.s16_target_id::text)"""), conn)
    rows = pairs.to_dict('records')
    if rows:
        for r in rows:
            details = {k: r[k] for k in ('tides_id', 's16_target_id', 'direction', 's10_u_obj_id', 's16_u_obj_id')}
            provenance.log_events(conn, [r], 'link_mismatch', details=details)
            provenance.log_s16_events(conn, [r], 'link_mismatch', details=details)
            print(f"!!! LINK MISMATCH: tides_id {r['tides_id']} (ostd_u_obj_id {r['s10_u_obj_id']}) and "
                  f"s16_target_id {r['s16_target_id']} ({r['s16_u_obj_id']}) were linked but are different objects")
    conn.commit()
    return pairs
