"""
fourmost_payload.py

WHAT we send to 4MOST for a transient, checked against the 4MOST target catalogue
specification (Target_catalog_format_specification):

  - DEC must be <= +40 and RA in [0, 359.99999999]           -> otherwise not submitted
  - MAG must be in [3, 50] and in the band named by MAG_TYPE
  - MAG_TYPE must come from 4MOST's case-sensitive whitelist  -> MAG_TYPE_FOR_BAND below
  - CADENCE 1048576 (= 2**20, SINGLE_VISIT): transients are observed in one visit
  - DATE_EARLIEST / DATE_LATEST are JD in [2459945.5, 2462501.5], or 0.
    TiDES stores MJD everywhere; convert with mjd_to_jd() here and nowhere else.

Magnitude policy (requested by 4MOST):
  - the first POST carries the BRIGHTEST usable detection from the object's most recent night
    with a usable (positive-flux, g/r/i/z or ZTF g/r) detection, with its own band
    (latest_detection below). An older band is never used, however bright it was;
  - afterwards we PATCH mag + mag_type only when the object gets brighter than a milestone
    (18, 17, 16, 15) that 4MOST has not been told about yet. Fainter: no update. Brighter
    than 15: nothing more to report.

Only pure functions here (no database, no network), so all of it can be unit tested.
"""

import json
import math

# TiDES band key (as stored in tides_master.latest_mags) -> 4MOST MAG_TYPE.
# Bands not listed here (u, y, ...) are never sent.
MAG_TYPE_FOR_BAND = {
    'g_lsst': 'LSST_g_AB',
    'r_lsst': 'LSST_r_AB',
    'i_lsst': 'LSST_i_AB',
    'z_lsst': 'LSST_z_AB',
    # 4MOST has no ZTF system. Decision (Chris): label ZTF g/r as SDSS g/r for 4MOST only;
    # the TiDES database keeps the true system (g_ztf / r_ztf).
    'g_ztf': 'SDSS_g_AB',
    'r_ztf': 'SDSS_r_AB',
}
MAG_MIN, MAG_MAX = 3.0, 50.0
RA_MAX = 359.99999999
DEC_MIN, DEC_MAX = -89.99999999, 40.0
MJD_TO_JD = 2400000.5
JD_MIN, JD_MAX = 2459945.5, 2462501.5
MAG_MILESTONES = (18.0, 17.0, 16.0, 15.0)

# Fields that are the same for every TiDES transient (unchanged from the current controller).
TRANSIENT_DEFAULTS = {
    "pmra": 0.0,
    "pmdec": 0.0,
    "epoch": 2000,
    "resolution": 1,
    "subsurvey": "tides-sn",
    "cadence": 1048576,
    "template": 'SN_spec_specid56_snt1_phase5_redshift0.169.fits',
    "ruleset": 'tides_snMay2024',
    "extent_flag": 0,
    "extent_parameter": 0,
    "extent_index": 0,
    "t_exp_d": 38.0,
    "t_exp_g": 38.0,
    "t_exp_b": 4300.,
    "t_exp_s": 4300.,
    "classification": "TRA",
}


def is_number(x):
    """True for a finite int/float (False for None, NaN, inf, strings)."""
    try:
        return x is not None and not isinstance(x, bool) and math.isfinite(float(x))
    except (TypeError, ValueError):
        return False


def mjd_to_jd(mjd):
    """MJD -> JD for 4MOST date fields. None means 'no constraint', which 4MOST writes as 0."""
    if mjd is None:
        return 0.0
    jd = float(mjd) + MJD_TO_JD
    if not JD_MIN <= jd <= JD_MAX:
        raise ValueError(f"JD {jd} (from MJD {mjd}) is outside 4MOST's allowed range {JD_MIN}-{JD_MAX}")
    return jd


def _as_dict(value):
    """jsonb columns arrive as dict (psycopg2) or str; NULL arrives as None/NaN."""
    if isinstance(value, dict):
        return value
    if isinstance(value, str) and value:
        return json.loads(value)
    return {}


def night_of(mjd):
    """The observing night an MJD belongs to: floor(mjd - 0.5), as in survey_nights."""
    return math.floor(float(mjd) - 0.5)


def latest_detection(latest_mags, latest_mjd):
    """
    The magnitude to give 4MOST, as (band, mag, mjd): the BRIGHTEST usable detection on the
    object's most recent night with a usable detection. Returns None if there is none.

    Usable: a band 4MOST understands, a magnitude in [3, 50] and an MJD > 0. The stream plugins
    only store real, positive-flux detections, so a negative difference detection never counts.
    Taking the whole night (not the single latest MJD) means the g/r/i/z visits of one night are
    compared fairly. Ties on magnitude go to the later MJD, then the band name.
    """
    mags, mjds = _as_dict(latest_mags), _as_dict(latest_mjd)
    usable = []
    for band, mag in mags.items():
        mjd = mjds.get(band)
        if band not in MAG_TYPE_FOR_BAND or not (is_number(mag) and is_number(mjd)):
            continue
        mag, mjd = float(mag), float(mjd)
        if not (MAG_MIN <= mag <= MAG_MAX) or mjd <= 0:
            continue                      # e.g. the old 56.4 placeholder
        usable.append((band, mag, mjd))
    if not usable:
        return None
    last_night = max(night_of(mjd) for _, _, mjd in usable)
    tonight = [d for d in usable if night_of(d[2]) == last_night]
    return min(tonight, key=lambda d: (d[1], -d[2], d[0]))


def checked_position(ra, dec):
    """(ra, dec, None) inside 4MOST's limits, or (None, None, reason)."""
    if not (is_number(ra) and is_number(dec)):
        return None, None, 'ra/dec missing or not finite'
    ra = min(float(ra) % 360.0, RA_MAX)
    dec = float(dec)
    if dec > DEC_MAX:
        return None, None, f'dec {dec:.5f} is north of +40 (4MOST limit)'
    if dec < DEC_MIN:
        return None, None, f'dec {dec:.8f} is below the 4MOST limit'
    return ra, dec, None


def build_transient_payload(row, survey_id, linked_targ_id=None):
    """
    The POST payload for one tides_master row (dict-like).
    linked_targ_id: the other survey's target for the same object (see fourmost_links.py), or None.
    Returns (payload, None) or (None, reason_it_cannot_be_submitted).
    """
    ra, dec, reason = checked_position(row.get('ra'), row.get('dec'))
    if reason:
        return None, reason
    detection = latest_detection(row.get('latest_mags'), row.get('latest_mjd'))
    if detection is None:
        return None, 'no valid detection magnitude (4MOST needs MAG in [3, 50] with a known band)'
    band, mag, _ = detection

    payload = dict(TRANSIENT_DEFAULTS)
    payload.update({
        "uploadedfor_survey_id": int(survey_id),
        "name": str(row['name']),
        "ra": ra,
        "dec": dec,
        "mag": round(mag, 3),
        "mag_type": MAG_TYPE_FOR_BAND[band],
        "is_active": True,
    })
    if linked_targ_id is not None:          # only sent when set: NULL is 4MOST's default
        payload["linked_targ_id"] = int(linked_targ_id)
    return payload, None


# ---------------------------------------------------------------- S16

# The 4MOST transient fields an S16 upload may set (from the 4FS_WI target format). Anything
# else in the upload (e.g. s16_object_id) is kept in s16.targets but never sent.
S16_FIELDS = {
    "pmra", "pmdec", "epoch", "parallax", "resolution", "cadence", "template", "ruleset",
    "redshift_estimate", "redshift_error", "extent_flag", "extent_parameter", "extent_index",
    "mag", "mag_err", "mag_type", "reddening", "date_earliest", "date_latest",
    "t_exp_d", "t_exp_g", "t_exp_b", "t_exp_s", "template_redshift",
    "cal_mag_blue", "cal_mag_green", "cal_mag_red", "cal_mag_err_blue", "cal_mag_err_green",
    "cal_mag_err_red", "cal_mag_id_blue", "cal_mag_id_green", "cal_mag_id_red",
    "classification", "completeness",
}
# S16's subsurveys in 4MOST (survey 46). 4MOST has no "s16": the first live S16 POST with it
# (2026-12-10) got an HTML "Internal error 500" page. S16 chooses one per target in its upload.
S16_SUBSURVEYS = ("T_TDE", "T_TDEHOST")
S16_REQUIRED = ("template", "ruleset", "mag", "mag_type")


def build_s16_payload(row, survey_id, linked_targ_id=None):
    """
    The POST payload for one s16.targets row (dict-like): S16's own upload fields, with the
    fields TiDES is responsible for forced (survey id, name, position, is_active).
    S16 chooses subsurvey, template, ruleset, cadence, exposure times etc.; nothing is defaulted.
    We only check what 4MOST would certainly refuse; the subsurvey must be one of S16_SUBSURVEYS. Returns (payload, None) or (None, reason_it_cannot_be_submitted).
    """
    ra, dec, reason = checked_position(row.get('ra'), row.get('dec'))
    if reason:
        return None, reason
    params = _as_dict(row.get('raw_upload_params'))
    subsurvey = params.get('subsurvey')
    if subsurvey not in S16_SUBSURVEYS:
        return None, f'subsurvey {subsurvey!r} is not one of {", ".join(S16_SUBSURVEYS)}'
    missing = [f for f in S16_REQUIRED if params.get(f) in (None, '')]
    if missing:
        return None, f'missing {", ".join(missing)} (needed by 4MOST)'
    if not (is_number(params['mag']) and MAG_MIN <= float(params['mag']) <= MAG_MAX):
        return None, f'mag {params["mag"]!r} is not in [3, 50]'
    if not row.get('name'):
        return None, 'no name'

    payload = {k: v for k, v in params.items() if k in S16_FIELDS and v is not None}
    payload.update({
        "uploadedfor_survey_id": int(survey_id),
        "subsurvey": subsurvey,
        "name": str(row['name']),
        "ra": ra,
        "dec": dec,
        "is_active": True,
    })
    if linked_targ_id is not None:
        payload["linked_targ_id"] = int(linked_targ_id)
    return payload, None


def milestone_mag_update(row):
    """
    The PATCH {mag, mag_type} owed to 4MOST, or None.

    Owed when latest_detection() (the brightest on the most recent night) is at or brighter than a milestone (18/17/16/15) that is
    brighter than the magnitude 4MOST already has (row['mag_4most']; unknown counts as faint).
    """
    detection = latest_detection(row.get('latest_mags'), row.get('latest_mjd'))
    if detection is None:
        return None
    band, mag, _ = detection
    sent = float(row['mag_4most']) if is_number(row.get('mag_4most')) else 99.0
    if any(mag <= milestone < sent for milestone in MAG_MILESTONES):
        return {"mag": round(mag, 3), "mag_type": MAG_TYPE_FOR_BAND[band]}
    return None
