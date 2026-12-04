-- One UPDATE per matched master (several staged alerts can match the same master).
--   * jdmin/jdmax only ever widen (LEAST/GREATEST).
--   * Per band, a magnitude/MJD/count is only taken if its MJD is NEWER than what we have
--     (tides_merge_bands), so replaying an old alert never overwrites newer data.
--   * Only a genuinely new USABLE detection may reactivate the object, move `updated`, or
--     change last_survey_id: the staged alert must carry a band magnitude (in [3, 50]) whose MJD
--     is newer than the newest band MJD we already store. A newer jdmax alone is not enough,
--     because jdmax also moves for negative difference detections (Lasair's
--     lastDiaSourceMjdTai), which never carry a magnitude. A replay changes nothing.
--   * If several alerts match one master, the band data comes from the newest of them.
-- `old` is the same row read before the update, so RETURNING can report the previous state
-- (PostgreSQL 17 has no RETURNING old.*).
WITH per_master AS (
    SELECT tides_id, MIN(jdmin) AS jdmin, MAX(jdmax) AS jdmax
    FROM tides_stage
    WHERE tides_id IS NOT NULL
    GROUP BY tides_id
),
newest AS (
    SELECT DISTINCT ON (tides_id) tides_id, survey_id, object_id, latest_mag, latest_filter, n_sources
    FROM tides_stage
    WHERE tides_id IS NOT NULL
    ORDER BY tides_id, jdmax DESC, stage_row
),
-- Newest usable band MJD in the staged alert and in the stored master (NULL when none).
-- "Usable" is the same rule as in deactivateUnobserved.sql: a numeric magnitude in [3, 50] with
-- a numeric MJD > 0. The stream plugins only ever store real, positive-flux detections.
fresh AS (
    SELECT n.tides_id,
           (SELECT max((n.latest_filter ->> m.key)::float8)
              FROM jsonb_each(n.latest_mag) m
             WHERE jsonb_typeof(m.value) = 'number'
               AND jsonb_typeof(n.latest_filter -> m.key) = 'number'
               AND (m.value #>> '{}')::float8 BETWEEN 3 AND 50
               AND (n.latest_filter ->> m.key)::float8 > 0) AS staged_mjd,
           (SELECT max((o.latest_mjd ->> m.key)::float8)
              FROM tides_master o, jsonb_each(o.latest_mags) m
             WHERE o.tides_id = n.tides_id
               AND jsonb_typeof(m.value) = 'number'
               AND jsonb_typeof(o.latest_mjd -> m.key) = 'number'
               AND (m.value #>> '{}')::float8 BETWEEN 3 AND 50
               AND (o.latest_mjd ->> m.key)::float8 > 0) AS stored_mjd
    FROM newest n
),
news AS (
    SELECT tides_id,
           COALESCE(staged_mjd > COALESCE(stored_mjd, 0), FALSE) AS is_new
    FROM fresh
)
UPDATE tides_master tm
SET jdmin        = LEAST(tm.jdmin, p.jdmin),
    jdmax        = GREATEST(tm.jdmax, p.jdmax),
    latest_mags  = tides_merge_bands(tm.latest_mags, tm.latest_mjd, n.latest_mag,    n.latest_filter),
    n_sources    = tides_merge_bands(tm.n_sources,   tm.latest_mjd, n.n_sources,     n.latest_filter),
    latest_mjd   = tides_merge_bands(tm.latest_mjd,  tm.latest_mjd, n.latest_filter, n.latest_filter),
    active       = CASE WHEN f.is_new THEN TRUE ELSE tm.active END,
    sync_pending = CASE WHEN f.is_new AND NOT tm.active THEN TRUE ELSE tm.sync_pending END,
    last_survey_id = CASE WHEN f.is_new THEN n.survey_id ELSE tm.last_survey_id END,
    updated      = CASE WHEN f.is_new THEN CURRENT_TIMESTAMP ELSE tm.updated END
FROM per_master p
JOIN newest n ON n.tides_id = p.tides_id
JOIN news f ON f.tides_id = p.tides_id
JOIN tides_master old ON old.tides_id = p.tides_id
WHERE tm.tides_id = p.tides_id
RETURNING tm.tides_id, tm.name, tm.pk_4most, tm.active,
          old.active AS old_active,
          f.is_new AS new_detection,
          n.survey_id, n.object_id AS survey_object_id;
