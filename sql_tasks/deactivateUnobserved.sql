-- Deactivate active objects, judged on their USABLE detections only: band magnitudes in
-- [3, 50] with an MJD (latest_mags / latest_mjd; the stream plugins only store real,
-- positive-flux detections). jdmax is NOT used when there is a usable detection, because it also
-- moves for negative difference detections (Lasair's lastDiaSourceMjdTai).
--   (a) stale: the survey that made the last usable detection has observed on more than :days
--       further nights since the night of the newest usable detection (survey_nights), or, for
--       rows with no last_survey_id, more than :days calendar days have passed (wall clock);
--   (b) faint: every usable detection on the object's most recent usable night is fainter
--       than :faint_mag (an older, brighter band does not keep it alive).
-- A night is floor(mjd - 0.5), as in recordHeartbeat.sql. Rows with no usable detection at all
-- fall back to jdmax for (a) and are never deactivated by (b).
UPDATE tides_master tm
SET active = FALSE,
    sync_pending = TRUE
FROM (
    SELECT t.tides_id,
           CASE WHEN age.n > :days THEN :stale_reason ELSE 'faint_alert' END AS reason,
           age.n AS nights_since_detection
    FROM tides_master t
    -- The most recent night with a usable detection: its newest MJD and its brightest magnitude.
    LEFT JOIN LATERAL (
        SELECT floor(d.mjd - 0.5) AS night, max(d.mjd) AS mjd, min(d.mag) AS brightest_mag
        FROM (SELECT (m.value #>> '{}')::float8 AS mag, (t.latest_mjd ->> m.key)::float8 AS mjd
              FROM jsonb_each(t.latest_mags) m
              WHERE jsonb_typeof(m.value) = 'number'
                AND jsonb_typeof(t.latest_mjd -> m.key) = 'number') d
        WHERE d.mag BETWEEN 3 AND 50 AND d.mjd > 0
        GROUP BY 1
        ORDER BY 1 DESC
        LIMIT 1
    ) newest ON TRUE
    CROSS JOIN LATERAL (
        SELECT CASE WHEN t.last_survey_id IS NULL THEN :now_mjd - COALESCE(newest.mjd, t.jdmax)
                    ELSE (SELECT count(*) FROM survey_nights n
                          WHERE n.survey_id = t.last_survey_id
                            AND n.night > COALESCE(newest.night, floor(t.jdmax - 0.5))) END AS n
    ) age
    WHERE t.active
      AND (age.n > :days OR newest.brightest_mag > :faint_mag)
) d
WHERE tm.tides_id = d.tides_id
RETURNING tm.tides_id, tm.name, tm.pk_4most, d.reason, d.nights_since_detection AS days_since_detection;
