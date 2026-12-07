# TiDES database: example queries

Example SQL for looking inside the TiDES database (`spo_4most_tides`). Every query here has been run against the TiDES schema. They are grouped by the question they answer.

- **Sections 1–6 only read.** They are safe to run at any time, ideally as a read-only login (a member of `tides_readonly`).
- **Section 7 changes data.** It needs the database admin role. Read it fully before running anything in it.

The pipeline itself is described in [USER_GUIDE.md](USER_GUIDE.md). The relevant sections are §7 (ingest), §7.9 (deactivation) and §8 (4MOST).

---

## 0. Before you start

### Connecting and psql tips

```text
psql -h <db-host> -U <your-read-only-login> -d spo_4most_tides
```

| psql command | What it does |
|---|---|
| `\x auto` | Shows wide rows vertically, one field per line, when they don't fit. |
| `\pset format aligned` | Gives normal table output. |
| `\copy (SELECT ...) TO 'out.csv' CSV HEADER` | Saves a query's result to a CSV file on *your* machine. |
| `\d tides_master` | Lists a table's columns. |

### The tables you will use most

| Table | One row per | Key columns |
|---|---|---|
| `tides_master` | TiDES object (transient) | `tides_id`, `name` (TiDES name), `ra`, `dec`, `active`, `latest_mags`, `latest_mjd`, `jdmin`, `jdmax`, `pk_4most`, `mag_4most`, `sync_pending`, `sync_state` |
| `surveys` | (object, survey) pair | `tides_id`, `source_survey_id`, `transient_name` (the survey's own id; for LSST, the `diaObjectId`) |
| `survey_ids` | survey | `survey_id`, `survey_name` (`LSST` = 1, `ZTF` = 2, ...) |
| `tides_events` | thing that happened to an object | `tides_id`, `event_time`, `event_type`, `reason`, `survey_object_id`, `details` |
| `survey_nights` | night a survey sent us alerts | `survey_id`, `night` |
| `tides_4most_log` | request to the 4MOST API | `request_time`, `method`, `outcome`, `tides_ids`, `payload`, `response_text` |
| `schema_migrations` | applied database migration | `version`, `applied_at` |

### Concepts the queries rely on

**Dates.** All dates are **MJD**.
- `jdmin` and `jdmax` hold MJD too, despite their names.
- To get today's MJD: `extract(epoch FROM now())/86400 + 40587`.

**Nights.** An observing night is `floor(mjd - 0.5)`, Rubin's `dayObs` convention.

**Magnitudes per band.** They are stored as JSON.
- `latest_mags` is `{"g_lsst": 21.3, "r_lsst": 20.9, ...}`.
- `latest_mjd` is `{"g_lsst": 61370.2, ...}`: when each band's magnitude was measured.
- **Only real, positive-flux detections are stored.** For LSST that means g, r, i and z.

**`jdmax` is not the newest magnitude.** `jdmax` is the latest detection of *any* kind, including **negative** difference detections (Lasair's `lastDiaSourceMjdTai`). Those carry no magnitude.

**The pipeline's magnitude rule.** The pipeline uses the **brightest band on the most recent night that has a usable detection**. It uses this for staleness, the faint rule, reactivation, and the magnitude it sends to 4MOST.

**4MOST state.**

| Column | Meaning |
|---|---|
| `pk_4most` | 4MOST's id for the target. It is NULL until we have sent the target. |
| `mag_4most` | The magnitude 4MOST currently has. |
| `sync_pending` | TRUE means the next run will send something: a POST if `pk_4most` is NULL, otherwise a PATCH. |
| `sync_state` | NULL when all is well; otherwise `ambiguous`, `failed`, `conflict`, `not_submittable` or `waiting_link`. |

**Reading JSON values.** Two snippets recur throughout this document:
- `jsonb_each(latest_mags)` turns the JSON into one row per band.
- `(value #>> '{}')::float8` turns a JSON number into a number.

---

## 1. Looking at transients

### 1.1 Active transients: names, Lasair links, magnitude and band

This is the main query. It shows each active object with its TiDES name, its survey id and Lasair link, and the magnitude the pipeline uses (band, magnitude, MJD). It also shows what 4MOST has, and every stored band.

```sql
SELECT t.tides_id,
       t.name                                         AS tides_name,
       si.survey_name,
       s.transient_name                               AS survey_object_id,
       CASE WHEN si.survey_name = 'LSST'
            THEN 'https://lasair.lsst.ac.uk/objects/' || s.transient_name || '/' END AS lasair_url,
       newest.band,
       round(newest.mag::numeric, 2)                  AS mag,
       round(newest.mjd::numeric, 3)                  AS mag_mjd,
       round(t.mag_4most::numeric, 2)                 AS mag_4most,
       t.latest_mags                                  AS all_band_mags,
       t.latest_mjd                                   AS all_band_mjds
FROM tides_master t
LEFT JOIN surveys s     ON s.tides_id = t.tides_id
LEFT JOIN survey_ids si ON si.survey_id = s.source_survey_id
LEFT JOIN LATERAL (
    -- brightest usable band on the most recent night (the pipeline's rule)
    SELECT d.band, d.mag, d.mjd
    FROM (SELECT m.key AS band,
                 (m.value #>> '{}')::float8 AS mag,
                 (t.latest_mjd ->> m.key)::float8 AS mjd
          FROM jsonb_each(t.latest_mags) m
          WHERE jsonb_typeof(m.value) = 'number'
            AND jsonb_typeof(t.latest_mjd -> m.key) = 'number') d
    WHERE d.mag BETWEEN 3 AND 50 AND d.mjd > 0
    ORDER BY floor(d.mjd - 0.5) DESC, d.mag ASC, d.mjd DESC
    LIMIT 1
) newest ON TRUE
WHERE t.active
ORDER BY newest.mag ASC NULLS LAST;
```

**How it works**
- `LEFT JOIN surveys` / `survey_ids` adds each survey's own name for the object.
  - An object seen by two surveys gives two rows.
  - Only LSST rows get a Lasair link.
- `LEFT JOIN LATERAL (...)` runs a small subquery **for each object**.
  - It turns the band JSON into rows and keeps the usable ones.
  - It sorts them by night (newest first), then by magnitude (brightest first), and keeps the first.
- **`mag` and `mag_4most` can differ.** After the first POST, 4MOST is only told a new magnitude when the object gets brighter than 18, 17, 16 or 15.

**Variations**
- **Only the 20 brightest:** add `LIMIT 20` at the end.
- **LSST only:** change `LEFT JOIN surveys` and `LEFT JOIN survey_ids` to `JOIN`, and add `AND si.survey_name = 'LSST'` to the `WHERE`.

### 1.2 The 20 brightest active LSST objects

This is 1.1 cut down to LSST objects, the 20 brightest.

```sql
SELECT t.tides_id,
       t.name                                   AS tides_name,
       newest.band,
       round(newest.mag::numeric, 2)            AS mag,
       round(t.mag_4most::numeric, 2)           AS mag_4most,   -- NULL if not sent yet
       t.pk_4most,
       'https://lasair.lsst.ac.uk/objects/' || s.transient_name || '/' AS lasair_url
FROM tides_master t
JOIN surveys    s  ON s.tides_id = t.tides_id
JOIN survey_ids si ON si.survey_id = s.source_survey_id AND si.survey_name = 'LSST'
JOIN LATERAL (
    SELECT d.band, d.mag
    FROM (SELECT m.key AS band, (m.value #>> '{}')::float8 AS mag, (t.latest_mjd ->> m.key)::float8 AS mjd
          FROM jsonb_each(t.latest_mags) m
          WHERE jsonb_typeof(m.value) = 'number' AND jsonb_typeof(t.latest_mjd -> m.key) = 'number') d
    WHERE d.mag BETWEEN 3 AND 50 AND d.mjd > 0
    ORDER BY floor(d.mjd - 0.5) DESC, d.mag ASC, d.mjd DESC
    LIMIT 1
) newest ON TRUE
WHERE t.active
ORDER BY newest.mag
LIMIT 20;
```

### 1.3 The full history of one object

Every alert, creation, (de)activation and 4MOST event for one object, oldest first. Change `56` to the `tides_id` you want.

```sql
SELECT e.event_time,
       e.event_type,                                  -- alert, created, selected, activated,
       e.reason,                                      -- deactivated, 4most_created, 4most_mag_update, ...
       e.survey_object_id,
       round((e.details ->> 'jdmax')::numeric, 3)     AS alert_jdmax,
       e.details -> 'latest_mag'                      AS alert_band_mags
FROM tides_events e
WHERE e.tides_id = 56
ORDER BY e.event_time, e.event_id;
```

**Reading the result**
- **`alert` rows:** one per Lasair alert that touched the object, with the band magnitudes that alert carried.
- **`deactivated` rows:** say why, either `stale_10d` or `faint_alert`.
- **`activated` rows:** say `redetected`.

### 1.4 How many objects are active, and why the others are not

```sql
SELECT active, count(*) FROM tides_master GROUP BY active;

-- the latest deactivation reason of each inactive object
SELECT reason, count(*)
FROM (SELECT DISTINCT ON (e.tides_id) e.reason
      FROM tides_events e JOIN tides_master t USING (tides_id)
      WHERE NOT t.active AND e.event_type = 'deactivated'
      ORDER BY e.tides_id, e.event_time DESC) last
GROUP BY reason;
```

---

## 2. What goes to 4MOST

### 2.1 What the next run will send

```sql
SELECT count(*) FILTER (WHERE pk_4most IS NULL)     AS new_targets,   -- POST
       count(*) FILTER (WHERE pk_4most IS NOT NULL) AS updates        -- PATCH (e.g. is_active=false)
FROM tides_master
WHERE sync_pending;
```

### 2.2 The same, object by object, with each survey's name

```sql
SELECT m.tides_id,
       m.name                          AS tides_name,
       CASE WHEN m.pk_4most IS NULL THEN 'new (POST)' ELSE 'update (PATCH)' END AS action,
       m.active,
       round(m.ra::numeric, 6)         AS ra,
       round(m.dec::numeric, 6)        AS dec,
       si.survey_name,
       s.transient_name,               -- the survey's own id (for LSST: the diaObjectId)
       CASE WHEN si.survey_name = 'LSST'
            THEN 'https://lasair.lsst.ac.uk/objects/' || s.transient_name || '/' END AS lasair_url
FROM tides_master m
LEFT JOIN surveys    s  ON s.tides_id = m.tides_id
LEFT JOIN survey_ids si ON si.survey_id = s.source_survey_id
WHERE m.sync_pending
ORDER BY m.tides_id, si.survey_name;
```

For **only active LSST objects**, use inner joins and add filters:

```sql
SELECT m.tides_id,
       m.name                          AS tides_name,
       CASE WHEN m.pk_4most IS NULL THEN 'new (POST)' ELSE 'update (PATCH)' END AS action,
       s.transient_name                AS lsst_dia_object_id,
       'https://lasair.lsst.ac.uk/objects/' || s.transient_name || '/' AS lasair_url
FROM tides_master m
JOIN surveys    s  ON s.tides_id = m.tides_id
JOIN survey_ids si ON si.survey_id = s.source_survey_id
WHERE m.sync_pending
  AND m.active
  AND si.survey_name = 'LSST'
ORDER BY m.tides_id;
```

### 2.3 What the pipeline sent to 4MOST in the last hour

Every request to 4MOST is logged in `tides_4most_log`. A healthy run shows POST/PATCH `ok`, and no `rejected` or `ambiguous`.

```sql
SELECT method, outcome, count(*)
FROM tides_4most_log
WHERE request_time > now() - interval '1 hour'
GROUP BY 1, 2
ORDER BY 1, 2;
```

To see the payloads themselves (here the last five):

```sql
SELECT request_time, method, outcome, status_code,
       cardinality(tides_ids)  AS n_objects,
       left(payload::text, 300) AS payload_start,
       left(response_text, 200) AS response_start
FROM tides_4most_log
ORDER BY request_time DESC
LIMIT 5;
```

When `FOURMOST_MODE=dry_run`, nothing is sent and the outcome is `dry_run`. Add `WHERE outcome = 'dry_run'` to see what *would* have been sent.

### 2.4 Is everything in sync?

```sql
-- overall
SELECT count(*) FILTER (WHERE pk_4most IS NOT NULL)  AS in_4most,
       count(*) FILTER (WHERE sync_pending)          AS waiting_to_send,
       count(*) FILTER (WHERE sync_state IS NOT NULL) AS problems
FROM tides_master;

-- the problems, with 4MOST's error message
SELECT tides_id, name, pk_4most, sync_state, sync_attempts, sync_last_error
FROM tides_master
WHERE sync_state IS NOT NULL
ORDER BY tides_id;
```

### 2.5 Objects whose 4MOST magnitude is fainter than 22.5

These show the stored bands next to `mag_4most`, which helps to see where a magnitude came from.

```sql
SELECT m.tides_id, m.name, m.mag_4most, m.active,
       m.latest_mags, m.latest_mjd,
       s.transient_name AS lsst_dia_object_id
FROM tides_master m
LEFT JOIN surveys    s  ON s.tides_id = m.tides_id
LEFT JOIN survey_ids si ON si.survey_id = s.source_survey_id AND si.survey_name = 'LSST'
WHERE m.mag_4most > 22.5
ORDER BY m.mag_4most DESC;
```

---

## 3. The survey clock and deactivation

An active object is switched off when:
- **stale:** the survey has observed on more than 10 nights since the object's newest usable detection; or
- **faint:** every usable detection on its most recent night is fainter than 22.5.

The "nights" are those in `survey_nights`. A night only counts if the survey actually sent us alerts that night, so bad weather and downtime don't age objects. The full rule is in USER_GUIDE.md §7.9.

### 3.1 Which nights each survey has observed

```sql
SELECT survey_id, count(*) AS nights, min(night) AS first_night, max(night) AS last_night
FROM survey_nights
GROUP BY survey_id;
```

### 3.2 Preview: what the next run will deactivate

This is the pipeline's own rule (`sql_tasks/deactivateUnobserved.sql`), written as a read-only `SELECT`.

```sql
SELECT t.tides_id, t.name, t.pk_4most,
       newest.night, newest.brightest_mag,
       age.n AS nights_since,
       CASE WHEN age.n > 10 THEN 'stale_10d' ELSE 'faint_alert' END AS reason
FROM tides_master t
LEFT JOIN LATERAL (
    -- the most recent night with a usable detection: its newest MJD and brightest magnitude
    SELECT floor(d.mjd - 0.5) AS night, max(d.mjd) AS mjd, min(d.mag) AS brightest_mag
    FROM (SELECT (m.value #>> '{}')::float8 AS mag, (t.latest_mjd ->> m.key)::float8 AS mjd
          FROM jsonb_each(t.latest_mags) m
          WHERE jsonb_typeof(m.value) = 'number' AND jsonb_typeof(t.latest_mjd -> m.key) = 'number') d
    WHERE d.mag BETWEEN 3 AND 50 AND d.mjd > 0
    GROUP BY 1 ORDER BY 1 DESC LIMIT 1) newest ON TRUE
CROSS JOIN LATERAL (
    -- observed nights since then (or calendar days, for rows with no last_survey_id)
    SELECT CASE WHEN t.last_survey_id IS NULL
                THEN extract(epoch FROM now())/86400 + 40587 - COALESCE(newest.mjd, t.jdmax)
                ELSE (SELECT count(*) FROM survey_nights n
                      WHERE n.survey_id = t.last_survey_id
                        AND n.night > COALESCE(newest.night, floor(t.jdmax - 0.5))) END AS n) age
WHERE t.active AND (age.n > 10 OR newest.brightest_mag > 22.5)
ORDER BY reason, nights_since DESC;
```

The `10` and `22.5` are `DEACTIVATE_AFTER_DAYS` and `FAINT_LIMIT_MAG` in `tides_flows/tides_controller.py`. Change them here if those change.

### 3.3 What the last run deactivated

```sql
SELECT reason, count(*)
FROM tides_events
WHERE event_type = 'deactivated'
  AND event_time > now() - interval '2 hours'
GROUP BY reason;
```

The same for reactivations: use `event_type = 'activated'`, where the reason is `redetected`.

### 3.4 Nights since detection, for a few objects

This compares `jdmax` (any detection, including negative ones) with the newest **usable** detection. A large gap means the object's recent detections were negative.

```sql
SELECT t.tides_id, t.name, t.last_survey_id,
       round(t.jdmax::numeric, 2)                       AS jdmax,
       round(x.newest_mag_mjd::numeric, 2)              AS newest_usable_mjd,
       (SELECT count(*) FROM survey_nights n
         WHERE n.survey_id = t.last_survey_id
           AND n.night > floor(x.newest_mag_mjd - 0.5)) AS nights_since_usable,
       round((extract(epoch FROM now())/86400 + 40587 - x.newest_mag_mjd)::numeric, 1) AS days_since_usable
FROM tides_master t
CROSS JOIN LATERAL (SELECT max((value #>> '{}')::float8) AS newest_mag_mjd
                    FROM jsonb_each(t.latest_mjd)) x
WHERE t.tides_id IN (56, 433, 488, 585);
```

---

## 4. Data-quality checks

### 4.1 Active objects whose newest magnitude is much older than their last detection

This is the check that found the negative-detection problem in December 2026: `jdmax` moved on while the magnitudes stayed old. Since the fix such objects are deactivated, so this count should stay at or near 0.

```sql
SELECT count(*)                                                   AS active,
       count(*) FILTER (WHERE t.jdmax - x.newest_mag_mjd > 10)    AS mags_older_than_10d,
       count(*) FILTER (WHERE x.newest_mag_mjd IS NULL)           AS no_usable_mag
FROM tides_master t
CROSS JOIN LATERAL (SELECT max((value #>> '{}')::float8) AS newest_mag_mjd
                    FROM jsonb_each(t.latest_mjd)) x
WHERE t.active;
```

The objects themselves, with Lasair links:

```sql
SELECT t.tides_id, t.name, t.pk_4most, t.mag_4most,
       round((t.jdmax - x.newest_mag_mjd)::numeric, 1) AS mag_age_vs_last_detection_d,
       'https://lasair.lsst.ac.uk/objects/' || s.transient_name || '/' AS lasair_url
FROM tides_master t
CROSS JOIN LATERAL (SELECT max((value #>> '{}')::float8) AS newest_mag_mjd
                    FROM jsonb_each(t.latest_mjd)) x
JOIN surveys    s  ON s.tides_id = t.tides_id
JOIN survey_ids si ON si.survey_id = s.source_survey_id AND si.survey_name = 'LSST'
WHERE t.active AND t.jdmax - x.newest_mag_mjd > 10
ORDER BY mag_age_vs_last_detection_d DESC;
```

---

## 5. Checking the database itself

### 5.1 Which migrations are applied

```sql
SELECT version, applied_at FROM schema_migrations ORDER BY version;
```

### 5.2 Row counts across the main tables

This is useful after a wipe, when everything except `survey_ids` and `pipelines` should be 0.

```sql
SELECT (SELECT count(*) FROM tides_master)        AS objects,
       (SELECT count(*) FROM surveys)             AS survey_links,
       (SELECT count(*) FROM tides_events)        AS events,
       (SELECT count(*) FROM pipeline_selections) AS selections,
       (SELECT count(*) FROM survey_nights)       AS survey_nights,
       (SELECT count(*) FROM tides_4most_log)     AS fourmost_log,
       (SELECT count(*) FROM survey_ids)          AS survey_ids_kept,
       (SELECT count(*) FROM pipelines)           AS pipelines_kept;
```

### 5.3 Has anything gone to 4MOST yet?

Use this before going live, when both answers should be "nothing".

```sql
SELECT count(*) FROM tides_master WHERE pk_4most IS NOT NULL;           -- want 0
SELECT method, outcome, count(*) FROM tides_4most_log GROUP BY 1, 2;    -- want only dry_run (and GETs)
```

---

## 6. On the Lasair side

This one is not run in our database. It goes in Lasair's own SQL query page or API, and it compares what Lasair holds for one object with what we stored. A negative `<band>_psfFlux` is a negative difference detection; our pipeline ignores it.

```sql
SELECT diaObjectId, lastDiaSourceMjdTai, latest_psfFlux,
       g_psfFlux, g_latestMJD, r_psfFlux, r_latestMJD,
       i_psfFlux, i_latestMJD, z_psfFlux, z_latestMJD
FROM objects
WHERE diaObjectId = 313756671823315162
```

Flux is in nJy. To convert to a magnitude: `mag = -2.5 * log10(flux) + 31.4`. For example, 3630.78 nJy is magnitude 22.5.

---

## 7. ⚠️ Changing data (admin only)

The pipeline is the only thing that should normally write to these tables. This section is for deliberate resets. **Never run it on production without first pausing the schedules and taking a backup**, as described below.

### 7.1 Wipe all transients and start again

Use this, for example, after changing the Lasair filter during testing. It keeps `survey_ids`, `pipelines` and the S16 schema.

**Before you start:**
1. Check that 4MOST holds **none** of the targets, using 5.3 and `qmost_db_utils/remove_4most_targets.py` without `--yes`. Otherwise the 4MOST targets lose their link to our rows.
2. On the Prefect machine, pause both deployment schedules and run a fresh database backup (`sudo systemctl start tides-db-backup`).
3. Reset the Kafka consumer group if you want the alerts read again (`LASAIR_LSST_GROUP_ID`; see USER_GUIDE.md).

**Then, as the database admin role:**

```sql
BEGIN;
TRUNCATE tides_master RESTART IDENTITY CASCADE;  -- also empties surveys, pipeline_selections,
                                                 -- tides_events, tides_host (all reference it)
TRUNCATE survey_nights, tides_4most_log RESTART IDENTITY;
ALTER SEQUENCE tides_seq RESTART WITH 0;         -- TiDES names start again from the first one
COMMIT;
```

**Afterwards:**
1. Check that the counts in 5.2 are 0.
2. Resume the schedules.
