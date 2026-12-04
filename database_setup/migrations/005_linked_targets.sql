-- 005: S16 targets and 4MOST linked targets.
-- Every statement is idempotent: running this file twice is harmless.
--
-- 4MOST OpSys want EVERY S16 submission sent to 4MOST, even when S10 (TiDES) already has the object,
-- and the other way round. The second submission carries linked_targ_id, so OSTD makes a new target
-- that reuses the first one's object (same IAU name and ostd_u_obj_id). See tides_flows/fourmost_links.py.
--
-- S16 data lives in its own schema, s16, in this database. The S16 portal (repo tides_external_ingest)
-- writes uploads and targets there as role s16_portal, which cannot see public.*. tides-ingest sends
-- s16.targets to 4MOST with S16's own 4FS_WI key (tides_flows/fourmost_sync.py), straight after S10.

-- ---------------------------------------------------------------- tides_master
ALTER TABLE tides_master
    ADD COLUMN IF NOT EXISTS linked_targ_id BIGINT;   -- what we sent as linked_targ_id (an S16 pk_4most), or NULL
-- 'waiting_link': the S16 object at this position has a POST in flight; wait one run, then link to it.
ALTER TABLE tides_master DROP CONSTRAINT IF EXISTS tides_master_sync_state_check;
ALTER TABLE tides_master ADD CONSTRAINT tides_master_sync_state_check
    CHECK (sync_state IN ('ambiguous', 'failed', 'conflict', 'not_submittable', 'waiting_link'));

-- ---------------------------------------------------------------- tides_4most_log
-- One request log for both keys. tides_ids stays NOT NULL: it is '{}' for S16 requests.
ALTER TABLE tides_4most_log
    ADD COLUMN IF NOT EXISTS s16_target_ids BIGINT[] NOT NULL DEFAULT '{}',
    ADD COLUMN IF NOT EXISTS survey_id INT;           -- the 4MOST survey whose key made the request (15, 46)
CREATE INDEX IF NOT EXISTS idx_tides_4most_log_s16_ids ON tides_4most_log USING gin (s16_target_ids);

-- ---------------------------------------------------------------- schema s16
CREATE SCHEMA IF NOT EXISTS s16;

-- Portal users, sessions and API keys (passwords and keys are stored hashed by the portal)
CREATE TABLE IF NOT EXISTS s16.users (
    user_id              BIGSERIAL PRIMARY KEY,
    username             TEXT UNIQUE NOT NULL,
    display_name         TEXT NOT NULL,
    email                TEXT,
    password_hash        TEXT NOT NULL,
    allowed_survey_ids   INTEGER[] NOT NULL DEFAULT '{}',
    is_admin             BOOLEAN NOT NULL DEFAULT FALSE,
    is_active            BOOLEAN NOT NULL DEFAULT TRUE,
    must_change_password BOOLEAN NOT NULL DEFAULT FALSE,
    created_at           TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at           TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    last_login_at        TIMESTAMP WITH TIME ZONE
);

CREATE TABLE IF NOT EXISTS s16.sessions (
    session_token_hash TEXT PRIMARY KEY,
    user_id            BIGINT NOT NULL REFERENCES s16.users(user_id) ON DELETE CASCADE,
    expires_at         TIMESTAMP WITH TIME ZONE NOT NULL,
    created_at         TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_s16_sessions_user_id ON s16.sessions (user_id);
CREATE INDEX IF NOT EXISTS idx_s16_sessions_expires_at ON s16.sessions (expires_at);

CREATE TABLE IF NOT EXISTS s16.api_keys (
    key_id       BIGSERIAL PRIMARY KEY,
    user_id      BIGINT NOT NULL REFERENCES s16.users(user_id) ON DELETE CASCADE,
    name         TEXT NOT NULL,
    key_prefix   TEXT NOT NULL,
    key_hash     TEXT UNIQUE NOT NULL,
    is_active    BOOLEAN NOT NULL DEFAULT TRUE,
    created_at   TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    last_used_at TIMESTAMP WITH TIME ZONE,
    expires_at   TIMESTAMP WITH TIME ZONE
);
CREATE INDEX IF NOT EXISTS idx_s16_api_keys_user_id ON s16.api_keys (user_id);

-- One upload (a file or an API call) from S16
CREATE TABLE IF NOT EXISTS s16.uploads (
    upload_id       BIGSERIAL PRIMARY KEY,
    user_id         BIGINT REFERENCES s16.users(user_id) ON DELETE SET NULL,
    uploaded_by     TEXT NOT NULL,
    filename        TEXT NOT NULL,
    survey_id       INTEGER NOT NULL,                  -- the 4MOST survey (46)
    total_records   INTEGER NOT NULL DEFAULT 0,
    unique_records  INTEGER NOT NULL DEFAULT 0,
    self_duplicates INTEGER NOT NULL DEFAULT 0,        -- dropped within the same file (last one wins)
    status          TEXT NOT NULL DEFAULT 'RECEIVED',  -- RECEIVED, COMPLETED, FAILED
    created_at      TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    completed_at    TIMESTAMP WITH TIME ZONE
);

-- One S16 target: the S16 "outbox", the same pattern as tides_master (see fourmost_sync.py).
-- The portal writes the upload columns and active; tides-ingest writes the sync and 4MOST columns.
-- Status shown to S16 (derived, not stored):
--   PENDING (sync_pending, no pk_4most) -> SUBMITTED (pk_4most) -> INGESTED (ostd_targ_id);
--   sync_state says why a row is stuck (failed, conflict, not_submittable, ambiguous, waiting_link).
CREATE TABLE IF NOT EXISTS s16.targets (
    s16_target_id     BIGSERIAL PRIMARY KEY,
    upload_id         BIGINT NOT NULL REFERENCES s16.uploads(upload_id) ON DELETE RESTRICT,
    s16_object_id     TEXT,                             -- S16's own identifier, if given
    name              TEXT NOT NULL,                    -- the name sent to 4MOST
    ra                DOUBLE PRECISION NOT NULL,
    dec               DOUBLE PRECISION NOT NULL,
    raw_upload_params JSONB NOT NULL,                   -- the validated upload item (4MOST fields)
    active            BOOLEAN NOT NULL DEFAULT TRUE,    -- what S16 wants 4MOST's is_active to be
    sync_pending      BOOLEAN NOT NULL DEFAULT TRUE,    -- 4MOST still has to hear about this row
    sync_state        TEXT CHECK (sync_state IN ('ambiguous', 'failed', 'conflict', 'not_submittable', 'waiting_link')),
    sync_attempts     INT NOT NULL DEFAULT 0,
    sync_last_error   TEXT,
    pk_4most          BIGINT,                           -- 4FS_WI id, from the POST response
    linked_targ_id    BIGINT,                           -- what we sent as linked_targ_id (an S10 pk_4most), or NULL
    ostd_targ_id      BIGINT,                           -- from sync_ostd, after OSTD ingestion
    ostd_u_obj_id     BIGINT,                           -- 64-bit; JSON clients must get it as a string
    date_ingested     TIMESTAMP WITH TIME ZONE,
    submitted_at      TIMESTAMP WITH TIME ZONE,         -- when 4MOST confirmed the POST
    created_at        TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at        TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_s16_targets_upload_id ON s16.targets (upload_id);
CREATE INDEX IF NOT EXISTS idx_s16_targets_ra_dec ON s16.targets (q3c_ang2ipix(ra, dec));
CREATE INDEX IF NOT EXISTS idx_s16_targets_pk_4most ON s16.targets (pk_4most);
CREATE INDEX IF NOT EXISTS idx_s16_targets_pending ON s16.targets (s16_target_id) WHERE sync_pending;
CREATE INDEX IF NOT EXISTS idx_tides_master_linked ON tides_master (linked_targ_id) WHERE linked_targ_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_s16_targets_linked ON s16.targets (linked_targ_id) WHERE linked_targ_id IS NOT NULL;

-- What happened to an S16 target (the S16 counterpart of tides_events). event_type values:
--   4most_created, 4most_deleted, link_mismatch
CREATE TABLE IF NOT EXISTS s16.events (
    event_id      BIGSERIAL PRIMARY KEY,
    event_time    TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    s16_target_id BIGINT NOT NULL REFERENCES s16.targets(s16_target_id) ON DELETE RESTRICT,
    event_type    TEXT NOT NULL,
    reason        TEXT,
    details       JSONB,
    git_sha       TEXT,
    flow_run_id   TEXT
);
CREATE INDEX IF NOT EXISTS idx_s16_events_target ON s16.events (s16_target_id);
