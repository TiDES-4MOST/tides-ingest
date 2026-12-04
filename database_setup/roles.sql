-- roles.sql: least-privilege roles for a TiDES database. Run ONCE per database, as the admin
-- (superuser) role, AFTER setupDB.sh and migrate.sh, and again after any migration that adds tables:
--
--     psql -h <db host> -U <admin> -d <database> -v ON_ERROR_STOP=1 -f roles.sql
--
-- It is idempotent. It creates two NOLOGIN group roles and grants them exactly what they need:
--
--   tides_ingest    the Prefect flows (tides-ingest, tides-ostd-sync): read/insert/update the
--                   pipeline tables, append to the provenance tables, temporary staging tables,
--                   the name sequence. No DELETE, no TRUNCATE, no DDL.
--   tides_readonly  dashboards, the TOM, people: SELECT on everything (also on tables created later)
--                   in public, and on the S16 targets/uploads/events (not on S16's users, sessions or keys).
--   s16_portal      the S16 portal (repo tides_external_ingest): its own schema s16 only. It cannot see
--                   or change anything in public (so not tides_master), and it cannot write the 4MOST
--                   columns of s16.targets: only tides-ingest does that.
--
-- Login users are separate, so passwords never appear in this file. As the admin, in psql:
--
--     CREATE ROLE spo_4most_ingest LOGIN IN ROLE tides_ingest;
--     \password spo_4most_ingest
--     ALTER ROLE spo_4most_ingest SET statement_timeout = '15min';
--     ALTER ROLE spo_4most_ingest SET idle_in_transaction_session_timeout = '10min';
--
--     CREATE ROLE tides_reader LOGIN IN ROLE tides_readonly CONNECTION LIMIT 10;
--     \password tides_reader
--     ALTER ROLE tides_reader SET default_transaction_read_only = on;
--     ALTER ROLE tides_reader SET statement_timeout = '5min';
--
-- Then put spo_4most_ingest (not the admin) in TIDES_DB_USER/TIDES_DB_PASS of the production .env.
-- Keep the admin role for setupDB.sh, migrate.sh, this file, backups and emergencies.
-- (Role settings must be set on the LOGIN role: they are not inherited from group roles.)
--
--     CREATE ROLE s16_portal_app LOGIN IN ROLE s16_portal CONNECTION LIMIT 20;
--     \password s16_portal_app
--     ALTER ROLE s16_portal_app SET search_path = s16;
--     ALTER ROLE s16_portal_app SET statement_timeout = '1min';
--
-- Roles for the future web apps (manual-submission inbox, selection-function editor) come with
-- their migration; see the extensions integration guide.

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'tides_ingest') THEN
        CREATE ROLE tides_ingest NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'tides_readonly') THEN
        CREATE ROLE tides_readonly NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 's16_portal') THEN
        CREATE ROLE s16_portal NOLOGIN;
    END IF;
    -- TEMPORARY: the ingest stages each survey's alerts in a temporary table (sql_tasks/createStage.sql)
    EXECUTE format('GRANT CONNECT, TEMPORARY ON DATABASE %I TO tides_ingest', current_database());
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO tides_readonly, s16_portal', current_database());
END $$;

GRANT USAGE ON SCHEMA public TO tides_ingest, tides_readonly;

-- The ingest flow and sync_ostd
GRANT SELECT, INSERT, UPDATE ON tides_master TO tides_ingest;
GRANT SELECT, INSERT ON surveys, pipeline_selections, survey_nights TO tides_ingest;
GRANT SELECT, INSERT ON tides_events, tides_4most_log TO tides_ingest;          -- append-only
GRANT SELECT ON survey_ids, pipelines, schema_migrations TO tides_ingest;
GRANT SELECT ON tides_host, tides_host_catalog TO tides_ingest;
GRANT USAGE ON SEQUENCE tides_master_tides_id_seq, tides_events_event_id_seq, tides_4most_log_log_id_seq
    TO tides_ingest;
-- The naming trigger calls nextval() and, at the year rollover, setval() on tides_seq
GRANT USAGE, UPDATE ON SEQUENCE tides_seq TO tides_ingest;

-- Read-only, now and for tables the admin creates later (e.g. by future migrations)
GRANT SELECT ON ALL TABLES IN SCHEMA public TO tides_readonly;
GRANT SELECT ON ALL SEQUENCES IN SCHEMA public TO tides_readonly;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO tides_readonly;
-- pg_dump (the tides_backup login) also reads every sequence: without this, the nightly backup fails
-- after a migration that adds a sequence, until this file is run again.
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON SEQUENCES TO tides_readonly;

-- ---------------------------------------------------------------- S16 (schema s16, migration 005)
-- Nobody gets anything in s16 by default: every grant below is explicit.
REVOKE ALL ON SCHEMA s16 FROM PUBLIC;
-- s16_portal must not reach public at all (it still needs pg_catalog, which is separate).
REVOKE ALL ON SCHEMA public FROM s16_portal;

GRANT USAGE ON SCHEMA s16 TO s16_portal, tides_ingest, tides_readonly;

-- The portal: its users, sessions, keys and uploads; on targets only the upload columns and active.
GRANT SELECT, INSERT, UPDATE ON s16.users, s16.api_keys, s16.uploads TO s16_portal;
GRANT SELECT, INSERT, UPDATE, DELETE ON s16.sessions TO s16_portal;          -- logout deletes the session
GRANT SELECT ON s16.targets, s16.events TO s16_portal;
GRANT INSERT (upload_id, s16_object_id, name, ra, dec, raw_upload_params, active, sync_pending)
    ON s16.targets TO s16_portal;
GRANT UPDATE (active, sync_pending, updated_at) ON s16.targets TO s16_portal;  -- S16 switching a target on/off
GRANT USAGE ON SEQUENCE s16.users_user_id_seq, s16.api_keys_key_id_seq, s16.uploads_upload_id_seq,
    s16.targets_s16_target_id_seq TO s16_portal;

-- tides-ingest: reads S16 targets, writes only their 4MOST/sync columns, appends S16 events.
GRANT SELECT ON s16.uploads, s16.targets TO tides_ingest;
GRANT UPDATE (active, sync_pending, sync_state, sync_attempts, sync_last_error, pk_4most, linked_targ_id,
              ostd_targ_id, ostd_u_obj_id, date_ingested, submitted_at, updated_at)
    ON s16.targets TO tides_ingest;
GRANT SELECT, INSERT ON s16.events TO tides_ingest;                            -- append-only
GRANT USAGE ON SEQUENCE s16.events_event_id_seq TO tides_ingest;

-- Read-only: S16's science tables, never its users, password hashes, sessions or API keys.
GRANT SELECT ON s16.uploads, s16.targets, s16.events TO tides_readonly;
GRANT SELECT ON ALL SEQUENCES IN SCHEMA s16 TO tides_readonly;                -- pg_dump (tides_backup)

-- The nightly pg_dump must read EVERY table, including S16's users, sessions and API keys (stored
-- hashed), which tides_readonly deliberately cannot. tides_backup_all adds exactly that, and is given
-- to the tides_backup login (if it exists) so the backup keeps working after migration 005.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'tides_backup_all') THEN
        CREATE ROLE tides_backup_all NOLOGIN;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'tides_backup') THEN
        GRANT tides_backup_all TO tides_backup;
    END IF;
END $$;
GRANT USAGE ON SCHEMA s16 TO tides_backup_all;
GRANT SELECT ON ALL TABLES IN SCHEMA s16 TO tides_backup_all;
