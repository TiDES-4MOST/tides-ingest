"""
test_db.py

Shared helpers for the integration test scripts: a guarded connection to a LOCAL test database,
schema set-up (base files + every migration not yet applied), and a reset between tests.

Never points at production: the database must be local and its name must contain 'test' or 'mock',
and TIDES_ENV must not be 'production'.
"""

import os
import sys

import sqlalchemy
from dotenv import load_dotenv

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SETUP_DIR = os.path.join(ROOT, 'database_setup')
BASE_FILES = ['createMasterTable.sql', 'surveyIDs.sql', 'surveyConnector.sql', 'pipelines.sql',
              'pipelineSelections.sql', 'createHostTable.sql']


def test_engine():
    """A guarded engine on the local test database (TIDES_TEST_DB_DATABASE). Exits on anything else."""
    load_dotenv(os.path.join(ROOT, '.env'))
    host = os.getenv('TIDES_DB_HOST') or 'localhost'
    name = os.getenv('TIDES_TEST_DB_DATABASE') or os.getenv('TIDES_DB_DATABASE') or ''
    if (os.getenv('TIDES_ENV', 'development').lower() == 'production'
            or host not in ('localhost', '127.0.0.1', '::1')
            or not any(w in name.lower() for w in ('test', 'mock'))):
        print(f"REFUSING: test database must be local and named *test*/*mock* (got {name!r} on {host!r}, "
              f"TIDES_ENV={os.getenv('TIDES_ENV')!r}).")
        sys.exit(1)
    os.environ['TIDES_DB_DATABASE'] = name          # tides_controller / tides_db use this
    url = sqlalchemy.engine.URL.create(
        'postgresql+psycopg2', username=os.getenv('TIDES_DB_USER'), password=os.getenv('TIDES_DB_PASS'),
        host=host, port=int(os.getenv('TIDES_DB_PORT') or 5432), database=name)
    return sqlalchemy.create_engine(url)


def apply_missing_migrations(engine):
    """Apply every migrations/NNN_*.sql not recorded in schema_migrations (like migrate.sh)."""
    with engine.connect() as conn:
        conn.execute(sqlalchemy.text("""CREATE TABLE IF NOT EXISTS schema_migrations (
            version TEXT PRIMARY KEY, applied_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP)"""))
        done = {r[0] for r in conn.execute(sqlalchemy.text("SELECT version FROM schema_migrations"))}
        for f in sorted(os.listdir(os.path.join(SETUP_DIR, 'migrations'))):
            version = f[:-4]
            if not f.endswith('.sql') or version in done:
                continue
            print(f"  applying migration {version}")
            with open(os.path.join(SETUP_DIR, 'migrations', f)) as fh:
                conn.exec_driver_sql(fh.read())   # several statements; no bind parameters
            conn.execute(sqlalchemy.text("INSERT INTO schema_migrations (version) VALUES (:v)"), {'v': version})
        conn.commit()


def ensure_schema(engine):
    """Base schema if tides_master is missing, then any missing migration."""
    with engine.connect() as conn:
        exists = conn.execute(sqlalchemy.text("SELECT to_regclass('public.tides_master') IS NOT NULL")).scalar()
        if not exists:
            conn.execute(sqlalchemy.text("CREATE EXTENSION IF NOT EXISTS q3c"))
            for f in BASE_FILES:
                with open(os.path.join(SETUP_DIR, f)) as fh:
                    conn.exec_driver_sql(fh.read())
            conn.commit()
    apply_missing_migrations(engine)


def reset(engine):
    """Empty every table the tests write (S10 and S16)."""
    with engine.connect() as conn:
        conn.execute(sqlalchemy.text("TRUNCATE tides_master RESTART IDENTITY CASCADE"))
        conn.execute(sqlalchemy.text("TRUNCATE survey_nights, tides_4most_log"))
        conn.execute(sqlalchemy.text("TRUNCATE s16.events, s16.targets, s16.uploads RESTART IDENTITY CASCADE"))
        conn.execute(sqlalchemy.text("ALTER SEQUENCE tides_seq RESTART WITH 0"))
        conn.commit()
