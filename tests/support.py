"""Test setup shared by the test modules: a throwaway *_test database, no cache, no Sentry.

Used only by the PostgreSQL tests; the other tests run on in-memory SQLite. app.config reads
the process environment only (no load_dotenv since the Infisical migration); the test
database comes from TEST_DATABASE_URL and is checked before anything touches it.

Without TEST_DATABASE_URL the PostgreSQL tests are skipped (CI runs the suite with no
database); a URL whose database does not end in _test is refused, never skipped.
"""

import os
import unittest
from unittest.mock import patch

from sqlalchemy.engine import make_url

TEST_API_KEY = "test-api-key"
TEST_DATABASE_SUFFIX = "_test"


class UnsafeTestDatabase(RuntimeError):
    """The tests are about to reach a database that is not a throwaway *_test one."""


def database_name(url) -> str:
    return make_url(str(url)).database or ""


def assert_test_database(url) -> str:
    """Abort unless the database name ends in _test. Called before any create, drop or write."""
    name = database_name(url)
    if not name.endswith(TEST_DATABASE_SUFFIX):
        raise UnsafeTestDatabase(
            f"Refusing to run: database {name!r} does not end in {TEST_DATABASE_SUFFIX!r}"
        )
    return name


def test_database_url() -> str:
    """TEST_DATABASE_URL, checked before it is used for anything."""
    url = os.getenv("TEST_DATABASE_URL", "")
    if not url:
        raise unittest.SkipTest("TEST_DATABASE_URL is not set: PostgreSQL tests skipped")
    assert_test_database(url)
    return url


def configure_test_app(**overrides):
    """Create the Flask app bound to the *_test database, with no Redis and no Sentry.

    Same pattern as the SQLite tests: the database URL is patched on Config only while the
    app is created, and the test settings go to app.config, so Config is left unchanged
    for the other test modules.
    """
    url = test_database_url()

    from app import create_app
    from app.config import Config
    from app.extensions import db

    with patch.object(Config, "SQLALCHEMY_DATABASE_URI", url), patch("app.sentry_sdk.init"):
        app = create_app()
    app.config.update(TESTING=True, API_KEY=TEST_API_KEY, REDIS_URL="", **overrides)

    with app.app_context():
        name = assert_test_database(db.engine.url)
    print(f"[tests] database: {name} | redis: off | sentry: off", flush=True)
    return app
