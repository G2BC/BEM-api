"""Test setup shared by the test modules: a throwaway *_test database, no cache, no Sentry.

app.config calls dotenv_vault.load_dotenv(), whose default is override=True: the values in
.env REPLACE the environment. So nothing here is configured through os.environ before the
import. app.config is imported first (loading .env), and the test settings are then forced
on the Config class, which create_app() reads.
"""

import os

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
        raise UnsafeTestDatabase("TEST_DATABASE_URL is not set")
    assert_test_database(url)
    return url


def configure_test_app(**overrides):
    """Create the Flask app bound to the *_test database, with no Redis and no Sentry."""
    url = test_database_url()

    from app.config import Config  # loads .env (override=True) before the lines below

    Config.SQLALCHEMY_DATABASE_URI = url
    Config.REDIS_URL = ""
    Config.API_KEY = TEST_API_KEY
    for key, value in overrides.items():
        setattr(Config, key, value)
    # create_app() reads SENTRY_DSN with os.getenv; .env has already been loaded above,
    # so this empty value is what it sees.
    os.environ["SENTRY_DSN"] = ""

    from app import create_app

    app = create_app()
    app.config.update(TESTING=True)

    import sentry_sdk

    # With an empty DSN the client exists but has no transport, so it cannot send anything.
    client = sentry_sdk.get_client()
    if client.dsn or client.transport is not None:
        raise UnsafeTestDatabase("Sentry can send events in the test run; refusing to continue")

    with app.app_context():
        from app.extensions import db

        name = assert_test_database(db.engine.url)
    print(f"[tests] database: {name} | redis: off | sentry: off", flush=True)
    return app
