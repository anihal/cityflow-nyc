import pytest

from cityflow.config import get_settings


@pytest.fixture
def pg_dsn() -> str:
    """DSN of the Postgres in the Docker stack (CITYFLOW_POSTGRES_DSN)."""
    return get_settings().postgres_dsn
