import pytest

from coordinator.settings import load_settings


@pytest.fixture
def api_headers():
    return {"X-API-Key": load_settings().api_key.get_secret_value()}
