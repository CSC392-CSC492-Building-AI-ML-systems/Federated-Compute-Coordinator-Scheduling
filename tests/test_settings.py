import pytest
import yaml
from pydantic import ValidationError

from coordinator.settings import DEFAULT_CONFIG_PATH, load_settings


@pytest.mark.parametrize("field", ["lease_duration_seconds", "max_lease_remaining_seconds"])
@pytest.mark.parametrize("seconds", [1e13, 1e15, float("inf")])
def test_settings_reject_lease_deadline_overflow(tmp_path, field, seconds):
    settings = yaml.safe_load(DEFAULT_CONFIG_PATH.read_text(encoding="utf-8"))
    settings[field] = seconds
    path = tmp_path / "coordinator.yaml"
    path.write_text(yaml.safe_dump(settings), encoding="utf-8")

    with pytest.raises(ValidationError, match=field):
        load_settings(path)
