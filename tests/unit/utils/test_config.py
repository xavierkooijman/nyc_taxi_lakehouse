import pytest
import yaml
from pydantic import BaseModel, ValidationError

from nyc_taxi_lakehouse.utils import config


class ExampleConfig(BaseModel):
    name: str
    version: int


@pytest.fixture
def yaml_file(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "CONFIG_DIR", tmp_path)

    data = {
        "name": "nyc-taxi",
        "version": 1,
    }

    file_path = tmp_path / "test.yml"

    with file_path.open("w") as f:
        yaml.safe_dump(data, f)

    return file_path


def test_load_config(yaml_file):
    result = config.load_config("test.yml", ExampleConfig)

    assert result == ExampleConfig(name="nyc-taxi", version=1)


def test_load_config_missing_file(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "CONFIG_DIR", tmp_path)

    with pytest.raises(FileNotFoundError):
        config.load_config("missing.yml", ExampleConfig)


def test_load_config_invalid_data(yaml_file):
    with yaml_file.open("w") as f:
        yaml.safe_dump({"name": "nyc-taxi", "version": "invalid"}, f)

    with pytest.raises(ValidationError):
        config.load_config("test.yml", ExampleConfig)


def test_load_config_invalid_yaml(yaml_file):
    yaml_file.write_text("name: [invalid yaml")

    with pytest.raises(yaml.YAMLError):
        config.load_config("test.yml", ExampleConfig)