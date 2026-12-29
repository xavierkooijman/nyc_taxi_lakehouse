from pathlib import Path

import yaml
from pydantic import BaseModel


def load_config[T: BaseModel](path: Path, model: type[T]) -> T:
    with path.open() as f:
        config = yaml.safe_load(f)

    return model.model_validate(config)