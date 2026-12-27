from pathlib import Path

import yaml
from pydantic import BaseModel

CONFIG_DIR = Path("/app/config")

def load_config[T: BaseModel](filename: str, model: type[T]) -> T:
    path = CONFIG_DIR / filename
    
    with open(path) as f:
        config = yaml.safe_load(f)

    return model.model_validate(config)