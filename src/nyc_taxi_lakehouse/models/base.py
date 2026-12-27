from typing import Annotated

from pydantic import BaseModel, ConfigDict, StringConstraints

TableName = Annotated[
    str,
    StringConstraints(pattern=r"^[a-zA-Z_]\w*\.[a-zA-Z_]\w*$")
]

class ConfigBase(BaseModel):
    model_config = ConfigDict(
        frozen=True,
        extra="forbid"
    )