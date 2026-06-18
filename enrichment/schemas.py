from __future__ import annotations

from typing import Annotated, List
from pydantic import BaseModel, ConfigDict, Field

# An RGB colour: exactly three channels, each normalised to [0, 1].
Channel = Annotated[float, Field(ge=0.0, le=1.0)]
Color = Annotated[List[Channel], Field(min_length=3, max_length=3)]


class BaseMessage(BaseModel):
    """Base for boundary messages.

    Fields use snake_case with camelCase aliases matching the JSON contract 
    from the task (``roomId``, ``cameraId``, ``newColor``). Input is validated 
    by alias; ``populate_by_name`` also allows snake_case. Unknown
    fields are rejected outright.
    """

    model_config = ConfigDict(extra="forbid", populate_by_name=True)


class FrameMessage(BaseMessage):
    """A frame as produced by a Camera (input to enrichment)."""

    room_id: str = Field(alias="roomId")
    camera_id: str = Field(alias="cameraId")
    frame: str  # base64 blob, kept as-is
    timestamp: str


class ColorMessage(BaseMessage):
    """A color update as produced by an RGB Light (input to enrichment)."""

    room_id: str = Field(alias="roomId")
    new_color: Color = Field(alias="newColor")
    timestamp: str


class EnrichedMessage(BaseMessage):
    """A frame enriched with its room's colour (output to Inference Service)."""

    room_id: str = Field(alias="roomId")
    camera_id: str = Field(alias="cameraId")
    frame: str
    timestamp: str
    color: Color
