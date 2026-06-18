from __future__ import annotations

import itertools
import logging
from typing import Dict, List

from pydantic import ValidationError

from enrichment.broker import MessageBroker
from enrichment.schemas import ColorMessage, EnrichedMessage, FrameMessage

log = logging.getLogger(__name__)

# Process-local counter to give each replica a unique colors group (see start()).
_replica_ids = itertools.count()

# Topic names at the system boundary.
FRAMES_TOPIC = "frames"
COLORS_TOPIC = "colors"
ENRICHED_TOPIC = "enriched"

# Used until a room's first color update is seen (e.g. just after worker start).
DEFAULT_COLOR: List[float] = [1.0, 1.0, 1.0]  # white / neutral


class EnrichmentWorker:
    
    # -----------------------------------------------------------------------
    # Initialization
    # -----------------------------------------------------------------------

    def __init__(self, broker: MessageBroker, group: str = "enrichment") -> None:
        self._broker = broker
        self._group = group
        # Unique colors group per replica so every worker sees every color
        # (different groups = broadcast).
        self._colors_group = f"{group}-colors-{next(_replica_ids)}"
        # roomId -> latest color, per-worker in-memory state.
        self._colors: Dict[str, List[float]] = {}

    # -----------------------------------------------------------------------
    # Main
    # -----------------------------------------------------------------------

    def start(self) -> None:
        """Wire the worker to the transport."""
        self.warmup()
        self._broker.subscribe(COLORS_TOPIC, self.on_color, group=self._colors_group)
        self._broker.subscribe(FRAMES_TOPIC, self.on_frame, group=self._group)

    def warmup(self) -> None:
        """Seed the color table with the latest color per room (cold start).

        Reuses ``on_color`` so the same validate-and-store path (and drop+log on
        a bad retained message) applies to the warmup snapshot.
        """
        for message in self._broker.read_compacted(COLORS_TOPIC).values():
            self.on_color(message)

    # -----------------------------------------------------------------------
    # Handlers
    # -----------------------------------------------------------------------

    def on_color(self, message: dict) -> None:
        """Validate and record the latest color for a room.

        Invalid color messages are dropped + logged (rare drops acceptable per
        the brief); a malformed color must not corrupt the table every frame
        then reads from.
        """
        try:
            color = ColorMessage.model_validate(message)
        except ValidationError as exc:
            log.warning("dropping invalid color message: %s", exc)
            return
        self._colors[color.room_id] = color.new_color

    def on_frame(self, message: dict) -> dict | None:
        """Enrich a frame with its room's current color and publish it."""
        try:
            frame = FrameMessage.model_validate(message)
        except ValidationError as exc:
            log.warning("dropping invalid frame message: %s", exc)
            return None

        enriched = EnrichedMessage(
            room_id=frame.room_id,
            camera_id=frame.camera_id,
            frame=frame.frame,
            timestamp=frame.timestamp,
            color=self._colors.get(frame.room_id, DEFAULT_COLOR),
        )
        payload = enriched.model_dump(by_alias=True)
        self._broker.publish(ENRICHED_TOPIC, payload, key=frame.room_id)
        return payload
