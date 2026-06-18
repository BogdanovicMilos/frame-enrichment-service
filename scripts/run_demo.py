from __future__ import annotations

import sys
from pathlib import Path

# Allow running as a plain script.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from enrichment.broker import InMemoryBroker
from enrichment.worker import (
    COLORS_TOPIC,
    ENRICHED_TOPIC,
    FRAMES_TOPIC,
    EnrichmentWorker,
)


def main() -> None:
    bus = InMemoryBroker()

    # Two worker replicas to show horizontal scaling. Same group -> they share
    # the frame load; both are in the colors broadcast group.
    workers = [EnrichmentWorker(bus) for _ in range(2)]
    for w in workers:
        w.start()

    # Fake inference service: just collect what it receives.
    received: list[dict] = []
    bus.subscribe(ENRICHED_TOPIC, received.append, group="inference")

    # --- simulate the streams (processing-time order) ---------------------
    # 1) a frame arrives before any color is known -> default color
    bus.publish(FRAMES_TOPIC, _frame("room-1", "camera-a", "10:00:00"), key="room-1")
    # 2) the light reports a color
    bus.publish(COLORS_TOPIC, _color("room-1", [0.1, 1.0, 0.5], "10:00:05"), key="room-1")
    # 3) more frames -> now stamped with the latest color
    bus.publish(FRAMES_TOPIC, _frame("room-1", "camera-a", "10:00:06"), key="room-1")
    # 4) color changes again -> latest-by-processing-time wins
    bus.publish(COLORS_TOPIC, _color("room-1", [0.9, 0.0, 0.0], "10:10:00"), key="room-1")
    bus.publish(FRAMES_TOPIC, _frame("room-1", "camera-a", "10:10:01"), key="room-1")
    # 5) a replica scales up *now* -> it warms from the compacted colors topic
    #    and enriches with the latest known color, not the neutral default.
    EnrichmentWorker(bus).start()
    bus.publish(FRAMES_TOPIC, _frame("room-1", "camera-a", "10:10:02"), key="room-1")

    for msg in received:
        print(f'{msg["timestamp"]}  {msg["roomId"]}/{msg["cameraId"]}  color={msg["color"]}')


def _frame(room: str, camera: str, ts: str) -> dict:
    return {
        "roomId": room,
        "cameraId": camera,
        "frame": "<base64 encoded binary blob>",
        "timestamp": f"2026-06-01T{ts}",
    }


def _color(room: str, color: list[float], ts: str) -> dict:
    return {"roomId": room, "newColor": color, "timestamp": f"2026-06-01T{ts}"}


if __name__ == "__main__":
    main()
