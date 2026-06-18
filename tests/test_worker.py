from __future__ import annotations

from enrichment.broker import InMemoryBroker
from enrichment.schemas import EnrichedMessage
from enrichment.worker import (
    COLORS_TOPIC,
    DEFAULT_COLOR,
    ENRICHED_TOPIC,
    FRAMES_TOPIC,
    EnrichmentWorker,
)


def _frame(room, camera, ts, blob="<blob>"):
    return {"roomId": room, "cameraId": camera, "frame": blob, "timestamp": ts}


def _color(room, color, ts):
    return {"roomId": room, "newColor": color, "timestamp": ts}


def _setup():
    bus = InMemoryBroker()
    worker = EnrichmentWorker(bus)
    worker.start()
    out: list[dict] = []
    bus.subscribe(ENRICHED_TOPIC, out.append, group="inference")
    return bus, out


def test_latest_color_by_processing_time_wins():
    bus, out = _setup()
    bus.publish(COLORS_TOPIC, _color("room-1", [0.1, 1.0, 0.5], "t1"), key="room-1")
    bus.publish(COLORS_TOPIC, _color("room-1", [0.9, 0.0, 0.0], "t2"), key="room-1")
    bus.publish(FRAMES_TOPIC, _frame("room-1", "camera-a", "t3"), key="room-1")

    assert out[-1]["color"] == [0.9, 0.0, 0.0]


def test_frame_before_any_color_uses_default():
    bus, out = _setup()
    bus.publish(FRAMES_TOPIC, _frame("room-1", "camera-a", "t1"), key="room-1")

    assert out[0]["color"] == DEFAULT_COLOR


def test_color_is_per_room():
    bus, out = _setup()
    bus.publish(COLORS_TOPIC, _color("room-1", [1.0, 0.0, 0.0], "t1"), key="room-1")
    bus.publish(COLORS_TOPIC, _color("room-2", [0.0, 0.0, 1.0], "t2"), key="room-2")
    bus.publish(FRAMES_TOPIC, _frame("room-1", "camera-a", "t3"), key="room-1")
    bus.publish(FRAMES_TOPIC, _frame("room-2", "camera-a", "t4"), key="room-2")

    assert out[0]["color"] == [1.0, 0.0, 0.0]
    assert out[1]["color"] == [0.0, 0.0, 1.0]


def test_same_camera_frames_not_reordered():
    bus, out = _setup()
    for i in range(20):
        bus.publish(FRAMES_TOPIC, _frame("room-1", "camera-a", f"t{i:02d}"), key="room-1")

    timestamps = [m["timestamp"] for m in out]
    assert timestamps == sorted(timestamps)


def test_blob_passed_through_and_only_color_added():
    bus, out = _setup()
    big_blob = "x" * 500_000  # ~500 KB, max frame size from the brief
    bus.publish(COLORS_TOPIC, _color("room-1", [0.2, 0.2, 0.2], "t1"), key="room-1")
    src = _frame("room-1", "camera-a", "t2", blob=big_blob)
    bus.publish(FRAMES_TOPIC, src, key="room-1")

    enriched = out[0]
    assert enriched["frame"] is big_blob  # not copied/re-encoded
    assert set(enriched) - set(src) == {"color"}  # only `color` is new


def test_two_replicas_share_frame_load_and_keep_order():
    """Two workers in the same group: a room's frames always hit one worker."""
    bus = InMemoryBroker()
    out: list[dict] = []
    bus.subscribe(ENRICHED_TOPIC, out.append, group="inference")
    for _ in range(2):
        EnrichmentWorker(bus).start()

    # Both workers learn the color (broadcast group).
    bus.publish(COLORS_TOPIC, _color("room-1", [0.5, 0.5, 0.5], "t0"), key="room-1")
    for i in range(10):
        bus.publish(FRAMES_TOPIC, _frame("room-1", "camera-a", f"t{i:02d}"), key="room-1")

    # Each frame enriched exactly once, in order, with the known color.
    assert len(out) == 10
    assert [m["timestamp"] for m in out] == sorted(m["timestamp"] for m in out)
    assert all(m["color"] == [0.5, 0.5, 0.5] for m in out)


def test_invalid_frame_is_dropped_not_published():
    bus, out = _setup()
    bus.publish(FRAMES_TOPIC, {"roomId": "room-1", "frame": "x"}, key="room-1")  # no cameraId/timestamp
    assert out == []


def test_invalid_color_is_ignored_and_does_not_corrupt_table():
    bus, out = _setup()
    bus.publish(COLORS_TOPIC, _color("room-1", [0.1, 1.0, 0.5], "t1"), key="room-1")
    # Bad update: wrong length and out-of-range -> must be dropped, table unchanged.
    bus.publish(COLORS_TOPIC, _color("room-1", [2.0, 0.0], "t2"), key="room-1")
    bus.publish(FRAMES_TOPIC, _frame("room-1", "camera-a", "t3"), key="room-1")

    assert out[0]["color"] == [0.1, 1.0, 0.5]  # last *valid* color


def test_enriched_output_matches_boundary_schema():
    bus, out = _setup()
    bus.publish(COLORS_TOPIC, _color("room-1", [0.2, 0.3, 0.4], "t1"), key="room-1")
    bus.publish(FRAMES_TOPIC, _frame("room-1", "camera-a", "t2"), key="room-1")

    # The emitted message validates as an EnrichedMessage (exact boundary shape).
    EnrichedMessage.model_validate(out[0])
