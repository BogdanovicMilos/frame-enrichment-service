from __future__ import annotations

import threading
from collections import defaultdict
from typing import Callable, Dict, List

# A handler receives the decoded JSON message (a dict).
Handler = Callable[[dict], None]


class MessageBroker:
    """Broker interface. A real broker client implements these methods."""

    def publish(self, topic: str, message: dict, key: str | None = None) -> None:
        raise NotImplementedError

    def subscribe(self, topic: str, handler: Handler, group: str = "default") -> None:
        """Register ``handler`` for ``topic``.

        ``group`` selects consumer-group semantics: handlers in the same group
        on the same topic share the load (one gets each message); handlers in
        different groups each receive every message (broadcast).
        """
        raise NotImplementedError

    def read_compacted(self, topic: str) -> Dict[str, dict]:
        """Return the latest message per key currently retained on ``topic``.

        Used for cold-start warmup: a new worker calls this on a compacted topic
        (e.g. ``colors``) to recover the latest color per room before it begins
        enriching frames. Returns ``{key: message}``.
        """
        raise NotImplementedError


class InMemoryBroker(MessageBroker):
    """Synchronous in-process implementation for local runs and tests.

    Delivery is exactly-once and immediate here (simpler than a real broker),
    which is a strict subset of the at-least-once guarantee above. Per-key
    ordering holds because ``publish`` invokes handlers inline in call order.
    Within a group we round-robin by message ``key`` so a given key always maps
    to the same handler (preserving per-key order under scale-out).
    """

    def __init__(self) -> None:
        # topic -> group -> list of handlers
        self._subs: Dict[str, Dict[str, List[Handler]]] = defaultdict(
            lambda: defaultdict(list)
        )
        # topic -> key -> latest message (the compacted log: latest value per key)
        self._compacted: Dict[str, Dict[str, dict]] = defaultdict(dict)
        self._lock = threading.Lock()

    def subscribe(self, topic: str, handler: Handler, group: str = "default") -> None:
        with self._lock:
            self._subs[topic][group].append(handler)

    def read_compacted(self, topic: str) -> Dict[str, dict]:
        with self._lock:
            return {k: dict(v) for k, v in self._compacted.get(topic, {}).items()}

    def publish(self, topic: str, message: dict, key: str | None = None) -> None:
        with self._lock:
            if key is not None:
                # Retain latest-per-key so a late-starting worker can warm up.
                self._compacted[topic][key] = message
            groups = {g: list(hs) for g, hs in self._subs.get(topic, {}).items()}
        for handlers in groups.values():
            if not handlers:
                continue
            # Route by key so the same key always hits the same handler within a
            # group -> per-key ordering is preserved across scaled consumers.
            idx = (hash(key) % len(handlers)) if key is not None else 0
            handlers[idx](message)
