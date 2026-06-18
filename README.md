# Frame Enrichment Service

The "green circle" between producers (Cameras, RGB Lights) and the consumer
(Inference Service): it stamps every camera frame with the **latest color** for
its room.

## How it works

A **stream–table join** where the table (latest color per room) is tiny — ≤100
rooms × 3 floats — so each worker keeps it in memory; no DB, no external cache.

* **color message** → `colors[roomId] = newColor` (overwrite = *latest by
  processing time*).
* **frame message** → look up `colors[roomId]`, attach as `color`, republish.
  The 100–500 KB blob is passed through by reference (never decoded/copied), so
  the hot path is one dict lookup + one publish.
* **cold start** → on startup a worker warms its table from the compacted
  `colors` topic (`read_compacted` → `warmup()`), so a fresh/scaled-up replica
  has current colors before its first frame. A room never seen falls back to
  neutral `[1, 1, 1]`.

Messages are validated by **Pydantic** ([schemas.py](enrichment/schemas.py));
invalid ones are dropped + logged (rare drops are acceptable). Core logic:
[worker.py](enrichment/worker.py).

## Scaling, ordering, throughput

Workers are stateless - scale by adding replicas + partitions.

* **Frames**: keyed by `roomId`, one shared consumer group → load-balanced
  across replicas, and per-key order preserved → **no reordering per camera**.
* **Colors**: each replica subscribes under its *own* group → broadcast, so
  every replica's color map stays complete.
* **Throughput**: target ≥500 fps; per-frame work is O(1), so one worker already
  clears it.

## Message queue

The broker sits behind a small `MessageBroker` interface
([broker.py](enrichment/broker.py)) with an in-memory implementation for the demo/tests.
Production target is **Kafka**; a real client implements the same interface, no
worker changes. Assumed guarantees:

* **At-least-once** — may redeliver (rare dupes OK); never silently dropped.
* **Per-key order** — same `key` delivered in publish order (frames keyed by
  `roomId`).
* **Consumer groups** — same group = shared (frames); different groups =
  broadcast (colors).
* **Compaction** — `colors` retains latest-per-`roomId`; the warmup snapshot.


## Run

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python scripts/run_demo.py
pytest -q
```

```
enrichment/
  broker.py     # MessageBroker interface + in-memory impl
  schemas.py    # Pydantic boundary models
  worker.py     # EnrichmentWorker: the stream-table join
scripts/run_demo.py
tests/test_worker.py
```
