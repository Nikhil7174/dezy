# Crowdsourced digital map

A laptop-sized slice of a real-time map fed by vehicle observations. Vehicles upload structured detections. The service snaps them to a road, merges them into features, and publishes ordered map changes.

The full design assumes 20,000 vehicles in one city. This repository runs that design on one machine: Postgres, Redpanda, Redis, a Python worker, an API, and a small operator console. It does not train detectors, plan routes, or render a navigation UI.

## Run it

```bash
docker compose up -d
uv sync --group dev
uv run mapping-migrate
uv run mapping-dev
```

In another terminal:

```bash
uv run mapping-demo all
cd web && npm install && npm run dev
```

Open `http://127.0.0.1:5173`. The console shows the seeded Bengaluru road graph and live feature state.

`mapping-dev` serves the API on port 8090 and runs the worker in the same process. You can also run `uv run mapping-api` and `uv run mapping-worker` separately.

Redis is published on port 6380 so it does not collide with a Redis already running on 6379. Postgres is on 5432 and Redpanda on 19092.

## Demo scenarios

| Command | What you should see |
|---|---|
| `uv run mapping-demo closure` | Three vehicles report a closure. It becomes ACTIVE and arrives on the websocket. |
| `uv run mapping-demo duplicate` | The same observation id sent 10 times produces one evidence row. |
| `uv run mapping-demo single` | Five reports from one vehicle stay CANDIDATE. A vehicle cannot confirm itself. |
| `uv run mapping-demo drive` | After the closure is ACTIVE, three drive-through reports make it DISPUTED, then RETIRED. |
| `uv run mapping-demo late` | An "open" report captured two days ago does not clear the closure. |
| `uv run mapping-demo all` | Runs each of the above. |

The closure numbers use detection reliability `0.8` and fresh evidence, matching the worked example: two vehicles ≈ 0.78 CANDIDATE, three ≈ 0.93 ACTIVE, then opposing drive-throughs at 0.78 ACTIVE, 0.47 DISPUTED, 0.18 RETIRED.

Identity comes from the `X-Client-Cert-CN` header. A `vehicle_id` in the JSON body is ignored. In production that header is set by the TLS-terminating proxy from the client certificate. There is no certificate authority in this slice.

Operator history:

```bash
curl -H "X-Operator-Token: dev-operator" \
  http://127.0.0.1:8090/v1/map/features/<feature_id>/history
```

## What is built

- `POST /v1/observations:batch` acknowledges only after the log accepts the batch.
- Map matching with heading, not nearest-road only. Poor GPS is dropped. Low GPS accuracy lowers the weight.
- Dedup: Redis can skip a retry after the broker confirms. The durable rule is the unique `(vehicle_id, observation_id)` evidence key.
- Correlation, log-odds confidence, and the state machine.
- Versioned feature rows, history, and an outbox written in one database transaction.
- Per-cell sequence numbers. `GET /v1/map/changes` returns `410` when the requested sequence has been trimmed.
- WebSocket push, plus snapshot and catch-up.
- A sweeper that expires unconfirmed candidates when no new observation arrives.
- A dead-letter path for observations that fail validation or poison a consumer.
- Tests for the demo scenarios, including a correlator crash before commit.

## What is designed, not built

Multi-region deployment, a certificate authority, a review UI for permanent edits, lane and geometry inference, a full reputation system, and the object-store archiver. Raw observations live in the Redpanda topic for this slice. The 30-day object archive is the production retention plan, not a local service.

Local topics use 4 partitions. The capacity note still stands for production: peak observation rate wants 64 partitions at about 2,000 observations per second per consumer.

## How a closure moves

```mermaid
flowchart TD
    V[Vehicle] -->|batch| I[Ingestion API]
    I --> R[obs.raw]
    R --> M[Map matcher]
    M -->|invalid| D[obs.dlq]
    M --> S[obs.matched]
    S --> C[Correlation]
    C --> P[(Postgres)]
    P --> X[Outbox relay]
    X --> T[map.changes]
    T --> G[WebSocket]
    T --> Q[Read API]
```

1. The vehicle uploads a batch. The API returns `202` only after Redpanda confirms. If the broker is down the API returns `503` and the vehicle keeps the batch.
2. The matcher rejects bad timestamps, impossible jumps, poor GPS, and points that do not fit a road heading. A valid point is published on `obs.matched`, keyed by road segment so one consumer handles that segment.
3. The correlator inserts evidence. A repeated observation id does nothing. A present report creates or updates a feature. An absent report only counts against a feature that already exists.
4. One transaction writes the feature, the history row, the cell sequence, and the outbox. Consumers are eventually consistent. A duplicate sequence is ignored. A gap means the client fetches the missing changes, or takes a new snapshot if the API returns `410`.

```mermaid
stateDiagram-v2
    [*] --> CANDIDATE
    CANDIDATE --> ACTIVE: confidence at least 0.9 and 3 vehicles
    CANDIDATE --> EXPIRED: not confirmed in time
    ACTIVE --> DISPUTED: confidence below 0.7
    DISPUTED --> ACTIVE: confidence back to 0.9 with enough vehicles
    DISPUTED --> RETIRED: confidence below 0.3
    ACTIVE --> EXPIRED: time to live elapsed
```

Score:

```text
weight = ln(p / (1 - p)) * gps_factor * 0.5 ^ (age / half_life)
score  = prior + supporting weights - opposing weights
confidence = 1 / (1 + e ^ -score)
```

`p` is clamped to 0.5–0.95. Only the latest observation from each vehicle is scored. Evidence older than the feature TTL is stored and does not move current state.

## Decisions

| Choice | Why | Cost |
|---|---|---|
| Redpanda log, keyed by segment for correlation | Replay after a crash, and one writer per segment so a feature on a cell boundary is not split | More to run than a job queue. Locally, 4 partitions instead of 64. |
| Postgres and PostGIS | The feature update, history, cell sequence, and outbox commit together. The matcher asks PostGIS for nearby roads, then uses heading to pick one. | A single primary is enough for one city demo. Sharding comes later, by area. |
| Log-odds rules, version `rules-v1` | The confidence table is explainable and covered by tests | The thresholds are not tuned on labelled data. Quiet roads take longer to reach three vehicles. Coordinated false reports can still cross the threshold. |
| Outbox, then the change log | The database commit is the source of truth. The relay sends unpublished rows again after a crash. Subscribers drop duplicates by sequence. | Publish latency includes a short poll. A crash between publish and the published mark sends a duplicate, which subscribers ignore. |
| WebSocket plus catch-up | A connected vehicle hears a change quickly. A vehicle that was offline reads the gap. | Each API process reads the full change log so every connection can be served. That is extra read load. A slow client is told to snapshot again instead of growing an unbounded buffer. |
| Header identity instead of mTLS inside the app | The app stays testable. The certificate subject is still not taken from the body. | This slice will trust a forged header until it sits behind a proxy that strips and resets it. |
| Redis dedup is optional | Repeats can be dropped before they hit the log, but only after the broker has confirmed | If Redis is empty or down, duplicates are published and the evidence key absorbs them. |
| Along-track distance for "the same feature" | Two potholes 20 m apart on one road stay distinct. A closure uses 40 m. | A long closure can be split into more than one feature until more evidence overlaps them. |
| Operator console, not a navigation UI | Someone has to see the demo. Rendering a routing product is out of scope. | The console is a debug view. It is not the vehicle client. |

## Layout

```text
src/mapping/domain        confidence, state machine, validation
src/mapping/geo           road geometry and map matching
src/mapping/services      ingest, correlation, sweeper, worker loops
src/mapping/storage       Postgres, migrations, in-memory store used by tests
src/mapping/api           HTTP and websocket
src/mapping/demo          scripted vehicles
migrations                schema and the seeded road graph
web                       operator console
```

Tests do not need Docker. They run the correlator against an in-memory store that keeps the same idempotency and version rules.

```bash
uv run pytest
```

## API

| Method and path | Purpose |
|---|---|
| `POST /v1/observations:batch` | Upload a batch. Returns accepted and rejected ids. |
| `GET /v1/map/segments` | Seeded roads and the cells they cover. |
| `GET /v1/map/region?cells=a,b` | Current features and the latest sequence per cell. |
| `GET /v1/map/changes?cell=a&after_seq=n` | Ordered catch-up. `410` means take a new snapshot. |
| `WS /v1/map/stream` | Subscribe with `{"type":"subscribe","cells":[...]}`. |
| `GET /v1/map/features/{id}/history` | Versions and evidence. Requires `X-Operator-Token`. |
| `GET /health`, `GET /metrics` | Process health and Prometheus metrics. |

```json
{
  "batch_id": "b-1042",
  "observations": [{
    "observation_id": "01J9Z6K7M4",
    "type": "ROAD_CLOSURE",
    "action": "PRESENT",
    "captured_at": "2026-12-24T10:15:30Z",
    "position": {"lat": 12.9716, "lng": 77.5946, "accuracy_m": 4.2},
    "heading_deg": 91,
    "detection_confidence": 0.86
  }]
}
```

## Failure behaviour in this slice

| Failure | What the code does |
|---|---|
| Broker down on upload | `503`. Nothing is marked seen. The vehicle retries the same ids. |
| Worker dies after a database commit | The next consumer skips the evidence id. |
| Worker dies before the commit | The transaction rolls back. The message is processed again. |
| Handler throws five times | The payload is copied to `obs.dlq` and the offset is committed. |
| Relay dies | Unpublished outbox rows are sent again. |
| Redis dies | Ingest continues. Dedup falls back to the evidence table. |
| Subscriber falls behind | Its buffer is dropped and it is told to catch up. |

## Known limits

Thresholds are untested on real detections. A quiet street needs three independent vehicles before a closure goes active. Several vehicles sending the same false report can still cross that bar. Permanent changes (`SPEED_LIMIT`) do not decay, and there is no human review step even though the design calls for one before a base-map edit.
