# Design

This document explains the crowdsourced map service: what it assumes, how it is built, and why those choices were made. `README.md` is the run guide. This file is the architecture writeup.

The production design is one city of about 20,000 vehicles. The repository is the laptop slice of that design: one Postgres database, one Redpanda broker, optional Redis, one Python worker, one API process, and an operator console. Detectors, routing, and a navigation UI are out of scope.

## Assumptions

- Vehicles already detect things. This service receives structured observations. It does not train or run a vision model.
- The road graph already exists. This slice does not infer lanes or edit road geometry. The demo graph is a seeded cross of roads in Bengaluru.
- One city fits on one Postgres primary. Area sharding is the later step, not the first one.
- A vehicle's identity is the client-certificate subject. The API reads `X-Client-Cert-CN`. A `vehicle_id` in the JSON body is ignored. This slice has no certificate authority, so a caller who can reach the API can set that header. In production a proxy sets it and strips any client-supplied value.
- Reports are independent per vehicle. One vehicle cannot confirm its own report. The latest observation from each vehicle is the only one that scores.
- Thresholds are starting rules (`rules-v1`), not values fit on labelled data. A quiet road needs three vehicles before a closure becomes active. `SPEED_LIMIT` needs five. Coordinated false reports can still cross the bar.
- Clocks can be skewed by up to 120 seconds. Observations older than seven days, or implying a speed above 200 km/h, are rejected. GPS accuracy worse than 40 m is rejected.
- The operator console is a debug view for the demo. It is not the map a vehicle navigates with. The console keeps a resolved closure visible. The default region API, which a vehicle would call, does not.

## Architecture

```text
vehicle
  |  POST /v1/observations:batch
  v
ingestion API ---- optional Redis dedup
  |  ack only after the broker confirms
  v
obs.raw  (key: vehicle_id)
  |
  v
matcher ---- obs.dlq for rejected or poison messages
  |  key: segment_id
  v
obs.matched
  |
  v
correlator ---- one Postgres transaction
  |                 feature, history, cell sequence, outbox
  v
outbox relay
  |
  v
map.changes  (key: h3 cell)
  |
  +--> WebSocket /v1/map/stream
  +--> GET /v1/map/region and GET /v1/map/changes
```

The API and the worker can run in one process (`mapping-dev`) or as two processes. The worker owns matching, correlation, the outbox relay, and the sweeper. The API owns ingest, reads, and the websocket fan-out.

Each API process uses its own consumer group on `map.changes`, so every replica sees the full change log and can push to the sockets it holds. That is simple and correct for one city. It is extra read load, which is called out under scaling.

What is designed and not built: multi-region deployment, a certificate authority, human review before a permanent base-map edit, lane and geometry inference, a full reputation system, and an object-store archiver. Raw observations stay in Redpanda for this slice. The production retention plan is a 30-day object archive.

## APIs

| Method and path | Who calls it | Result |
|---|---|---|
| `POST /v1/observations:batch` | Vehicle | `202` with accepted and rejected ids after the log confirms. `401` without a certificate subject. `429` over the rate limit. `503` if the broker is down. |
| `GET /v1/map/segments` | Console, clients | Seeded roads and the H3 cells they cover. |
| `GET /v1/map/region?cells=a,b` | Vehicle, console | Open features whose cells overlap the query, plus the latest sequence per cell. At most 64 cells. `include_retired=true` also returns `RETIRED` features. The console sets that flag. |
| `GET /v1/map/changes?cell=a&after_seq=n` | Client that saw a gap | Ordered changes after `n`. `410` means the history was trimmed and the client must snapshot again. |
| `WS /v1/map/stream` | Client | Client sends `{"type":"subscribe","cells":[...]}`. Server replies with the current sequences, then pushes `change` messages. A slow client receives `reset` and must snapshot. |
| `GET /v1/map/features/{id}/history` | Operator | Feature, version history, and evidence. Requires `X-Operator-Token`. `403` without it. `404` if the feature does not exist. |
| `GET /health` | Process probe | `200` when the database and broker are up, otherwise `503`. |
| `GET /metrics` | Prometheus | Process metrics. |
| `POST /v1/demo/reset` | Console, only if demo is enabled | Clears demo features, evidence, history, and the Redis dedup keys. Roads and cell sequences stay. |
| `POST /v1/demo/scenarios/{name}` | Console, only if demo is enabled | Runs `closure`, `duplicate`, `single`, `drive`, or `late`. `drive` accepts `wave=1` (ends `DISPUTED`) or `wave=2` (ends `RETIRED`). |

A batch body looks like this. The body `vehicle_id` is not read.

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

`type` is `ROAD_CLOSURE`, `OBSTACLE`, `POTHOLE`, `SIGN`, or `SPEED_LIMIT`. `action` is `PRESENT` or `ABSENT`.

## Data model

Postgres with PostGIS holds the current map. The log holds the raw and matched observations.

`road_segments` is the base graph. Each row is a linestring in WGS84, with nodes, lane count, bearing, and length. A GiST index supports "roads near this point."

`map_features` is one map object on a segment: type, kind (`temporary`, `condition`, or `permanent`), direction, lane, offset along the segment, state, score, confidence, support and oppose counts, version, position, H3 cells, and expiry. State is `CANDIDATE`, `ACTIVE`, `DISPUTED`, `RETIRED`, or `EXPIRED`. A GIN index finds features by cell. A btree supports "same feature" lookup by segment, type, direction, lane, and offset.

`evidence` is one observation applied to a feature, or stored unapplied. The primary key is `(vehicle_id, observation_id)`, so a retry cannot insert a second row. Polarity is `support` or `oppose`. `applied` is false for archived, ignored, or unmatched rows.

`feature_history` is one row per version. It stores the previous value, the new value, the reason, the evidence ids, the rule version, and the trace id. `(feature_id, version)` is unique.

`cell_sequence` stores the last sequence number issued for an H3 cell.

`outbox` stores the change events that must be published. `(h3_cell, seq)` is unique. A partial index covers rows whose `published_at` is null.

`vehicle_fixes` stores the last accepted position per vehicle so the matcher can reject an impossible jump.

## Event flow

1. The vehicle uploads a batch. The API validates each observation, rate-limits the vehicle, and publishes accepted observations to `obs.raw` with key `vehicle_id`. It returns `202` only after the broker confirms. If the broker is down it returns `503` and does not mark the ids as seen, so the vehicle retries the same ids.
2. The matcher checks time, speed against the last fix, GPS accuracy, and heading. A point more than 50 degrees off both directions of a nearby segment is not that road. A valid match is published to `obs.matched` with key `segment_id`. A rejection is published to `obs.dlq`.
3. The correlator writes evidence. A duplicate key returns immediately. An observation older than the feature TTL is stored and does not change state. `ABSENT` with no open feature is stored and ignored. `PRESENT` creates a feature at version 1 or updates the open feature at that place.
4. One database transaction updates the feature, appends history, advances the cell sequence, and inserts one outbox row per cell the feature covers.
5. The relay publishes unpublished outbox rows to `map.changes`, keyed by cell, then marks them published.
6. The API pushes each change to websocket subscribers of that cell. A client that sees a gap calls `GET /v1/map/changes`. A `410` means the client loads `GET /v1/map/region` again.

A quiet update still stores evidence and refreshes expiry. It bumps the version only when the state changes, the support or oppose counts change, or confidence moves by at least 0.05.

## Processing pipeline

The worker runs four loops.

The matcher consumes `obs.raw`. It drops future timestamps beyond clock skew, observations older than seven days, speeds above 200 km/h, and GPS accuracy worse than 40 m. Among segments within the type's match distance, it keeps the one whose bearing is within 50 degrees of the vehicle heading. Match distances are 40 m for a closure, 25 m for an obstacle, 15 m for a pothole, and 30 m for a sign or speed limit. GPS accuracy of 5 m or better keeps full weight. Between 5 m and 40 m the weight falls linearly to 0.4.

The correlator consumes `obs.matched`. It locks the feature, recomputes the score from the latest evidence per vehicle plus the new observation, and saves with an optimistic version check. A version conflict retries up to five times. Evidence is inserted after the save so a unique-key conflict rolls the version back.

The sweeper runs every 15 seconds. It recomputes open features from stored evidence. An unconfirmed candidate past its timeout becomes `EXPIRED`. An active feature past its TTL becomes `EXPIRED`. Decay can also move an active closure to `DISPUTED` when confidence falls under 0.7.

The relay publishes the outbox.

A handler that throws five times copies the payload to `obs.dlq` and commits the offset, so one bad message does not block the partition.

Score, for rule version `rules-v1`:

```text
weight     = ln(p / (1 - p)) * gps_factor * 0.5 ^ (age / half_life)
score      = prior + supporting weights - opposing weights
confidence = 1 / (1 + e ^ -score)
```

`p` is the detection reliability, clamped to 0.5–0.95. The prior is -1.5, except -2.0 for `SPEED_LIMIT`. With fresh evidence at `p = 0.8`, two supporting vehicles are about 0.78 (`CANDIDATE`), three are about 0.93 (`ACTIVE`), one opposing report leaves it `ACTIVE` near 0.78, two opposing reports make it `DISPUTED` near 0.47, and three make it `RETIRED` near 0.18.

State changes one step at a time. A large drop does not skip `DISPUTED`.

| From | To | When |
|---|---|---|
| `CANDIDATE` | `ACTIVE` | Confidence at least 0.9 and at least 3 vehicles (5 for `SPEED_LIMIT`) |
| `CANDIDATE` | `EXPIRED` | Not confirmed before the candidate timeout |
| `ACTIVE` | `DISPUTED` | Confidence below 0.7 |
| `ACTIVE` | `EXPIRED` | TTL elapsed |
| `DISPUTED` | `ACTIVE` | Confidence back to at least 0.9 with enough vehicles |
| `DISPUTED` | `RETIRED` | Confidence below 0.3 |
| `DISPUTED` | `EXPIRED` | TTL elapsed |

Closures use a 2-hour half-life, a 6-hour TTL, and a 30-minute candidate timeout. `SPEED_LIMIT` does not decay and has no TTL. That is why a permanent edit still wants a human review step, which this slice does not include.

## Storage strategy

| Store | What it holds | Durability |
|---|---|---|
| Redpanda `obs.raw` | Accepted observations, keyed by vehicle | The ingest acknowledgement. Replay feeds the matcher after a crash. |
| Redpanda `obs.matched` | Snapped observations, keyed by segment | One consumer owns a segment, so two updates of the same feature are ordered. |
| Redpanda `obs.dlq` | Rejected and poison payloads | Inspection. These do not change the map. |
| Redpanda `map.changes` | Published feature changes, keyed by H3 cell | The push and catch-up log. Subscribers dedupe by `(cell, seq)`. |
| Postgres | Roads, features, evidence, history, cell sequences, outbox, last vehicle fix | The source of truth for the current map. The feature write and the outbox insert commit together. |
| Redis | `obs-seen:{vehicle}:{observation}` for 24 hours | Optional. A retry can be skipped before it hits the log, and only after the broker has confirmed. |

The outbox is how the database and the log stay aligned. The relay may publish a row twice if it crashes after the send and before `published_at` is set. Subscribers treat the second copy as a duplicate.

Production retention for raw observations is a 30-day object archive. This slice does not run that archiver. The log is the raw store.

The operator console calls the region API with `include_retired=true` and labels `RETIRED` as resolved, so a drive-through that has been cleared stays on the demo map. A vehicle client omits that flag and does not see retired or expired features.

## Consistency model

The current map is the Postgres row, not the log. A feature update is strongly consistent inside one transaction: the new version, the history row, the cell sequence, and the outbox rows commit or roll back together. The version check is optimistic. Two correlators cannot both write the same version.

Readers are eventually consistent with that commit. They learn about it when the relay publishes `map.changes` and the API pushes the event, or when they read the region snapshot. A snapshot returns the latest sequence per cell, so a client can start from a known point and then apply only newer events.

Order is per H3 cell, not global. A change that covers two cells gets one sequence number in each cell. A subscriber ignores a sequence it has already applied. A gap means "do not skip ahead": the client fetches the missing page, or snapshots again if the server returns `410`.

Idempotency has two layers. Redis can drop a retry after a confirmed publish. The durable rule is the evidence primary key. A second delivery of the same observation does not change the feature.

A quiet score change under 0.05 does not publish a new version. Evidence is still stored. That keeps the log from moving on noise.

## Failure handling

| Failure | Behaviour |
|---|---|
| Broker down during upload | `503`. The observation is not marked seen. The vehicle retries the same ids. |
| Redis down | Ingest continues. Dedup falls back to the evidence primary key. |
| Matcher rejection | The observation goes to `obs.dlq`. It never becomes evidence that scores. |
| Worker dies before commit | The transaction rolls back. The message is delivered again. One evidence row and version 1 result. |
| Worker dies after commit | The evidence key already exists. The redelivery is a no-op. |
| Version conflict | The correlator reloads and retries up to five times. |
| Handler throws five times | The payload is copied to `obs.dlq` and the offset is committed. |
| Relay dies after publish, before the published mark | The row is sent again. Subscribers drop the duplicate sequence. |
| Relay dies before publish | The unpublished row is sent on the next poll. |
| Client misses an event | It detects the sequence gap and calls the changes API. |
| Change history trimmed | `410`. The client loads a new region snapshot. |
| Websocket client falls behind | Its queue is dropped and it is sent `reset` so it snapshots instead of growing memory without bound. |
| Late `ABSENT` older than the TTL | Stored, not applied. Current confidence does not change. |
| `ABSENT` and no open feature | Stored, not applied. Absence does not create a feature. |

## Scaling strategy

The laptop runs 4 partitions per topic. The production note is 64 partitions, sized for a peak around 2,000 observations per second per consumer. `obs.raw` is keyed by vehicle so one vehicle's reports stay ordered. `obs.matched` is keyed by segment so one correlator owns a feature. `map.changes` is keyed by H3 cell so subscribers of a neighbourhood share an order.

The first scale-out is more matcher and correlator consumers, one per partition. The API scales by adding stateless processes. Each process reads the whole change log, which is acceptable while one city fits in that log and is the wrong shape once the log is large. The later split is to partition API subscriptions by area so a process reads only the cells it serves.

Postgres stays a single primary until write rate or data size says otherwise. The shard key would be geographic area, matching the segment and cell keys, so a feature and its evidence stay on one shard. PostGIS does the candidate road search. The heading choice stays in the service, which keeps the match rule testable without a database.

Redis is a cache in front of dedup, not a source of truth, so it can be dropped or sharded without changing the map.

What this slice does not scale: multi-region active-active, cross-region conflict resolution, and a separate read model. Those wait until one city on one primary is no longer enough.

## Implementation approach

The work was built in the order a reviewer can run.

1. Domain rules first: score, state machine, and validation, with tests that do not need Docker.
2. An in-memory store with the same version, idempotency, and outbox rules as Postgres, so pipeline tests crash and replay without a database.
3. Matching, messaging, and the Postgres schema, including the seed road.
4. The worker and the HTTP API, including `503` when the broker is down and `410` when a sequence has been trimmed.
5. Five scripted demos: three vehicles to active, ten duplicate ids counted once, five reports from one vehicle staying a candidate, a drive-through that is disputed and then resolved, and a two-day-old "open" report that does not clear a closure.
6. An operator console so those outcomes are visible. The console opens on an empty road, plays cars along the seed road, and reloads the region after each scenario so a missed websocket event still shows the row.

Tests run with `uv run pytest` and do not need Docker. The live path is `docker compose up -d`, `uv run mapping-migrate`, and `uv run mapping-dev`, then the console at `http://localhost:5173`.

## Decisions

| Decision | Why | What it costs |
|---|---|---|
| A log in front of the database | A crash can replay observations. The API can refuse a batch when the log cannot confirm it, so the vehicle still holds the only copy. | More moving parts than writing straight to Postgres. |
| Key matched observations by segment | One consumer updates a feature. Two workers cannot race the same segment. | A feature near a segment boundary is only as consistent as the matcher's choice of segment. |
| Postgres transaction plus outbox | The map row and the event that describes it commit together. The relay can retry publish without inventing a second version. | A short delay between commit and push. A crash can publish a duplicate, which subscribers ignore. |
| Log-odds and an explicit state machine | The confidence numbers are explainable and tested. A sharp drop stops in `DISPUTED` instead of jumping to `RETIRED`. | Thresholds are not tuned on real detections. |
| Latest report per vehicle, and no self-confirm | Ten repeats and five reports from one car do not become an active closure. | A truthful single witness stays a candidate until others agree. |
| Heading match, not nearest road | At a junction, an eastbound vehicle snaps to the eastbound segment. | A bad heading is dropped even when a road is nearby. |
| Along-track distance for "same feature" | Two potholes about 20 m apart stay two features. A closure matches within 40 m. | A long closure can be stored as more than one feature until reports overlap. |
| Per-cell sequences and `410` | Clients can catch up in order. Trimmed history fails closed instead of silently skipping a closure. | Clients must handle gaps and snapshots. |
| Certificate subject from a header | The service is testable without a CA, and the body cannot pick the vehicle id. | Until a proxy overwrites the header, a caller can forge an identity. |
| Redis dedup is optional | Repeats can be stopped before the log, but only after a confirmed publish. | When Redis is down, duplicates are published and the evidence key absorbs them. |
| Operator console keeps resolved features | The demo has to show that a drive-through ended. The default region API still hides `RETIRED` and `EXPIRED` from vehicles. | The console and the vehicle map are different views of the same row. |
| Build the laptop slice, design the rest | Multi-region, a CA, review, lane inference, reputation, and the archiver are real, and they are not needed to prove ingest, match, correlate, and push. | This repository is not a production deployment. |
