# CityFlow — Project Plan (replaces the team outline)

*Real-time supervision of connected parkings and urban mobility — M2 Data Engineer, "Infrastructure et orchestration des données"*

| | |
|---|---|
| **Version** | 1.1, written 2026-11-18, revised 2026-12-10 (grading weights, batch processing, polling instead of SSE, Windows workflow, re-sequenced roadmap) |
| **Team** | 6 members registered (the brief says 4; the instructor adapted it to our class). Usually 4 present per session. |
| **Target load** | 40-45 h per student |
| **Defense** | J9, 30 min (4 min context, 6 min architecture, 10 min live demo, 5 min imposed diagnostic, 5 min individual questions) |
| **Sources** | Official brief (`cityflow_instructions.md`), our original outline, and the review done with Claude (analysis + corrections) |

> **How to read this document.** Sections 1-3 say *what* we build and *why*. Sections 4-7 say *how* it works. Sections 8-11 are the product and quality bars. Sections 12-15 are *who does what, when*, and what can go wrong. Section 16 is the glossary. Every architecture choice states its alternatives and why we picked one: we have to defend them orally.

---

## 0. Status and open points

| Open point | Why it matters | Owner / deadline |
|---|---|---|
| Exact dates of J3-J8 and of the defense (J9) | The plan below is organised by session number, not calendar date | Confirm with the instructor |
| UI technology (section 4.4) | Decides who needs which skills in J4-J5 | Decide at the start of J3 |
| Thresholds (silence, drift, saturation) | Starting values are proposed in section 6.3; the team tunes them against simulator data | J4 |
| Two absent members | Individual grading applies to everyone: they must be able to explain the pipeline | Give them tickets + PR reviews from J3 |
| Docker Desktop + `uv` on every laptop | Nothing runs without them; GNU Make is optional (section 4.3, D16) | Everyone, before J4 |

**Status at J3/J4 (2026-12-10).** J2 is done: frozen contract v1, DDLs, docker-compose, seeded simulator, `inject_fault.py`, CI. The J3 goal (processor happy path) slipped to J4; the roadmap in section 13 is re-sequenced accordingly. Because 6 people can also work between sessions, the plan is organised around **a working vertical slice first, breadth second** (section 3.3).

---

## 1. Context and mission

An urban agglomeration operates several connected parkings. Sensors report entries, exits, available places and equipment state. The data is irregular: stuck sensors, impossible counters, lag between gate events and displayed occupancy.

**Mission:** build **CityFlow**, a platform that:
1. consolidates the parking event streams;
2. enriches them with weather and city events (context only, never used to hide collection errors);
3. detects inconsistencies;
4. offers a real-time and historical supervision interface.

**Deliverable nature:** a demonstrable, observable, documented, reproducible data product. Not a notebook, not a static dashboard.

**Success criterion (from the brief):** the jury injects an impossible counter or cuts a sensor. CityFlow signals the uncertainty, avoids showing a false business value, and lets the team diagnose and fix it.

## 2. Users and the decisions they make

| User | Decision | Where in CityFlow |
|---|---|---|
| Supervision center | Where is the city close to saturation? Which alerts need action? | City view, alerts |
| Parking manager | What is happening in my parking? Is the sensor reliable? | Parking view, History |
| Mobility manager | Compare zones and periods, prepare traffic plans | History, Context, zone comparison |
| Data/ops team | Is the pipeline healthy? Is the displayed value trustworthy? | Quality / technical view, runbook |

Not users: the general public.

## 3. Scope

### 3.1 Priorities (MoSCoW)

Origin: **[B]** brief, **[O]** our outline, **[+]** analysis addition.

| Priority | Item | Origin |
|---|---|---|
| **Must** | Kafka ingestion of events (ENTRY, EXIT, SNAPSHOT, SENSOR_STATUS) | B, O |
| | Validation: schema, dedup, bounds, with quarantine/DLQ; a bad event never crashes the pipeline | B |
| | Current and historical occupancy with delta-vs-snapshot coherence check | B, O |
| | Detection of durable saturation, impossible counter, silent sensor | B |
| | `INCERTAIN` state: "0 places" is never confused with "no data" | B |
| | Documented rule for contradictory snapshots | B |
| | Reference data in PostgreSQL (capacity, coordinates, zone, number of charging points) | B, O |
| | Weather + city events loaded by Airflow, with freshness and validity period | B, O |
| | Idempotent daily consolidation (rerunnable without double counting) | B, O |
| | API (REST); the dashboard auto-refreshes every 2 s | B, O |
| | Dashboard with 5 views: City, Parking, History, Context, Quality | B |
| | "Similar days" comparison (simple version) | B |
| | Alerts: durable saturation + sensor silence (at least 2 actionable) | B |
| | Observability: events/s per parking, last-event age, lag, anomaly/duplicate/reject counts, job status, structured logs, exposed at `/metrics` and displayed in the Quality / technical view (the brief's technical dashboard) | B |
| | Seeded simulator + fault injection (CLI and/or API route) | B, O |
| | The 6 required tests + CI/CD with proof of execution | B |
| | Runbook, README ("start in under 15 minutes"), architecture diagram, docker-compose | B |
| **Should** | Healthchecks, centralised logs | O |
| | Zone comparison view | B, + |
| | Replay of quarantined messages after a fix | + |
| **Nice to have** | Traffic / public-transport context (our idea, not in the brief) | O |
| | Entry-burst anomaly (entries per minute far above the parking's normal rate), separate from saturation | + |
| | Weather- and event-aware similar-day matching | + |
| | Map view with latitude/longitude | + |
| | Prometheus + Grafana dashboard (the Quality view already satisfies the brief) | + |
| | SSE push, possibly only for critical alerts (polling every 2 s is the baseline, D8) | + |
| | Heatmap hour × weekday | + |
| | Alert acknowledgement by operators | + |
| | Email/Slack alert channel, Kafka UI, schema registry | + |
| **Won't** | Real barrier control; payment/tariffs; ML model; citizen app; Kubernetes / multi-broker HA | B, O, + |

**Nice-to-have items are only started after the brief-required scope works end to end (feature freeze, J7).** Nothing required by the brief is ever cut; only items that are not in the brief are optional.

**On traffic data.** The brief names only two context sources: weather and city events. Traffic/public transport is our addition. Each extra source costs a fetch job (or a simulator), a table, freshness/validity metadata, a UI panel, tests and docs, and it pushes toward prediction (excluded ML). We keep the door open with one generic table, `context_signals(signal_type, zone, value, valid_from, valid_to, fetched_at, source)`: adding traffic later is one extra DAG, no redesign.

### 3.2 Brief compliance matrix

| Brief requirement | How CityFlow satisfies it | Session |
|---|---|---|
| Continuous ingestion of occupancy/entry/exit events | Kafka topic `parking-events` + simulator | J4 |
| Scheduled weather / events / referential load | Airflow DAGs → `context_signals`, referential refresh | J6 |
| Current and historical occupancy with coherence control | Processor state + ClickHouse history + drift detection | J4-J6 |
| Saturation, silent sensor, impossible counter detection | State machine + watchdog + rules (section 6) | J5 |
| API / service layer | FastAPI REST (+ `/metrics`) | J5 |
| Dashboard: city + parking + history + anomalies | 5 views (section 8) | J5-J6 |
| Daily batch consolidation and reconciliation | Airflow DAG, partition-overwrite design | J6 |
| Technical observability and freshness | Metrics + structured logs + Quality view | J6 |
| Never negative / over-capacity occupancy without explicit alert | Transactional bound check + critical alert | J4 |
| History explains the current value | Raw events kept in ClickHouse; state changes logged | J4 |
| Temporary flow loss is detected and visible | Watchdog + freshness badge | J5 |
| Consolidations rerunnable without double counting | Overwrite-by-day design + test | J6 |
| Reproducible on a dev environment | docker-compose + Makefile / PowerShell equivalents + seeded simulator | J2 |
| 30-second comprehension of the global state | City view design (section 8) | J5 |
| "No data", "late data", "error" handled explicitly | Distinct UI states for each | J6 |
| Deliverables: product, Git repo, architecture, simulator, quality & observability, analytics, runbook | Repo layout (section 12.3) | J2-J8 |

### 3.3 Grading weights and effort allocation

The brief (§11) grades out of 100. **Effort goes where the points are, and a working vertical slice always beats breadth.** Pipeline, quality and architecture are 45 points; the interface is 10. The jury's success criterion (inject an impossible counter, cut a sensor) is a pipeline test, not a UI test.

| Rubric criterion | Points | CityFlow features that earn them | Tier |
|---|---|---|---|
| Architecture & justification | 15 | ADRs, decision table (section 4.3), diagram, honest limits | 1 |
| Pipeline / orchestration | 15 | Processor batch loop, watchdog, Airflow DAGs, idempotent consolidation, replay | 1 |
| Quality / idempotence / errors | 15 | Dedup, bounds, DLQ, `INCERTAIN`, reconciliation rule, replay stability | 1 |
| Storage & model | 10 | PostgreSQL vs ClickHouse split, keys, partitioning, justification | 2 |
| Observability & exploitation | 10 | Metrics, structured logs, Quality view, 2+ alerts, runbook | 2 |
| Tests & CI/CD | 10 | The 6 required tests, CI proof | 2 |
| Defense & collective mastery | 10 | Live demo, fault injection, everyone can explain everything | 2 |
| API & product interface | 10 | API, City / Parking / History / Context / Quality views | 3 |
| Documentation | 5 | README, architecture, runbook, decisions | 3 |

Per-feature weight (5 = the demo fails without it, 1 = polish):

| Weight | Feature |
|---|---|
| **5** | Processor: validate, dedup, bounds check, DLQ; a bad event never stops the pipeline |
| **5** | `INCERTAIN` state: unknown is never displayed as 0 |
| **5** | Idempotent daily consolidation and its replay test |
| **4** | Silence watchdog and durable-saturation alert |
| **4** | Simulator + `inject_fault.py` with 3+ degraded scenarios (the jury will use them) |
| **4** | PostgreSQL / ClickHouse model and the batch write path |
| **4** | The 6 required tests and visible CI runs |
| **4** | Metrics, structured logs and the Quality view |
| **3** | Runbook (written as each feature lands, not at the end) |
| **3** | Airflow context DAGs (weather, events) with validity and freshness |
| **3** | API and the City + Parking views |
| **3** | History view (peak hours, saturated periods) |
| **2** | Context view, similar days, zone comparison |
| **2** | README and documentation polish |
| **1** | Nice-to-haves (Grafana, SSE, heatmap, map, acknowledgement) |

**Allocation rule:** roughly 55 % of the effort on weight 4-5 items, at most 20 % on the UI. Weight 1 items start only after the feature freeze.

---

## 4. Architecture

### 4.1 End-to-end flow

```
 simulator / inject_fault.py
            │ JSON events (key = parking_id)
            ▼
        ┌────────┐    ┌──────────────────────────────────────────────┐
        │ Kafka  │───▶│ PROCESSOR (one consumer group, Python)       │
        │ topic  │    │ 1 parse + contract check ─fail─▶ DLQ         │
        │ parking│    │ 2 reference check        ─fail─▶ DLQ         │
        │ -events│    │ 3 PostgreSQL transaction (per batch):        │
        └────────┘    │      dedup (processed_events)                │
                      │      bounds check + state update             │
                      │ 4 ClickHouse batch insert (idempotent)       │
                      │ 5 commit Kafka offsets (whole batch)         │
                      │ + watchdog thread (silence, saturation)      │
                      └───────┬───────────────────────┬──────────────┘
                              ▼                       ▼
                      ┌──────────────┐        ┌──────────────┐
                      │ PostgreSQL   │        │ ClickHouse   │
                      │ referential, │        │ raw events,  │
                      │ live state,  │        │ rollups      │
                      │ alerts, DLQ, │        └──────┬───────┘
                      │ context      │               │
                      └──────┬───────┘               │
                             ▼                       ▼
                      ┌─────────────────────────────────────┐
  Airflow ───────────▶│ FastAPI: REST (+ /metrics)          │──▶ Dashboard
  (weather, events,   └─────────────────────────────────────┘    (polls every 2 s)
   consolidation)
```

### 4.2 Component responsibilities

| Component | Role in plain words | Holds |
|---|---|---|
| **Kafka** | Durable message queue between sensors and our code. Events wait if we are down and can be re-read | Topics `parking-events`, `parking-events.dlq`, `simulator-control` |
| **Processor** | Our Python code: the single place where events are validated and applied | No data of its own |
| **PostgreSQL** | Strict, transactional store for "right now" and reference data | `parkings`, `sensors`, `parking_live_status`, `processed_events`, `alerts`, `dlq_events`, `context_signals`, `pipeline_runs` |
| **ClickHouse** | Column store for fast history analysis | `sensor_events`, rollup tables |
| **Airflow** | Scheduler for periodic jobs (not in the live path) | DAGs: context fetch, daily consolidation, referential refresh |
| **FastAPI** | Serving layer: reads both databases, pushes alerts live | Nothing persistent |
| **Dashboard** | What operators look at | Nothing persistent |

### 4.3 Key decisions, alternatives, and why

| # | Decision | Alternatives considered | Why this one |
|---|---|---|---|
| D1 | **One processor** validates before writing anywhere (replaces our outline's two separate writers) | Two consumers (one → ClickHouse, one → PostgreSQL); ClickHouse Kafka engine reading the raw topic | Two writers can drift apart and the Kafka engine would store invalid events. One writer = one place for the rules and one commit point |
| D2 | **Message key = `parking_id`** | Random/round-robin partitioning | All events of a parking go to the same partition, so they are processed in order by one worker. Occupancy is order-sensitive |
| D3 | **Dedup + state update in one PostgreSQL transaction** (the parking rows are locked, the `processed_events` ledger is checked and then written, the state is updated by a guarded `UPDATE`; see ADR-0009) | `places = places ± 1` without dedup (not idempotent); dedup only in ClickHouse (eventual) | Kafka may deliver a message twice (at-least-once). The transaction makes "apply once" exact |
| D4 | **Per batch: PostgreSQL first, ClickHouse second, Kafka offsets committed last** | ClickHouse first (original proposal); one ClickHouse insert per event | If ClickHouse were first, duplicates and out-of-bound events would reach the history before being rejected. The processor reads a small batch (e.g. up to 500 messages or 1 s), applies it in **one PostgreSQL transaction**, sends the accepted events in **one ClickHouse batch insert**, then **commits the offsets once**. ClickHouse is built for few large inserts: one insert per event creates thousands of tiny storage parts and degrades it. Bad messages go to the DLQ and never abort the batch. If the processor crashes between the steps, Kafka redelivers the batch; duplicates are skipped in PostgreSQL but still re-sent to ClickHouse, so the two stores heal |
| D5 | **ClickHouse `ReplacingMergeTree`** ordered by `(parking_id, event_time, event_id)` | Plain `MergeTree`; `SummingMergeTree` directly on events | Re-inserting the same event is harmless (same key replaced at merge). Dedup at merge is *eventual*, so queries use `FINAL` or `argMax`; strict dedup is PostgreSQL's job |
| D6 | **Rollups (5 min / hour / day) computed by batch, not by materialized views** | `SummingMergeTree` + materialized view on insert | A materialized view fires on every insert, including re-inserted duplicates → double counting. A batch job that recomputes a time bucket and overwrites it is idempotent and *is* the "rerunnable consolidation" the brief demands |
| D7 | **Silence detection by a watchdog inside the processor**, using `ingested_at` | Airflow DAG every minute; sensor clock (`event_time`) | Airflow is too coarse/heavy for a live check. A sensor with a wrong clock must not be able to hide its own silence |
| D8 | **The dashboard polls the API every 2 s** | SSE (server push); WebSocket | Meets "alert visible without a page refresh" at the lowest cost: plain HTTP, stateless, easy to test and to demo. SSE stays a nice-to-have, possibly only for critical alerts; the API shapes are identical, so it can be added later without redesign |
| D9 | **FastAPI** | Flask; Django | Async, Pydantic models shared with the contract, automatic OpenAPI docs, SSE available later if wanted |
| D10 | **Pydantic v2** for the contract | Cerberus, JSON Schema only, dataclasses | Type validation, clear error details, exports a JSON Schema. The same model is used by simulator, processor and API |
| D11 | **`confluent-kafka`** client | `kafka-python`, `aiokafka` | Maintained, based on librdkafka (production-grade), explicit offset control. Cost: a heavier install than pure-Python clients |
| D12 | **Kafka in KRaft mode, single broker** | With ZooKeeper; multi-broker | ZooKeeper is being phased out; one broker is enough for the scope. Multi-broker HA is a documented limit, not a goal |
| D13 | **Monorepo organised by component** | One repo per service; folders per person | One CI, one compose file, and roles rotate so folders must not map to people |
| D14 | **`uv` for Python dependencies** | pip + requirements.txt; Poetry | Fast, one lockfile for reproducibility. Fallback: plain pip if the team struggles |
| D15 | **Generic `context_signals` table** | One table per source | Weather and events now, traffic later with no redesign |
| D16 | **Windows-friendly workflow**: Docker Desktop + `uv`; GNU Make optional (every target has a PowerShell / `uv run` equivalent in the README); processor, API and dashboard run on the host with `uv run`, only Kafka / PostgreSQL / ClickHouse run in Docker until J7 | Make-only; WSL-only; everything containerised from day 1 | Part of the team works on Windows, where Make is not installed. Host-run Python gives a fast edit-run loop and normal debuggers; containerising the applications is a J7 reproducibility task. The brief only requires a "reproducible dev environment" and a README that starts in under 15 minutes |

### 4.4 UI technology (open decision, recommendation)

| Option | Refresh every 2 s | Effort | Comment |
|---|---|---|---|
| A. FastAPI serves a light front-end (vanilla JS or Alpine.js, Chart.js, optional Leaflet; no build step) | `fetch` + `setInterval` | Medium; some JS | Best look and control; choose it only if someone is comfortable with JS |
| **B. Streamlit** reading the FastAPI endpoints | Auto-refreshing fragment | Low; pure Python | **Recommended default**: the UI is 10 of 100 points and the team is data engineers; the API boundary lets us swap it later |
| C. React/Vue | `fetch` polling or SSE | High (build tooling) | Too heavy for the time and the points at stake |

### 4.5 Known limits (to state honestly at the defense)

- Single Kafka broker, no HA.
- Two stores means two failure modes; consistency is handled by ordering (D4) and idempotence, not by distributed transactions.
- PostgreSQL alone could handle this data volume; ClickHouse is used because the brief's analytical use case justifies it and because history and live state have different access patterns.
- Dedup window: `processed_events` is purged after N days; a replay older than that is not protected by PostgreSQL (ClickHouse still dedups at merge).

---

## 5. Data contracts

### 5.1 Parking event, v1 (topic `parking-events`)

Example (from the brief, extended):

```json
{
  "schema_version": 1,
  "event_id": "GATE_A_02:123",
  "event_time": "2026-11-19T17:42:10Z",
  "parking_id": "PERRACHE_01",
  "sensor_id": "GATE_A_02",
  "event_type": "ENTRY",
  "vehicle_delta": 1,
  "reported_occupancy": 731
}
```

| Field | Type | Required | Rule |
|---|---|---|---|
| `schema_version` | int | yes | Must be a known version (1) |
| `event_id` | string | yes | **Deterministic**: `<sensor_id>:<sensor sequence number>`, matching `^[A-Z0-9_]+:(0\|[1-9][0-9]*)$` with no leading zeroes except `0`. A resend after reconnection keeps the same id, otherwise dedup is impossible |
| `event_time` | ISO-8601 UTC | yes | Sensor clock. Must be timezone-aware, not far in the future |
| `parking_id` | string | yes | Must exist in the referential |
| `sensor_id` | string | yes | Must exist and belong to `parking_id` |
| `event_type` | `ENTRY` \| `EXIT` \| `SNAPSHOT` \| `SENSOR_STATUS` | yes | |
| `vehicle_delta` | int | ENTRY / EXIT | Sign convention: ENTRY > 0, EXIT < 0 |
| `reported_occupancy` | int or null | SNAPSHOT (optional on ENTRY/EXIT) | Compared to capacity and to computed occupancy |
| `sensor_status` | `OK` \| `DEGRADED` \| `OFFLINE` | SENSOR_STATUS | Equipment state |

`ingested_at` is added by the processor (our clock) and is **not** part of the producer contract. Rule: `event_time` = what the sensor says; `ingested_at` = when we received it. Late or out-of-order events and wrong sensor clocks are handled by keeping both.

**Evolution policy:** v1 is frozen. Only additive, optional fields are allowed afterward, through a PR approved by all present members and a `schema_version` bump.

### 5.2 Kafka topics

| Topic | Key | Content |
|---|---|---|
| `parking-events` | `parking_id` | Events (contract v1) |
| `parking-events.dlq` | `parking_id` or null | Raw payload + reason (copy of the DLQ row, for replay) |
| `simulator-control` | null | Commands to the simulator (e.g. silence a sensor) |

### 5.3 Reference and context data

- **Referential** (CSV loaded into PostgreSQL): `parkings(parking_id, name, address, latitude, longitude, zone, capacity, charging_points, alert_threshold_pct)`; `sensors(sensor_id, parking_id, type, active)`.
- **Context** (`context_signals`): weather (rain, temperature, conditions) and city events (concert, match, trade show; time; zone). Every row carries `valid_from`, `valid_to`, `fetched_at`, `source`. A row without validity period is rejected (`CONTEXT_MISSING_VALIDITY`). Sources are simulated APIs/CSV, as allowed by the brief.

---

## 6. Data quality and trust model

### 6.1 Four possible outcomes for a problematic message

| Outcome | Meaning | Example |
|---|---|---|
| **IGNORE** | Harmless, counted in a metric | Duplicate after reconnection |
| **REJECT** | Unusable; stored in the DLQ with the reason | Malformed JSON |
| **QUARANTINE** | Parsable but suspicious; stored aside, never applied to state | Occupancy above capacity |
| **ANOMALY** | Stored in history and flagged; parking state becomes `INCERTAIN` | Sudden drop 740 → 0 |

### 6.2 DLQ reason codes

Origin: **B** derived from a brief rule, **T** our team's notes, **+** analysis addition.

| Code | Trigger | Outcome | Origin |
|---|---|---|---|
| `DUPLICATE_EVENT` | `event_id` already processed | IGNORE | B, T |
| `IMPOSSIBLE_COUNT` | Occupancy < 0 or > capacity | QUARANTINE + critical alert | B, T |
| `INVALID_SCHEMA` | Missing field, wrong type | REJECT | T |
| `DELTA_SNAPSHOT_MISMATCH` | Computed vs reported occupancy diverge beyond threshold | ANOMALY | B |
| `SNAPSHOT_CONTRADICTION` | Conflicting snapshots for the same moment | ANOMALY (rule in 6.4) | B |
| `CONTEXT_MISSING_VALIDITY` | Weather/event row without validity period | REJECT (Airflow load) | B |
| `MALFORMED_JSON` | Payload cannot be parsed | REJECT (raw bytes kept) | + |
| `UNKNOWN_EVENT_TYPE` | Value outside the enum | REJECT | + |
| `UNSUPPORTED_SCHEMA_VERSION` | Unknown `schema_version` | REJECT | + |
| `UNKNOWN_PARKING` / `UNKNOWN_SENSOR` | Id not in referential | REJECT | + |
| `SENSOR_PARKING_MISMATCH` | Sensor belongs to another parking | REJECT | + |
| `INVALID_TIMESTAMP` | Unparsable, naive, or far-future `event_time` | REJECT | + |
| `STALE_EVENT` | Older than the accepted lateness window | QUARANTINE (history only) | + |
| `DELTA_SIGN_MISMATCH` | ENTRY with negative delta, or EXIT with positive | REJECT | + |
| `SUDDEN_DROP` | e.g. 740 → 0 in 30 s | ANOMALY, state `INCERTAIN` | + |
| `PROCESSING_ERROR` | Unexpected exception (catch-all) | REJECT with stack trace | + |

Silent sensors are **not** a DLQ case: it is an absence of events, handled by the watchdog and an alert.

Each DLQ row stores: raw payload, reason code, error detail, Kafka topic/partition/offset, `received_at`, processor version.

### 6.3 Parking state machine (starting thresholds, all configurable)

| Concept | Values | Rule |
|---|---|---|
| **Freshness** (per sensor and per parking, from `ingested_at`) | `FRESH` / `STALE` / `SILENT` | FRESH ≤ 2 min; STALE 2-15 min; SILENT > 15 min |
| **Status** | `OK` / `SATURE` / `INCERTAIN` | See below |

- → `SATURE`: occupancy ≥ `alert_threshold_pct` (default 95 %). A **durable saturation alert** is raised if it holds for ≥ 10 min (configurable).
- → `INCERTAIN` if any of: an active sensor is `SILENT` (> 15 min); a `SUDDEN_DROP` or `IMPOSSIBLE_COUNT` was detected; drift between computed and reported occupancy is above tolerance.
- `INCERTAIN` → `OK` only when fresh data arrives **and** a consistent snapshot confirms the computed value (or an operator/batch reconciliation resolves it).
- The UI never shows "0" when the status is `INCERTAIN`; it shows "unknown" plus the last known value and its age.
- **Sudden drop rule:** a reported occupancy that falls by more than 30 % of capacity within 60 s while the entry/exit deltas of that window explain less than half of the change.
- **Drift tolerance:** `max(20 vehicles, 5 % of capacity)`.
- **Recovery time.** After an anomaly, the status returns to `OK` at the first consistent snapshot, which the simulator sends every `snapshot_interval_seconds` (300 s in `simulator/config.yaml`), so recovery happens **within 5 minutes**. For a live demo, inject a healthy snapshot (`--type RECOVER`); it is an ordinary snapshot, so the same rule applies and nothing is bypassed.

**Default timings are too long for a live demo, and all of them are adjustable.** The 2 min / 15 min freshness limits, the 10 min saturation hold and the 5 min snapshot interval would make a 10-minute demo mostly waiting. They are settings, not constants:

| Setting | Default | Demo value | Where to change it |
|---|---|---|---|
| Freshness: STALE after / SILENT after (planned J5: `PROCESSOR_FRESH_UNTIL_S`, `PROCESSOR_SILENT_AFTER_S`) | 120 s / 900 s | 20 s / 45 s | `.env` (ignored by git), then restart the processor |
| Saturation held before the alert (planned J5: `PROCESSOR_SATURATION_HOLD_S`) | 600 s | 20 s | `.env` |
| Saturation threshold | 95 % | unchanged | `alert_threshold_pct` in `data/reference/parkings.csv` (loaded into PostgreSQL at first start) |
| Drift / sudden-drop thresholds (existing: `PROCESSOR_DRIFT_*`, `PROCESSOR_DROP_*`) | see above | unchanged | `.env` |
| Simulator snapshot interval | 300 s | 60 s | `snapshot_interval_seconds` in `simulator/config.yaml` |

The demo script lists the exact values to paste in `.env`. Defaults stay the real values so the documented rules are the tested ones.

### 6.4 Snapshot reconciliation rule (to document in `docs/data-quality-rules.md`)

1. Every snapshot is stored in history (never discarded).
2. Snapshot within tolerance of computed occupancy → computed is aligned to it (accumulated counting error reset), logged.
3. Snapshot outside tolerance → `DELTA_SNAPSHOT_MISMATCH` anomaly, status `INCERTAIN`, **no automatic correction**; computed value is shown as "estimated".
4. Two snapshots within 30 s that contradict each other → `SNAPSHOT_CONTRADICTION`, status `INCERTAIN` until a later consistent snapshot.
5. The daily consolidation recomputes occupancy from raw events and reports the residual drift.

---

## 7. Data model overview (full DDL in `infra/`)

**PostgreSQL**

| Table | Purpose |
|---|---|
| `parkings`, `sensors` | Referential; sensors add `last_status` (`OK`, `DEGRADED`, `OFFLINE`, or NULL for never reported) and `last_status_at` |
| `parking_live_status` | One row per parking: `computed_occupancy`, `reported_occupancy`, `reported_at`, `delta_since_reported`, `status`, `status_reason`, `last_event_at`, `updated_at` |
| `processed_events` | `event_id` primary key: the dedup ledger, with the first decision (`outcome`, `reason`) so a redelivery can heal ClickHouse without re-sending quarantined events |
| `alerts` | Type, severity, open/close times, acknowledgement. A partial unique index prevents two open alerts of the same type for one parking |
| `dlq_events` | Quarantine / DLQ with full diagnostics |
| `context_signals` | Weather, events (and later traffic) with validity and freshness; `zone` defaults to `CITY` and `signal_key` identifies the signal within its type (empty for weather) |
| `pipeline_runs` | Status and duration of each batch run |

**ClickHouse**

| Table | Purpose |
|---|---|
| `sensor_events` | Raw valid events; `ReplacingMergeTree`, partitioned by month, ordered by `(parking_id, event_time, event_id)` |
| `occupancy_5min`, `occupancy_hourly`, `occupancy_daily` | Option C rollups of observed events: `entry_count`, `exit_count`, `snapshot_count`, `max_reported`, `last_reported`, `saturated_snapshot_count`, `anomaly_count`, `version`; keyed by `(parking_id, bucket_start)` so a re-run overwrites. 5-minute/hourly partitions are UTC days; daily partitions are UTC months. |
| `anomaly_events` | `ReplacingMergeTree` history keyed by `(parking_id, event_time, anomaly_type, event_id)`; `detected_at` is processor metadata and is not in the key, while watchdog anomalies use `event_id=''` and the silence start as `event_time` |

---

## 8. Product: views, API and UX rules

| View | Minimum content | Question it answers |
|---|---|---|
| **City** | Cards/map of parkings: occupancy %, status, freshness, alert badge | Where is the city close to saturation? |
| **Parking** | Occupancy, capacity, entries/exits, incidents, short history, sensor list with freshness | What is happening in this parking? |
| **History** | Occupancy curves, peak hours, saturated periods, heatmap | When and for how long does saturation occur? |
| **Context** | Weather, nearby events, comparison with similar days | What may explain this peak? (no automatic causality claim) |
| **Quality / technical** | Silent sensors, inconsistencies, lag, rejects, DLQ count, events/s | Is the displayed value reliable? |

**Quality view in two steps.** J5 (minimal, data we already produce): silent or stale sensors with last-event age, DLQ rejects and quarantines by reason, duplicates ignored, open anomalies and alerts, processor "last batch" time. J6 (complete): consumer lag, events/s per parking, Airflow job status and duration, ClickHouse-based trends.

**UX rules:** global state readable in < 30 s; alerts interpretable (not logs); drill-down from city → parking → incident; every figure carries a timestamp or freshness indicator; explicit states for *no data*, *late data*, *error*.

**Main API endpoints (draft):** `GET /api/parkings`, `GET /api/parkings/{id}`, `GET /api/parkings/{id}/history`, `GET /api/alerts`, `GET /api/quality`, `GET /api/context`, `POST /api/simulate/event`, `GET /metrics`, `GET /health`. The dashboard polls these every 2 s; an SSE endpoint (`GET /api/stream`) is a nice-to-have.

---

## 9. Observability

| Metric (Prometheus format at `/metrics`) | Meaning |
|---|---|
| `events_total{parking,type}` / events per second | Throughput per parking |
| `last_event_age_seconds{parking,sensor}` | Freshness |
| `events_rejected_total{reason}`, `events_duplicate_total`, `anomalies_total{type}` | Quality |
| `consumer_lag{partition}` | Streaming lag |
| `batch_duration_seconds`, `batch_status` | Consolidation health |

- **Logs:** structured JSON (one line per event: `event_id`, `parking_id`, `outcome`, `duration_ms`).
- **Actionable alerts (minimum 2):** durable saturation; sensor silence. Additional: impossible counter (critical), consumer lag too high, consolidation failure.
- **Display:** Quality view first; Prometheus + Grafana only if time allows (Should).

## 10. Tests and CI/CD

| Required test (brief §9) | Level |
|---|---|
| Occupancy < 0 or > capacity | Unit + scenario |
| Deduplication after reconnection | Integration |
| Sensor silence and freshness | Unit (fake clock) + scenario |
| Replay of a consolidated day (stable result) | Integration |
| Delta vs snapshot coherence | Unit |
| Integration through to the UI/API | End-to-end (compose) |

Rules: tests are written **inside each PR**, not saved for the end. CI (GitHub Actions) runs lint (ruff), unit tests, contract tests and `docker compose config` on every PR; a heavier integration job runs on `main`. CI proof (green runs) is part of the deliverable.

## 11. Hard scenarios → expected behavior

| Scenario | Expected behavior | How we demo it |
|---|---|---|
| Snapshot 0 while 740 vehicles 30 s earlier | `SUDDEN_DROP` anomaly, `INCERTAIN`, never "empty" | `inject_fault.py --type SUDDEN_DROP` |
| Entries exceed theoretical capacity | Quarantine, critical alert, state not updated | `--type OVER_CAPACITY` |
| One gate silent for 25 min | Freshness degrades, silence alert, `INCERTAIN` | `--type SENSOR_SILENCE --duration` (via `simulator-control`) |
| Duplicated events after reconnection | No double counting | `--type DUPLICATE` |
| Parking filled above its alert threshold and held there | Status `SATURE`; after the hold time, a durable-saturation alert (a different alert from any anomaly) | `--type FILL` (J5): injects entries until occupancy passes `alert_threshold_pct` |
| Load, +50 vehicles | Counted as normal traffic: occupancy rises by 50, no anomaly | `--type ENTRY --count 50` |
| Back to normal after an anomaly | A consistent snapshot restores `OK` and closes the quality alerts | `--type RECOVER` (J5): injects a healthy snapshot |
| Consolidation replayed for a day | Identical results | `make replay-day DATE=...` |
| Concert + rain + sudden peak | Context shown, no automatic causality | Seeded context + peak |
| Malformed message | DLQ, pipeline keeps running | `--type MALFORMED` |

---

## 12. Team organisation

### 12.1 Roles (rotate every session; nobody owns a tool permanently)

| Role | Covers |
|---|---|
| **A — Architecture / contracts** | Flow model, contracts, schemas, decisions (ADRs), risks |
| **B — Pipeline / orchestration** | Processor, Kafka, Airflow DAGs, retries, replay |
| **C — Storage / API / product** | Data model, queries, API, dashboard |
| **D — Quality / observability / delivery** | Tests, metrics, alerts, CI/CD, runbook |

With 4 present, each takes one role per session. Roles rotate by one position each session so everyone touches every layer. The 2 absent members take **async tickets** (simulator scenarios, tests, docs, DAGs) and **review PRs**.

### 12.2 Working rules

- `main` protected; short-lived branches (`feat/processor-dedup`); merge via PR.
- One review per PR, the reviewer is never the author.
- Contract and DDL changes require approval from all present members.
- Definition of done for a ticket: code + test + doc line + reviewed + CI green.
- End of every session: 5-minute "explain your layer" round (prepares the individual questions) and a demo of the full path as it exists.
- Work organised as GitHub issues on a project board (labels: `must`, `should`, session number).

### 12.3 Repository layout

```
cityflow/
├── README.md  Makefile  docker-compose.yml  .env.example  pyproject.toml
├── .github/ (workflows/ci.yml, pull_request_template.md, copilot-instructions.md)
├── contracts/        # Pydantic models, DLQ enum, JSON Schema export
├── infra/            # postgres/init, clickhouse/init, kafka topic creation
├── data/reference/   # parkings.csv, sensors.csv
├── simulator/        # seeded generator
├── scripts/          # inject_fault.py, replay_day.py, smoke_test.py
├── processor/        # validate, dedup, state, DLQ, watchdog
├── airflow/dags/
├── api/              # FastAPI REST + /metrics
├── dashboard/
├── tests/            # unit/ integration/ scenarios/
└── docs/             # architecture, decisions/, data-quality-rules, runbook, risks
```

---

## 13. Roadmap (J2 → J9)

Hours: brief targets 6 h (framing) + 14 h (pipeline/storage) + 12 h (product/ops) + 10-13 h (industrialisation/defense) per student. Our class time covers part of it; the rest is async.

| Session | Goal | Deliverables | Exit check |
|---|---|---|---|
| **J2** | Frame and set up | This document; frozen contract v1 + DLQ enum; DDLs; docker-compose with profiles; repo, branches, CI, `.env.example`; seeded simulator; `inject_fault.py`; MVP + risk list | Everyone runs `make up`; simulator events visible in Kafka |
| **J3** | Nominal pipeline (slipped to J4) | Not delivered; folded into J4 | n/a |
| **J4** | **Vertical slice (backend)** | Done: processor batch loop (validate, PostgreSQL transaction with dedup + bounds + state, ClickHouse batch insert, offset commit, DLQ), `verify_slice.py`, demo script. Moved to J5: API and City view | Simulator → Kafka → both DBs on every laptop; `DUPLICATE`, `MALFORMED`, `OVER_CAPACITY`, `SUDDEN_DROP` injections behave correctly (`verify_slice.py`: 9 PASS) |
| **J5** | **MVP demo (first showable screen)** | Silence watchdog; durable-saturation alert; freshness states; configurable demo timings (section 6.3); new faults `FILL` and `RECOVER`; API (parkings, detail, alerts, quality, `/health`, `/metrics`); dashboard with **City view, Parking view and a minimal Quality view** (section 8), refreshing every 2 s; demo script updated | MVP script (section 14) passes, with the demo timings |
| **J6** | Operations and breadth | Idempotent daily consolidation as an Airflow DAG; weather/events DAG; History and Context views; complete the Quality view (lag, batch status, events/s); similar days | Replay a day twice → identical results; all five views show real pipeline data |
| **J7** | Industrialise | The 6 required tests, CI proof, containerise processor/API/dashboard, 3+ degraded scenarios; **feature freeze at end of day** (all brief-required scope works) | Jury-style injection survives |
| **J8** | Documentation and rehearsal | Runbook, README, diagram, demo script, mock jury diagnostic; nice-to-haves only if everything above is solid | Dry run with no preplanned fixes |
| **J9** | Defense | | |

Work between sessions is expected (6 people). Rule: `main` always passes the end-of-session smoke test (simulator → Kafka → processor → both databases); one person per session is the "integration owner" and rotates.

## 14. MVP and demo script

**MVP = thinnest vertical slice satisfying the success criterion.** Included: 3 simulated parkings from CSV; seeded simulator; processor (validate, dedup, bounds, DLQ, writes); state machine + silence watchdog; alerts shown by the dashboard's 2 s refresh; API (parkings, detail, alerts, quality counts, `/health`, `/metrics`); City view + minimal Parking view + minimal Quality view; `inject_fault.py` with `FILL` and `RECOVER`. Excluded until after J5: weather/events DAGs, rollups, heatmap, similar days, polished docs.

**The MVP is done when this works** (with the demo timings of section 6.3 set in `.env`; the dashboard refreshes every 2 s, nothing is reloaded by hand):
1. Start the stack, the processor, the simulator, the API and the dashboard → the City view shows 3 parkings with occupancy, status and freshness, updating live.
2. Inject load (`ENTRY --count 50`) → occupancy rises by 50, no alert (normal traffic).
3. Inject `FILL` on a parking → it turns `SATURE`; after the demo hold time, a durable-saturation alert appears on the dashboard, and it closes when occupancy drops below the threshold.
4. Inject an impossible counter (`OVER_CAPACITY`) → it lands in the DLQ, the status becomes `INCERTAIN` (never "0"), a critical alert shows, and the Quality view's DLQ count increases.
5. Inject `SUDDEN_DROP` → `INCERTAIN` with the last known value and its age; inject `RECOVER` → back to `OK`, quality alerts closed.
6. Silence one sensor (`SENSOR_SILENCE`) → freshness goes `FRESH` → `STALE` → `SILENT`, then `INCERTAIN` with a silence alert; the Quality view shows the silent sensor.
7. Resend duplicates → nothing changes, and the Quality view's duplicate counter increases.

---

## 15. Risks

### 15.1 Project (management) risks

| Risk | Likelihood | Impact | Mitigation |
|---|---|---|---|
| Only 4 of 6 present each session | High | Medium | Small tickets finishable in one afternoon; async tasks and PR reviews for absent members |
| Knowledge silos (jury asks anyone) | Medium | High | Role rotation, cross-reviews, end-of-session explain round |
| Scope creep (traffic data, extra views) | Medium | Medium | Section 3.1 is the contract; changes need team agreement |
| Late integration | Medium | High | MVP by J4, full-path demo every session |
| Lost time (calendar gaps) | Medium | High | Confirm session dates; feature freeze end of J7 |
| Laptop RAM (Kafka + ClickHouse + Airflow) | High | Medium | Compose profiles; Airflow only when working on DAGs |
| Windows / Docker differences between laptops (no Make, line endings, ports) | High | Medium | D16: PowerShell equivalents in the README, `.gitattributes`, `.env` port overrides; each member runs the smoke test before J4 |

### 15.2 Technical (content) risks

| Risk | Likelihood | Impact | Mitigation |
|---|---|---|---|
| Contract changed late | Medium | High | v1 frozen, additive changes only |
| Double counting after redelivery/replay | Medium | High | Transactional dedup, idempotent ClickHouse table, batch rollups, tests |
| Out-of-order or late events | Medium | Medium | Key by `parking_id`; keep `event_time` and `ingested_at`; lateness window |
| Silent failure displayed as "0" | Medium | High | `INCERTAIN` state + dedicated test |
| Team new to ClickHouse | High | Medium | Spike in J3 on one table and one rollup |
| Dashboard not refreshing / stale view | Medium | Medium | Visible "last refreshed" timestamp and an explicit error state; end-to-end test by J5 |
| Processor crash between the two stores | Low | Medium | Ordering D4; on duplicate still retry ClickHouse insert |

## 16. Runbook skeleton (`docs/runbook.md`)

Each incident uses five parts: **Symptom, Diagnosis (ordered checks), Action, Verification, Prevention.**
Incidents to document: (1) sensor silence, (2) data inconsistency (impossible counter / drift), (3) streaming lag, (4) replay of a day / DLQ reprocessing. Extra: Kafka or database down.

## 17. Defense preparation

| Block | Plan |
|---|---|
| Context (4 min) | Problem, users, decisions |
| Architecture (6 min) | End-to-end flow + two trade-offs (suggest: D3/D4 idempotence ordering, and two-store design) |
| Live demo (10 min) | Nominal flow, then degraded case. No prerecorded video |
| Imposed diagnostic (5 min) | Rehearse with `inject_fault.py` by a teammate acting as jury |
| Questions (5 min) | Everyone must explain the full pipeline |

## 18. Final checklist (brief §12)

- [ ] Clean Git repo: readable history, PR strategy, no secrets
- [ ] README start in < 15 minutes with prerequisites
- [ ] Up-to-date architecture and data-flow diagram
- [ ] Reproducible simulator/dataset, documented
- [ ] Pipeline works on the nominal scenario and ≥ 3 degraded scenarios
- [ ] Interface fed by real pipeline data
- [ ] Observability: metrics, structured logs, ≥ 2 actionable alerts
- [ ] Automated tests + CI proof
- [ ] Runbook: symptoms, diagnosis, actions, verification
- [ ] Final presentation and live demo prepared

## 19. Glossary

| Term | Meaning |
|---|---|
| **Topic / partition / offset** | Kafka's named queue / one ordered lane inside it / the position a consumer has reached |
| **Offset commit** | Telling Kafka "I have fully handled everything up to here". After a crash the consumer restarts from the last committed offset, so committing last = nothing is lost (at-least-once) |
| **Batch insert** | One INSERT carrying many rows. ClickHouse writes each insert as a separate storage part, so few large inserts are fast and thousands of single-row inserts are not |
| **Consumer group** | Set of workers sharing the reading of a topic |
| **At-least-once delivery** | A message is never lost but may be delivered twice |
| **Idempotent** | Doing it twice has the same effect as doing it once |
| **DLQ** | Dead Letter Queue: where unusable messages are parked with the reason |
| **DDL / DML** | SQL that defines structure (`CREATE TABLE`) / SQL that handles data (`INSERT`, `SELECT`) |
| **OLTP / OLAP** | Many small transactional operations / heavy analytical scans |
| **DAG** | Airflow workflow: tasks with dependencies, run on a schedule |
| **SSE** | Server-Sent Events: the server pushes updates to the browser over HTTP (nice-to-have; the dashboard polls instead) |
| **KRaft** | Kafka's built-in coordination mode (no ZooKeeper) |
| **ReplacingMergeTree** | ClickHouse table engine that keeps one row per sorting key after background merges |
| **Freshness** | Age of the latest data received |
| **INCERTAIN** | State meaning "we cannot trust the displayed number right now" |
| **ADR** | Architecture Decision Record: a short note of a decision, alternatives and reasons |
