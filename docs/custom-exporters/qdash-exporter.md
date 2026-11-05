# Detailed design: custom exporter for QDash calibration metrics

## 1. Overview

This exporter responds to pull requests from `vmagent` by returning calibration metrics that were collected from QDash in advance and persisted in the Local Spool File Buffer. It collects per-qubit and per-coupling metric values through `qdash.client`, stores the normalized results durably inside the exporter, and serves buffered data in Prometheus format which is supported by `vmagent`. The implementation uses Python's `prometheus_client` library to build a custom exporter. This document provides the detailed design specifications for the exporter.

This document is intentionally scoped to exporter-related behavior and does not reproduce the full OpenAPI surface. It references only the endpoints required for collection/validation (`/metrics/config`, `/task-results/timeseries`, and related metric endpoints).

### 1.1 Key features and design principles

- This exporter is containerized
- Data source access is performed only by a scheduled background collector, never by the `/metrics` or `/metrics-health` request paths
- QDash access is implemented through `qdash.client.QDashClient`
- The collector runs every configured interval (default: 1 hour)
- On exporter startup and all subsequent cycles, chip discovery follows the configured mode; the default is to collect only chips with `activity_status=active`
- Each collection cycle executes QDash requests serially for each target `chip_id × metric` combination
- Collected records are written to immutable local spool files in the Local Spool File Buffer before they become visible to `/metrics`
- The collector uses a configurable retry count per request
- After retry exhaustion, the collector applies the same window expansion strategy as `cryo-metrics-exporter`
- Window state is persisted in a local file cache per `chip_id × metric` combination and reused across process restarts
- The `/metrics` endpoint returns only data that already exists in the Local Spool File Buffer
- Buffered files are deleted only after internal confirmation that `/metrics` response processing completed successfully
- The `/metrics-health` endpoint exposes exporter-wide results of the latest collection cycle: the numbers of collected and failed chip × metric pairs
- Even after exporter shutdown, both local spool files and window state are retained on persistent storage and reused after restart
- Timestamps attached to metrics come from QDash time-series data and are converted to UTC UNIX epoch milliseconds

### 1.2 Note on window semantics

- A window is a half-open interval `[from, to)` per `chip_id × metric` combination.
- Length = `collection.interval_sec × w`, where `w = min(empty_count + 1, max_expand_windows)`.
- On successful responses with empty data (`data_count = 0`): treat as normal, do not expand the window, and keep the next collection on the base window (`w = 1`).
- On upstream request failures after all retry attempts are exhausted, including chip discovery failures: `empty_count++` and the next scheduled collection expands the window backward in time.
- On success (`data_count > 0`): `empty_count` resets to `0`, so the next window returns to `w = 1`.
- Upon reaching the upper bound, older intervals are discarded and only the latest `max_expand_windows` intervals are considered.
- Window state is managed independently for each `chip_id × metric` combination and persisted in the file cache.
- Because expanded windows may overlap previously buffered timestamps, duplicate samples can be delivered. VictoriaMetrics removes them only when deduplication is enabled (see 3.6.1).
- See section `3.3 Scheduled collection and window expansion` for details.

**Example**:
For the case of `collection.interval_sec=3600`, `collection.max_expand_windows=3`

```text
w=1: now |<------- 1 hour ------->|
w=2: now |<------------------ 2 hours ------------------>|
w=3: now |<----------------------------- 3 hours ----------------------------->|
```

### 1.3 Flow chart of the exporter

```mermaid
flowchart TD
  A[Exporter start] --> A1{Any metrics configured?}
  A1 -->|No| A2[Fail startup]
  A1 -->|Yes| A3[Load window state file cache]
  A3 --> A3a{Window state valid?}
  A3a -->|No| A3b[Fail startup]
  A3a -->|Yes| A4[Validate pending batch JSON/window fields]
  A4 --> A4a{All batches valid?}
  A4a -->|No| A4b[Fail startup]
  A4a -->|Yes| A5[Ready to serve /metrics]

  B[Scheduler tick] --> B1[Discover chip IDs according to configured discovery mode]
  B1 --> B2{Chip discovery result}
  B2 -->|Success| C[Collect from QDash serially per chip_id x metric]
  B2 -->|Upstream request failure after retries| Y[Increment empty_count for last known chip_id x metric combinations]
  C --> D{Collection result}
  D -->|Success with data| E[Write immutable batch file]
  D -->|Success with empty data| F[Do not write batch file and keep/reset empty_count to 0]
  D -->|Upstream request failure after retries| X[Increment empty_count]
  E --> G[Persist window state cache]
  F --> G
  X --> G
  Y --> G
  G --> G1[Update in-memory collection health]

  H[vmagent GET /metrics] --> I[Read pending batch files]
  I --> J{Any pending samples?}
  J -->|Yes| K[Return 200 with Prometheus metrics]
  J -->|No| L[Return 503]
  K --> M[Internally confirm response completion and delete served batch files]

  N[vmagent GET /metrics-health] --> O[Return 200 with latest collection health]
```

### 1.4 Scope and constraints

**In scope:**

- Scheduled background collection from QDash API for per-qubit and per-coupling calibration metrics
- Local persistent buffering of collected metrics in JSON format
- Prometheus metric exposition through `/metrics` endpoint
- Collection health metrics exposition through `/metrics-health` endpoint
- Retry logic with configurable retry count for transient upstream failures
- Window expansion mechanism for recovering data after consecutive upstream request failures
- Per-`chip_id × metric` state management and persistence

**Out of scope:**

- End-to-end delivery guarantee to downstream VictoriaMetrics (exporter-local buffering only)
- Real-time metric collection (metrics are pre-collected on a scheduled interval)
- Metric transformation beyond value type validation and normalization
- QDash API caching or request batching beyond serial per-combination fetching
- Authorization or authentication (delegated to `qdash.client` configuration)

**Key constraints:**

- Requires persistent storage (`buffer.dir_path`) for metric buffering and state persistence across container restarts
- QDash requests executed serially (one request in flight at a time in case of large numbers of chips/metrics or long response times)
- Window state persisted per-combination; no cross-combination state aggregation
- Startup validation required to detect and fail on corrupted local cache or window state

### 1.5 Assumptions and dependencies

**Dependencies:**

- [`qdash.client`](https://pypi.org/project/qdash-client): QDash API client library for time-series data fetching and chip discovery
- `prometheus_client`: Python library for Prometheus metrics exposition format
- Persistent storage backend (e.g., host bind mount or persistent volume) for `buffer.dir_path`

**Assumptions:**

- QDash API `/metrics/config` endpoint is available and returns consistent metric catalogs
- QDash API can enumerate chips with their `activity_status`; the exporter filters them according to `collection.chip_discovery_mode`
- Operator is responsible for `qdash.client` configuration (auth, TLS, proxy, timeout settings)
- Persistent storage is reliable and survives container lifecycle events (stop/start, recreate, node migration)
- `vmagent` scrapes `/metrics` and `/metrics-health` endpoints on a regular schedule (e.g., once per minute) as configured
- Batch files once written to `pending` directory remain readable until deletion

### 1.6 Non-functional requirements

| Aspect               | Requirement                                                                                                     | Notes                                                                                                                                |
| -------------------- | --------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| **Availability**     | Exporter remains operational during upstream QDash failures for at least `max_expand_windows` collection cycles | Window expansion keeps data freshness, including when chip discovery fails; `/metrics` returns 503 only when no buffered data exists |
| **Data retention**   | Buffered data persisted across exporter process restart/recreate cycles                                         | Requires persistent storage; operator must configure backup/archival separately                                                      |
| **Latency (scrape)** | `/metrics` response completes within configured `vmagent` timeout (typically 30-60 seconds)                     | Response time is O(batch_count) for file I/O only; no blocking QDash requests                                                        |
| **Throughput**       | Handles qubit/coupling metric counts up to 100s of records per collection cycle                                 | Performance depends on file I/O and JSON parsing speed, not QDash request rate                                                       |
| **Reliability**      | No data loss during successful `/metrics` response completion to `vmagent`                                      | Exporter-local only; downstream write failures not guaranteed to be replayed                                                         |
| **Consistency**      | Window state consistent with pending batch file set                                                             | Validated at startup; atomic updates to window state file using rename                                                               |
| **Recoverability**   | Exporter startup fails fast with clear error if local cache is corrupt                                          | Operator required to manually inspect and repair `buffer.dir_path` state                                                             |
| **Observability**    | Latest collection result is exposed on `/metrics-health` regardless of `/metrics` data availability             | Held in memory only (see 3.9)                                                                                                        |

## 2. Architecture

### 2.1 Positioning of this system

```mermaid
flowchart LR
  vmcluster[VictoriaMetrics Cluster]
  vm[vmagent]
  exp[qdash-exporter]
  buf[Local Spool File Buffer]

  vm -->|1. HTTP GET /metrics| exp
  buf -->|2. Read persisted pending batch files| exp
  exp -->|3. Prometheus Exposition| vm
  vm -->|4. remote_write| vmcluster
  vm -->|5. HTTP GET /metrics-health| exp
  exp -->|6. Collection health exposition| vm
```

### 2.1.1 Independent scheduled pull from QDash

```mermaid
flowchart LR
  sched[Scheduler]
  exp[qdash-exporter]
  qclient[qdash.client]
  qdash[QDash API Server]
  buf[Local Spool File Buffer]
  state[Window state file cache]
  health[In-memory collection health]

  sched -->|1. Trigger by collection.interval_sec| exp
  exp -->|2. Read current window state| state
  exp -->|3. Discover and collect chips according to configured discovery mode| qclient
  qclient -->|4. HTTP API call| qdash
  qdash -->|5. Time-series response| qclient
  qclient -->|6. Normalized records| exp
  exp -->|7. Atomic write to pending batch file| buf
  exp -->|8. Persist updated window state| state
  exp -->|9. Update latest collection result| health
```

This diagram illustrates the data flow for metrics collection and delivery:

In this flow, `qdash-exporter` returns metrics by reading data that has already been persisted in local spool files under `buffer.dir_path` (for example, `pending` batch files). The `/metrics` path does not fetch directly from QDash.

- **`vmagent` to `qdash-exporter`**:

  `vmagent` periodically sends an HTTP GET request to the `/metrics` endpoint of the `qdash-exporter`.

- **`qdash-exporter` pull path**:

  Upon receiving the request, the exporter reads already-collected batch files from the Local Spool File Buffer and converts them into Prometheus exposition format. The pull path does not call QDash.

- **`vmagent` to `qdash-exporter` (`/metrics-health`)**:

  `vmagent` also scrapes the `/metrics-health` endpoint, which returns the health snapshot of the latest completed collection cycle (see 3.9). This path never calls QDash and never reads or deletes the calibration batch files in the Local Spool File Buffer. In the current version, the snapshot is held in memory; storing it under `buffer.dir_path` in a future version is not excluded (see 3.9.4).

- **`qdash-exporter` scheduled collector**:

  Independently from scraping, the exporter runs a background collection cycle at the configured interval and uses the discovery mode configured for the deployment; the default is `activity_status=active` only.

- **`vmagent` to `VictoriaMetrics Cluster`**:

  `vmagent` forwards the scraped metrics to the central `VictoriaMetrics Cluster`.

- **Batch deletion policy inside exporter**:

  The exporter performs internal best-effort confirmation only. It deletes served batch files after successful `/metrics` response completion on the exporter side. This does not prove downstream `remote_write` success.

### 2.2 Processing flow

- On startup, the exporter validates that at least one metric is configured; otherwise startup fails
- On startup, the exporter loads per-combination window state from the local file cache
- On startup, the exporter validates JSON/schema and window field consistency of pending local spool batch files before serving `/metrics`
- A background scheduler wakes up every `collection.interval_sec`
- Every collection cycle targets chip IDs according to `collection.chip_discovery_mode`
- If chip discovery fails after all retry attempts, no time-series request is issued in that cycle and `empty_count` is incremented for each target combination (see 3.3.5)
- For each targeted `chip_id` and configured `metric`, the exporter computes the current collection window from its per-combination `empty_count` state
- The exporter uses `qdash.client.QDashClient.get_task_results_timeseries()` to fetch data for that window
- Requests are executed serially; only one QDash request is in flight at a time
- If data is returned, the exporter normalizes the result and writes an immutable batch file to local storage
- If the result is successful and empty, no batch file is written and `empty_count` is reset to `0` (normal path)
- If all retry attempts fail with an upstream request failure, no batch file is written and `empty_count` is incremented for that combination
- If the result is successful and non-empty, `empty_count` is reset to `0`
- After each combination is processed, the exporter persists its window state entry to the local file cache
- At the end of each cycle, the exporter updates the in-memory collection health (see 3.9.4)
- `vmagent` scrapes `/metrics`; the exporter first filters pending files by metric inferred from filename and reads only batches for currently enabled metrics
- Pending batches for metrics removed from current config are retained in local spool and are not returned to `vmagent`
- After successful `/metrics` response completion, the exporter deletes the served batch files

### 2.3 Configuration

The exporter is configured primarily via a YAML file. For flexibility in containerized environments, any setting in the YAML file can be overridden by a corresponding environment variable.

#### 2.3.1 Configuration File (`config.yaml`)

The exporter loads its configuration from a YAML file (e.g., `./config/config.yaml`) specified by the `QDASH_EXPORTER_CONFIG_PATH` environment variable.

**Example `config.yaml`:**

```yaml
# Basic exporter settings
exporter:
  port: 9104
  timezone: "Asia/Tokyo"

# Background collection settings
collection:
  interval_sec: 3600
  retry_max_attempts: 3
  max_expand_windows: 24
  tag: "calibration"
  chip_discovery_mode: "active"

# Local durable buffer
buffer:
  dir_path: "./data/qdash-buffer"

# qdash.client bootstrap
qdash_client:
  config_file: ""
  config_profile: "default"

# Target metrics to collect
targets:
  # At least one metric must be configured across qubit_metrics and coupling_metrics.
  qubit_metrics:
    - "readout_frequency"
    - "qubit_frequency"
    - "anharmonicity"
    - "t1"
    - "t1_average"
    - "t2_echo"
    - "t2_echo_average"
    - "t2_star"
    - "average_readout_fidelity"
    - "average_gate_fidelity"
    - "x90_gate_fidelity"
    - "x180_gate_fidelity"
    - "maximum_rabi_frequency"
    - "hpi_amplitude"
    - "hpi_length"
    - "one_qubit_gate_coherence_limit"
  coupling_metrics:
    - "zx90_gate_fidelity"
    - "bell_state_fidelity"
    - "zx90_gate_time"
    - "two_qubit_gate_coherence_limit"
    - "static_zz_interaction"
```

The default target list above is the complete metric set currently defined in QDash metrics configuration (`/metrics/config` metadata source).

#### 2.3.1.1 Complete default collection target set

Qubit metrics (16):

- `readout_frequency`
- `qubit_frequency`
- `anharmonicity`
- `t1`
- `t1_average`
- `t2_echo`
- `t2_echo_average`
- `t2_star`
- `average_readout_fidelity`
- `average_gate_fidelity`
- `x90_gate_fidelity`
- `x180_gate_fidelity`
- `maximum_rabi_frequency`
- `hpi_amplitude`
- `hpi_length`
- `one_qubit_gate_coherence_limit`

Coupling metrics (5):

- `zx90_gate_fidelity`
- `bell_state_fidelity`
- `zx90_gate_time`
- `two_qubit_gate_coherence_limit`
- `static_zz_interaction`

Total: 21 metrics.

**Important notes**:

- QDash connection, authentication, TLS, proxy, and timeout settings are provided through `qdash.client` configuration.
- Typical client-side settings include `QDASH_BASE_URL`, `QDASH_API_TOKEN`, `QDASH_PROJECT_ID`, or legacy username/password settings such as `QDASH_USERNAME` and `QDASH_PASSWORD`.
- The exporter must be able to create and delete files under `buffer.dir_path`.
- `buffer.dir_path` must point to persistent storage (for example, a host bind mount or persistent volume), not ephemeral container filesystem, so buffered data survives container restart/recreate.
- At least one metric must be configured across `targets.qubit_metrics` and `targets.coupling_metrics`; if both are omitted or empty, exporter startup fails.
- If new metric types are introduced in QDash, operators must update `config.yaml` (the `targets` metric lists) and restart the exporter to start collecting them.
- `collection.chip_discovery_mode` controls whether the exporter collects only chips with `activity_status=active` or all chips returned by QDash; the default is `active`.

#### 2.3.2 Configuration Parameters

| Parameter                       | YAML Path                        | Environment Variable             | Description                                                                                                                                                              | Required | Default       |
| ------------------------------- | -------------------------------- | -------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | :------: | ------------- |
| **Exporter Port**               | `exporter.port`                  | `EXPORTER_PORT`                  | The port on which the exporter will listen for `/metrics` and `/metrics-health` requests.                                                                                |    No    | `9104`        |
| **Exporter Timezone**           | `exporter.timezone`              | `EXPORTER_TIMEZONE`              | The timezone for logging timestamps.                                                                                                                                     |    No    | `UTC`         |
| **Collection Interval**         | `collection.interval_sec`        | `COLLECTION_INTERVAL_SEC`        | How often the background collector runs.                                                                                                                                 |    No    | `3600`        |
| **Retry Max Attempts**          | `collection.retry_max_attempts`  | `COLLECTION_RETRY_MAX_ATTEMPTS`  | Maximum retry attempts per QDash request before applying window expansion on the next cycle.                                                                             |    No    | `3`           |
| **Max Expand Windows**          | `collection.max_expand_windows`  | `COLLECTION_MAX_EXPAND_WINDOWS`  | Maximum number of collection windows retained in the backward expansion logic.                                                                                           |    No    | `24`          |
| **Collection Tag**              | `collection.tag`                 | `COLLECTION_TAG`                 | Optional tag passed to `qdash.client` when requesting time-series data.                                                                                                  |    No    | `calibration` |
| **Chip Discovery Mode**         | `collection.chip_discovery_mode` | `COLLECTION_CHIP_DISCOVERY_MODE` | Discovery mode for chip targeting. `active` collects only chips with `activity_status=active`; `all` collects all discovered chips.                                      |    No    | `active`      |
| **Buffer Directory**            | `buffer.dir_path`                | `BUFFER_DIR_PATH`                | Directory where immutable batch files are stored.                                                                                                                        |   Yes    | -             |
| **QDash Client Config File**    | `qdash_client.config_file`       | `QDASH_CLIENT_CONFIG_FILE`       | Optional path to a `qdash.client` config file. If empty, `qdash.client` uses its default lookup behavior.                                                                |    No    | `""`          |
| **QDash Client Config Profile** | `qdash_client.config_profile`    | `QDASH_CLIENT_CONFIG_PROFILE`    | Profile name within the `qdash.client` config file.                                                                                                                      |    No    | `default`     |
| **Qubit Metrics**               | `targets.qubit_metrics`          | `TARGETS_QUBIT_METRICS`          | Comma-separated list of qubit metric names to collect. Required as part of the target metrics configuration (at least one of qubit/coupling lists must be non-empty).    |   Yes    | -             |
| **Coupling Metrics**            | `targets.coupling_metrics`       | `TARGETS_COUPLING_METRICS`       | Comma-separated list of coupling metric names to collect. Required as part of the target metrics configuration (at least one of qubit/coupling lists must be non-empty). |   Yes    | -             |

Note: for target metrics, one-of-two required applies: at least one of `targets.qubit_metrics` or `targets.coupling_metrics` must be non-empty.
Note: `collection.chip_discovery_mode` defaults to `active`; set it to `all` to collect metrics from all discovered chips.

#### 2.3.3 Environment Variables

| Variable                             | Required | Default value           | Type | Explanation                                      |
| ------------------------------------ | :------: | ----------------------- | ---- | ------------------------------------------------ |
| `QDASH_EXPORTER_CONFIG_PATH`         |    No    | `./config/config.yaml`  | str  | Path to the YAML configuration file.             |
| `QDASH_EXPORTER_LOGGING_CONFIG_PATH` |    No    | `./config/logging.yaml` | str  | Path to the YAML configuration file for logging. |
| `QDASH_EXPORTER_LOGGING_DIR_PATH`    |    No    | `./logs`                | str  | Path to the log file storage.                    |

The exporter also relies on `qdash.client` environment variables or config-file settings for the actual QDash connection, authentication, TLS, proxy, and timeout settings.

Chip IDs are discovered dynamically from QDash by the exporter. Every collection cycle targets chips according to `collection.chip_discovery_mode`.

## 3. Detailed specifications

### 3.1 Data extraction

- Data source: QDash API accessed through `qdash.client.QDashClient`
- Chip targeting: every cycle collects chips according to `collection.chip_discovery_mode`
- Metric catalog: `/metrics/config` is used to validate configured metrics and retrieve metric metadata (it does not auto-enable collection targets)
- Primary method: `get_task_results_timeseries(...)`
- Acquisition mode: scheduled background collection only
- Execution order: serial over all targeted `chip_id × metric` combinations
- Request range: one logical collection window `[from, to)` per combination
- Acquired data: time-series records with source timestamps and metric values

### 3.2 Behavior from the perspective of `vmagent`

This section describes the `/metrics` endpoint. The `/metrics-health` endpoint is specified in section 3.9.

- Endpoint: `/metrics` (HTTP GET)
- Response format: Prometheus Text Exposition Format
- Pull behavior:
  - Reads local pending batch files only
  - Infers metric name from `batch_id` in filename and skips files for metrics not enabled in current config before opening JSON contents
  - Returns only samples for metrics currently enabled in `targets.qubit_metrics` and `targets.coupling_metrics`
  - For currently enabled metrics, returns samples for all `chip_id` values present in pending batch files (no chip-level filtering on the pull path)
  - `activity_status` (`active`/`all`) affects only scheduled collection/discovery from QDash and does not filter `chip_id` values during `/metrics` response generation
  - Pending samples for metrics disabled in current config are excluded from `/metrics` output
  - Does not trigger `qdash.client` or any outbound QDash HTTP request
- Status code:
  - **200 OK**:

    Returned when at least one buffered sample is available and the exporter can render Prometheus output.

  - **500 Internal Server Error**:

    Returned for unrecoverable exporter-local failures on the pull path, such as invalid buffer configuration, unreadable/corrupt batch metadata, or internal batch-state corruption that prevents safe serving.

  - **503 Service Unavailable**:

    Returned when there are no deliverable buffered samples (for example, between collection cycles after the buffer has been drained, or while collection is failing or returning empty data).

### 3.2.1 Rationale and monitoring guidance for status codes

This exporter uses the `/metrics` status code as a **data-availability signal** on the pull path, not as a process-liveness signal.

- `200` means at least one buffered sample is currently deliverable.
- `503` means the exporter process can still be running, but there is no deliverable buffered sample at scrape time.
- `500` means an exporter-local pull-path fault (for example, buffer corruption or unreadable metadata).

`503` is the normal steady state between collection cycles: collection runs once per `collection.interval_sec`, while `vmagent` scrapes every minute and served batch files are deleted after the first scrape. Therefore `up` of the `/metrics` scrape job is `0` for most scrapes.

Operationally:

- Do not use `up` of the `/metrics` scrape job as a liveness signal, and do not alert on `503` from `/metrics` alone, because it is expected between collection cycles.
- Use `up` of the `/metrics-health` scrape job as an **exporter liveness signal**. `/metrics-health` returns `200` whenever the exporter can render the collection health (see 3.9.4), so `up=0` means the exporter is unreachable or returned `500`.
- Treat `500` from `/metrics` as an **exporter fault alert** that usually requires operator action. `vmagent` records both `500` and `503` as `up=0`, so identify `500` from the exporter log (see section 6).
- Use the metrics on `/metrics-health` (section 3.9) as the **data freshness/data continuity signal**: the missing ratio derived from them (section 3.9.3) for detection, and `qdash_exporter_collection_chip_metrics_failures` for the causes.
- Because these values change only once per collection cycle, evaluate them over several cycles to avoid false positives (for example, `max_over_time(qdash_exporter_collection_chip_metrics_successes[3h]) == 0 and on() min_over_time((sum(qdash_exporter_collection_chip_metrics_failures) or vector(0))[3h:]) > 0`, which means that in each of the last three cycles no pair succeeded and at least one pair failed, that is, the missing ratio stayed at `1`). `or vector(0)` treats a cycle without failure series (see 3.9.4) as `0` failures, so a cycle without data within the range does not trigger the alert.

### 3.3 Scheduled collection and window expansion

The background collector maintains separate `empty_count` state for each `chip_id × metric` combination.

#### 3.3.1 Collection timing

- The collector runs every `collection.interval_sec`
- The default interval is 1 hour
- Every cycle filters chip IDs according to `collection.chip_discovery_mode`
- If a collection cycle is still running when the next tick arrives, the exporter does not start a second cycle in parallel; the next cycle begins only after the current one completes

#### 3.3.2 Time range calculation rules

For each targeted `chip_id × metric` combination:

```python
w = min(empty_count + 1, config.collection.max_expand_windows)
from_at = now - (config.collection.interval_sec * w)
to_at = now
```

> Note (known limitation): The window always ends at `now` and is computed only from `empty_count`; the persisted `last_window_to` is not used (see 3.4.5). If the exporter is stopped for longer than `collection.interval_sec`, the data between the last collected window and the first window after restart is not fetched. Likewise, a combination with an exporter-local failure keeps its `empty_count` (see 3.3.3), so the window of that cycle is not fetched again. Use the manual backfill procedure (section 5.1) to recover such data.

#### 3.3.3 State update logic

```python
if data_count > 0:
    empty_count = 0
elif success_with_empty:
    empty_count = 0
elif retryable_upstream_failure or chip_discovery_failure:  # see 3.3.5
    empty_count = min(
        empty_count + 1,
        config.collection.max_expand_windows - 1,
    )
else:
    # exporter-local fatal condition (not an upstream request error)
    empty_count = empty_count
```

The exporter applies the following sequence for each request:

1. Attempt the QDash request.
2. If it fails with an upstream request failure, retry up to `collection.retry_max_attempts` times.
3. If all attempts still fail, treat the combination as `retryable_upstream_failure` for window-expansion purposes.
4. If the response is successful but empty (`data_count = 0`), treat it as normal and keep/reset `empty_count` to `0`.
5. Only exporter-local fatal conditions outside normal upstream request handling are excluded from window expansion.

The failure reason reported for each case (section 3.9.2) is listed in section 4.3.4.

#### 3.3.4 Example scenario

Assuming `collection.interval_sec=3600`, `collection.max_expand_windows=3`:

| Collection # | Result                                           | empty_count | Window Multiplier | Time range      |
| ------------ | ------------------------------------------------ | ----------- | ----------------- | --------------- |
| 1            | data found                                       | 0           | 1                 | `[now-1h, now)` |
| 2            | success with empty data (`data_count = 0`)       | `0→0`       | 1                 | `[now-1h, now)` |
| 3            | upstream request failure after retries exhausted | `0→1`       | 1                 | `[now-1h, now)` |
| 4            | upstream request failure after retries exhausted | `1→2`       | 2                 | `[now-2h, now)` |
| 5            | data found                                       | `2→0`       | 3                 | `[now-3h, now)` |
| 6            | data found                                       | 0           | 1                 | `[now-1h, now)` |

> Note: The window multiplier in each row is calculated from the pre-request `empty_count`.
>
> State update (`empty_count` reset/increment) is applied after the request result is known. For this reason, Collection #5 still uses multiplier `3` even though `empty_count` becomes `0` at the end of that collection.

In this policy, empty successful responses are normal for this exporter and do not trigger expansion by themselves.

#### 3.3.5 Chip discovery failure

When chip discovery fails after all retry attempts (for example, during a full QDash outage or an authentication failure), the exporter cannot issue per-combination requests. To keep window expansion effective in this case, the exporter applies the failure to the target combinations below.

- Target combinations: the chip IDs from the latest successful discovery × the currently enabled metrics
- If no discovery has succeeded since exporter start, the keys of `window_state.json` whose metric is currently enabled are used instead for window expansion only; these keys may include chips that are no longer active
- For each target combination, `empty_count` is incremented with the same upper bound as in 3.3.3, and `updated_at` is updated
- `last_window_from` and `last_window_to` are left unchanged, because no request was issued
- If a target combination has no window state entry yet, no entry is created
- Each combination from the latest successful discovery is counted in `qdash_exporter_collection_chip_metrics_failures` with the reason classified from the discovery failure (see 3.9.2), and `qdash_exporter_collection_chip_metrics_successes` is `0`, so the derived missing ratio is `1` (see 3.9.3)
- Combinations taken from `window_state.json` (no discovery has succeeded since exporter start) are not counted as failures, because they may include chips that are no longer active. In this case no failure series is exposed and only `qdash_exporter_collection_chip_metrics_successes 0` is exposed
- A failure to fetch the metric catalog (`/metrics/config`) only skips catalog validation and does not affect window state or collection health

### 3.4 Local spool file buffer specification

The exporter persists collected data in immutable batch files.

```mermaid
flowchart TD
  A[Local Spool File Buffer<br/>buffer.dir_path]
  A --> B[pending/<batch_id>.json<br/>pending batches]
  A --> C[tmp/<batch_id>.json.tmp<br/>temporary write files]
  A --> D[state/window_state.json<br/>window state cache]
```

`pending batches` are one state/category inside the Local Spool File Buffer; they are not a separate storage system.

#### 3.4.1 File layout

- Base directory: `buffer.dir_path`
- Pending batches: `buffer.dir_path/pending/<batch_id>.json`
- Temporary writes: `buffer.dir_path/tmp/<batch_id>.json.tmp`
- `batch_id` naming convention: `<YYYYMMDDTHHMMSSZ>-<chip_id>-<metric>_<number>` (example: `20260611T010000Z-chip_001-t1_1`)
- `<number>` is a natural number (`1, 2, 3, ...`) used as a per-second sequence for uniqueness
- A batch becomes visible only after an atomic rename from `tmp` to `pending`
- The base directory must be on non-volatile storage.
- Exporter shutdown does not clear files in `buffer.dir_path`; retained files are reused after restart.

#### 3.4.2 Batch contents

Each batch file contains:

- `batch_id`: unique identifier for tracking and deletion
- `collected_at`: UTC timestamp of the collection cycle
- `window`: `from` and `to` used for the request
- `chip_id`
- `metric`
- `records`: normalized metric samples including source timestamp, value, unit, and either `qubit_id` or `coupling_id`

**Example batch file:**

```json
{
  "batch_id": "20260611T010000Z-chip_001-t1_1",
  "collected_at": "2026-06-11T01:00:00Z",
  "window": {
    "from": "2026-06-11T00:00:00Z",
    "to": "2026-06-11T01:00:00Z"
  },
  "chip_id": "chip_001",
  "metric": "t1",
  "records": [
    {
      "timestamp_ms": 1781136000000,
      "qubit_id": "0",
      "value": 45.2,
      "unit": "us"
    }
  ]
}
```

#### 3.4.2.1 Batch granularity

- One batch file corresponds to exactly one `chip_id × metric × collection window` combination
- A batch file does **not** split data into separate files per `qubit_id` or per `coupling_id`
- If a single collection result contains multiple qubit or coupling samples for the same `chip_id`, `metric`, and `window`, those samples are stored together in the same batch file under `records`
- Therefore, increasing the number of qubits or couplings increases the number of entries in `records`, not the number of batch files for that collection result

#### 3.4.3 Deletion rules

- Batch files are not deleted before the exporter has successfully completed a `/metrics` response that includes those samples
- The exporter performs internal best-effort confirmation only (response completion on exporter side)
- After internal confirmation, only served batch files are deleted from `pending`
- Batch files for metrics currently disabled in config are not served and are excluded from the normal delete-after-serve flow
- This policy does not prove `vmagent` `remote_write` success to downstream storage

> Note (risk): Served batch files are deleted as soon as the exporter finishes the `/metrics` response. If `vmagent` does not ingest the response after that point (for example, a scrape timeout or parse error on the `vmagent` side) or `remote_write` fails later, the deleted samples cannot be obtained from the exporter again. They can be recovered only from QDash by the manual backfill procedure (section 5.1).

#### 3.4.4 Disabled-metric retention policy

- If a metric is removed from `config.yaml` targets, existing pending batches for that metric remain in local spool
- Those retained batches are excluded from `/metrics` output while the metric stays disabled
- The exporter skips these files before JSON parse by using metric information encoded in filename `batch_id`
- If the metric is re-enabled later, retained batches are eligible for normal serving again
- Retained disabled-metric batches are not auto-deleted by the normal serve/delete flow

> Note (risk): Disabled-metric batches can accumulate over time and consume persistent storage because they are intentionally excluded from normal serve/delete flow.

#### 3.4.5 Window state file cache

- Cache file path: `buffer.dir_path/state/window_state.json`
- Temporary write path: `buffer.dir_path/state/window_state.json.tmp`
- The exporter updates window state using atomic rename from `*.tmp` to `window_state.json`
- On startup, if the state file exists and is valid, the exporter loads it and resumes window expansion state
- If the cache file is missing, the exporter starts with empty in-memory state
- If the cache file is corrupt, exporter startup fails and the process exits with a local state error until operator intervention
- The state cache must be stored under the same persistent `buffer.dir_path` volume so restart/recreate keeps per-`chip_id × metric` window state.
- Exporter shutdown does not clear `window_state.json`; cached window size/state is reused after restart.

**Schema:**

The file is a JSON object. Each top-level key identifies one `chip_id × metric` combination using the format `<chip_id>::<metric>` (double-colon separator). Each value is an object with the following fields:

| Field              | Type    | Constraints                                                         | Description                                                                   |
| ------------------ | ------- | ------------------------------------------------------------------- | ----------------------------------------------------------------------------- |
| `empty_count`      | integer | `0 <= empty_count <= max_expand_windows - 1`                        | Number of consecutive upstream failures since last successful data collection |
| `last_window_from` | string  | UTC ISO 8601 (`YYYY-MM-DDTHH:MM:SSZ`); must be < `last_window_to`   | Start of the last requested collection window (inclusive)                     |
| `last_window_to`   | string  | UTC ISO 8601 (`YYYY-MM-DDTHH:MM:SSZ`); must be > `last_window_from` | End of the last requested collection window (exclusive)                       |
| `updated_at`       | string  | UTC ISO 8601 (`YYYY-MM-DDTHH:MM:SSZ`)                               | Timestamp when this entry was last written                                    |

Startup validation for window state includes at least:

- All four required fields are present and of the correct type
- `empty_count` satisfies `0 <= empty_count <= max_expand_windows - 1`
- `last_window_from < last_window_to` (strict ordering)
- `last_window_from`, `last_window_to`, and `updated_at` are parseable as UTC timestamps

**Example `window_state.json`:**

```json
{
  "chip_001::t1": {
    "empty_count": 0,
    "last_window_from": "2026-06-11T00:00:00Z",
    "last_window_to": "2026-06-11T01:00:00Z",
    "updated_at": "2026-06-11T01:00:02Z"
  },
  "chip_001::t2_echo": {
    "empty_count": 2,
    "last_window_from": "2026-06-10T22:00:00Z",
    "last_window_to": "2026-06-11T01:00:00Z",
    "updated_at": "2026-06-11T01:00:03Z"
  }
}
```

In this example, `chip_001::t1` has recovered (no recent failures) and uses the base window (`w = 1`), while `chip_001::t2_echo` has had two consecutive upstream failures and will expand to `w = 3` on the next cycle.

**Behavior when config changes between restarts:**

The next collection window is always computed fresh from `now` and the current `empty_count`:

```python
w = min(empty_count + 1, config.collection.max_expand_windows)
from_at = now - (config.collection.interval_sec * w)
```

The stored `last_window_from` and `last_window_to` fields are informational only and are not used to compute the next window. The following cases apply when config values change:

| Changed parameter              | Effect on stored state                            | Startup behavior                                                                                                                                                                                                                                              |
| ------------------------------ | ------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `interval_sec` changed         | `last_window_from`/`last_window_to` become stale  | Startup succeeds. The new `interval_sec` takes effect from the next collection cycle. Stale window fields are overwritten at next write.                                                                                                                      |
| `max_expand_windows` increased | `empty_count` remains within the new larger bound | Startup succeeds. Window expansion range widens from the next cycle.                                                                                                                                                                                          |
| `max_expand_windows` decreased | Stored `empty_count` may exceed `new_max - 1`     | **Startup fails** if any entry has `empty_count > new_max_expand_windows - 1`. Operator must either increase `max_expand_windows` back, or manually edit/delete `window_state.json` to bring all `empty_count` values within the new bound before restarting. |

#### 3.4.6 Startup validation of local spool JSON cache

- At startup, the exporter scans `buffer.dir_path/pending/*.json` and validates that each filename matches the `batch_id` naming convention (`<YYYYMMDDTHHMMSSZ>-<chip_id>-<metric>_<number>.json`)
- At startup, the exporter infers metric from filename and only opens JSON for metrics currently enabled in `targets`.
- For enabled metrics, the exporter validates each file as JSON plus required batch schema fields (`batch_id`, `collected_at`, `window`, `chip_id`, `metric`, `records`)
- At startup, the exporter also validates batch `window` fields (`window.from`, `window.to`) for parseability and ordering (`from < to`)
- Validation also checks basic type/shape constraints for `records` entries (for example, presence/type of `timestamp_ms`, `value`, and one of `qubit_id` or `coupling_id`)
- If a record-level timestamp exists, it must be within the batch window bounds or be explicitly rejected by validation policy
- If any pending batch file for an enabled metric is unreadable, malformed, or schema-invalid, startup fails with a local state error until operator intervention
- This startup validation is performed in addition to window-state cache validation (`state/window_state.json`)

### 3.5 Data transformation

- Each QDash time-series record is converted into a Prometheus gauge sample
- `timestamp_ms` is derived from `calibrated_at` in `/task-results/timeseries`
- `value` uses the numeric `value` field from `/task-results/timeseries`
- `value_type` must be numeric-compatible; otherwise the record is skipped
- `value_type` is not used as a Prometheus label, because it splits one physical metric into multiple series and makes queries harder without meaningful observability gain
- If `error` exists in a qubit metric sample, the exporter emits a separate gauge sample named `{metric}_error` with the same labels and timestamp as the base metric sample
- `error` is never stored as a label value (to avoid high cardinality)
- `description` is optional metadata from QDash and is not emitted as a Prometheus sample value or label
- `qubit_id` or `coupling_id` is derived from `qid_role` (or equivalent role identifier in the response)
- `null` values are skipped (no sample emitted)
- Non-numeric values are skipped
- `NaN` and `Infinity` values are skipped
- Records without a valid source timestamp are skipped
- Each skipped record is logged at `DEBUG`, and the number of skipped records per `chip_id × metric` combination is logged at `INFO`. Partial skips, such as `null` values for some qubits, are expected and are not treated as warnings
- No unit conversion is performed; values are stored as-is from QDash
- The `unit` field from QDash is used as a label value; if absent, the label value is set to `""`

### 3.6 Output metrics specification

Metric names are generated from the configured/discovered metric set.

Naming rule:

- Qubit metrics: `qdash_qubit_<metric_name>`
- Coupling metrics: `qdash_coupling_<metric_name>`

For qubit metrics, when QDash returns `error`, the exporter also emits a paired metric with suffix `_error` (for example, `qdash_qubit_t1_error`) using the same labels and timestamp.

Exporter self-monitoring metrics served on `/metrics-health` are specified separately in section 3.9.

Current output metrics for the present exporter configuration:

This list is exhaustive for the metrics currently defined by QDash and collected by this exporter. If QDash adds new metric names later, this section should be extended in the same naming pattern.

- `qdash_qubit_t1` (`chip_id`, `qubit_id`, `unit`; gauge): T1 relaxation time
- `qdash_qubit_t1_average` (`chip_id`, `qubit_id`, `unit`; gauge): Mean T1 relaxation time
- `qdash_qubit_t2_echo` (`chip_id`, `qubit_id`, `unit`; gauge): T2 echo coherence time
- `qdash_qubit_t2_echo_average` (`chip_id`, `qubit_id`, `unit`; gauge): Mean T2 echo coherence time
- `qdash_qubit_t2_star` (`chip_id`, `qubit_id`, `unit`; gauge): T2\* dephasing time
- `qdash_qubit_anharmonicity` (`chip_id`, `qubit_id`, `unit`; gauge): Qubit anharmonicity
- `qdash_qubit_qubit_frequency` (`chip_id`, `qubit_id`, `unit`; gauge): Qubit resonant frequency
- `qdash_qubit_readout_frequency` (`chip_id`, `qubit_id`, `unit`; gauge): Readout resonator frequency
- `qdash_qubit_average_readout_fidelity` (`chip_id`, `qubit_id`, `unit`; gauge): Average readout fidelity
- `qdash_qubit_average_gate_fidelity` (`chip_id`, `qubit_id`, `unit`; gauge): Average single-qubit gate fidelity
- `qdash_qubit_x90_gate_fidelity` (`chip_id`, `qubit_id`, `unit`; gauge): X90 gate fidelity
- `qdash_qubit_x180_gate_fidelity` (`chip_id`, `qubit_id`, `unit`; gauge): X180 gate fidelity
- `qdash_qubit_maximum_rabi_frequency` (`chip_id`, `qubit_id`, `unit`; gauge): Maximum Rabi frequency
- `qdash_qubit_hpi_amplitude` (`chip_id`, `qubit_id`, `unit`; gauge): Half-pi pulse amplitude
- `qdash_qubit_hpi_length` (`chip_id`, `qubit_id`, `unit`; gauge): Half-pi pulse duration
- `qdash_qubit_one_qubit_gate_coherence_limit` (`chip_id`, `qubit_id`, `unit`; gauge): 1Q gate coherence-limit fidelity
- `qdash_coupling_zx90_gate_fidelity` (`chip_id`, `coupling_id`, `unit`; gauge): ZX90 gate fidelity
- `qdash_coupling_bell_state_fidelity` (`chip_id`, `coupling_id`, `unit`; gauge): Bell state fidelity
- `qdash_coupling_zx90_gate_time` (`chip_id`, `coupling_id`, `unit`; gauge): ZX90 gate time
- `qdash_coupling_two_qubit_gate_coherence_limit` (`chip_id`, `coupling_id`, `unit`; gauge): 2Q gate coherence-limit fidelity
- `qdash_coupling_static_zz_interaction` (`chip_id`, `coupling_id`, `unit`; gauge): Static ZZ interaction

#### 3.6.1 Timestamp handling

- Timestamps are taken from the QDash time-series records, not from the scrape time
- Each timestamp is converted to UTC UNIX epoch in milliseconds before being written to the batch file
- Duplicate timestamps across overlapping windows are allowed. VictoriaMetrics does not remove duplicate samples by default; to remove them, set the same `-dedup.minScrapeInterval` value on both `vmselect` and `vmstorage`. This flag is not set in the current deployment

### 3.7 Output label specification

#### Labels of the metrics

The exporter uses a small, fixed label set.

- Qubit metrics:
  `qdash_qubit_t1`, `qdash_qubit_t2_echo`, `qdash_qubit_qubit_frequency`, `qdash_qubit_anharmonicity`, `qdash_qubit_average_readout_fidelity`, `qdash_qubit_x90_gate_fidelity`, `qdash_qubit_x180_gate_fidelity`
  Labels: `chip_id`, `qubit_id`, `unit`
  Typical values: `chip_001`, `0`, `us`, `MHz`, `1`, `""`
- Qubit error metrics:
  `qdash_qubit_t1_error`, `qdash_qubit_t2_echo_error`
  Labels: `chip_id`, `qubit_id`, `unit`
  Typical values: `chip_001`, `0`, `""`
- Coupling metrics:
  `qdash_coupling_zx90_gate_fidelity`, `qdash_coupling_bell_state_fidelity`, `qdash_coupling_static_zz_interaction`
  Labels: `chip_id`, `coupling_id`, `unit`
  Typical values: `chip_001`, `0-1`, `1-2`, `ns`, `""`

**Common labels:**

- `chip_id`

  The chip identifier as returned by QDash. Typical values look like `chip_001`.

- `unit`

  The physical unit of the metric as returned by QDash. If QDash does not provide a unit, the label value is set to `""`. Typical values include `us`, `ns`, `MHz`, or `""`.

The current label set is intentionally minimal for stable time-series cardinality. High-cardinality identifiers such as `execution_id` and `task_id` are not used as Prometheus labels. Descriptive text fields such as `description` are also not stored as labels or metric metadata.

**Qubit metric labels:**

- `qubit_id`

  The qubit identifier associated with the sample. Typical values look like `0`, `1`, or `2`.

**Coupling metric labels:**

- `coupling_id`

  The coupling identifier associated with the sample. Typical values look like `0-1` or `1-2`.

### 3.8 Collection execution model

**Execution model:**

- All QDash requests are executed serially through `qdash.client`
- Chip discovery rule: every cycle uses the configured discovery mode; the default is `activity_status=active`
- The exporter owns the outer retry loop so that window-expansion behavior remains deterministic
- To avoid double retries, the `qdash.client` transport-level retry setting should be effectively disabled or set to a single attempt inside the exporter process
- Each `chip_id × metric` combination has independent retry and `empty_count` state
- Window state (`empty_count` and derived window range) is persisted in the window state file cache
- A failure in one combination does not prevent the collector from processing the remaining combinations in the same cycle unless the exporter itself becomes unrecoverable

### 3.9 Collection health metrics

The `/metrics-health` endpoint exposes the result of the latest collection cycle, separately from the calibration metrics on `/metrics`. The values count `chip_id × metric` pairs, not qubit or coupling records.

#### 3.9.1 Metric definitions

| Metric                                             | Type  | Labels                       | Description                                                                                                                                               |
| -------------------------------------------------- | ----- | ---------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `qdash_exporter_collection_chip_metrics_successes` | gauge | (none)                       | Number of pairs that had at least one valid record and whose processing, including the batch file write and the window state save, completed successfully |
| `qdash_exporter_collection_chip_metrics_failures`  | gauge | `reason`, `http_status_code` | Number of failed pairs per failure reason and HTTP status (see 3.9.2)                                                                                     |

The missing ratio is not exposed as a metric. It is derived from these two metrics in queries (see 3.9.3).

A pair whose response is successful but contains no valid record (no calibration in the window, or every record skipped during normalization) is counted in neither `qdash_exporter_collection_chip_metrics_successes` nor `qdash_exporter_collection_chip_metrics_failures`.

If the batch file is written but the window state save fails, the pair is counted as `internal_error`, although its records are still served on `/metrics`. Its `empty_count` stays unchanged, so the next cycle may fetch an overlapping window (see 3.6.1 for duplicate samples).

Success and failure are separate metrics because the Prometheus exporter guidelines say "Do not use one metric with a failed or success label."

`chip_id` and `metric` labels are not attached. These values are intended to detect exporter-side problems such as application stops, network failures, or increased load on the QDash server, not the calibration quality of a chip. In addition, they are recorded at scrape time, while calibration metrics are recorded at `calibrated_at`. The failed pairs can be identified from the logs (see section 6).

#### 3.9.2 Failure reasons

| `reason`           | Condition                                                                                                                       | `http_status_code`                                                          |
| ------------------ | ------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------- |
| `http_error`       | QDash returned an HTTP error status (`4xx` or `5xx`)                                                                            | Received status (for example, `401` or `503`)                               |
| `invalid_response` | The response payload does not match the expected schema (`QDashValidationError` without an HTTP status)                         | `200` (`qdash.client` validates the payload only after a successful status) |
| `connection_error` | No response was received (`QDashTransportError` without an HTTP status; for example, connection failure, timeout, or TLS error) | Not attached                                                                |
| `internal_error`   | Any other failure, such as an exception inside the exporter (normalization, batch file write, or window state save)             | Not attached                                                                |

- The HTTP status (`status_code` of `QDashApiError`) is evaluated first, then the exception class. `qdash.client` raises HTTP `401` as `QDashTransportError`, so the exception class alone is not sufficient.
- When all retry attempts fail, the reason is derived from the last attempt.
- `http_status_code` is attached only when a response was received, as in the OpenTelemetry semantic conventions for `http.response.status_code`. If the implementation emits `http_status_code=""` instead, the result is the same, because Prometheus treats an empty label value as an absent label.
- Aggregate by both labels (`sum by (reason, http_status_code)`). `sum by (http_status_code)` alone merges `connection_error` and `internal_error`.
- Failure reasons are observability outputs only; retry and window expansion follow section 3.3.3.

#### 3.9.3 Missing ratio

The exporter does not expose the missing ratio. Grafana panels and alert rules derive it from the two metrics in 3.9.1:

```text
missing_ratio = failures / (successes + failures)
```

```promql
(sum(qdash_exporter_collection_chip_metrics_failures) or vector(0))
/
clamp_min(
  sum(qdash_exporter_collection_chip_metrics_successes)
  + (sum(qdash_exporter_collection_chip_metrics_failures) or vector(0)),
  1
)
```

- Pairs without data are excluded from both the numerator and the denominator, so chips and metrics that are not being calibrated do not affect the ratio.
- When no pair has data and no pair has failed (no calibration in the window, or no chip discovered), the ratio is `0`. `clamp_min(..., 1)` gives this result; it does not change the result when the denominator is `1` or more.
- When no pair fails in the latest cycle, no failure series is exposed (see 3.9.4), and `sum(qdash_exporter_collection_chip_metrics_failures)` returns no data instead of `0`. `or vector(0)` replaces this no-data result with `0`, so that the ratio of a healthy cycle is `0` instead of no data.
- When chip discovery fails, `qdash_exporter_collection_chip_metrics_successes` is `0` and the pairs of the latest successful discovery are counted as failures, so the ratio is `1` (see 3.3.5).
- When chip discovery fails and no discovery has succeeded since exporter start, no failure is counted, so the ratio is `0`, the same as a cycle without data. This case is identified from the logs (see section 6).
- The query returns no data before the first cycle ends after exporter start, because no series is exposed yet (see 3.9.4).

#### 3.9.4 Update and endpoint behavior

- All values are recalculated together at the end of each cycle, including a cycle in which chip discovery fails. While a cycle is running, the values of the previous cycle are exposed.
- Only the `reason`/`http_status_code` combinations that failed in the latest cycle are exposed. For example, if `http_error`/`503` occurred in the previous cycle but not in the latest cycle, its series is not exposed: it is neither exposed as `0` nor kept at the previous value.
- In the current version, values are held in memory only. After exporter restart, no series are exposed until the first cycle ends, so that a result from before the restart is never reported as a current one.
- A future version may store data for collection health under `buffer.dir_path`. Storing the pairs of the latest successful chip discovery would allow chip discovery failures right after restart to be counted (see 3.3.5). If the values themselves are stored and exposed after restart, the end time of the cycle that produced them must also be exposed, because samples have no timestamps and would otherwise be recorded as current.
- Samples have no explicit timestamps, so the scrape time is used.
- `/metrics-health` (HTTP GET) returns `200` in Prometheus Text Exposition Format, with an empty body before the first cycle ends. It returns `500` only when an unexpected exporter-local failure prevents rendering.
- `/metrics-health` neither reads nor deletes spool files and never calls QDash. It is served independently of whether `/metrics` has deliverable samples.

#### 3.9.5 Example

Assumptions: `collection.interval_sec=3600`, and QDash returns two chips, `A` and `B`. The target metrics are `t1`, `t2_echo`, and `average_readout_fidelity` (6 pairs). `HELP` and `TYPE` lines are omitted.

| Cycle | Event                                                                                                                                      | Collected | Failures                                     | Missing ratio (derived, see 3.9.3) |
| ----- | ------------------------------------------------------------------------------------------------------------------------------------------ | --------: | -------------------------------------------- | ---------------------------------: |
| 10:00 | 3 pairs have data, and 3 pairs have none                                                                                                   |       `3` | (none)                                       |                        `0 / 3 = 0` |
| 11:00 | No calibration since 10:00, so no pair has data (normal state)                                                                             |       `0` | (none)                                       |                                `0` |
| 12:00 | 3 pairs have data, and 1 pair has none. `B`/`t2_echo` times out and `B`/`average_readout_fidelity` receives `503` on all attempts          |       `3` | `connection_error`: 1, `http_error`/`503`: 1 |                      `2 / 5 = 0.4` |
| 13:00 | The two failed pairs succeed with the expanded window `[11:00, 13:00)` (`w = 2`) and recover the 12:00 data. The other pairs have no data  |       `2` | (none)                                       |                        `0 / 2 = 0` |
| 14:00 | Chip discovery fails because the connection is refused. The 6 pairs of the latest successful discovery are counted as failures (see 3.3.5) |       `0` | `connection_error`: 6                        |                                `1` |

At 15:00, after QDash recovers, every pair uses `[13:00, 15:00)` (`w = 2`) and recovers the data of the 14:00 window.

Returned by `/metrics-health` after the 12:00 cycle ends:

```text
qdash_exporter_collection_chip_metrics_successes 3
qdash_exporter_collection_chip_metrics_failures{reason="connection_error"} 1
qdash_exporter_collection_chip_metrics_failures{reason="http_error",http_status_code="503"} 1
```

Returned after the 14:00 cycle ends:

```text
qdash_exporter_collection_chip_metrics_successes 0
qdash_exporter_collection_chip_metrics_failures{reason="connection_error"} 6
```

If the exporter restarts during the outage, the keys of `window_state.json` are used for window expansion only (see 3.3.5). No pair is counted as a failure, so no `qdash_exporter_collection_chip_metrics_failures` series is exposed, while `qdash_exporter_collection_chip_metrics_successes 0` is exposed.

## 4. External interface

### 4.1 Access from `vmagent`

**Calibration metrics (`/metrics`):**

- URL: `http://<exporter_host>:<port>/metrics`
- HTTP method: GET
- Authorization: None
- Timeout: set by `vmagent`
- Behavior: returns only pending buffered metrics and never triggers outbound QDash communication

**Collection health metrics (`/metrics-health`):**

- URL: `http://<exporter_host>:<port>/metrics-health`
- HTTP method: GET
- Authorization: None
- Timeout: set by `vmagent`
- Behavior: returns the latest collection health from memory (see 3.9); never reads or deletes spool files and never triggers outbound QDash communication
- `vmagent` requires a scrape job for this path that is separate from the `/metrics` job (for example, `metrics_path: /metrics-health`)

### 4.2 Internal confirmation and deletion behavior

- The exporter has no external acknowledgement endpoint
- After `/metrics` returns `200`, the exporter performs internal completion checks and deletes the served batch files (no file is deleted when `503` is returned)
- Deletion is local to the exporter and based on exporter-side observation only
- This behavior is a best-effort policy and does not verify downstream `remote_write` completion

### 4.2.1 Delivery guarantee boundary (important)

This design provides exporter-local best-effort delivery only. End-to-end delivery to downstream storage is not guaranteed by the exporter.

- Guaranteed boundary: the exporter can confirm only that it finished returning a `200` response on its own `/metrics` endpoint.
- Not guaranteed: successful ingestion into VictoriaMetrics after `vmagent` `remote_write`.
- Risk implication: if downstream write fails after scrape success, already-deleted local batch files **cannot** be replayed by this exporter.

Operational note:

- Treat this exporter as a buffered scrape source, not as an end-to-end durable queue.
- Monitor `vmagent` `remote_write` health separately and alert on sustained write failures.
- If stronger guarantees are required, add an external acknowledgement/replay mechanism outside the current scope.

### 4.3 QDash client integration

#### 4.3.1 Client bootstrap

- The exporter instantiates `qdash.client.QDashClient`
- If `qdash_client.config_file` is set, the exporter creates the client via `QDashClient.from_profile(profile=qdash_client.config_profile, path=qdash_client.config_file)`
- If `qdash_client.config_file` is not set, the exporter creates the client via `QDashClient.from_profile(profile=qdash_client.config_profile)`, which reads from the default config file path (`~/.config/qdash/config.ini`)
- If neither a config file nor a default config file is available, the exporter falls back to `QDashClient.from_env()` to load settings from environment variables

#### 4.3.2 Collection API

- Metrics catalog API: `/metrics/config` (returns available `qubit_metrics` and `coupling_metrics` dictionaries)
- Chip discovery API: an API that can enumerate chip IDs and their `activity_status`
- Chip discovery filter:
  - Every cycle: the configured discovery mode is applied; default is `activity_status=active`
- Primary timeseries API: `QDashClient.get_task_results_timeseries(...)` (backed by `/task-results/timeseries`)
- Required request parameters:
  - `chip_id`
  - `parameter` (the configured metric name)
  - `start_at`
  - `end_at`
- Optional request parameter:
  - `tag` (from `collection.tag`)

#### 4.3.3 Timeseries response normalization

- Source response fields: `value`, `value_type`, `error`, `unit`, `calibrated_at`, `qid_role`
- Normalized sample mapping:
  - `timestamp_ms` <- `calibrated_at` (UTC epoch milliseconds)
  - `value` <- `value`
  - `unit` <- `unit`
  - `qubit_id` or `coupling_id` <- `qid_role`
  - if `error` exists for a qubit metric: emit `{metric}_error` with the same labels and `timestamp_ms`
- Validation:
  - Missing/invalid `calibrated_at` -> skip record
  - Non-numeric `value` or non-numeric-compatible `value_type` -> skip record
  - Non-numeric `error` -> skip only `{metric}_error` sample

#### 4.3.4 Error handling

| Error Type from `qdash.client`                                                                                                           | Collection health (see 3.9)                                                                                                                   | Retry                                       | Collector Behavior                                                                                                                  | Effect on `/metrics`                                    |
| ---------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------- |
| Successful response with at least one valid record after normalization                                                                   | Counted in `qdash_exporter_collection_chip_metrics_successes`; counted as `internal_error` if the batch file write or window state save fails | -                                           | Normalize data and write batch file                                                                                                 | Buffered data becomes visible on next scrape            |
| Successful response without a valid record (see 3.9.1)                                                                                   | Not counted                                                                                                                                   | No immediate retry                          | No batch file; reset `empty_count` to `0`                                                                                           | Existing buffered data is still served; otherwise `503` |
| Any upstream request failure from `qdash.client` (including timeout, `408`, `429`, `5xx`, auth/validation/not-found, or network failure) | `http_error`, `invalid_response`, or `connection_error`                                                                                       | Retry up to `collection.retry_max_attempts` | If all attempts fail, increment `empty_count`                                                                                       | Existing buffered data is still served; otherwise `503` |
| Chip discovery failure (any upstream request failure above)                                                                              | Classified as above, for each pair of the latest successful discovery (see 3.3.5)                                                             | Retry up to `collection.retry_max_attempts` | If all attempts fail, issue no time-series request in the cycle and increment `empty_count` for the target combinations (see 3.3.5) | Existing buffered data is still served; otherwise `503` |
| Exporter-local failure while processing a combination (not a `qdash.client` error)                                                       | `internal_error`                                                                                                                              | No retry                                    | Keep `empty_count` unchanged and continue with the remaining combinations                                                           | Existing buffered data is still served; otherwise `503` |

Every error must be logged for debugging.

#### 4.3.5 Retryability classification note

The policy is intentionally simple: treat upstream request failures in the same way as `cryo-metrics-exporter`.

- First, retry up to `collection.retry_max_attempts`.
- If retries are exhausted, increment `empty_count` and expand the window on the next cycle.
- If the response is successful but empty (`data_count = 0`), treat it as normal and do not expand the window.
- Do not treat upstream request failures as immediate exporter-local `500` conditions.

Only exporter-local failures on the pull path (for example, invalid/corrupt local buffer state) are handled as `500`.

### 4.4 Data validation

All values returned from QDash are validated before conversion to Prometheus metrics:

**Value validation:**

- `null` values are skipped (no sample emitted)
- Non-numeric values are skipped
- `NaN` and `Infinity` values are skipped
- Records with missing or invalid timestamps are skipped

**Invalid data handling:**

- Invalid entries are skipped; valid entries in the same response are still processed
- If all entries are invalid or empty, no batch file is emitted for that `chip_id × metric` combination
- Log all invalid entries for debugging (see 3.5 for log levels)

## 5. Operator procedures

### 5.1 Manual data backfill

When the background collector fails to fetch data from QDash for an extended period (for example, due to sustained upstream unavailability), an operator can manually backfill historical calibration data by directly placing batch files into the Local Spool File Buffer.

#### 5.1.1 When to use this procedure

- The missing ratio derived from the collection health metrics (see 3.9.3) has stayed above `0` for an unacceptable duration and buffered data has been drained
- QDash upstream was unavailable during a time window and the automatic window expansion (`max_expand_windows`) was insufficient to recover the data
- The exporter was stopped for longer than `collection.interval_sec`, or served samples were not ingested by `vmagent` (see 3.3.2 and 3.4.3)
- Historical calibration data needs to be retroactively injected into the metrics pipeline

#### 5.1.2 Procedure

1. **Fetch data from QDash manually**

   Use `qdash.client.QDashClient.get_task_results_timeseries()` or the QDash API directly to obtain the calibration data for the target `chip_id`, `metric`, and time range.

2. **Format the data as a batch file**

   Create a JSON file conforming to the batch schema defined in section 3.4.2. All required fields must be present and valid:

   ```json
   {
     "batch_id": "<unique_id>",
     "collected_at": "<UTC ISO8601 timestamp>",
     "window": {
       "from": "<UTC ISO8601 timestamp>",
       "to": "<UTC ISO8601 timestamp>"
     },
     "chip_id": "<chip_id>",
     "metric": "<metric_name>",
     "records": [
       {
         "timestamp_ms": <UTC epoch milliseconds>,
         "qubit_id": "<qubit_id>",
         "value": <numeric value>,
         "unit": "<unit string or empty string>"
       }
     ]
   }
   ```

- `batch_id` must be unique and follow `<YYYYMMDDTHHMMSSZ>-<chip_id>-<metric>_<number>` (for example, `20260611T010000Z-chip_001-t1_1`).
- `<number>` is a natural number sequence (`1, 2, 3, ...`) and must be incremented on collision within the same second.
- `window.from` must be strictly less than `window.to`.
- Each record must contain `timestamp_ms` (integer), `value` (numeric), and either `qubit_id` (qubit metrics) or `coupling_id` (coupling metrics). `unit` must be a string; use `""` if not available.
- `timestamp_ms` values in each record must be within the `window.from`–`window.to` range.

3. **Place the file in the pending directory**

   Copy the JSON file to `buffer.dir_path/pending/<batch_id>.json`.
   - If the exporter is **running**: the file becomes visible to the next vmagent scrape immediately after placement, provided the metric is enabled in current config.
   - If the exporter is **stopped**: the file is validated at the next startup (section 3.4.6). Any schema or ordering violation causes startup to fail.

#### 5.1.3 Constraints and notes

- The target metric must be listed in `targets.qubit_metrics` or `targets.coupling_metrics` in `config.yaml`; otherwise the batch is retained in local spool but excluded from `/metrics` output (see section 3.4.4).
- `window_state.json` does not need to be updated for manually placed batches. The window state tracks only the scheduler's collection state and is independent of pending batch file contents.
- Manual batch files are subject to the same serve-and-delete flow as automatically collected batches: they are deleted after a successful `/metrics` response that includes their records.
- After successful serving, manually backfilled data is no longer retained locally. Ensure the source data is archived separately if long-term retention is required.
- Do not place files directly into `buffer.dir_path/tmp/`; only `pending/` is read by the exporter pull path.

## 6. Logging

The logging configuration is defined in a separate `logging.yaml` file, which is compatible with Python's `logging.config.dictConfig`. The exporter reads this file at startup to configure formatters, handlers, and log levels.

The path to the logging configuration file can be specified using the `QDASH_EXPORTER_LOGGING_CONFIG_PATH` environment variable on the host machine of this container. If unset, the default path is `./config/logging.yaml`.

The log file storage directory references the host-side `QDASH_EXPORTER_LOGGING_DIR_PATH`. If unset, it defaults to `./logs`.

The exporter must log at least the following events:

- Scheduler start and end of each collection cycle
- Startup metric validation result (including failure when no metric is configured)
- Chip discovery mode per cycle (default `activity_status=active`, configurable to `all`)
- Computed window per `chip_id × metric`
- Window state cache load and save results
- Retry attempts and their causes
- Batch-file creation and deletion
- Pull-path failures such as unreadable or corrupt buffer files
- Upstream request failures from `qdash.client` and retry outcomes
- Collection result per `chip_id × metric` (with data, no data, or failure with its `reason` and HTTP status), because `/metrics-health` does not identify the failed pairs
- Values of the collection health metrics at the end of each cycle
- Number of records skipped during normalization per `chip_id × metric` (`INFO`; each skipped record at `DEBUG`)
- Chip discovery failures and the number of combinations whose `empty_count` was incremented
