---
license: |
  Licensed to the Apache Software Foundation (ASF) under one or more
  contributor license agreements.  See the NOTICE file distributed with
  this work for additional information regarding copyright ownership.
  The ASF licenses this file to You under the Apache License, Version 2.0
  (the "License"); you may not use this file except in compliance with
  the License.  You may obtain a copy of the License at

      https://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
---

# Celeborn Spark UI

Celeborn ships a Spark plugin that adds a **Celeborn** tab to the Spark application Web UI and (through
the Spark History Server plugin API) to the History Server Web UI of applications that use Celeborn
for shuffle.

The page is organized into a single URL (`.../celeborn/`) with a top anchor navigation bar and eight
collapsible sections:

1. **Overview** — shuffle metrics, compression ratio, client/master heartbeat, quota and worker
   health, fallback counts and fallback reasons, and active/critical alert banners.
2. **Registered Shuffles** — shuffle registration, slot reservation, compressed write/compression
   ratio, revive count and fetch status per shuffle/stage attempt.
3. **Shuffle Performance** — per-shuffle write/read performance table plus global **Shuffle Write
   Times** and **Shuffle Read Times** breakdowns (extended performance metrics).
4. **Push & Fetch Cost by Worker** — per-worker push cost/congestion/failure and remote fetch chunk
   RTT statistics (extended performance metrics).
5. **Revives & Push Health** — partition revives broken down by worker and by shuffle.
6. **Celeborn Commit Infos** — final commit time, file counts/sizes, commit retries, epoch ranges and
   commit results.
7. **Workers & Slots** — per-worker health status and lifetime vs. active slot usage.
8. **Config & Build** — client build information, effective non-default Celeborn client configuration
   (with defaults) and explicitly set Spark properties.

The plugin classes are packaged in the shaded Celeborn client jars (`celeborn-client-spark-3-shaded`
for Spark 3.x and `celeborn-client-spark-4-shaded` for Spark 4.x), so no extra jar is needed: the
shaded jar already on the classpath is sufficient.

### Spark Version Compatibility

- `celeborn-client-spark-3-shaded_2.12` supports Spark **3.0–3.5**.
- `celeborn-client-spark-4-shaded_2.13` is built against one canonical Spark 4 minor version (Spark
  **4.2** by default; set `CELEBORN_SPARK4_PROFILE` to override) and runs on Spark **4.0, 4.1 and 4.2**
  using UI API compatibility bridges (for Spark 4 minor differences such as `Utils.redact` and
  `UIUtils.headerSparkPage`, and self-contained collapsible UI JavaScript that does not depend on
  Spark's internal `collapseTable` function). CI verifies a single Spark 4.2 build against Spark
  4.0.3 and 4.1.2 runtimes without recompiling Celeborn classes.
- Shaded jars record the Spark version they were compiled against in the jar manifest
  (`Built-With-Spark-Version`), shown in **Config & Build** -> **Build Information**.

## Enabling the Plugin

The UI extension is disabled by default. Enable it on top of the regular Celeborn shuffle settings
(see [Deployment](../../deploy)) via either `spark.plugins` or `spark.plugins.defaultList`:

```properties
spark.shuffle.manager org.apache.spark.shuffle.celeborn.SparkShuffleManager
...
spark.plugins org.apache.spark.shuffle.celeborn.CelebornPlugin
```

- If `spark.plugins` already lists other plugins, append
  `org.apache.spark.shuffle.celeborn.CelebornPlugin` separated by commas.
- Alternatively, setting `spark.plugins.defaultList` in cluster defaults loads `CelebornPlugin`
  without being overwritten when an application sets its own `spark.plugins`. Both keys are
  recognized by the History Server replay opt-in check.

To make the tab available on the **Spark History Server**, also set `spark.eventLog.enabled=true` on
the application and put the shaded Celeborn client jar on the History Server classpath.

Extended performance metrics (sections **Shuffle Performance** and **Push & Fetch Cost by Worker**)
are additionally controlled by `celeborn.client.spark.ui.enabled` (`spark.celeborn.client.spark.ui.enabled`
in Spark configs, default `true`, config accessor `clientSparkUIEnabled`). It is a **sub-switch on top
of `CelebornPlugin`**: it never replaces `CelebornPlugin` opt-in and never disables core sections such
as Registered Shuffles, Commit Infos, Revives or Workers & Slots. When explicitly set to `false` with
`CelebornPlugin` enabled, the driver posts a one-time `collectionEnabled=false` marker so the UI shows
an informational notice in Shuffle Performance instead of misleading zero tables. Thresholds
`celeborn.client.push.slowPush.threshold` (default `5s`) and `celeborn.client.fetch.slowChunk.threshold`
(default `1s`) configure slow push/chunk counters. KVStore row retention for per-shuffle performance
rows uses `spark.ui.retainedStages` (same as other per-shuffle UI tables; there is no separate retention
key).

## Page Interaction, Anchors and Filtering

- **Anchor bar**: clicking a section link in the top navigation bar opens that section if it is
  collapsed and scrolls to it without reloading the page. Direct fragment URLs (for example
  `.../celeborn/#aggregated-celebornRegisteredShuffles`) also auto-open their target section.
- **Expand all / Collapse all** buttons at the top-right toggle every section.
- **Collapse state memory**: each section's open/closed state is stored in browser `localStorage`
  (under `celeborn.collapse.<sectionId>`). Reloading the page — for example after changing a table's
  sort or page — keeps sections you expanded open and sections you closed closed. Explicit URL
  filter/pagination/sort parameters (such as applying a filter) take precedence and force the
  targeted table open.
- **Shared `sparkShuffleId` filter**: the **Spark Shuffle ID** filter box in **Registered Shuffles**
  also filters **Shuffle Performance** (Per-Shuffle Performance table), **Celeborn Commit Infos** and
  the **By Shuffle** revive table to that Spark shuffle. Conversely, clicking a **Spark Shuffle ID**
  value in Per-Shuffle Performance, Commit Infos or By Shuffle revives navigates to Registered
  Shuffles filtered by that ID. Filtered tables show
  `Showing X of Y retained records.`.
- **Sorting and pagination**:
  - Tables are sorted server-side; clicking a column header toggles between ascending and
    descending order. Default table order has its arrow (`▾` or `▴`) shown in the header right away.
  - Numeric ID/count/size/time columns start descending on first click (newest/largest first); text
    columns start ascending.
  - Missing values (`-` cells) always sort **last** in both ascending and descending directions.
  - Page sizes are bounded (`1` to `200`, default `25`). Invalid URL parameters (`page<=0`, non-numeric
    values, unknown `sort` columns, non-integer or negative `sparkShuffleId`) are handled safely without
    throwing errors. A non-empty invalid `sparkShuffleId` shows an inline validation message; a blank
    `sparkShuffleId` is treated as no filter.

## Section Details

### 1. Overview

The metric grid separates Celeborn-native write metrics from Spark task attempt metrics so their
different populations are never silently conflated:

| Metric | Meaning |
|---|---|
| Celeborn Push (compressed) | Bytes pushed by accepted Celeborn mapper completions (from `MapperEnd` reports), after compression/encryption. On new logs it sums the retained per-shuffle write summaries (matching the `Write / Ratio` column below); on legacy logs it uses cumulative `CelebornMapperMetricsEvent` totals. |
| Compression Ratio (uncompressed / compressed) | Ratio computed from the **same** source as `Celeborn Push` (numerator and denominator always from the same reports). With the columnar writer, the uncompressed numerator is the column-encoded batch byte size, not raw row bytes. |
| Task Shuffle Write (all attempts) | Sum of Spark `shuffleWriteMetrics.bytesWritten` over all task attempts (includes task retries/partial pushes and fallback shuffle writes), with size on the left of the row and blocking write time/speed on the right. |
| Shuffle Write Time (task blocking) | Sum of task-visible blocking write times in Celeborn writers (`writeTime`, nanoseconds aggregated before ms conversion), plus speed in binary `MiB/s`. |
| Shuffle Read (wire bytes) | Sum of `shuffleReadMetrics.totalBytesRead` (compressed/encrypted wire bytes). |
| Fetch Wait Time (incl. stage-end/open-stream wait) | Sum of `shuffleReadMetrics.fetchWaitTime` and `bytes / fetchWaitTime` speed (`MiB/s`). In Celeborn readers this includes waiting for upstream shuffle stage end/commit, `getShuffleId`/`updateFileGroup` RPCs, open-stream setup and blocking chunk polls — it is **not** total reduce task read duration. |
| Shuffle Time Share (of shuffle-active task time) | `(writeMs + fetchWaitMs) / shuffleTaskDurationMs`, broken down into write% and read%. Denominator sums durations only of tasks with non-zero shuffle read/write activity, so pure compute tasks do not dilute the share. Values are task-time sums, not wall-clock job durations. |
| All Tasks Duration Sum | Sum of `taskInfo.duration` across all tasks (including non-shuffle tasks), for reference. |
| Shuffle Assignments (lifetime cumulative) | Total physical Celeborn slot assignment events processed, number of distinct workers that received slots, and sum of assigned slots (primary + replica locations) over the application lifetime. |
| Active Reserved Slots (non-retired shuffles) | Slots belonging to physical shuffles not yet retired/unregistered or invalidated. |

**Cluster & Client Health** shows (once application heartbeats have run; `N/A` on older logs or before
the first heartbeat):

- **Last Heartbeat Status** and **Time Since Last Success**: status code of the last application
  heartbeat attempt (e.g. `SUCCESS`, `REQUEST_FAILED`) and how long before that attempt the last
  successful heartbeat occurred. Shown in red when the heartbeat failed or is stale (older than
  `3 * celeborn.client.application.heartbeatInterval`).
- **Storage Quota**: `Available` or `Exceeded: <reason>` from the master quota check response.
- **Workers (allocated / excluded / shutting)**: counts of currently allocated workers, client-excluded
  workers and workers reported as shutting down by the master. Hovering over the worker counts shows
  exclusion reasons.
- **Registered Shuffles on Master**: number of shuffle IDs the master has registered for this app in
  the last heartbeat response.
- **Fallback Shuffles (tracked Spark IDs)**: count of distinct Spark shuffle IDs observed with
  `fallback=true` registration (tracked up to a bounded set size).
- **Fallback by Policy Reason**: cumulative counts of fallback decisions by policy class
  (`Force Fallback (ALWAYS policy)`, `Partition Count Threshold`, `Quota Exceeded`,
  `Insufficient Available Workers`, or the policy class simple name for custom policies). Counts
  are attributed to the first matching fallback policy per fallback decision.

**Alert banners** at the top of the page highlight, with links to the relevant section:

- Storage quota exceeded (danger);
- Application heartbeat failure / non-`SUCCESS` status (warning);
- One or more Celeborn workers currently excluded by the client (warning);
- Retained rows reporting `Shuffle data lost` (danger).

### 2. Registered Shuffles

Shows registered shuffles (including Spark fallback), stage-attempt mappings, physical Celeborn
shuffles and assignment-only rows (when a stage row has been evicted or mapping arrived without a
stage row). Columns (left to right):

| Column | Content |
|---|---|
| Stage Id - Attempt | Producer stage ID and attempt, linking to Spark's stage details page while Spark retains that `StageDataWrapper` (`/stages/stage/?id=...&attempt=...`), plain text afterwards, `-` when no stage row. |
| Spark Shuffle ID | Spark's shuffle ID (`appShuffleId`). Default sort column (descending). |
| Mode | `Celeborn` or `Spark Fallback` (amber), separating shuffle mode from fetch status (hover shows tooltip when Stage Rerun support applies to the registration; during Stage Rerun a single Spark Shuffle ID may appear on rows for multiple physical Celeborn Shuffle IDs). |
| Celeborn Shuffle ID | Physical Celeborn shuffle ID (`shuffleId`); `-` when none. |
| Mappers / Partitions | Mapper task count and reducer/partition count from the shuffle dependency. |
| Workers | Number of workers with non-zero reserved slots for this physical shuffle. |
| Reserved Slots | Main line: total reserved slot count (`primary + replica` partition locations). Sub-line: per-worker `min / avg / max` slots. Sorted by total slots. |
| Write / Ratio | Per-shuffle compressed push bytes and compression ratio from cumulative `MapperEnd` summaries (e.g. `12.3 MiB (3.42x)`). `-` when not reported. Sorted by compressed bytes. Populated both for new batched stats and when replaying legacy per-mapper `CelebornMapperMetricsEvent` logs. |
| Revives | Total revive count recorded for this physical shuffle (`0` in gray when zero, amber link to **Revives & Push Health** when non-zero). |
| Fetch Status | Colored status label with hover explanation (see table below). Sorted by status lifecycle order (`Pending`, `Available`, `Retired`, `Superseded`, `Shuffle data lost`, `Unavailable`). |

**Fetch Status values**:

| Label | Style | Meaning |
|---|---|---|
| `Pending` | Amber | Physical shuffle is awaiting final commit (mappers still running, or workers committing files). |
| `Available` | Green | Final commit completed successfully, mapping is fetchable, and shuffle has not been retired. |
| `Retired` | Gray | Mapping was unregistered/retired after use (normal shuffle lifecycle cleanup, **not** a failure). Only set for clients reporting unregister reason; underlying non-failure status is preserved. |
| `Superseded` | Gray | Replaced by a newer stage retry generation. |
| `Shuffle data lost` | Red | Final commit lost data or a reducer file-group response reported data loss. Hover tooltip distinguishes final-commit loss (unrecoverable) from reducer-response loss (may recover to `Available` on a later response). Data-loss history is **not** erased by a later normal retirement. |
| `Unavailable` | Red | Mapping invalidated due to fetch failure or data-integrity failure (or legacy logs that did not record a reason). |
| `Unknown` | Gray | No fetch status has been recorded for this row yet. |

- Filters: **Spark Shuffle ID** (non-negative integer) and **Fetch Status** dropdown (`All`, `Pending`,
  `Available`, `Retired`, `Superseded`, `Shuffle data lost`, `Unavailable`).
- Retention: rows are bounded by `spark.ui.retainedStages` (default 1000) per internal table type.
  Unreferenced statuses/registrations also have their own bounded retention. Producer stage labels
  remain readable after Spark evicts its stage details (rendered without a link).

### 3. Shuffle Performance

Contains **Per-Shuffle Performance** (server-side sortable/paginated table, URL parameter prefix
`perf.`), plus **Shuffle Write Times** and **Shuffle Read Times** side-by-side (`row` + `col-md-6`
Bootstrap 4/5 classes, three columns `Metric | Duration | Count`). The section is open by default and
is force-opened by the shared `sparkShuffleId` filter or explicit `perf.*` URL sort/page parameters.

Per-Shuffle Performance keys rows by **physical Celeborn `shuffleId`** (so two physical shuffles
created for the same Spark shuffle during Stage Rerun stay separate rows). `appShuffleId` is resolved
from assignment/stage mappings (or supplied directly by read metrics). Columns:

| Column | Content / formula |
|---|---|
| Spark Shuffle ID / Celeborn Shuffle ID | Spark `appShuffleId` (click links to Registered Shuffles filtered by it) and physical `shuffleId`. Default sort: Spark Shuffle ID descending. |
| Serialize Time / Copy Time | Accumulated writer serialize (`write0` serialization stream calls) and direct buffer copy nanoseconds, converted to ms for display via `Utils.msDurationToString`. Copy covers direct `copyMemory`/`arraycopy` writer copy paths (`write0` and `fastWrite0` on Hash writer; giant-record copies on Sort writer); Sort writer normal record insertion into its pusher does its own internal copy not separately timed. |
| Write Queue Wait | Time inside `DataPusher` enqueue (`addTask` with buffer copy or buffer-swap) waiting for an idle push task buffer and for queue admission; excludes batch CRC computation. |
| Background Compress | Time spent in `compressor.compress` inside `ShuffleClient.pushOrMergeData`. |
| Max Push RTT | Maximum successful push round-trip time observed for this shuffle. |
| Slow Pushes | Count of successful pushes exceeding `celeborn.client.push.slowPush.threshold` (default `5s`); highlighted amber when non-zero. |
| Read Bytes | Cumulative bytes reported by `CelebornInputStream` (`incBytesRead`) — covers remote worker, local file and HDFS/S3/OSS DFS reads. |
| Read Active Time | Sum of **non-overlapping** `Chunk Wait + Decompress + Copy` times for that shuffle. |
| Read Speed | `Read Bytes / Read Active Time` in binary `MiB/s` (formatted `%.2f MiB/s`, sorted numerically; `N/A` when time is 0). |

**Shuffle Write Times** rows (9 rows): `Serialize`, `Copy`, `Queue Wait`, `Background Compress`,
`Background Queue Stall` (measured sleep time in `DataPushQueue` when queued tasks remain but worker
push allowance is throttled), `Background Inflight Wait` (measured sleep time waiting on in-flight
request limits, excluding slow-start speed limiting), `Drain Wait` (measured sleep time waiting to
drain in-flight requests at map end), `Max Push RTT` (duration) and `Slow Push` (count).

**Shuffle Read Times** rows (9 rows, matching Write Times 9 rows side by side): `Chunk Wait` (reader chunk poll wait reported via
`MetricsCallback.incReadTime`), `Decompress` (`decompressor.decompress` duration), `Copy`
(`CelebornInputStream.read` `arraycopy` duration), `Retry` (count of fetch retry attempts), `Retry Wait`
(measured sleep time of retry backoff sleeps, not the configured constant), `Peer Switch` (count of
switches to replica fetch locations), `Exclude Attempts` (count of failed-fetch exclusion calls — not
the count of distinct excluded workers), `Max Chunk RTT` and `Slow Chunk` (chunks exceeding
`celeborn.client.fetch.slowChunk.threshold`, default `1s`).

Why these read rows are **never summed with a `Deserialize` row**: stream deserialization reads from
`CelebornInputStream` underneath (`read` blocks on chunk fetch and calls decompress/copy), so a nested
`DeserializationStream` wall-time timer would overlap `Chunk Wait + Decompress + Copy`, inflate
per-shuffle `fetchTime`, and add per-record `nanoTime()` overhead. Wrapping `DeserializationStream`
without overriding `asKeyValueIterator` also breaks serializers such as
`CelebornColumnarBatchSerializer`. Celeborn therefore measures at non-overlapping points inside the
input stream and leaves `CelebornShuffleReader` serialization wrapping untouched.

**Write statistics population and de-duplication**: writer and push-pipeline timings are attached to
`PbMapperMetrics` (fields `3`–`12` of the existing `PbMapperMetrics` submessage at `PbMapperEnd` field
`10` — never new top-level `PbMapperEnd` fields) and travel inside the existing `MapperEnd` RPC from
executor to driver LifecycleManager (no extra RPC for write metrics). `LifecycleManager` invokes
`MapperEndCallback` **only inside `if (mapperAttemptFinishedSuccess)`** after
`commitManager.finishMapperAttempt` accepts the attempt — speculative or duplicate `MapperEnd` RPC
deliveries are not double-counted, and callback exceptions are caught (`NonFatal`) so they never fail
the `MapperEnd` reply. In `CelebornDriverPlugin` the callback only updates in-memory accumulators.

**Read statistics transport and circuit breaker**: each `CelebornInputStream` allocates a
`ReadStreamStats` only when `ShuffleClient.isReadMetricsEnabled()` is true (requires
`celeborn.client.spark.ui.enabled=true` by default). `close()` merges stream stats into an
executor-local `ReadMetricsAggregator` **outside the stream monitor and purely in memory** — it never
performs an RPC or blocks task close. A single daemon thread per `ShuffleClientImpl`
(`celeborn-read-metrics-reporter`, started only when the sub-switch is enabled) drains interval
deltas on a **coalesced immediate nudge after stream closes** (non-blocking `execute` enqueue guarded by
an `AtomicBoolean` so concurrent closes collapse into at most one extra queued run on the same
single-thread executor) plus a **5s periodic backstop** (`scheduleWithFixedDelay`, non-overlapping; skips
RPC entirely when the interval is empty). Read deltas therefore reach driver LM in milliseconds rather
than lagging job end, and it sends one batched
`ReportShuffleReadMetrics` RPC (`MessageType` `99`/`100`, addressed to **driver LifecycleManager**, never
to Master or workers). Reliability and self-disabling rules:

- `(senderId, seq)` idempotency: `senderId` is a per-client UUID and `seq` increases per batch; failed
  or timed-out sends keep `pendingBatch` and its `seq` for the next tick instead of re-draining. LM
  deduplicates with an atomic per-sender `ReadMetricsSeqTracker`.
- LM replies `ReportShuffleReadMetricsResponse` **before** dispatching to registered
  `ReadMetricsListener`s, with `metricsEnabled = !listeners.isEmpty`, and wraps listener callbacks in
  `try/catch NonFatal`. If no listener is registered on driver (e.g., non-Spark engines such as Flink
  or Tez sharing `ShuffleClientImpl`, Spark applications without `CelebornPlugin`, or when the
  sub-switch is off), executors receive `metricsEnabled=false` on their first non-empty batch (or
  heartbeat check), log one INFO line, stop their reporter scheduler and stop allocating
  `ReadStreamStats` for new streams.
- RPC retries inside `askSync` are set to `0` (retries are managed by the periodic reporter with the
  same `seq`), `consecutiveFailures` logs are throttled, and reporting circuit-breaks (stops
  permanently for the client) after 10 consecutive failed attempts. `ShuffleClientImpl.shutdown()`
  stops the reporter executor immediately. The thread is a daemon thread.

**Event persistence and retention**: `CelebornDriverPlugin` merges write and read updates into
cumulative driver-side totals and emits a `CelebornShufflePerfBatchEvent` (only when dirty) at three
triggers: on its **existing 30s write-stats flush daemon** (no extra thread pool), on every
**shuffle commit** (`recordCommit`, outside `commitPostLock` so lock order stays `perfLock` ->
`commitPostLock`), and on **`SparkListenerJobEnd`** (via a small `SparkListener` registered by the
driver plugin, before LiveListenerBus rejects posts during shutdown). Because typical reduce streams
close at task end (before the driver observes job end) and executors batch read deltas every 5s, job-end
and commit flushes guarantee that even short (<30s) Spark jobs persist complete write and read perf
snapshots to the event log. This yields at most ~1 periodic custom event per 30s plus one small event
per shuffle commit/job end — never one `hflush`-triggering event per map task or per input stream. Per-shuffle rows
(`ShufflePerfWriteUIData`, `ShufflePerfReadUIData`) are trimmed to `spark.ui.retainedStages` (default
1000) via an update-order index; global totals singletons (`ShuffleWriteTimingTotalsUIData`,
`ShuffleReadTimingTotalsUIData`) are **never evicted** by row trimming. Per-worker push/fetch rows are
keyed by canonical `WorkerInfo.toUniqueId` (`host:rpc:push:fetch:replicate`), so they never double-count
one worker under separate pushPort and fetchPort keys. `ShuffleClient` adds `isReadMetricsEnabled()`
and `reportReadMetrics(...)` as **concrete default methods** (returning `false` / no-op) so external
`ShuffleClient` subclasses and `DummyShuffleClient` remain binary/source compatible and incur zero
overhead.

### 4. Push & Fetch Cost by Worker

Default state: **collapsed** (opens automatically when explicit `pushCost.*` or `fetchCost.*` URL
parameters are present). Contains two `CelebornPagedTable` tables with independent URL prefixes
`pushCost.` and `fetchCost.`. Worker keys are `WorkerInfo.toUniqueId` internally; display shows
`host:pushPort` (push table) or `host:fetchPort` (fetch table) with all four ports on hover.

- **Push Cost by Worker** (default sort `Push Bytes` descending, 8 columns): `Worker`, `Push Bytes`,
  `Push Count`, `Total Push RTT` (human-readable duration), `Avg Push RTT` (computed from nanosecond
  totals and formatted `%.2f ms`), `Primary Congested`, `Replica Congested` (worker congestion response
  counts), and `Push Failures` (push attempt failure callback count, including framework retries;
  shows last failure message truncated to 200 chars on hover when non-empty). Successful push byte/RTT
  counters exclude `SOFT_SPLIT`/`HARD_SPLIT` split responses and congestion responses (congestion is
  counted in its own columns). Unlike **Revives & Push Health**, these are push network-attempt event
  counts, not deduplicated revived partition counts.
- **Fetch Cost by Worker** (default sort `Fetch Bytes` descending, 6 columns): `Worker`, `Chunk Count`,
  `Fetch Bytes` (sum of fetched chunk buffer sizes for that worker), `Total RTT`, `Avg RTT` (ns-derived
  `%.2f ms`) and `Max RTT`. RTT is wall-clock time from submitting `fetchChunk` to callback arrival
  (includes client-side scheduling and network transit). Only remote `WorkerPartitionReader` chunks
  record per-worker RTT; local reads (`LocalPartitionReader`) and DFS reads (`DfsPartitionReader`) do
  not appear in this table (their bytes/wait are included in Shuffle Read Times and Per-Shuffle Read
  Bytes).

### 5. Revives & Push Health

- Summary shows `Soft Split`, `Hard Split`, `Push / Replica Failures` and number of shuffles with
  revives. `N/A` means the client/shuffle manager never reported revive metrics (for example, an old
  log without the reporting marker or a non-Celeborn shuffle manager); `0` means revives were reported
  and none occurred.
- Default state: open when revives occurred, collapsed when zero (your `localStorage` choice takes
  precedence on subsequent visits). Section header always shows the total or `N/A` badge.
- **By Worker** (client-side sortable table):
  - `Worker`: formatted `host:pushPort` (hover for `rpcPort`, `pushPort`, `fetchPort`, `replicatePort`).
  - `Soft Split (Primary)`, `Hard Split (Primary)`: soft/hard splits attributed to the primary worker,
    even if its replica triggered the split.
  - `Push / Replica Failures`: all non-split causes (push write/connect/timeout/non-critical failures,
    replica failures, `REPLICATE_DATA_FAILED`, worker exclusion etc.).
  - `Failure Causes`: short cause labels (e.g. `TIMEOUT (replica)`), with full `StatusCode` enum name on
    hover.
- **By Shuffle** (server-side sortable/paginated table): `Spark Shuffle ID` (link to filter Registered
  Shuffles by it), `Celeborn Shuffle ID`, `Total Revives`, `Soft Split`, `Hard Split`,
  `Push / Replica Failures` and `Workers Affected` (hover lists the affected workers).

**Counting semantics**: counts represent successful partition revives (partition generation/epoch
changes allocated by LifecycleManager), not individual push RPC attempts. Multiple map tasks pushing
to the same partition/epoch coalesce into one revive; a partition revived again at a higher epoch is
counted again. Failed revives that could not allocate replacement slots are not counted. Splits are
attributed to the primary worker; replica-specific failures are attributed to the replica (peer)
worker.

### 6. Celeborn Commit Infos

Shows the final commit result of each retained physical Celeborn reduce shuffle. Default order is
`Celeborn Shuffle ID` descending (most recent IDs first); table retains up to `spark.ui.retainedStages`
commit results.

| Column | Meaning |
|---|---|
| Celeborn Shuffle ID | Physical Celeborn shuffle ID (`commit.shuffleId` from LifecycleManager commit callback). |
| Spark Shuffle ID | Spark shuffle ID when recorded (new clients). Clickable link to Registered Shuffles filtered by this ID. `-` on older event logs that did not record it (filtering still falls back to matching `Celeborn Shuffle ID` when `appShuffleId` is absent). |
| Commit Time | Time spent in final parallel `commitFiles` (including retries and the final RPC round), excluding waiting for earlier scheduled commit batches to finish. |
| Non-empty Files (P / R) | **All non-empty** committed primary / replica file counts (`bytes > 0`), independent of any size threshold. `-` on legacy logs. |
| Files (Total Size) | `count (size)` of primary + replica files at or above `celeborn.master.estimatedPartitionSize.minSize` (default `8 MiB`, section note shows the actual configured threshold), i.e. files counted by workers for map output size estimation. Files smaller than this threshold contribute `0` here, which is expected — use `Non-empty Files (P / R)` for total file counts. Sorted by total size bytes first, file count second. |
| Commit Retries | Number of commit RPC retries executed for this shuffle's commit batches. Amber when non-zero. |
| Epoch (Min - Max) | Minimum and maximum of the highest primary epoch per partition in the final commit (includes locations committed in earlier batches). `-` when empty or on legacy logs. A wide range can indicate hot-partition skew or write-failure reallocations — check reduce task read sizes and write failures before concluding skew. |
| Result | `Success` (green) or `Failed` (red, from `dataLost`), with sub-line details for failed workers or failed primary/replica file counts when reported. |

Fields absent from older event logs are shown as `-`.

### 7. Workers & Slots

Single table combining worker identity, health and slot usage (sortable client-side headers):

- `Worker`: `host:pushPort` display; hover shows `host`, `rpcPort`, `pushPort`, `fetchPort` and
  `replicatePort`. Raw non-standard keys in synthetic/legacy data are shown as-is. Handles IPv6 hosts
  safely.
- `Status`: `Active`, `Shutting` (reported in master heartbeat), `Excluded: <StatusCode>` (client-side
  exclusion, hover shows exclusion timestamp), or `-` when no health snapshot is available.
- `Assigned Shuffles (Lifetime)`: cumulative number of physical shuffles assigned to this worker over
  the application lifetime (never decrements when shuffles finish).
- `Active Slots`: slots held by currently non-retired physical shuffles (within the retention window).
- `Lifetime Slots`: cumulative sum of reserved slots (primary + replica locations) across all shuffles
  ever assigned to this worker — **not** current instantaneous slot usage or worker capacity.

### 8. Config & Build

- **Build Information**: `Version`, `Commit Id`, `Revision`, plus `Built Spark Version` (from the shaded
  jar's `Built-With-Spark-Version` manifest entry) and `Shuffle Manager` (runtime shuffle manager class
  name, which explains why shuffle-specific sections may be `N/A` when not using `SparkShuffleManager`).
- **Effective Celeborn Client Conf (Non-default)**: captured once on the driver at the first shuffle
  registration (LifecycleManager initialized). Reads effective `CelebornConf` entries (`celeborn.*`,
  including JVM `-Dceleborn.*` system properties and Spark-mapped `spark.celeborn.*`), compares against
  `ConfigEntry` `defaultValueString`, and lists non-default entries with columns `Name`, `Value`,
  `Default`. If all captured settings match defaults, a clear message says so. On older event logs
  without this snapshot, the section explains the snapshot is unavailable and shows the explicit
  properties table below.
- **Explicit spark.celeborn.* and Related Spark Properties**: explicitly set `spark.celeborn.*` keys
  plus related Spark shuffle settings (`spark.shuffle.manager`, `spark.shuffle.service.enabled`,
  `spark.serializer`, `spark.sql.adaptive.enabled`,
  `spark.sql.adaptive.localShuffleReader.enabled`, `spark.plugins`, `spark.plugins.defaultList`),
  sorted alphabetically by key. Built-in defaults are not listed in this table unless shown in the
  effective table above.

**Secret redaction**: all property tables redact sensitive values **before** writing to the KVStore
(and therefore before writing to the event log / serving UI). Three layers are applied:

1. Spark's redaction using `spark.redaction.regex` (invoked through Spark's version-stable
   `Utils.redact(Option[Regex], ...)` overload so it works across Spark 3.x and 4.0/4.1/4.2);
2. Celeborn's `celeborn.redaction.regex` pattern;
3. An extra safety pattern for `privateKey`, `credential` and `access_key` (underscore) variants.

Redacted values appear as `*********(redacted)`. Note that like Spark's Environment tab, matching runs
against both keys and values, so a non-secret value containing words like `token` or `password` is also
redacted.

## Spark History Server

`CelebornHistoryServerPlugin` is registered via Java `ServiceLoader` for Spark's `AppHistoryServerPlugin`
SPI (`META-INF/services/org.apache.spark.status.AppHistoryServerPlugin` inside the shaded jar). No
`spark.history.plugins` configuration exists or is needed — simply put the shaded Celeborn client jar
on the History Server classpath (for example `$SPARK_HOME/jars/`, or `SPARK_CLASSPATH` when launched via
Spark's `spark-class` launcher).

Requirements for a finished application's History Server page to show the Celeborn tab:

- The application enabled `CelebornPlugin` (`spark.plugins` or `spark.plugins.defaultList`) while
  running.
- The application set `spark.eventLog.enabled=true` so Celeborn events and environment/task events
  were recorded.
- The History Server has the matching major-version shaded Celeborn client jar on its classpath.

Adding the jar only to the History Server does **not** add a Celeborn tab to applications that did not
opt in while running.

### Event Log Compatibility Between Client and History Server Versions

Celeborn UI data is stored in the Spark event log as `SparkListenerEvent`s and rebuilt into the
History Server KVStore by `CelebornListener` during replay.

- **New UI reading an old event log**: existing event class names are unchanged; new fields are only
  added with default values, which Jackson fills when missing from older JSON lines. Legacy
  `CelebornMapperMetricsEvent` entries are still consumed (and aggregated per physical shuffle for
  `Write / Ratio` too). Features that need new snapshots (health/quota/fallback-by-reason, effective
  non-default config, commit retry/file detail fields, unregister reason, extended write/read perf
  batches) fall back to `N/A` or `-`/legacy explicit-properties tables (Shuffle Performance and Push &
  Fetch Cost show explanatory empty states when no snapshots were recorded), and legacy `UNAVAILABLE`
  statuses (without a recorded reason) still render as `Unavailable` rather than being guessed as
  `Retired`.
- **Old History Server UI reading a new event log**: Spark's `ReplayListenerBus` catches
  `ClassNotFoundException` per line and skips unknown new event types with a warning, and Spark's
  Jackson mapper ignores unknown fields (`FAIL_ON_UNKNOWN_PROPERTIES=false`), so replay does not
  crash. Older UIs will simply not render the new columns/banners; because new clients batch
  per-shuffle write metrics instead of emitting per-mapper `CelebornMapperMetricsEvent`, an older
  History Server's app-level `Compression Ratio` line will show `N/A` while its other supported
  sections continue working normally.

## Local Docker Quick Test

When running the repository's `docker/docker-compose.yaml` cluster built with `-Pspark-3.5`:

- Spark pre-wiring is in `docker/spark/conf/spark-defaults.conf` (`spark.shuffle.manager`,
  `spark.plugins=org.apache.spark.shuffle.celeborn.CelebornPlugin`, `spark.celeborn.master.endpoints`).
- Spark master Web UI: `http://localhost:8080/` (Running Applications links to the live application
  UI on `http://localhost:4040`).
- Celeborn tab in the live Spark application UI: `http://localhost:4040/celeborn/`.
- Note that a short `run-example` job exits and stops its own SparkContext Web UI on port 4040. Keep a
  Spark shell or application running (submit it from inside `celeborn-spark-master` so driver port
  4040 matches the compose port mapping) to inspect the live Celeborn tab.
