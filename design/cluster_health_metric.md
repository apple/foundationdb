# Cluster Health Metric

`cluster_health::Monitor` is a cluster controller background task that periodically evaluates a fixed set of health factors and emits a `ClusterHealthMetric` trace event.

The monitor is controlled by these server knobs:

| Knob | Default | Meaning |
| --- | --- | --- |
| `CLUSTER_HEALTH_METRIC_ENABLE` | `false` | Enables the cluster controller monitor. When disabled, the monitor exits immediately and does not emit `ClusterHealthMetric`. Simulation buggification can set this to `true`. |
| `CLUSTER_HEALTH_METRIC_POLL_INTERVAL` | `5.0` seconds | Time between monitor evaluations after the first evaluation. |
| `CLUSTER_HEALTH_METRIC_STORAGE_INTERVENTION_THRESHOLD` | `0.20` | Storage server free-space warning threshold. This is a ratio, not a percentage: `0.20` means 20% free space. |
| `CLUSTER_HEALTH_METRIC_STORAGE_CRITICAL_THRESHOLD` | `0.10` | Storage server free-space critical threshold. This should be less than or equal to the storage intervention threshold. |
| `CLUSTER_HEALTH_METRIC_TLOG_INTERVENTION_THRESHOLD` | `0.20` | TLog queue-disk free-space warning threshold. This is a ratio, not a percentage: `0.20` means 20% free space. |
| `CLUSTER_HEALTH_METRIC_TLOG_CRITICAL_THRESHOLD` | `0.10` | TLog queue-disk free-space critical threshold. This should be less than or equal to the TLog intervention threshold. |
| `CLUSTER_HEALTH_METRIC_RK_CRITICAL_RELEASED_TPS_RATIO_THRESHOLD` | `1.2` | Ratekeeper critical throttling threshold for `TPSLimit / ReleasedTPS`. With the default, ratekeeper is critical when the current TPS limit is less than 120% of recently released TPS. |

Space and ratekeeper thresholds use strict comparisons. The datacenter lag factor uses the cluster controller's regional switch threshold, where equality blocks a switch.

## Health Levels

Each factor uses the following levels:

- `HEALTHY`: No issue is currently indicated by the factor.
- `SELF_HEALING`: The cluster is degraded, but automatic recovery or repair is already in progress.
- `INTERVENTION_REQUIRED`: The cluster is still functioning, but an operator likely needs to act to restore full health.
- `CRITICAL_INTERVENTION_REQUIRED`: The cluster is functioning, but in a severe state that likely requires immediate operator action.
- `OUTAGE`: The factor indicates loss of availability or loss of a required safety property.
- `METRICS_MISSING`: The factor could not evaluate because the required trace-event data was unavailable or malformed.

For aggregation, the implementation assigns an internal score to each level and keeps the lowest-scoring factor as the aggregate result:

- `HEALTHY` = 100
- `SELF_HEALING` = 80
- `INTERVENTION_REQUIRED` = 60
- `CRITICAL_INTERVENTION_REQUIRED` = 40
- `METRICS_MISSING` = 20
- `OUTAGE` = 0

These numeric values provide a scalar metric that can be emitted, and leave room for additional intermediate values to be added in the future.

## Factors

The monitor currently evaluates these factors:

### `StorageSpace`

Source event:
- `"<StorageServerInterface.id()>/StorageMetrics"`

Fields used:
- `KvstoreBytesAvailable`
- `KvstoreBytesTotal`

Behavior:
- Computes the minimum `KvstoreBytesAvailable / KvstoreBytesTotal` ratio across storage servers.
- Returns `CRITICAL_INTERVENTION_REQUIRED` when the ratio is below `CLUSTER_HEALTH_METRIC_STORAGE_CRITICAL_THRESHOLD`.
- Returns `INTERVENTION_REQUIRED` when the ratio is below `CLUSTER_HEALTH_METRIC_STORAGE_INTERVENTION_THRESHOLD` and at or above `CLUSTER_HEALTH_METRIC_STORAGE_CRITICAL_THRESHOLD`.
- Returns `HEALTHY` otherwise.

### `TLogSpace`

Source event:
- `"<TLogInterface.id()>/TLogMetrics"`

Fields used:
- `QueueDiskBytesAvailable`
- `QueueDiskBytesTotal`

Behavior:
- Computes the minimum `QueueDiskBytesAvailable / QueueDiskBytesTotal` ratio across tlogs.
- Returns `CRITICAL_INTERVENTION_REQUIRED` when the ratio is below `CLUSTER_HEALTH_METRIC_TLOG_CRITICAL_THRESHOLD`.
- Returns `INTERVENTION_REQUIRED` when the ratio is below `CLUSTER_HEALTH_METRIC_TLOG_INTERVENTION_THRESHOLD` and at or above `CLUSTER_HEALTH_METRIC_TLOG_CRITICAL_THRESHOLD`.
- Returns `HEALTHY` otherwise.

### `StorageReplication`

Source events from the current data distributor:
- `TotalDataInFlight`
- `MovingData`

Fields used:
- `HighestPrimaryTeamPriority`
- `HighestRemoteTeamPriority`
- `RemoteOnlyShardUnavailable` when reported by the data distributor
- `HighestTeamPriority` for compatibility with older data distributors
- `InQueue`
- `InFlight`
- `PriorityTeamUnhealthy`
- `PriorityTeam2Left`
- `PriorityTeam1Left`
- `PriorityTeam0Left`

Behavior:
- Uses live storage team priorities for replication severity. Relocation counts can change before or after team health changes.
- Uses the data distributor's current primary and remote team collections, so the regional roles follow failover.
- Returns `METRICS_MISSING` if an event contains only one of the two regional priority fields.
- Returns `OUTAGE` if a team in the primary region has no replicas left, even when the remote priority is `-1` (unknown).
- DD keeps the ranges recovered with remote sources only until its next restart. At each sample it reads the current source assignment for one interval, with at least one second between probes. At one fresh read version it reads two assignment rows, the maintenance setting, and one server registration per source. For a tag-encoded assignment, it also checks the candidate servers’ tags at that version. A repair destination counts once it becomes an assigned source.
- DD counts a source as readable when its registration accepts requests and its storage role answered a metrics poll before the assignment lookup began. A disconnect or known endpoint failure invalidates that evidence. To count a source as failed, DD must have confirmed failure for the registered endpoint before the lookup. A replacement using the same server ID needs its own evidence.
- An active maintenance zone masks sources in that zone. Global storage-failure suppression masks all sources. The remote collection watches maintenance while it waits for log recovery. After suppression ends, the role must answer a poll issued after the transition, or the tracker must confirm its failure. Until then the source is unknown. Another live, unmasked source can establish readability.
- If all assigned sources of an interval are known to be down, DD reports `OUTAGE` and checks that interval again at the next sample. Otherwise it rotates to the next interval, including after a timeout or unknown source status. It retains both pieces of a split and can combine adjacent intervals when one committed assignment covers both.
- DD reports `METRICS_MISSING` until it has observed a live source for every watched interval in a complete sweep after a server failure or an inconclusive check. Larger sets of recovered ranges take more samples to cover. A confirmed outage takes precedence over unknown regional priorities and missing relocation counts.
- Otherwise, returns `METRICS_MISSING` if a required team summary is unknown. A database with one region treats the absent remote region as healthy.
- Returns `CRITICAL_INTERVENTION_REQUIRED` if a team in the remote region has no replicas left. It also returns this level if a team in either region has one replica left and the configured storage team size is 3.
- Returns `SELF_HEALING` if a team is unhealthy or data movement is queued or in flight to restore replication.
- Returns `HEALTHY` otherwise.
- During an upgrade, regional priorities without `RemoteOnlyShardUnavailable` retain regional scoring. An older data distributor's combined `HighestTeamPriority` retains the existing conservative scoring because it cannot identify the affected region.

### `RecoveryState`

Source:
- `ServerDBInfo::recoveryState` from the cluster controller

Fields used:
- none; this factor reads the cluster controller's in-memory `RecoveryState`

Behavior:
- Returns `OUTAGE` if recovery state is below `RecoveryState::ACCEPTING_COMMITS`.
- Returns `SELF_HEALING` if recovery is at or above `ACCEPTING_COMMITS` but below `FULLY_RECOVERED`.
- Returns `HEALTHY` at `FULLY_RECOVERED`.

### `CoordinatorReachability`

Source:
- `GetLeaderRequest` sent directly to each coordinator configured in the cluster connection string

Fields used:
- none; this factor checks whether each coordinator replies before the probe timeout

Behavior:
- Returns `INTERVENTION_REQUIRED` if any configured coordinator is missing or unreachable.
- Returns `HEALTHY` if every configured coordinator replies.
- Returns `METRICS_MISSING` if no coordinator list is available.

### `ProcessErrors`

Source event:
- latest worker error event, fetched with `EventLogRequest()`

Fields used:
- none are parsed directly; the factor only checks whether a non-empty latest-error trace event exists.

Behavior:
- Returns `CRITICAL_INTERVENTION_REQUIRED` if any worker reports a non-empty latest error.
- Returns `HEALTHY` if all non-failed latest-error records are empty and at least one latest-error request succeeded.
- Returns `METRICS_MISSING` only if every latest-error request fails.

### `RkThrottling`

Source event:
- `RkUpdate`

Fields used:
- `ReleasedTPS`: Ratekeeper's smoothed rate of transactions that GRV proxies have recently released from their start-transaction queues. A released transaction has been allowed to get a read version and begin; this is not commit throughput.
- `TPSLimit`: Ratekeeper's current transaction-per-second limit for normal transaction starts, computed from cluster pressure signals and sent back to GRV proxies to pace future releases. A value of `0` means ratekeeper is not allowing normal transaction starts.

Behavior:
- Returns `OUTAGE` if any `TPSLimit == 0`.
- Computes the minimum `TPSLimit / ReleasedTPS` ratio across samples with nonzero `ReleasedTPS`.
- Ignores samples with `ReleasedTPS == 0` for the ratio calculation to avoid dividing by zero.
- Returns `CRITICAL_INTERVENTION_REQUIRED` when the minimum ratio is below `CLUSTER_HEALTH_METRIC_RK_CRITICAL_RELEASED_TPS_RATIO_THRESHOLD`.
- Returns `HEALTHY` otherwise, including the case where every non-outage sample has `ReleasedTPS == 0`.

For `CLUSTER_HEALTH_METRIC_RK_CRITICAL_RELEASED_TPS_RATIO_THRESHOLD`, lower ratios are worse:

- `TPSLimit / ReleasedTPS == 2.0` means ratekeeper is allowing twice the recently released transaction rate, so this factor is healthy with the default threshold.
- `TPSLimit / ReleasedTPS == 1.0` means ratekeeper's current limit is equal to the recently released transaction rate, so this factor is critical with the default threshold of `1.2`.
- `TPSLimit / ReleasedTPS < 1.0` means ratekeeper's current limit is below the recently released transaction rate, which is also critical.

### `DatacenterLag`

The cluster controller measures how far the remote region trails the primary in versions. It uses the larger of the TLog and storage server gaps, the same value reported as `cluster.datacenter_lag.versions` in status. When either regional storage version is unavailable, the storage gap contributes zero.

- With one usable region or before `ALL_LOGS_RECRUITED`, the factor returns `HEALTHY` because no comparison is expected.
- Once a comparison is expected, absent or invalid samples return `METRICS_MISSING`. Samples apply only to the current recovery epoch, TLog pair and ratekeeper. A sample expires when its age from request start exceeds `VERSION_LAG_METRIC_INTERVAL` plus `CLUSTER_HEALTH_METRIC_POLL_INTERVAL`.
- Lag at or above `MAX_VERSION_DIFFERENCE` (default `20 * VERSIONS_PER_SECOND`) returns `INTERVENTION_REQUIRED`. The cluster may still serve transactions, but the lag prevents a normal region switch.
- Lower lag returns `HEALTHY`.

## Missing Metrics Semantics

Most factors treat missing or malformed inputs as `METRICS_MISSING`.

This can happen when:

- the underlying latest-event RPC fails
- no relevant worker emitted the requested trace event
- the trace event exists but does not contain the required fields
- a field cannot be parsed to the expected type

The implementation filters out empty `TraceEventFields` before interpreting a factor, so workers that never emit a role-specific event do not automatically degrade the whole metric.

## `ClusterHealthMetric` Trace Event Schema

The monitor emits a periodic trace event named `ClusterHealthMetric`.

Fields:

- `FactorStorageSpace`: string enum, one of `Outage`, `CriticalInterventionRequired`, `InterventionRequired`, `SelfHealing`, `MetricsMissing`, `Healthy`
- `FactorTLogSpace`: same enum
- `FactorStorageReplication`: same enum
- `FactorRecoveryState`: same enum
- `FactorCoordinatorReachability`: same enum
- `FactorProcessErrors`: same enum
- `FactorRkThrottling`: same enum
- `FactorDatacenterLag`: same enum
- `Aggregate`: same enum, computed from the most limiting factor
- `AggregateValue`: numeric aggregate score, currently one of `0`, `20`, `40`, `60`, `80`, or `100`
- `LimitingFactor`: factor name string, present when not healthy

The aggregate is determined by taking the lowest-scoring level across all factors.
