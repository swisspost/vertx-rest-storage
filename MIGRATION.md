# Redis Cluster Partitioning Migration Guide

This guide explains how to take your existing REST Storage data along when switching from the original key layout
(`storageType: "redis"`) to the Redis Cluster key layout (`storageType: "rediscluster"`).

See the [production examples](docs/ClusterPartitionMigrationTask.MD#production-migration-examples)
for an in-place copy on a single cluster node and a move from standalone Redis to a multi-node cluster.
If you are [upgrading normal Redis](README.md#upgrading-normal-redis) and keeping the plain keys,
leave the migration settings unset. This guide applies when changing the key layout.

## Choosing startup settings

Choose the [storage type and Redis client](README.md#redis-cluster-support) separately.
The following table assumes `storageType: "rediscluster"`. All three settings go at the top level.

| `clusterMigrationSource` | `clusterMigrationDryRun` | `clusterMigrationSourceStopped` | Result |
|---|---|---|---|
| Omitted or `null` | `false` (default) | Either | Check the target before serving requests. No copy starts. |
| Omitted or `null` | `true` | Either | Startup fails because a preview needs a source. |
| Source object | `true` | Either | Preview only. No writes or request handlers. |
| Source object | `false` | `false` (default) | Wait for an owner or verify a completed copy. A new copy or retry fails. |
| Source object | `false` | `true` | After a full stop, run live checks. One owner copies if needed and peers wait. |

Use JSON booleans. An empty object `{}` **configures a source**. It inherits the target endpoints
and uses a `STANDALONE` client by default. Specify the source explicitly, especially with multiple
target seeds. A matching completion record skips another copy. A recorded failure blocks startup
until [recovery](#migration-fails-and-stays-failed-on-every-restart). See all
[seven settings and defaults](README.md#cluster-migration-settings).

## Overview

With `storageType: "rediscluster"`, the default data keys add `cluster` immediately after `rest-storage` or
`delta`. The first path segment becomes a Redis hash tag. For example, the original resource key
`rest-storage:resources:project:server:test` becomes `rest-storage:cluster:resources:{project}:server:test`.

| Default prefix | `storageType: "redis"` | `storageType: "rediscluster"` |
|---|---|---|
| `resourcesPrefix` | `rest-storage:resources` | `rest-storage:cluster:resources` |
| `collectionsPrefix` | `rest-storage:collections` | `rest-storage:cluster:collections` |
| `expirablePrefix` | `rest-storage:expirable` | `rest-storage:cluster:expirable` |
| `lockPrefix` | `rest-storage:locks` | `rest-storage:cluster:locks` |
| `deltaResourcesPrefix` | `delta:resources` | `delta:cluster:resources` |
| `deltaEtagsPrefix` | `delta:etags` | `delta:cluster:etags` |
| cleanup job lock (not configurable) | `rest-storage-lock:` | `rest-storage:cluster:lock:` |

The source uses the plain defaults for target prefixes that are unset, `null` or equal to their
cluster defaults. Other target prefix overrides carry over to the source. To override this behavior,
set the original six prefixes explicitly in `clusterMigrationSource`.

**Check the URL prefix on both sides.** Cluster startup and migration accept `""`, `/` and
prefixes such as `/api`. A non-root prefix ending in `/` blocks startup. In normal mode,
`prefix="/api/"` can turn `/api/team/item` into `rest-storage:resourcesteam:item`. The missing
separator puts it outside the `rest-storage:resources:*` scan. Changing the setting alone leaves
that document behind. Before retrying, back up the source and inspect the original key names,
including collections, locks, delta history and expiry entries. Resolve relative paths and
verify distinct documents using a restored copy before switching traffic.

Target prefixes must be disjoint from each other, the partition registry and the migration and cleanup
namespaces. Equal prefixes and prefixes nested under another with a colon separator fail validation.
Keep `{` out of target prefixes. Redis uses the first opening brace to locate the hash tag, so a brace
in a prefix can send a document to a different slot from its collection or expiry index.
The destination `lockPrefix` must also exclude `}` for a new copy. The migration uses the
partition registry key as a hash tag for its write permit. A closing brace would truncate
the tag and cause `CROSSSLOT`. Preview and live preflight reject this before writing any keys.

**Existing cluster deployments.** Changing defaults does not rename keys already stored in a cluster.
To keep using an existing cluster layout, configure all six data prefixes to match the stored keys on every
instance. Changing `resourcesPrefix` also selects a different migration lock and completion flag.

If an earlier migration combined `/team/item` and `/{team}/item`, the existing completion flag still prevents
a replay. Compare both paths against the original Redis or a backup and reconcile any newer cluster writes
before repeating the migration into a fresh namespace. The combined key cannot recover both original values.

Migration keys stay under `rest-storage:migration:`. The target `resourcesPrefix` supplies the hash tag for
the lock, journal and completion flag. Redis can verify ownership, set the flag and remove the journal atomically.
The shared layout registry has a separate key so that changing `resourcesPrefix` cannot hide existing claims.

| Migration state | Default target key |
|---|---|
| Lock | `rest-storage:migration:{rest-storage:cluster:resources}:lock` |
| Pending journal | `rest-storage:migration:{rest-storage:cluster:resources}:tasks:cluster-partition-migration:pending` |
| Completion flag | `rest-storage:migration:{rest-storage:cluster:resources}:tasks:cluster-partition-migration:done` |
| Layout registry shared by the target namespaces | `rest-storage:migration:layouts` |

`%`, `{` and `}` in the prefix are percent-encoded (`%25`, `%7B`, `%7D`).

Data written in non-cluster mode is therefore not found by cluster-mode operations. `ClusterPartitionMigrationTask`
copies it into the cluster key layout.

### Upgrading a completed migration

The value of `:done` records all six effective destination prefixes. Keep them unchanged when removing
`clusterMigrationSource`. A change to `lockPrefix` would otherwise hide live locks and the partition
registry. Both configured and source-less instances refuse a mismatched record. Restore the original
target configuration. A different `resourcesPrefix` identifies a separate namespace, so use six
disjoint prefixes for a new migration.

A matching completion record skips the copy and the source scan. If you leave the source configured,
the module still rejects a `CLUSTER` source client before it checks the record. If an earlier migration
read one shard of a larger cluster or reused a target with existing expiries, compare the documents and
expiry scores against a backup before running cleanup. Reconcile later cluster writes before repairing data.

Older releases wrote a timestamp alone. Startup refuses those records because the original lock
prefix cannot be inferred. **Do not delete the flag or replay the copy over live cluster data.**
Retrieve the last working deployment configuration and verify its resource, collection, delta,
expiry and lock keys against the cluster. Once verified, stop all applications and writers and take
a backup. For a verified **default** layout, the following one-time
update accepts only the exact old timestamp you inspected. It also refuses an active or failed lock
and an interrupted copy. For custom layouts, use the original names in the same field order and
adjust the migration key hash tag. Preserve the compact JSON spelling.

```bash
target=(redis-cli -c --raw -h "${TARGET_HOST:?Set the target host}" -p "${TARGET_PORT:?Set the target port}")
base='rest-storage:migration:{rest-storage:cluster:resources}'
task="$base:tasks:cluster-partition-migration"
"${target[@]}" GET "$task:done"
# Set VERIFIED_TIMESTAMP to the old completion timestamp after verifying the original configuration.
layout='{"version":1,"resourcesPrefix":"rest-storage:cluster:resources","collectionsPrefix":"rest-storage:cluster:collections","deltaResourcesPrefix":"delta:cluster:resources","deltaEtagsPrefix":"delta:cluster:etags","expirablePrefix":"rest-storage:cluster:expirable","lockPrefix":"rest-storage:cluster:locks"}'
"${target[@]}" EVAL '
  local old = redis.call("GET", KEYS[1])
  if not old or not string.match(old, "^%d+$") or old ~= ARGV[1] then return 0 end
  if redis.call("EXISTS", KEYS[2], KEYS[3]) ~= 0 then return 0 end
  redis.call("SET", KEYS[1], ARGV[2])
  return 1
' 3 "$task:done" "$base:lock" "$task:pending" "${VERIFIED_TIMESTAMP:?Verify the original layout first}" "$layout"
```

A result of `0` means nothing changed. Investigate the state before retrying. After `1`, verify the
stored record, restart with the original prefixes and test a locked path before allowing traffic.

### Full restart required for the first copy

**Do not use a rolling update to switch layouts.** A new instance cannot tell whether an older version
can still write. The migration lock coordinates copying instances only. It cannot stop an old application
from changing the plain keys, even after verification.

1. Run a [dry run](#preview-a-migration) with `clusterMigrationSourceStopped` omitted.
2. Schedule downtime, drain requests and stop **all** old application instances, scheduled cleanup and
   other source writers. Keep Redis running. In a deployment manager, scale the old application to zero
   and verify termination before starting the new one.
3. Only then set the top-level JSON boolean `"clusterMigrationSourceStopped": true` on the migrating
   instances and disable dry run. Start the new application with traffic blocked.
4. Verify the data and locks. Remove the confirmation and migration settings. Ordinary rolling restarts
   can resume with the same cluster layout.

An unconfirmed first copy or retry fails before source access, migration lock acquisition or storage
startup. This refusal leaves no failure marker. The flag is an operator confirmation. Setting it while
old writers are running defeats this protection. A completed migration needs no confirmation.

### Startup behavior

Configure the same `clusterMigrationSource` and target prefixes on every node before the first start.
`RestStorageMod` waits for the copy before opening HTTP or registering the event-bus handler. One owner copies
data. Other configured instances wait for completion. Plain `storageType: "redis"` bypasses migration.

A node without a source waits for a running copy and rejects a failed or interrupted copy. A matching
completion record skips the data inspection so the original keys can stay in place for fallback.

Without a source or a migration record, cluster startup checks the following before serving requests.

* Target prefixes must be disjoint from the default plain namespaces in the table above. This also applies
  on an empty server. An old partition registration cannot prove whether `rest-storage:resources:{team}:item`
  belongs to a cluster path or the original plain path `/{team}/item`.
* Startup scans key names on every primary in bounded pages. It checks all six default plain prefixes
  and explicit overrides, including locks that remain after the last document expires. Keys under custom
  prefixes normally need a valid tag in the partition registry. Older builds could remove the
  tag while a child lock was still active. For an exact match in the layout registry, startup
  also accepts a tagged child lock with an owner, a valid mode and an expiry. The lock keeps its
  original deadline and continues to protect that path after restart.
* The scan also checks completion records created before the shared layout registry existed. A
  conflicting layout or an old timestamp-only record requires [operator verification](#upgrading-a-completed-migration).
* The check reads migration state again after the scan. It fails if it cannot inspect a primary or if
  slot ownership changed. Allow time for one pass over the database on each startup without a record.

Use `clusterMigrationSource` with the original prefixes when switching layouts. The startup check
cannot infer previous custom prefixes that are absent from the configuration.
**Do not start a source-less node first.** On a fresh target it can start serving and claim the
layout. A later migration into that layout will be refused to protect its writes.

Cluster startup records all six effective prefixes and the partition registry key in the target's
append-only `rest-storage:migration:layouts` set, including deployments created without migration.
Registration happens before HTTP starts. A failed port bind can leave a valid registration even
when the service never accepted a request. See [layout already in use](#layout-already-in-use).
An in-place copy also reserves the original plain prefixes for fallback. Keep the registry across
restarts, failures and retries. Never delete its entries to force a copy. Use six disjoint target
prefixes for another deployment. When upgrading a deployment that predates this registry, use the
original configuration for the first restart. Prior custom source prefixes cannot be recovered from
an older completion record alone.

Before a new copy, the preview and live preflight scan every target primary for older completion
records, even if the shared registry already contains entries. The owner repeats this check under
the migration lock. Allow time for a pass over the target keyspace for each check. A conflict
with the destination or an in-place source blocks migration before data is copied.

The task copies binary values with `DUMP` and `RESTORE`. For keys with a Redis TTL, the destination
deducts transfer time and skips keys whose deadline has passed. The copy preserves source expiry scores.
If a copied document has no source expiry, the guarded restore removes its old destination expiry
entry, including an entry left behind by a missing hash. It leaves unrelated index members intact.
Cleanup preserves active locks even when the document expires first. In both layouts, a stale expiry
entry for a missing document is removed without deleting a collection or its children at the same path.
If an expiry member belongs to another resource prefix or partition, cleanup fails that batch before
deleting any of its documents. Check the configured expiry index and its members before retrying.
Literal braces in the first path segment are escaped, so `/team/item` and `/{team}/item` remain distinct.
Cluster storage cannot represent a document at `/`. Move such a document to a named path before switching.

During a copy the target stores a `:pending` set next to the completion flag. It lists temporary per-slot
permissions under `rest-storage:migration:permit:*`. A new owner revokes these before copying. Redis checks
each permission in the same script as the data change, including a write delayed during a takeover. The owner
clears the permissions before publishing completion and removes the pending set atomically with publication.
Keep these keys intact when recovering an interrupted run.

## Architecture

1. `RestStorageMod` selects the startup path and waits for layout registration before starting storage.
2. `MigrateTool` runs read-only checks and coordinates the owner and waiters for each target namespace.
3. `ClusterPartitionMigrationTask` implements `Task`. It copies and verifies the plain REST Storage data.
4. `MigrationWriteGuard` checks the owner's lease and coordinates writes across target slots.

For the full key-layout table, the completion flag, batching, and diagrams of the internal control flow, see
[docs/ClusterPartitionMigrationTask.MD](docs/ClusterPartitionMigrationTask.MD). For how the distributed lock
coordinates multiple REST Storage instances (with a 3-node walkthrough), see [docs/MigrateTool.md](docs/MigrateTool.md).

### Important constraints

- **Stop writing to the source before the copy.** Data written to the source during or after the copy is not
  taken along.
- Use a target that supports the source `DUMP` format. Check the [Redis RESTORE documentation](https://redis.io/docs/latest/commands/restore/).
- Synchronize the source and target Redis clocks. The copy compares the source's expiration deadline
  with the target's server time. Clock skew affects the remaining lifetime of expiring keys, including locks.
- Source discovery uses `SCAN` on one primary. Use a `STANDALONE` or `SENTINEL` source client.
  A direct `STANDALONE` connection also works for a [single cluster primary owning all slots](docs/ClusterPartitionMigrationTask.MD#a-in-place-migration-on-a-single-cluster-node).
  For a cluster-enabled source, the connected node must own all 16,384 slots. The task checks this
  in preview and before locking, checks again under the lock and rechecks before marking the copy
  complete. A direct connection to a single shard or replica cannot provide a complete scan.
- Check the [source prefixes](#overview). Custom target prefixes can also change which source keys
  are read. Set the six original prefixes in `clusterMigrationSource` to remove any ambiguity.
- Keep a tested backup and freeze traffic on the target as well as the source. A migration can only
  reserve space against its own writes. Other clients, Redis persistence and the host can still run
  out of memory.

### Migration memory requirements

Every destination primary must use `maxmemory-policy noeviction`. Check `INFO memory` and `INFO stats`
on **each** primary. The task never changes Redis settings. For a shared Redis, the memory already
used by the originals counts toward the limit. For a separate cluster, the guard assigns each
destination key to its primary using the Redis slot map. Free memory on one primary cannot cover
a shortage on another.

Set these options at the top level of the target configuration. They apply only during migration.

| Setting | Default | Meaning |
|---|---:|---|
| `clusterMigrationMemoryBudgetBytes` | 0 | Per-primary budget in bytes. Required when Redis reports `maxmemory=0`. A positive value also caps a higher Redis limit. |
| `clusterMigrationMaxMemoryUsagePercent` | 85 | Maximum projected usage as a percentage of the budget, from 1 to 99. The default aims to leave 15% for fallback writes. |
| `clusterMigrationMemorySafetyMarginPercent` | 25 | Extra percentage on estimated new allocations, from 0 to 1000. |
| `clusterMigrationMaxBatchBytes` | 16777216 | Positive byte limit for a data batch, an expiry batch or a registry update. A single larger item blocks the copy. |

For example, if Redis reports no limit and every primary can safely use **4 GiB** after allowing for
the OS, persistence and other workloads, add `"clusterMigrationMemoryBudgetBytes": 4294967296` to
both the preview and live configurations. Choose a value the smallest primary can support.

The guard uses [MEMORY USAGE](https://redis.io/docs/latest/commands/memory-usage/) with `SAMPLES 0`
on source keys. It charges the full copy even for replacements, adds an estimate for key names,
indexes, permits, the journal and registry, then applies the safety margin. It also allows temporary
space for transferring the largest observed batch. The estimate can differ from the actual allocation
with other Redis versions, encodings or fragmentation.

A live startup repeats the checks **before writing the lock**. If Redis cannot report the required
data, the policy is unsafe or the copy would consume the reserve, startup fails without writing a
migration key. The owner checks capacity again after locking, before each write batch and before
completion. A change in slot ownership, server identity or the eviction counter stops the copy.
A later failure can leave partial target keys and a journal. Keep them for recovery and check actual
headroom before resuming normal traffic. A separate target isolates the original server's memory.

## Preview a migration

Set the top-level `clusterMigrationDryRun` flag on one instance to check the source and target before
switching. Use the same hosts and key prefixes you intend to use for the real migration.

```json
{
  "storageType": "rediscluster",
  "redisClientType": "CLUSTER",
  "redisHosts": ["node1", "node2", "node3"],
  "redisPorts": [6379, 6379, 6379],
  "clusterMigrationDryRun": true,
  "clusterMigrationSource": {
    "redisHost": "old-redis",
    "redisPort": 6379
  }
}
```

Run the preview separately, before starting any instance configured for a real copy. The preview takes
no lock, so it cannot stop another instance from starting a copy. Enable an SLF4J provider at INFO to
see the report. The deployment waits for the scan, opens no HTTP listener, registers
no storage event-bus handler and starts no cleanup job. It creates no migration lock, journal, permits
or completion flag. The preview requires `clusterMigrationSource` in cluster mode. Other storage modes
ignore the flag.

| Report field | How to read it |
|---|---|
| `elapsedMs` | Elapsed milliseconds from the start of the preview, including Redis checks and the scan. A skipped preview measures only the checks. |
| `alreadyDone` | If true, the preview skips the source and returns `alreadyDone`, `keys: 0` and `elapsedMs`. This says nothing about the current source contents. |
| `keys`, `keysByType` | Number of keys to restore, broken down into resources, collections, delta resources, delta ETags and locks. Check the source and prefixes if the counts are unexpectedly low. |
| `wouldReplace` | Count of existing destination keys that `RESTORE REPLACE` would overwrite. Excludes updates to the expiry indexes and partition registry. |
| `wouldRemoveExpirations` | Count of copied documents with a destination expiry and no source expiry. This can be positive even when `wouldReplace` is zero. Investigate unexpected target data before copying. |
| `dumpBytes`, `keysWithTtl`, `vanished` | Serialized payload size, keys with a Redis TTL and keys that disappeared while scanning. Payload size excludes Redis memory overhead. |
| `expirableEntries`, `skippedExpirations` | Expiry index members to redistribute and members the copy would ignore. |
| `partitions`, `pending` | Number of discovered partition tags and whether a previous copy left a pending journal. |
| `memory.safeToMigrate`, `memory.reasons` | Check that the current plan fits and every primary has a safe policy. A completed preview can report `false`. |
| `memory.primaries` | Per-primary usage, budget, reserve, safety-adjusted additional bytes, peak transfer allowance, projected peak, ceiling, policy and evictions. |
| `memory.largestKeyBytes`, `memory.maxBatchBytes` | Largest measured key and batch limit. An oversized key is counted without fetching its payload. The byte and TTL counts exclude such keys. |
| `memory.maxMemoryUsagePercent`, `memory.safetyMarginPercent` | Effective usage ceiling and extra percentage used in the allocation estimate. |

An active or failed migration lock blocks the preview. A preview also fails on source read errors,
overlapping target prefixes, conflicting layout registrations or completion records, unsafe overlap
on a shared server, a root document or an incompatible index type encountered during the scan.
Check the cause before retrying. A successful preview deployment can report `memory.safeToMigrate: false`.
When `alreadyDone` is true, the report contains no memory plan.

**Resolve repeated leading separators before copying.** Both dry run and migration preflight reject
paths with an empty first segment, including expiry entries for documents that are already gone.
For example, `rest-storage:resources::team:item` and `rest-storage:resources:team:item` can hold
different documents. Back up the source, inspect both paths in normal mode and move affected data
to distinct named paths. Check the corresponding collections, expiry entries, locks and delta
history, then repeat the dry run. Cluster HTTP requests with repeated leading slashes return HTTP 400.

**Check an unexpected zero count before copying.** With `alreadyDone: false`, verify the source host,
port and all six prefixes against known data. A real run that finds no data still sets the completion
flag. Changing the source and restarting will then skip the copy for that target `resourcesPrefix`.

The scan reads the source payloads and checks the destination for existing keys. Counts can change
while writers are active. A safe memory report cannot guarantee later capacity, write permissions or
`RESTORE` compatibility. Resolve all reported issues. Stop the preview deployment, remove `clusterMigrationDryRun` or set it to `false`,
and follow the migration workflow below to perform the copy.

## Migration Workflow

### Step 1: Prepare

1. Set up an empty target namespace on a compatible Redis Cluster.
2. [Preview the migration](#preview-a-migration). Compare counts with the expected data. For a fresh copy,
   investigate `pending: true`, replacements, removed or skipped expirations, and any memory warnings.
3. Save the original configuration, take a recoverable backup and schedule a maintenance window.
   Stop the preview deployment. Disable scheduled cleanup on both layouts and pause external cleanup
   requests until verification is complete.

### Step 2: Stop REST Storage

Follow the [full restart procedure](#full-restart-required-for-the-first-copy). Keep other writers
off both layouts during the copy. Redis will continue to expire keys normally.

### Step 3: Start with the cluster configuration

```json
{
  "storageType": "rediscluster",
  "redisClientType": "CLUSTER",
  "redisHosts": ["node1", "node2", "node3"],
  "redisPorts": [6379, 6379, 6379],
  "clusterMigrationSourceStopped": true,
  "clusterMigrationSource": {
    "redisHost": "old-redis",
    "redisPort": 6379
  }
}
```

Use the arrays `redisHosts` and `redisPorts` at the top level. Inside `clusterMigrationSource` you can
also use `redisHost` and `redisPort` for a single endpoint. Provide both properties to avoid inheriting
part of the target address. The source inherits connection settings such as `redisUser`, `redisPassword`
and `redisEnableTls` unless overridden. Source defaults are `redisClientType: "STANDALONE"`,
`redisReconnectAttempts: 0` and `redisReadyCheckIntervalMs: -1`. A cluster client is rejected as a source.
When the host list, port list and client type match exactly, `RestStorageMod` reuses the target
connection. In this case the target credentials and client options apply to both reads and writes.

Start all instances with the same configuration. One instance performs the copy and the others
[wait for completion](docs/MigrateTool.md). Allow enough time for the copy before startup times out.

### Step 4: Verify

```bash
# Replace /project/a with a known unexpired document.
curl -fsSi http://localhost:8989/project/a

# The copy logs a summary, e.g.:
# Cluster partition migration finished: elapsedMs=18420, 12345 key(s) copied, 0 vanished before they
# could be copied, 678 expirable entry/entries redistributed, 3 partition(s): [project, other, ...]
```

Here the copy took 18.42 seconds. The owner's `elapsedMs` measures the task through publication
of the completion flag, including verification. It excludes the pre-lock memory scan, waiting for the lock
and starting the service.
The preview skips writes, so its duration alone cannot predict the maintenance window.
Before enabling traffic, [compare ETags, bodies, expiry scores and active locks](docs/ClusterPartitionMigrationTask.MD#verify-and-roll-back).
The task verifies that a copied lock still expires. It does not compare the exact remaining
milliseconds. Restart paginated root listings at offset zero because [page ordering can change](README.md#get).

### Step 5: Clean up

Remove `clusterMigrationSourceStopped`, `clusterMigrationSource` and any remaining `clusterMigrationDryRun`
setting. Restart with the same target prefixes and verify the reads again. Resume traffic and cleanup
on the cluster. Keep the original Redis and backup available throughout the rollback window.

### Rollback

A failed copy blocks cluster startup. It can leave partial copies, a layout registration, a pending
journal and a `:FAILED` lock on the target. Normal storage does not consult those migration keys.
Keep them for recovery. The application never switches back automatically.

1. Stop the migrating instances and cluster writers. If the cluster already served traffic, reconcile
   its writes and deletes with the original data before reopening the service.
2. Restore the saved `storageType: "redis"` configuration, including the original client type,
   hosts, ports, credentials and key prefixes. Drop the migration settings. For a single cluster
   primary owning all slots, reconnect directly with `redisClientType: "STANDALONE"`.
3. For an in-place copy, check available memory on the shared server before resuming writes.
   The migration reads the original keys without changing them. Normal expiration continues throughout.
4. Restart the original service. Check known documents, ETags, active locks and any root listing used
   by your application before resuming traffic.

**Custom prefixes and root listings.** Normal-mode `POST /?storageExpand=true&listOnly=true`
scans for `<resourcesPrefix>*`. Older copies under `rest-storage:resources-cluster` can appear in
the results for `rest-storage:resources*`. List individual collections and verify root results
before using them for bulk work. New in-place copies reject this prefix combination.

For a new migration after the source has changed, use an empty target namespace. Replaying the copy alone
would leave keys that have since been deleted from the source. When retrying a failed copy from a stopped,
unchanged source, keep the pending set and permissions. Resolve the failure and clear only the failure marker
as described in [troubleshooting](#migration-fails-and-stays-failed-on-every-restart).

### Switching the key layout of a single Redis

To switch layouts on one standalone Redis, set `storageType: "rediscluster"` and keep
`redisClientType: "STANDALONE"`. Set `clusterMigrationSource` to the same host and port as the module.
Redis must have enough memory for both the original keys and the hash-tagged copies. Keep the originals for
rollback. **Avoid deleting keys with `rest-storage:*` or `delta:*` patterns.** Both layouts match these patterns.

Use disjoint prefixes for the two layouts. Equal prefixes or a prefix nested inside another with a colon
separator could overwrite original keys. For a new in-place copy, destination namespaces must also
avoid starting with any nonempty source resource, collection, lock or delta prefix. For example,
`tenantCluster:{team}:item` may already be an original document under `tenant`. The dry run and
live preflight both reject this combination, even if the URL prefix has since changed.
Separate Redis servers may reuse the same names. The defaults are disjoint. For separate connections the module
compares Redis server IDs using `INFO server` before taking the lock. This identifies in-place copies
even when host names differ. It rejects unverifiable IDs and overlapping layouts on the same server.

For a fresh copy after a rollback, choose six unused target prefixes, including a new `resourcesPrefix`
for the migration state. Specify the original six prefixes inside `clusterMigrationSource` so the new
target overrides do not change which source keys are read. Keep the previous cluster data until you
have reconciled any cluster-only changes. Broad pattern deletes can remove unrelated data and locks.

## Running the task manually

The same [full restart requirement](#full-restart-required-for-the-first-copy) applies to direct
task execution. Set `clusterConfig.clusterMigrationSourceStopped(true)` only after stopping writers.
When supplying `KeyPrefixes` directly, pass the confirmed target configuration as the fifth argument.

`RestStorageMod` selects the preview or real copy automatically. When embedding the task directly,
check the flag **before calling `MigrateTool.start()`**. The tool runs the live preflight and tries
to acquire a lock when work is needed. This helper returns `false` after a preview and `true` when
the target is ready for use. Supply providers matching the source and target configurations and
close providers you own when finished. Use `DefaultRedisProvider` for a multi-node destination so
the guard can inspect each primary directly.

```java
Future<Boolean> migrate(Vertx vertx, ModuleConfiguration clusterConfig,
                        RedisProvider source, RedisProvider target) {
    ModuleConfiguration sourceConfig = clusterConfig.toClusterMigrationSourceConfiguration();
    if (clusterConfig.getStorageType() != ModuleConfiguration.StorageType.rediscluster
            || sourceConfig == null || sourceConfig.getRedisClientType() == RedisClientType.CLUSTER) {
        return Future.failedFuture("Expected a cluster target and a non-cluster source");
    }
    ClusterPartitionMigrationTask task =
            new ClusterPartitionMigrationTask(source, target, sourceConfig, clusterConfig);
    if (clusterConfig.isClusterMigrationDryRun()) {
        return task.dryRun().map(report -> {
            log.info("Migration preview {}", report);
            return false;
        });
    }
    MigrateTool tool = new MigrateTool(vertx, target, "instance-1",
            ClusterPartitionMigrationTask.lockKey(clusterConfig));
    tool.addTask(task);
    return tool.start()
            .compose(ignored -> ClusterPartitionMigrationTask.registerLayout(target, clusterConfig))
            .map(true);
}
```

Start request handlers only when the future succeeds with `true`. The real copy requires the lock
returned by `ClusterPartitionMigrationTask.lockKey(...)`. A different lock key makes the task fail.

## Implementing Custom Migration Tasks

Implement [`Task`](src/main/java/org/swisspush/reststorage/migration/tasks/Task.java) and register the
same tasks in the same order on every instance. Give each task a unique `getTaskKey()`.
In `run(lease)`, stop writing if `lease.isHeld()` becomes false and return failure. Make retries safe.
Publish a durable completion flag under the lease only after all writes succeed.

Waiting nodes call `isDone()` even if they have never called `run()`. The following example reads
the task's flag from shared storage using its `RedisProvider target` and `String doneKey` fields.

```java
@Override
public Future<Boolean> isDone() {
    return target.redis().compose(redis -> redis.exists(List.of(doneKey)))
            .map(count -> count.toInteger() == 1);
}
```

## Distributed Locking

The target grants a single `SET NX PX` lock per resources prefix. The owner refreshes its 10-second lease
every two seconds. Waiters verify the completion flag when the lock disappears. A crash can leave a pending
journal without a lock. If the source has stayed unchanged and all writers remain stopped, a new
instance with `clusterMigrationSource` and `clusterMigrationSourceStopped: true` can take over and
revoke the previous permissions. Existing waiters fail startup unless they see successful completion.

An owner that still holds the lock tries to record task failure with a permanent `:FAILED` marker. Fix the cause before
retrying. See the [lock sequence](docs/MigrateTool.md) and the [write checks](docs/ClusterPartitionMigrationTask.MD#protecting-writes-during-takeover).

## Troubleshooting

### Startup fails with "Redis holds unmigrated data"
- Check for remaining plain keys, including live locks and delta history. For a layout switch, configure
  `clusterMigrationSource` and disjoint target prefixes. See [single Redis](#switching-the-key-layout-of-a-single-redis).
- For an existing custom cluster layout, verify the six prefixes and the partition registry. Preserve
  the keys while investigating missing partition registrations. Older builds could drop a tag after
  a concurrent PUT or while expired children still awaited cleanup. During a rolling update this can
  still happen until all instances handling DELETE use the new code. Check the tagged resources,
  collections, locks and expiry index against the registered layout before restoring a missing tag.
  Startup does not automatically register ambiguous keys.
- If the error says `Cannot rule out unmigrated data`, a target prefix overlaps a default plain namespace
  without a matching completion record. Use disjoint prefixes for a fresh deployment. On an existing
  deployment, verify the original layout and migration state before changing any prefixes.

### Migration takes too long
- Monitor Redis CPU, memory and network usage of source and target
- `BATCH_SIZE` in `ClusterPartitionMigrationTask` bounds the number of keys copied concurrently

### Migration fails and stays failed on every restart

Check the original owner's logs for `Cluster partition migration failed`. Fix the cause, stop migration
instances and automatic restarts, and keep source writers stopped. A preflight error or a crash can
leave **no failure marker**. Never delete an active lock.

In Bash, set `TARGET_HOST` and `TARGET_PORT` to the intended target. Add your normal TLS and authentication
options and replace the key if you use a custom [resources prefix](#overview). Inspect the lock first.

```bash
target=(redis-cli -c --raw -h "${TARGET_HOST:?Set the target host}" -p "${TARGET_PORT:?Set the target port}")
lock='rest-storage:migration:{rest-storage:cluster:resources}:lock'
marker=$("${target[@]}" GET "$lock")
printf '%s\n' "$marker"
"${target[@]}" PTTL "$lock"
```

Proceed only for the expected owner token ending in `:FAILED` with `PTTL` equal to `-1`. A missing key
needs no deletion. A positive TTL can indicate a running copy. In the same shell, atomically check the
value and lifetime again before removing the marker.

```bash
"${target[@]}" EVAL '
  local current = redis.call("GET", KEYS[1])
  if current and current == ARGV[1] and string.sub(current, -7) == ":FAILED"
      and redis.call("PTTL", KEYS[1]) == -1 then
    return redis.call("DEL", KEYS[1])
  end
  return 0
' 1 "$lock" "$marker"
```

`1` confirms removal. For `0` or an error, stop and inspect the current state. Keep the `:pending`
journal and per-slot permits intact. Restart with `clusterMigrationSource` and the unchanged source
after confirming the [full stop](#full-restart-required-for-the-first-copy) with
`"clusterMigrationSourceStopped": true`. The new owner revokes old permits before retrying.
If the data changed, follow [rollback](#rollback).

### Layout already in use

A cluster started without a source can claim a layout before the HTTP port opens. A later migration
cannot reuse that layout even if the first deployment failed to bind the port. Check the startup
logs, `rest-storage:migration:layouts` and the [migration state](#overview). For a normal restart,
restore the original settings and fix the listener. For a new copy, use a fresh target or six unused
prefixes and [specify the original source prefixes](#switching-the-key-layout-of-a-single-redis).
Do not remove the registry to force a copy.

### Startup fails because key prefixes overlap
- Check all six target prefixes, even on a separate cluster. The preview and real copy reject overlapping
  target key spaces before acquiring the migration lock. Check the [default names](#overview).
- When source and target share a server, check for overlap between the two layouts. Follow
  [switching the key layout of a single Redis](#switching-the-key-layout-of-a-single-redis)
  to correct the prefixes before restarting.

### Keys not found after migration
- Check the logged copy count against the source. Verify `storageType: "rediscluster"`, both endpoints
  and all prefixes. A preview reporting `alreadyDone: true` skips source inspection.
- If the real copy used an empty or incorrect source, the completion flag can still exist. Preserve
  any new cluster writes, select a [fresh target namespace](#switching-the-key-layout-of-a-single-redis)
  and preview the corrected configuration before copying again.

## Performance Considerations

- Both preview and copy read payloads through the scanning instance. The live copy also sends
  hex-encoded payloads to the target. Its Lua script decodes each byte before `RESTORE`, so large
  values can delay other requests on that primary. Include your largest documents in a rehearsal.
- Set startup timeouts to cover preflight, waiting for the owner, the copy and verification. The
  owner's `elapsedMs` excludes preflight, lock acquisition and service startup.
- `SCAN` and `ZSCAN` are paged. The task processes at most 50 keys concurrently, retains partition tags
  and reads the full root collection. A real copy also retains per-slot permits and reads the pending
  journal in full when it starts. The layout registry is also read in full.

## Security

Use separate credentials for the source and target if needed. In addition to connection setup and
cluster discovery, the migration uses these Redis commands.

| Endpoint and mode | Commands |
|---|---|
| Target, every live cluster startup | `EVAL` with `GET` and `EXISTS` to check migration state before layout registration |
| Target, without a source or migration record | `INFO cluster`, `SCAN`, `GET` for existing completion records, `SISMEMBER` for custom prefixes, `EVAL` with `PTTL` and `HMGET` for custom child locks, and on clusters `CLUSTER SLOTS` and `CLUSTER MYID` with direct access to every primary |
| Source, preview and copy | `INFO cluster`, `EXISTS`, `SCAN`, `MEMORY USAGE`, `PTTL`, `DUMP`, `ZSCAN`, `ZSCORE`, `ZRANGE` |
| Cluster-enabled source, preview and copy | `CLUSTER SLOTS`, `CLUSTER MYID` |
| Source, real copy of keys with a TTL | [`PEXPIRETIME`](https://redis.io/docs/latest/commands/pexpiretime/) on Redis 7+, or `EVAL` with `PTTL` and `TIME` on older Redis |
| Target, preview and live preflight | `EXISTS`, `SCAN`, `GET`, `INFO`, and on clusters `CLUSTER SLOTS` and `CLUSTER MYID` with direct access to every primary |
| Target, additional preview commands | `ZSCORE`, `SCARD` |
| Target, verification | `DUMP`, `PTTL`, `ZSCORE`, `SISMEMBER` |
| Source, comparing differing DUMP encodings | `TYPE` to identify the source data type |
| Both endpoints, comparing differing DUMP encodings | `GET`, `HGETALL`, `LRANGE`, `SMEMBERS` or `ZRANGE` depending on the data type |
| Both endpoints, separate connections | `INFO server` to compare server identities |
| Target, layout registry | `SMEMBERS` to inspect layouts, plus `EVAL` with `SISMEMBER`, `SCARD` and `SADD` for registration on a live start |
| Target, real copy and coordination | `EXISTS`, `GET`, `SET`, `DEL`, `PEXPIRE`, `PERSIST`, `EVAL`, `SADD`, `SMEMBERS`, `RESTORE`, `TIME` for expiring keys, `ZADD`, `ZREM` |

Allow the applicable keys, including the registry, [migration state](#overview) and per-slot permits.
Check the source's expiration permissions separately. The preview uses `PTTL` for counts and skips the
deadline lookup. A permission error during the copy fails migration.
Real startup also needs the normal storage permissions, including [version detection](README.md#redis-version-compatibility).

## See Also

- [docs/ClusterPartitionMigrationTask.MD](docs/ClusterPartitionMigrationTask.MD) - key layout, batching, completion flag, control-flow diagrams
- [docs/MigrateTool.md](docs/MigrateTool.md) - distributed lock coordination, 3-node example
- [Redis Cluster Support](README.md#redis-cluster-support)
- [ModuleConfiguration](README.md#configuration)
- [MigrateTool JavaDoc](./src/main/java/org/swisspush/reststorage/migration/MigrateTool.java)
