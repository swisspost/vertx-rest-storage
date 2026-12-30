# `ClusterPartitionMigrationTask`

This [task](../src/main/java/org/swisspush/reststorage/migration/tasks/ClusterPartitionMigrationTask.java)
copies REST Storage data from the plain layout (`storageType: "redis"`) to the hash-tagged layout
(`storageType: "rediscluster"`). It leaves the original keys in place. It does not provision Redis,
move slots or copy unrelated data from the database.

## Production migration examples

Choose the example that matches your deployment, then follow the [cutover steps](#preview-and-cut-over).
Both JSON examples run a **preview only**. For the live copy, replace the dry-run flag only
after all old writers have stopped. See the [startup settings](../MIGRATION.md#choosing-startup-settings).

| Current deployment | Destination | Example |
|---|---|---|
| Plain keys on one cluster-enabled primary that owns all slots | Same Redis node, new key prefixes | [A. In-place migration](#a-in-place-migration-on-a-single-cluster-node) |
| Plain keys on standalone Redis | Separate Redis Cluster with three primaries | [B. Separate cluster](#b-standalone-redis-to-a-multi-node-cluster) |

### Before you start

- **Schedule a full application stop for the first live copy.** The migration lock coordinates new
  instances only. Older versions can keep writing during a rolling update. Follow the
  [full restart procedure](../MIGRATION.md#full-restart-required-for-the-first-copy).
- Save the original application configuration and take a recoverable backup. Rehearse the migration
  and rollback on a restored copy. Confirm the deployed build recognizes `clusterMigrationDryRun`.
  An older build that ignores this flag can start a real copy.
- Start with an empty target namespace. These examples use the [default prefixes](#key-layout).
  Keep all six target prefixes disjoint and free of `{` so the path supplies the first hash tag.
  Check [legacy URL prefixes](../MIGRATION.md#overview) such as `/api/` before changing any settings.
  On the same Redis, choose target names outside the original path prefixes. A destination
  starting with a nonempty source path prefix could overwrite an original with a missing separator.
  Also exclude `}` from the destination `lockPrefix` to keep the registry and its write permit in one slot.
  On a shared server, keep the target prefixes disjoint from the source as well.
  Set the original prefixes in `clusterMigrationSource`. Check that the
  target can restore source `DUMP` values and has room for the copy without evicting data.
  In example A both layouts share the same memory.
- Check `INFO memory` and `INFO stats` on every destination primary. Require `maxmemory_policy:noeviction`.
  Both examples assume a positive Redis `maxmemory`. If any primary has no limit, set
  [`clusterMigrationMemoryBudgetBytes`](../MIGRATION.md#migration-memory-requirements) at the top level
  for both preview and copy. Make sure all primary addresses advertised by Redis are reachable.
- Replace the example hosts and ports. Apply your deployment's TLS and authentication settings to the
  application and CLI. The source inherits target connection settings unless overridden. Check
  [Redis permissions](../MIGRATION.md#security), including the source permissions for expiring keys.
  Startup logs mask `redisPassword` and `redisAuth` on both connections.
- Leave `resourceCleanupIntervalSec` unset and pause external calls to `/_cleanup` during cutover.
  Resume cleanup after verifying the destination.

### A. In-place migration on a single cluster node

The existing application uses `storageType: "redis"` and `redisClientType: "STANDALONE"` to connect
directly to `redis-one.example`. Redis Cluster is already enabled. Confirm that this primary owns
**all slots from 0 through 16383** and keep slot ownership unchanged through the rollback window.

```bash
source_host=redis-one.example
target_host=redis-one.example
redis-cli -h "$target_host" -p 6379 CLUSTER INFO
redis-cli -h "$target_host" -p 6379 CLUSTER NODES
```

Check [CLUSTER INFO](https://redis.io/docs/latest/commands/cluster-info/) for `cluster_state:ok`,
`cluster_slots_ok:16384` and `cluster_size:1`. In [CLUSTER NODES](https://redis.io/docs/latest/commands/cluster-nodes/),
verify that the connected primary owns `0-16383`. If Redis has cluster mode disabled, see
[switching layouts on standalone Redis](../MIGRATION.md#switching-the-key-layout-of-a-single-redis).

Use the same address twice. The source uses a direct `STANDALONE` client to scan plain keys.
The target uses a `CLUSTER` client to write the new keys. **Stop if the source spans multiple
primaries.** A direct `SCAN` only sees one node. The task rejects a `CLUSTER` source client and
checks `INFO cluster` on direct connections. When clustering is enabled, `CLUSTER MYID` must match
the primary ID for every slot in `CLUSTER SLOTS`. An incomplete map or denied lookup blocks migration.

```json
{
  "storageType": "rediscluster",
  "redisClientType": "CLUSTER",
  "redisHosts": ["redis-one.example"],
  "redisPorts": [6379],
  "clusterMigrationDryRun": true,
  "clusterMigrationSource": {
    "redisClientType": "STANDALONE",
    "redisHost": "redis-one.example",
    "redisPort": 6379
  }
}
```

### B. Standalone Redis to a multi-node cluster

The source is `redis-old.example:6379`. The destination is an existing cluster with three primaries.
Check that all 16,384 slots are healthy, `cluster_size:3` matches the planned topology and the
application can reach the addresses advertised by the cluster.

```bash
source_host=redis-old.example
target_host=redis-a.example
redis-cli -h "$source_host" -p 6379 PING
redis-cli -h "$target_host" -p 6379 CLUSTER INFO
redis-cli -h "$target_host" -p 6379 CLUSTER NODES
```

List the target seed hosts and matching ports at the top level. Only the old server belongs in
`clusterMigrationSource`. The cluster client routes each tagged key to its primary. Run one
migration for the whole destination cluster. For a separate **single-node** cluster destination,
use the one-host target from example A and keep the standalone source from this example.

```json
{
  "storageType": "rediscluster",
  "redisClientType": "CLUSTER",
  "redisHosts": ["redis-a.example", "redis-b.example", "redis-c.example"],
  "redisPorts": [6379, 6379, 6379],
  "clusterMigrationDryRun": true,
  "clusterMigrationSource": {
    "redisClientType": "STANDALONE",
    "redisHost": "redis-old.example",
    "redisPort": 6379
  }
}
```

### Preview and cut over

1. **Preview on one application instance.** Deploy the selected JSON as the `RestStorageMod`
   configuration with INFO logging enabled. The preview runs without a lock and serves no traffic.
   Keep real migration instances stopped. Check the [report](../MIGRATION.md#preview-a-migration)
   for `alreadyDone: false`, `pending: false`, `wouldReplace: 0`, `wouldRemoveExpirations: 0` and the expected
   `keysByType` and `partitions`. Investigate skipped expirations and unexpected vanished keys.
   Require `memory.safeToMigrate: true` and inspect `memory.primaries` for the projected
   peak and fallback reserve. Investigate unexpected counts or any `memory.reasons` before proceeding.
   Even an empty real copy sets the completion flag. The preview's `elapsedMs` excludes writes.
   Use a rehearsal of the real copy to size the maintenance window.
2. **Freeze writes.** Stop the preview, block incoming writes and pause all other writers.
   Record sample document bodies and ETags from several partitions. Stop the old application
   instances but keep Redis running. Check that the Redis clocks are synchronized for
   [expiring keys](#key-layout). If the data changed, repeat the preview and stop it again.
3. **Run the copy.** Verify that every old instance, cleanup job and other writer has stopped.
   Replace `"clusterMigrationDryRun": true` with `"clusterMigrationSourceStopped": true` at the top level.
   This setting confirms the stop. Redis cannot detect old application instances automatically.
   Keep traffic blocked and use the same source and target configuration on every starting instance.
   One owner copies the data. Other instances wait before registering HTTP or event-bus handlers.
   Allow time for preflight on each starting instance, including a scan of each target primary
   for older completion records. The owner scans the target again under the lock. Its
   `Cluster partition migration finished` log reports the copy count, vanished keys and `elapsedMs`.
   That timer excludes the work before lock acquisition.
4. **Verify before reopening writes.** Run the checks below. On success, remove
   `clusterMigrationSource`, `clusterMigrationSourceStopped` and `clusterMigrationDryRun` from all instances.
   Keep the target configuration, layout registry and completion flag. Rolling restarts can now resume.
   Repeat the reads before routing traffic.

### Verify and roll back

Use the shell variables from the chosen example. Replace `/project/a` with a known, unexpired
document. The checks below use the default prefixes and port.

```bash
redis-cli -c -h "$target_host" -p 6379 GET 'rest-storage:migration:{rest-storage:cluster:resources}:tasks:cluster-partition-migration:done'
redis-cli -c -h "$target_host" -p 6379 SISMEMBER 'rest-storage:cluster:locks-partitions' project
redis-cli -h "$source_host" -p 6379 HGET 'rest-storage:resources:project:a' etag
redis-cli -c -h "$target_host" -p 6379 HGET 'rest-storage:cluster:resources:{project}:a' etag
curl -fsSi http://localhost:8989/project/a
```

Expect a JSON record with the six configured prefixes from `GET`, `1` from `SISMEMBER`, matching nonempty
ETags and the original HTTP body.
Repeat for several partitions, including compressed or binary documents if present. For a document
with a known expiry and active lock, compare the index scores, lock owner, mode and remaining lifetime.

```bash
redis-cli -h "$source_host" -p 6379 ZSCORE 'rest-storage:expirable' 'rest-storage:resources:project:a'
redis-cli -c -h "$target_host" -p 6379 ZSCORE 'rest-storage:cluster:expirable:{project}' 'rest-storage:cluster:resources:{project}:a'
redis-cli -h "$source_host" -p 6379 HMGET 'rest-storage:locks:project:a' owner mode
redis-cli -c -h "$target_host" -p 6379 HMGET 'rest-storage:cluster:locks:{project}:a' owner mode
redis-cli -h "$source_host" -p 6379 PTTL 'rest-storage:locks:project:a'
redis-cli -c -h "$target_host" -p 6379 PTTL 'rest-storage:cluster:locks:{project}:a'
```

Expect equal scores and matching owner and mode. Compare positive TTLs in milliseconds, allowing for
time between commands. A missing lock can be expected if it expired during the copy. Investigate
large differences while both locks are live. The task checks whether a key expires and verifies
the document's expiry score, but does not compare the lock deadlines for exact equality.

Restart root listing at offset zero after switching layouts. [Page membership can change](../README.md#get).
To check the migrated paths in a collection below the root, follow the
[`listOnly` pagination instructions](../README.md#list-only) until `nextCursor` is zero.

If the copy fails, keep traffic blocked. You can [retry on an unchanged source](../MIGRATION.md#migration-fails-and-stays-failed-on-every-restart)
or restart the original service. Leave the partial target data, journal and failure marker in place
when restarting normal storage. Once writes resume on the original service, use a fresh target namespace
for the next migration.

For rollback, stop cluster writers. Reconcile any changes made after cutover because cluster writes
and deletes never propagate back and Redis still expires keys. Restore the saved `redis` configuration
on all instances. In example A reconnect directly to the same primary. In example B reconnect to
`redis-old.example`. Verify the original reads before reopening traffic. In example A check
remaining memory and [root listing with custom prefixes](../MIGRATION.md#rollback).
Keep the original data and backup throughout the [rollback window](../MIGRATION.md#rollback).

## Key layout

The examples below use the [default prefixes](../MIGRATION.md#overview). For a document at
`/project/a`, its parent collection is `/project`. When the source has custom prefixes, specify
them in `clusterMigrationSource`.

| Key | Source | Target |
|---|---|---|
| resource | `rest-storage:resources:project:a` | `rest-storage:cluster:resources:{project}:a` |
| parent collection | `rest-storage:collections:project` | `rest-storage:cluster:collections:{project}` |
| lock | `rest-storage:locks:project:a` | `rest-storage:cluster:locks:{project}:a` |
| delta resource | `delta:resources:project:a` | `delta:cluster:resources:{project}:a` |
| delta ETag | `delta:etags:project:a` | `delta:cluster:etags:{project}:a` |
| expirable | one global ZSET `rest-storage:expirable` | one ZSET per partition `rest-storage:cluster:expirable:{project}`, members rewritten |
| root collection | ZSET `rest-storage:collections` | Its members seed the partition registry. The root ZSET stays on the source. |
| partition registry | &mdash; | SET `rest-storage:cluster:locks-partitions` |

The source stays readable in plain mode. The task transports binary `DUMP` payloads as hex through
the string-based Redis API and restores the bytes with `RESTORE ... REPLACE`. The target must support
the source DUMP format.

`PTTL` identifies expiring keys. During a real copy, Redis 7+ supplies the absolute expiration time
through [`PEXPIRETIME`](https://redis.io/docs/latest/commands/pexpiretime/). On older sources a
read-only Lua script reads `PTTL` and [`TIME`](https://redis.io/docs/latest/commands/time/) together.
The destination script subtracts its own server time immediately before restoring. Keep both Redis
clocks synchronized. A missing key or one that expires in transit counts as `vanished`. Only persistent
keys use a zero restore TTL. The expiry index retains its original sorted-set scores. When a resource
has no source expiry, the restore script removes that resource's entry from the destination expiry
index in the same slot. Verification checks for unexpected entries in this index before completion.
Cleanup preserves the writer's independent lock until its own expiry. If a document's hash is gone,
cleanup removes the stale expiry entry even when a collection now occupies that path. Its children survive.
Recursive deletion visits live children. Partition tags stay registered after deletion so cleanup
can find expired children and a concurrent PUT cannot lose its registration. Root operations and
cleanup check every registered tag, including those for currently empty partitions.

`PartitionContext.forPath` takes plain encoded paths. It escapes literal braces and the escape marker before
wrapping the first segment. For example, `/team/item` and `/{team}/item` map to different keys and expiry
sets. `tagOfKey` reads stored cluster tags. A document at the bare source resources prefix
represents `/` and stops migration because cluster storage uses the root for listing partitions.
Dry run and migration preflight also reject encoded paths starting with `::` in any scanned key family
or expiry entry. An empty first segment would leave an ancestor outside the partition's Redis slot.
Removing it automatically could overwrite a separate document at the single-slash path.

## Dry run

With `clusterMigrationDryRun: true`, `RestStorageMod` calls `ClusterPartitionMigrationTask.dryRun()`
directly. It bypasses `MigrateTool` because acquiring the migration lock would change the target.
The deployment completes after the preview and does not create storage or start request handlers.

Java callers can use `task.dryRun()` to obtain a `Future<JsonObject>` with the
[preview counts](../MIGRATION.md#preview-a-migration). The preview and copy share the source scan,
TTL and binary payload reads, partition mapping, and expiry processing. The preview checks for
existing destination keys with `EXISTS`, reads expiry indexes with `ZSCORE` and checks the registry
and pending journal with `SCARD`. An existing lock blocks a preview, including a `:FAILED` marker.
Both paths use [MigrationMemoryGuard](../src/main/java/org/swisspush/reststorage/migration/tasks/MigrationMemoryGuard.java).
A completed preview with `memory.safeToMigrate: false` reports the reasons and leaves storage disabled.
The real copy checks every primary again, even after a successful preview. Only the real copy creates
a `MigrationWriteGuard`.

Both the preview report and the real copy log include `elapsedMs`. Each invocation measures its
own duration with `System.nanoTime()`, including asynchronous Redis operations. The copy timer
starts inside `run(lease)`, after the preflight scan and lock acquisition, and ends after the guarded commit.

## Completion flag

Every target `resourcesPrefix` identifies a separate lock, pending set and completion flag. These
three keys share a Redis hash tag. See the [default names](../MIGRATION.md#overview).

The owner publishes `:done` after revoking its write permits and verifying the result, even for an empty
source. The JSON value records all six target prefixes. Every cluster startup checks the record, including
when the source has been removed. See [upgrading a completed migration](../MIGRATION.md#upgrading-a-completed-migration)
for mismatched prefixes and older timestamp-only markers.
A subsequent run checks for this flag before connecting to the source. Correcting the source alone
cannot replay a completed migration. A skipped preview reports `alreadyDone: true`, `keys: 0`
and the `elapsedMs` spent checking the target.
After a lock disappears, configured waiters check `isDone()` before allowing startup.
Instances without a source read the lock, flag and pending journal together.

## Startup and recovery

Only `storageType: "rediscluster"` enters this flow. Other storage modes ignore the preview flag.

```mermaid
flowchart TD
    A["RestStorageMod in cluster mode"] --> P{"Dry run?"}
    P -- yes --> S{"Plain-layout source configured?"}
    S -- no --> F["Fail startup"]
    S -- yes --> V["Call task.dryRun() without acquiring a lock"]
    V -- success --> Q["Log report and finish with storage disabled"]
    V -- error --> F
    P -- no --> B{"Source configured?"}
    B -- yes --> C{"Read-only preflight"}
    C -- "Error or missing confirmation" --> F
    C -- "Existing lock or matching completion" --> T["Wait for lock release and verify completion"]
    C -- "New copy or retry approved" --> D["Try to acquire the lock and run the copy"]
    D -- "Peer acquired lock" --> T
    T -- success --> L
    T -- failure --> F
    D -- completed --> L{"Layout registration succeeds?"}
    L -- yes --> R["Start storage, event bus and optional HTTP"]
    L -- no --> F
    D -- failed --> F
    B -- no --> E{"Migration state on the target"}
    E -- "Done with matching layout" --> L
    E -- "Layout mismatch" --> F
    E -- running --> W["Wait for completion"]
    W -- done --> L
    W -- failed or interrupted --> F
    E -- failed or interrupted --> F
    E -- empty --> G{"Prefixes disjoint from plain defaults?"}
    G -- no --> F
    G -- yes --> SC["Inspect layouts and scan all primaries"]
    SC --> H{"Migration state still empty?"}
    H -- yes --> I{"Inspection passed?"}
    I -- yes --> L
    I -- no --> F
    H -- no --> E
```

With no source or migration state, [startup](../MIGRATION.md#startup-behavior) checks for overlaps with
the plain default prefixes. It scans each primary for all plain key families, including standalone
locks and delta history. Keys in custom namespaces normally need a valid tag in the partition registry.
Older builds could remove a tag while a nested lock was still active. Startup accepts that lock when the
layout registration matches and the tagged lock has an owner, a valid mode and an expiry.
The scan also checks older completion records under other resource prefixes for conflicting layouts.
The final state check runs even if scanning found data, so a concurrent copy can finish normally.

The task rejects [overlapping target prefixes](../MIGRATION.md#startup-fails-because-key-prefixes-overlap)
before preview or copy. A provider shared by both layouts also requires disjoint source and target key
spaces. For separate connections, preflight compares the Redis server IDs before locking. The task checks
again before copying, including when invoked directly. Missing IDs or overlapping prefixes on the same
Redis prevent the copy. Preview, live preflight and the owner under lease each scan every target primary
for completion records that predate the shared registry. This prevents a different `resourcesPrefix`
from hiding shared lock or index keys. A completed migration skips the source entirely.

The target stores an append-only set at `rest-storage:migration:layouts`. Each record identifies a
cluster layout by its six prefixes and partition registry, including when no migration was needed.
An in-place copy reserves the original prefixes for fallback. The owner registers its layout under
the write permit before the first data write. A new cluster started without a source registers its
layout before it serves traffic, preventing a later copy from overwriting those writes.

## Protecting writes during takeover

The global lock usually lives in another slot from the data. [MigrationWriteGuard](../src/main/java/org/swisspush/reststorage/migration/tasks/MigrationWriteGuard.java)
uses two atomic checks to protect writes across these slots.

1. The new owner checks its token, creates the pending set and obtains the previous run's permit names.
   It deletes those permits before the first write. A source-less restart will see the pending set even
   if a crashed owner's lock has expired.
2. Each run creates one unique permit per destination hash tag, including the untagged registry's slot.
   The initial key expires in 60 seconds if never used. Opening it once before authorization prevents
   a delayed initialization from reactivating an authorized write.
3. Before each write, a script on the lock's slot checks the owner token and records the permit in the
   pending set. The destination script verifies the permit on the same slot as the key and makes it
   persistent before executing `RESTORE` with an optional `ZREM`, `ZADD` or `SADD`. Revocation blocks
   commands delayed across a takeover, including removal of a new owner's expiry.
4. After the final batch, the owner revokes its permits and scans the frozen source again. It checks
   target values, persistent versus expiring keys, rewritten expiry scores and partition membership.
   If the binary encodings differ, it compares the logical Redis values for strings, lists, sets, hashes
   and sorted sets. The owner samples all primaries once more before committing.
5. A single script verifies the lock, writes the completion record and removes the pending set.
   A failed copy leaves its journal for recovery.

## Page-by-page scanning and batching

The task escapes glob characters in each configured prefix before appending `:*` to the scan pattern.
`SCAN` and `ZSCAN` request 1,000 entries per page. Redis treats the count as a hint. Each batch waits for all
of its operations, including failures, before processing more entries. At most 50 keys are copied concurrently.
The registry is written in groups of up to 1,000 tags. The
[batch byte limit](../MIGRATION.md#migration-memory-requirements) also applies. The task measures source
keys before fetching payloads and checks serialized bytes during transfer. The in-memory tag and permit
lists grow with the number of partitions. The full root collection is read with `ZRANGE`. A new owner reads the previous
journal with `SMEMBERS` before the paged scan begins.

## Coordination with `MigrateTool`

This sequence shows a new live copy or retry with a configured source and confirmed full stop.
An existing lock or matching completion sends the instance directly to the waiter checks.

```mermaid
sequenceDiagram
    participant App as RestStorageMod (any instance)
    participant MT as MigrateTool
    participant Target as Target Redis (Cluster)
    participant Task as ClusterPartitionMigrationTask
    participant Source as Source Redis

    App->>MT: start()
    MT->>Task: Read-only preflight
    Task->>Target: Check lock and completion record
    Task->>Source: Verify source topology and server identity
    Task->>Target: Check layouts, scan all primaries for older records and check policies
    Task->>Source: Estimate allocations from source keys and indexes
    Task->>Target: Check capacity, lock and completion again
    MT->>Target: SET rest-storage:migration:{ns}:lock token NX PX 10000 if work is needed
    alt lock acquired
        MT->>Task: run(lease)
        Task->>Target: GET DONE_KEY and compare prefixes
        alt already done
            Task-->>MT: true (skipped)
        else not done
            Task->>Source: Recheck source topology
            Task->>Target: Recheck all layouts, older completions and capacity
            Task->>Target: Check token, open journal, revoke old permits and register layout
            Task->>Source: SCAN/ZSCAN + PTTL/DUMP (paged)
            Task->>Source: Read absolute deadlines for expiring keys
            Task->>Target: Authorize each write and verify its destination permit
            Task->>Target: Revoke permits
            Task->>Source: Re-scan source and recheck slot coverage
            Task->>Target: Verify data, recheck capacity and commit under the lock
            Task-->>MT: true
        end
        alt task succeeded
            MT->>Target: EVAL release script (DEL only if lock still holds our token)
            MT-->>App: complete
        else task failed
            MT->>Target: EVAL mark-failed script (SET lock token+":FAILED", no TTL, only if still ours)
            MT-->>App: fail
        end
    else lock held elsewhere
        MT->>Target: GET migration lock, repeat every 2s while held
        alt lock gone
            Target-->>MT: nil
            MT->>Target: Verify completion flag
            MT-->>App: Complete only when the layout matches
        else lock marked failed
            Target-->>MT: "<token>:FAILED"
            MT-->>App: fail (does not proceed as if migration succeeded)
        end
    end
```

After `MigrateTool` succeeds, `RestStorageMod` checks the migration state and registers the layout
before creating storage. The owner refreshes its 10-second lock every two seconds. Configured waiters verify the completion flag if
the lock disappears. A failed task normally leaves a permanent `:FAILED` lock. See the
[recovery steps](../MIGRATION.md#migration-fails-and-stays-failed-on-every-restart).

## Tests

Select `migration` in [Java CI with Maven](../README.md#run-tests) to run **Cluster migration test**.
The step uses disposable Redis 7.2 containers. Docker is required in CI. Local runs skip these
tests when Docker is unavailable.

[`ClusterDataMigrationTest`](../src/test/java/org/swisspush/reststorage/migration/tasks/ClusterDataMigrationTest.java)
writes 30 documents across six partitions through the standalone HTTP API. Starting `RestStorageMod`
with `clusterMigrationSource` copies the data to three Redis Cluster primaries. The test checks
document bytes and ETags for JSON objects, arrays, Unicode text, compressed JSON and binary payloads.
It updates and deletes cluster documents, restarts the application and verifies that standalone
fallback still serves every original. Additional cases check collection and expiry scores, lock
ownership and TTLs, delta strings, lists and sets, cleanup budgets, partition failures, paginated
listings across primaries and isolation of unrelated keys. A failed registry write exercises rollback
after all data has been copied. The test compares every source key and checks normal reads, writes
and lock enforcement with the failure marker still present. The preview test checks that all three
primaries stay empty and then verifies the real copy. Other cases check that an unsafe non-seed
primary or a direct connection to a sharded source stops the migration before any writes. A permanent
document must remain readable after replacing an expired destination document and running cleanup.
The tests also check older completion records on a non-seed primary, restart with a surviving child
lock after recursive deletion, and cleanup of expired children after a restart.

[`ClusterMigrationRecoveryTest`](../src/test/java/org/swisspush/reststorage/migration/tasks/ClusterMigrationRecoveryTest.java)
places the document, partition registry and migration lock on three different primaries. It delays
authorized writes until a replacement owner completes the migration and checks that the old owner
cannot overwrite a document, restore an old expiry or change the registry. It also promotes a
synchronized replica during a copy and verifies that the changed slot map prevents completion.
The restart tests enable append-only persistence with `appendfsync always`, stop Redis processes
abruptly and verify recovery of both an interrupted journal and a completed copy. These tests
do not cover promotion of a replica that has lost acknowledged writes.

[`ClusterPartitionMigrationTaskTest`](../src/test/java/org/swisspush/reststorage/migration/tasks/ClusterPartitionMigrationTaskTest.java)
starts a standalone Redis (source) and a single-node Redis **Cluster** (target) with Testcontainers, so the target
side rejects cross-slot commands exactly like a real cluster. It covers every key space, binary payloads, TTLs,
re-runs, losing the lock mid-copy, independent target namespaces, same-Redis mode (including the prefix overlap
check), the startup guard, `RestStorageMod` deployment and an end-to-end
`RedisStorage` -> copy -> `RedisClusterStorage` round trip. It delays source reads and destination writes
to check that locks retain their remaining lifetime and expired locks stay absent. It also checks that
cleanup preserves a brace-wrapped source key after an in-place copy. It forces an in-place expiry
index failure, verifies that a second cluster instance refuses startup and restarts normal storage
on the same node and HTTP port, both on standalone Redis and on one cluster primary. Other cases
cover invalid source configuration, invalid target hash tags and retry after a denied expiry read.
Preview tests restrict commands to reads, inspect lock and journal handling, check that handlers stay
disabled and verify that plain Redis still serves requests with the flag enabled.
The suite also checks low-memory fallback writes, changes in capacity, policy and eviction counters,
missing permissions, oversized keys, altered target data, startup with changed prefixes and conflicting
writes after cleanup in both layouts. Losing visibility of the source slot map before completion must
leave the original document intact and prevent publication of the completion record. Other tests
exercise the full-stop requirement, including an old writer that keeps serving, and detect conflicting
completion records added between preflight and lock acquisition.

## See also

- [MIGRATION.md](../MIGRATION.md) - operational guide (prerequisites, configuration, troubleshooting, rollback)
- [`ClusterPartitionMigrationTask.java`](../src/main/java/org/swisspush/reststorage/migration/tasks/ClusterPartitionMigrationTask.java)
- [`MigrateTool.java`](../src/main/java/org/swisspush/reststorage/migration/MigrateTool.java)
