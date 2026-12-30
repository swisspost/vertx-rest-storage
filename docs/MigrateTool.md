# MigrateTool

[`MigrateTool`](../src/main/java/org/swisspush/reststorage/migration/MigrateTool.java) coordinates
[`Task`](../src/main/java/org/swisspush/reststorage/migration/tasks/Task.java) implementations across
instances sharing a Redis lock key. The owner runs registered tasks sequentially. Other instances
wait and check each task's completion flag. Every instance must register the same tasks in the same order.

`RestStorageMod` uses this tool for a real copy with `clusterMigrationSource`. The partition task
requires [a full stop of the old writers](../MIGRATION.md#full-restart-required-for-the-first-copy)
and `clusterMigrationSourceStopped: true` before acquiring a lock for a new copy or retry. A
[dry run](ClusterPartitionMigrationTask.MD#dry-run) bypasses it to avoid acquiring a lock.
[Nodes without a source](ClusterPartitionMigrationTask.MD#startup-and-recovery) check the lock,
completion record and pending journal together. During a running copy they check again every
500 ms. Only configured waiters use the two-second polling loop below.

## Key layout

The generic default lock key is `rest-storage:migration:lock`. For a cluster copy, `RestStorageMod` uses
`ClusterPartitionMigrationTask.lockKey(config)` to select a lock per target `resourcesPrefix`.
The [lock, pending journal and completion flag](../MIGRATION.md#overview) share the same Redis hash tag.

| Lock state | Value | Lifetime |
|---|---|---|
| Running | `instanceId:UUID`, unique to this acquisition | 10 seconds, renewed every 2 seconds |
| Failure recorded | The same token followed by `:FAILED` | Persistent until [operator recovery](../MIGRATION.md#migration-fails-and-stays-failed-on-every-restart) |
| Absent | No value | Check each task's [completion flag](ClusterPartitionMigrationTask.MD#completion-flag) |

## Lock safety

The owner uses Lua scripts for refresh, release and failure reporting. Each script checks the stored
token before modifying the key. A stalled owner that resumes after takeover cannot renew or remove
the new owner's lock.

Every task receives a `MigrationLease`. Its `isHeld()` becomes permanently false when the owner detects
lock loss or comes within one refresh interval of the last confirmed deadline. The deadline is
measured from when the acquire or refresh command was sent. A task must stop writing if the lease
has lapsed. [Per-slot permits](ClusterPartitionMigrationTask.MD#protecting-writes-during-takeover)
protect cluster writes already queued when another owner takes over.

## `start()` control flow

```mermaid
flowchart TD
    A["start()"] --> B{"Tasks registered?"}
    B -- no --> I["Complete startup"]
    B -- yes --> P{"Read-only preflight on all tasks"}
    P -- error --> J
    P -- "Wait or verify only" --> K
    P -- "Work needed" --> C["SET lock token NX PX 10000"]
    C -- error --> J["Fail startup"]
    C -- acquired --> E["Refresh every 2 seconds and run tasks in order"]
    E -- ownership lost --> J
    E -- task failed --> G2["Mark FAILED if token still matches"]
    G2 --> J
    E -- success --> G1["Release if token still matches"]
    G1 --> I
    C -- already held --> K["GET lock"]
    K -- running --> L["Wait 2 seconds"]
    L --> K
    K -- failed or Redis error --> J
    K -- absent --> M{"Does every task report isDone()?"}
    M -- yes --> I
    M -- no or error --> J
```

`start()` calls each task's `preflight()` in order. If all return `false`, it checks for an owner
and verifies completion without issuing `SET`. If any task requests the lock, the winner runs
**all** tasks in order. Each task must recognize a prior completion when it runs.

For a new cluster copy, preflight requires the full-stop confirmation, checks the source topology,
inspects [existing layouts and older completion records](../MIGRATION.md#startup-behavior) across
the target primaries and checks [per-primary capacity](../MIGRATION.md#migration-memory-requirements).
A completed namespace or an existing owner goes directly to the lock and completion checks.
After the tool succeeds, `RestStorageMod` verifies or registers the layout before opening the service.

## Multi-node example (3 nodes)

Three application instances start with the same source and target namespace after the old writers
have stopped. Each registers a `ClusterPartitionMigrationTask` and calls `start()` during boot.
In this example all three finish preflight before the first instance acquires the lock. A later
instance that sees an owner during preflight goes straight to polling.

```mermaid
sequenceDiagram
    participant N1 as node-1 (MigrateTool)
    participant N2 as node-2 (MigrateTool)
    participant N3 as node-3 (MigrateTool)
    participant R as Redis

    par node-1 starts
        N1->>R: SET migration:lock "node-1:token-a" NX PX 10000
    and node-2 starts
        N2->>R: SET migration:lock "node-2:token-b" NX PX 10000
    and node-3 starts
        N3->>R: SET migration:lock "node-3:token-c" NX PX 10000
    end

    R-->>N1: OK (lock acquired)
    R-->>N2: nil (lock already held)
    R-->>N3: nil (lock already held)

    Note over N1: node-1 owns the lock (holds token-a),<br/>runs tasks sequentially

    loop every 2s while task(s) run
        N1->>R: EVAL refresh script<br/>(PEXPIRE only if GET lock == "node-1:token-a")
    end

    par node-2 waits
        loop every 2s
            N2->>R: GET migration:lock
            R-->>N2: "node-1:token-a" (still running)
        end
    and node-3 waits
        loop every 2s
            N3->>R: GET migration:lock
            R-->>N3: "node-1:token-a" (still running)
        end
    end

    alt task(s) succeed
        N1->>R: Commit completion flag under the lock
        N1->>R: EVAL release script<br/>(DEL only if GET lock == "node-1:token-a")
        N1-->>N1: complete future

        N2->>R: GET migration:lock
        R-->>N2: nil (gone)
        N2->>R: Check completion flag via isDone()
        R-->>N2: present
        N2-->>N2: complete future

        N3->>R: GET migration:lock
        R-->>N3: nil (gone)
        N3->>R: Check completion flag via isDone()
        R-->>N3: present
        N3-->>N3: complete future
    else owner crashes before committing
        Note over R: The lease expires
        N2->>R: GET migration:lock
        R-->>N2: nil (gone)
        N2->>R: Check completion flag via isDone()
        R-->>N2: absent
        N2-->>N2: fail startup
        Note over N3: Same check and failure as node-2
    else a task fails
        Note over N1: task(s) failed - lock is NOT released
        N1->>R: EVAL mark-failed script<br/>(SET lock "node-1:token-a:FAILED" only if GET lock == "node-1:token-a")
        N1-->>N1: fail future

        N2->>R: GET migration:lock
        R-->>N2: "node-1:token-a:FAILED"
        N2-->>N2: fail future (does not proceed as if migration succeeded)

        N3->>R: GET migration:lock
        R-->>N3: "node-1:token-a:FAILED"
        N3-->>N3: fail future
        Note over R: Failure marker persists until verified recovery
    end
```

The first successful `SET ... NX` determines the owner. The diagram abbreviates the per-namespace
key as `migration:lock`. If the owner crashes before releasing it, the lock expires within 10 seconds
of the last successful renewal. The same missing-lock check applies to both expiry and normal release.

## Failure handling

- A failure to acquire the lock because Redis is unreachable fails startup before any tasks run.
- A task returning `false` or failing stops the chain. The owner attempts to record a permanent
  `:FAILED` marker while it owns the lock. If recording fails, inspect Redis and the owner's logs.
  A preflight error, lost lease or crash can leave no marker.
- A waiting instance fails on a `:FAILED` marker, a Redis error or a missing completion flag
  after the lock disappears. An owner that detects lost ownership fails locally and leaves the
  current lock untouched.
- A recorded failure blocks subsequent startups for this namespace. Follow the
  [recovery instructions](../MIGRATION.md#migration-fails-and-stays-failed-on-every-restart)
  before retrying. Keep the pending journal and permits intact.
- After an interrupted copy, a new configured owner can retry on the unchanged source with
  `clusterMigrationSourceStopped: true`. Keep writers stopped. If writes resumed, follow
  [rollback and fresh-copy guidance](../MIGRATION.md#rollback). The task must tolerate repeated
  execution. After a successful copy, the cluster task sees its
  [completion flag](ClusterPartitionMigrationTask.MD#completion-flag) and skips source access.

## See also

- [ClusterPartitionMigrationTask.MD](ClusterPartitionMigrationTask.MD) - the task that currently runs through `MigrateTool`
- [MIGRATION.md](../MIGRATION.md) - operational guide (prerequisites, quick start, troubleshooting, rollback)
- [`MigrateTool.java`](../src/main/java/org/swisspush/reststorage/migration/MigrateTool.java)
- [`MigrateToolTest.java`](../src/test/java/org/swisspush/reststorage/migration/MigrateToolTest.java)
