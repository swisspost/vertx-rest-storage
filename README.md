# vertx-rest-storage

[![Java CI with Maven](https://github.com/swisspost/vertx-rest-storage/actions/workflows/maven.yml/badge.svg)](https://github.com/swisspost/vertx-rest-storage/actions/workflows/maven.yml)
[![codecov](https://codecov.io/gh/swisspost/vertx-rest-storage/branch/master/graph/badge.svg?token=ufyTWmGbC6)](https://codecov.io/gh/swisspost/vertx-rest-storage)
[![GitHub contributors](https://img.shields.io/github/contributors/swisspost/vertx-rest-storage)](https://github.com/swisspost/vertx-rest-storage/graphs/contributors)

[![GitHub release](https://img.shields.io/github/v/release/swisspost/vertx-rest-storage)](https://github.com/swisspost/vertx-rest-storage/releases/latest)
[![Maven Central](https://img.shields.io/maven-central/v/org.swisspush/rest-storage.svg)](https://central.sonatype.com/artifact/org.swisspush/rest-storage)

Persistence for REST resources in the filesystem, Aws S3 storage or a redis database. 

Stores resources in a hierarchical way according to their URI. It actually implements a generic CRUD REST service.

It uses usual mime mapping to determine content type, so you can also use it as a web server. Without extension, JSON is assumed.

The following methods are supported on leaves (documents):
* GET: Returns the content of the resource.
* PUT: Stores the request body in the resource.
* DELETE: Deletes the resource.

The following methods are supported on intermediate nodes (collections):
* GET: Returns the list of collection members. Serves JSON and HTML representations.
* POST (StorageExpand): Returns the expanded content of the sub resources of the (collection) resource. The depth is limited to 1 level. See description below
* DELETE: Delete the collection and all its members.

Runs either as a module or can be integrated into an existing application by instantiating the RestStorageHandler class directly.

## Run it

With JDK 11 and Maven, run `mvn compile dependency:copy-dependencies "-DincludeScope=runtime"`
from the repository root. The build produces a library. The included example runners start an HTTP
server on port 8989. Use an isolated development environment, as authentication is disabled by default.

The filesystem runner serves the current directory. Start it in a new, empty directory under `target`.

```bash
mkdir -p target/demo
cd target/demo
java -cp "../classes:../dependency/*" org.swisspush.reststorage.FileSystemRestStorageRunner
```

In PowerShell, use the following commands after the Maven build.

```powershell
New-Item -ItemType Directory -Path target/demo -Force
Set-Location target/demo
java -cp "../classes;../dependency/*" org.swisspush.reststorage.FileSystemRestStorageRunner
```

Open [http://localhost:8989/](http://localhost:8989/) to list the root collection.
For standalone Redis, start a disposable Redis at `localhost:6379` and use
`org.swisspush.reststorage.RedisRestStorageRunner` as the main class. Both runners use fixed settings.
The Redis runner enables cleanup every 10 seconds. The module default is no periodic cleanup.
For custom JSON, Redis Cluster or migration, [deploy `RestStorageMod` with configuration](#configuration-util).

## Run tests

In **Actions → Java CI with Maven → Run workflow**, choose `migration` to run **Cluster migration test**
on its own. The default `both` runs normal mode, cluster mode and migration in separate steps.
Pushes and pull requests that trigger CI run all three. Combined coverage and releases require all three to pass.

For local runs, use `mvn test` for all suites, or `mvn test-compile` followed by one command below.
Normal and cluster mode need a disposable Redis on `localhost:6379`. **The tests run `FLUSHALL`.**

| Mode | Maven command | Coverage |
|------|---------------|----------|
| Normal | `mvn initialize surefire:test@default-test` | Unit tests, filesystem tests and the original Redis layout |
| Cluster | `mvn initialize surefire:test@cluster-tests` | Shared Redis tests with the cluster key layout, cluster storage and multi-node routing |
| Migration | `mvn initialize surefire:test@cluster-migration-tests` | [Standalone-to-cluster migration](docs/ClusterPartitionMigrationTask.MD#tests), generated data, restart and fallback |

The shared Redis tests use standalone Redis in both modes. The multi-node tests start Redis Cluster
with Testcontainers. Migration tests start their own source and target, so they only need Docker.
Container tests skip locally without Docker. CI passes `-Dreststorage.test.requireDocker=true`
to fail the affected step when Docker is unavailable.

## Redis version compatibility

Each Redis storage instance reads `INFO server` once for version detection and caches the result for its lifetime.
Requests and reconnects do not repeat that lookup. Migration and monitoring issue their own `INFO` commands.
The Redis user must have permission to run `INFO`.

LIST checks resource expiration in a single Redis round trip:

| Redis version | Expiry lookup |
|:--------------|:--------------|
| 6.2 or newer | Native `ZMSCORE` |
| Older than 6.2, including Redis 4 | Batched Lua `ZSCORE` lookup using `EVAL` |

LIST expiry lookups wait for the startup version check to finish.
If the check fails or returns a missing or invalid version, the failure is logged and LIST expiry lookups report an error.
The check is not retried; restart the storage instance after resolving the problem.

Other commands can reuse the cached version without querying Redis:

```java
storage.getRedisVersion().onSuccess(version -> {
    boolean supported = version.isAtLeast(6, 2, 0);
    // Select the appropriate command for this version.
});
```

`getRedisVersion()` returns the same cached `Future<RedisVersion>`, including a pending startup check or its failure.
The `RedisVersion` type and version lookup logic are in `org.swisspush.reststorage.util`.

## Features

### GET
GET on a document returns its contents.
> GET /storage/resources/resource_1

Invoking GET request on a collection returns a list of collection members.
> GET /storage/resources/

#### Parameters

| Parameter | Description                                                                                                     |
|:----------|:----------------------------------------------------------------------------------------------------------------|
| limit     | defines the amount of returned resources                                                                        |
| offset    | defines the amount of resources to skip. Can be used in combination with limit to provide paging functionality |

##### Examples
These examples use ten items (res1–res10) with the same expiry score under `/server/tests/offset/resources/`.

| Request                                                   | Returned items                                |
|:----------------------------------------------------------|:----------------------------------------------|
| **GET** /server/tests/offset/resources/?limit=10          | all                                           |
| **GET** /server/tests/offset/resources/?limit=99          | all                                           |
| **GET** /server/tests/offset/resources/?limit=5           | res1,res10,res2,res3,res4                     |
| **GET** /server/tests/offset/resources/?offset=2          | res2,res3,res4,res5,res6,res7,res8,res9       |
| **GET** /server/tests/offset/resources/?offset=11         | no items (empty array)                        |
| **GET** /server/tests/offset/resources/?offset=2&limit=-1 | res2,res3,res4,res5,res6,res7,res8,res9       |
| **GET** /server/tests/offset/resources/?offset=0&limit=3  | res1,res10,res2                               |
| **GET** /server/tests/offset/resources/?offset=1&limit=10 | res10,res2,res3,res4,res5,res6,res7,res8,res9 |

The response to `?limit=5` is shown below. For a Redis collection, the server selects the page
by expiry score, breaking ties by member name, then sorts the returned names. The cluster root
sorts the visible names before selecting the page. After migration, restart root pagination
at offset zero because items with different expiry times can move between pages.

```json
{
  "resources": [
    "res1",
    "res10",
    "res2",
    "res3",
    "res4"
  ]
}
```

### DELETE
DELETE on a document deletes the resource.
> DELETE /storage/resources/resource_1

DELETE on a collection recursively removes its live children. Check the [lock behavior](#lock-mechanism)
before deleting collections.
> DELETE /storage/resources/

#### DELETE parameters

| Parameter | Description                                                                                                                                       |
|:----------|:--------------------------------------------------------------------------------------------------------------------------------------------------|
| recursive | When configuration property _confirmCollectionDelete_ is set to _true_, the url parameter _recursive=true_ has to be added to delete collections. |

### StorageExpand

The StorageExpand feature expands the hierarchical resources and returns them as a single concatenated json resource.

Having the following resources in the storage:

```sh
key: data:test:collection:resource1     value: {"myProp1": "myVal1"}
key: data:test:collection:resource2     value: {"myProp2": "myVal2"}
key: data:test:collection:resource3     value: {"myProp3": "myVal3"}
```
would lead to this result

```json
{
    "collection" : {
        "resource1" : {
            "myProp1": "myVal1"
        },
        "resource2" : {
            "myProp2": "myVal2"
        },
        "resource3" : {
            "myProp3": "myVal3"
        }
    }
}
```
    
##### Usage

To expand a collection, send a POST request with `storageExpand=true` and the names of the
resources to include. The example above uses this request.

**POST /yourStorageURL/collection?storageExpand=true** with the body:
```json
{
    "subResources" : ["resource1", "resource2", "resource3"]
}
```
The amount of sub resources that can be provided is defined in the configuration by the property _maxStorageExpandSubresources_.

To override this for a single request, add the following request header with an appropriate value:
> x-max-expand-resources: 1500

#### List only

To list all document resource paths below a collection without loading the document bodies, add the **listOnly=true** URL parameter together with **storageExpand=true**:

**POST /yourStorageURL/collection?storageExpand=true&listOnly=true**

This returns a JSON response containing the matching document paths and a pagination cursor:

```json
{
  "paths": [
    "/yourStorageURL/collection/resource1",
    "/yourStorageURL/collection/subCollection/resource2"
  ],
  "nextCursor": 0
}
```

This can be used to discover deeply nested document resources before deciding which large resource bodies to load.

To return only matching paths, add the optional **filter** URL parameter. Paths containing the filter value are
returned. The filter is treated as a literal string and is limited to 256 characters:

**POST /yourStorageURL/collection?storageExpand=true&listOnly=true&filter=resource2**

The optional **limit** parameter defaults to 500. Use an integer from 1 to 500. Values outside
that range return HTTP 400. Redis applies the filter during the scan.

**POST /yourStorageURL/collection?storageExpand=true&listOnly=true&limit=50**

Each response is a single page of results. The **nextCursor** field is a non-negative integer indicating whether
more results are available: a value of `0` means there are no more results, while any other value is an opaque
numeric cursor that must be sent back as the optional **cursor** URL parameter to fetch the next page:

**POST /yourStorageURL/collection?storageExpand=true&listOnly=true&limit=50&cursor=17**

The **cursor** value returned by one call is only valid for subsequent calls against the same collection and the
same storage backend. A negative or non-numeric **cursor** results in a _400 Bad Request_ response.

For Redis storage, **limit** sets the `SCAN` batch size hint (`COUNT`). A page can be empty or
contain more paths than requested. Continue requesting pages until **nextCursor** is `0`.

Redis `SCAN` may return the same path more than once, within a page or across successive pages.
The server does not track previously returned paths, so this is not an exactly-once listing.
Clients must deduplicate paths across the entire iteration before scheduling work that should run once per document.
Paths added or removed during iteration may or may not be returned.

The module escapes glob characters in the configured resource prefix and filter, including `*`, `?` and brackets.
In cluster mode, list a collection below the root. Each page runs on the primary that owns the
collection's partition. Restart at cursor `0` after migration or if the partition moves during a scan.
For in-place migrations with custom prefixes, check [root listing during rollback](MIGRATION.md#rollback).

### Redis cleanup

Send `POST /_cleanup` to process expired documents, or set `resourceCleanupIntervalSec` to run
cleanup periodically. For example, `POST /_cleanup?cleanupResourcesAmount=1` overrides the
configured `resourceCleanupAmount` for one request. With four expired entries this returns

```json
{"cleanedResources":1,"expiredResourcesLeft":3}
```

Both layouts apply the limit across the entire run, including the last batch. Zero or a negative
limit removes nothing and still reports the remaining count. A stale index entry for a missing
document counts as processed. Cleanup leaves a collection that has reused that path intact.
Document expiry and lock expiry are independent. A live lock can still reject a PUT after cleanup.

In cluster mode each storage instance rotates the starting partition across cleanup runs.
With a limit of one, a continuously busy partition still gives other partitions a turn.
Count-only requests leave the starting position unchanged. A restart resets the rotation.

If Redis reports an error, cleanup returns HTTP 500. A foreign resource prefix or partition in
the expiry index stops that batch before deletion. Check the index and configured prefixes
before retrying. Earlier batches and other partitions may already have changed. After a Redis
script cache flush, the first cleanup can return HTTP 500 while the script reloads.

### Reject PUT requests on low memory (redis only)

Both Redis layouts can reject PUT requests based on memory usage sampled with `INFO memory`.

* `redis` compares `used_memory` with `total_system_memory`, falling back to `maxmemory`.
* `rediscluster` samples each primary and checks the primary that owns the document's slot.
  It uses a positive `maxmemory` first, falling back to `total_system_memory`. The application
  needs `INFO cluster`, `INFO memory` and, on a cluster, `CLUSTER SLOTS`, `CLUSTER MYID` and
  direct access to the advertised primaries.

PUT uses cached samples. The check allows writes when the destination reading is unavailable,
including before the first sample and if slot ownership changes during sampling.
The [migration memory checks](MIGRATION.md#migration-memory-requirements) run independently
of this setting and inspect each target primary.

#### Memory check configuration
To enable the feature, set the _rejectStorageWriteOnLowMemory_ property (ModuleConfiguration) to _true_. Additionally, the _freeMemoryCheckIntervalMs_ property can be
changed to modify the interval for current memory usage calculation.

#### Request importance
Use this header to set the importance level of a PUT request.
> x-importance-level: 75

In this example, memory usage above 75% causes HTTP 507 Insufficient Storage.
At exactly 75% this check accepts the request.

The higher the _x-importance-level_ value, the more important the request. When no _x-importance-level_ header is provided, the request is handled with the highest importance.

### Lock Mechanism
Set `x-lock` on a Redis PUT or DELETE to claim a lock. The lock protects direct writes to that
path until its deadline, including after a successful DELETE that claims a lock.

| Headers             | Type   | Default value | Description                                                                                                           |
|:--------------------|:-------|:--------------|:----------------------------------------------------------------------------------------------------------------------|
| x-lock              | String |               | The owner of the lock.                                                                                                |
| x-lock-mode         | silent | **silent**    | Any PUT or DELETE performed on this resource without the valid owner will have no effect and get *200 OK* back.       |
|                     | reject |               | Any PUT or DELETE performed on this resource without the valid owner will have no effect and get *409 Conflict* back. |
| x-lock-expire-after | long   | **300**       | Defines the lock lifetime. The default value is set to *300* seconds.                                                 |
| x-expire-after | long | | Document lifetime in seconds, set on PUT independently of the lock. |

**Recursive DELETE does not check the locks of individual children.** It removes locks on live
documents it deletes. A lock on an already deleted child can survive until its own deadline.
[Cleanup](#redis-cleanup) preserves independent locks in both Redis layouts.

### Store data compressed
In order to optimize the memory usage when using the redis storage, it's possible to store resources compressed using
the gzip compression algorithm.

To store a resource compressed, add the following header to the PUT request:
> x-stored-compressed: true

When making a GET request to a compressed resource, the resource will be uncompressed before returning. No additional header is required!

**Restrictions**

The data compression feature is not compatible with all vertx-rest-storage features. The following listing contains the restrictions of this feature: 
* Data compression is available in redis storage only
* Data compression cannot be used with _merge=true_ url parameter concurrently. Such PUT requests will be rejected.
* StorageExpand cannot return the body of a compressed document. Use `listOnly=true` to discover its path and GET to retrieve its contents.
* If a resource is already stored in a different compression state (state = not compressed, compressed) as the compression of sent resource, the stored resource will be overwritten in every case. Like this we prevent unexpected behaviour considering the etag mechanism. 

## Configuration

Defaults below are the effective values when a property is omitted. See
[ModuleConfiguration](src/main/java/org/swisspush/reststorage/util/ModuleConfiguration.java)
and the [deployment example](#configuration-util). For normal Redis, set `storageType` to `redis`.
**Leave all seven `clusterMigration*` properties unset.** Normal Redis starts without checking
migration memory, acquiring a migration lock or writing layout metadata.

### Common settings

| Property | Default | Effect |
|---|---|---|
| `storageType` | `filesystem` | Choose `filesystem`, `redis`, `rediscluster` or `s3`. |
| `root` | `.` | Root path for filesystem or S3 storage. Redis uses the key prefixes below. |
| `identifier` | `main` | Storage name in Redis storage logs. |
| `port` | `8989` | HTTP listener port. |
| `httpRequestHandlerEnabled` | `true` | Set to `false` to serve requests only through the event bus. |
| `httpRequestHandlerAuthenticationEnabled` | `false` | Enable HTTP Basic authentication. Set both credentials when enabled. |
| `httpRequestHandlerUsername` | `null` | HTTP username. |
| `httpRequestHandlerPassword` | `null` | HTTP password. |
| `prefix` | `""` | URL path prefix for resource requests. For cluster storage and migration, use `/api` without a trailing slash, `/` or `""`. |
| `storageAddress` | `resource-storage` | Event bus address of the storage handler. |
| `editorConfig` | `null` | Additional editor settings. |
| `confirmCollectionDelete` | `false` | Require `recursive=true` to delete a collection. |
| `return200onDeleteNonExisting` | `false` | Return HTTP 200 for DELETE of a missing resource. The default is HTTP 404. |
| `maxStorageExpandSubresources` | `1000` | Maximum number of names in a StorageExpand request. Exceeding it returns HTTP 413. |

### Redis settings

Both Redis storage types use these settings. `storageType` selects the key layout.
`redisClientType` selects the connection mode and always defaults to `STANDALONE`,
including when you select `rediscluster`.

| Property | Default | Effect |
|---|---|---|
| `redisHosts` | `["localhost"]` | Redis endpoints. Use an array even for one host. |
| `redisPorts` | `[6379]` | One port per host in the same order. |
| `redisClientType` | `STANDALONE` | Use `SENTINEL` for Sentinel discovery. Use `CLUSTER` with `storageType: "rediscluster"` for Redis Cluster. |
| `redisUser` | `null` | Redis ACL username. |
| `redisPassword` | `null` | Password for `redisUser`. |
| `redisAuth` | `null` | Deprecated instance password. Prefer `redisUser` and `redisPassword`. |
| `redisEnableTls` | `false` | Use `rediss://` connection strings and apply the following three client options. |
| `ssl` | `false` | SSL flag passed to the Vert.x network client when Redis TLS is enabled. |
| `trustAll` | `false` | Whether the network client trusts all certificates. |
| `hostnameVerificationAlgorithm` | `""` | Hostname verification algorithm passed to the network client. |
| `redisReconnectAttempts` | `0` | Automatic attempts after connection loss. Use `-1` for unlimited attempts. Requests can reconnect after retries stop. |
| `redisReconnectDelaySec` | `30` | Initial delay in seconds. Doubles on failure up to five minutes or the initial delay if higher. |
| `redisPoolRecycleTimeoutMs` | `180000` | Pool recycling timeout in milliseconds. Use `-1` to disable recycling when reconnects are enabled. |
| `maxRedisConnectionPoolSize` | `24` | Maximum Redis connection pool size. |
| `maxQueueWaiting` | `24` | Maximum pool wait queue size. The Java setter is `maxRedisWaitQueueSize(...)`. |
| `maxRedisWaitingHandlers` | `2048` | Maximum number of Redis handlers waiting for replies. |
| `redisReadyCheckIntervalMs` | `-1` | Readiness check interval in milliseconds. Values below 1 disable the check. |
| `resourceCleanupAmount` | `100000` | Maximum entries per [cleanup run](#redis-cleanup), shared across cluster partitions. Zero or a negative value deletes nothing. |
| `resourceCleanupIntervalSec` | `null` | Periodic cleanup is disabled. Supply a positive interval in seconds to enable it. |
| `rejectStorageWriteOnLowMemory` | `false` | Allow PUT rejection based on `x-importance-level` and sampled memory use. |
| `freeMemoryCheckIntervalMs` | `60000` | Memory sampling interval in milliseconds when PUT rejection is enabled. |
| `redisPublishMetrcisAddress` | `null` | Event bus address for Redis metrics. Omit to disable publishing. |
| `redisPublishMetrcisPrefix` | `storage` | Metric names start with `redis.<prefix>.`. |
| `redisPublishMetrcisRefreshPeriodSec` | `10` | Seconds between metric samples, with a minimum of one second. |

The three metrics properties use the spelling `Metrcis` in the configuration API.
The monitor reads the untagged expiry key, so its `expirable` metric does not sum cluster partitions.
While an automatic reconnect is pending, requests fail fast except for at most one connection
probe every ten seconds. A successful probe cancels the pending retry.

### Redis key prefixes

An omitted or `null` prefix uses the default for the selected storage type. Explicit strings are
preserved. Keep the same six prefixes across restarts. See the [key layout](MIGRATION.md#overview)
before changing a deployment that already has data.

| Property | `redis` | `rediscluster` |
|---|---|---|
| `resourcesPrefix` | `rest-storage:resources` | `rest-storage:cluster:resources` |
| `collectionsPrefix` | `rest-storage:collections` | `rest-storage:cluster:collections` |
| `expirablePrefix` | `rest-storage:expirable` | `rest-storage:cluster:expirable` |
| `lockPrefix` | `rest-storage:locks` | `rest-storage:cluster:locks` |
| `deltaResourcesPrefix` | `delta:resources` | `delta:cluster:resources` |
| `deltaEtagsPrefix` | `delta:etags` | `delta:cluster:etags` |

### Cluster migration settings

These are top-level settings for `storageType: "rediscluster"`. Selecting that layout alone
does not initiate a copy. Without a source, startup [checks the existing data](MIGRATION.md#startup-behavior)
and can refuse to serve an unmigrated database.

| Property | Default | Effect |
|---|---|---|
| `clusterMigrationSource` | `null` | No copy. Supply a [source object](MIGRATION.md#step-3-start-with-the-cluster-configuration) to migrate. Even `{}` configures a source and inherits target settings. |
| `clusterMigrationDryRun` | `false` | With a source, `true` runs a [read-only preview](MIGRATION.md#preview-a-migration) and leaves request handlers disabled. |
| `clusterMigrationSourceStopped` | `false` | A new live copy or retry is blocked until you [stop all writers](MIGRATION.md#full-restart-required-for-the-first-copy) and set this JSON boolean to `true`. |
| `clusterMigrationMemoryBudgetBytes` | `0` | Use each primary's Redis `maxmemory`. Supply a positive per-primary budget if any reports `maxmemory=0`. |
| `clusterMigrationMaxMemoryUsagePercent` | `85` | Maximum projected percentage of the budget, from 1 to 99. |
| `clusterMigrationMemorySafetyMarginPercent` | `25` | Extra percentage added to estimated new allocations, from 0 to 1000. |
| `clusterMigrationMaxBatchBytes` | `16777216` | Maximum bytes per migration batch, 16 MiB by default. Must be positive. |

The four numeric defaults are applied by
[MigrationMemoryGuard](src/main/java/org/swisspush/reststorage/migration/tasks/MigrationMemoryGuard.java).
Their Java getters return `null` when omitted. Use a JSON boolean for `clusterMigrationSourceStopped`
in any configuration. The parser rejects strings such as `"false"` even in normal mode.
See [migration memory requirements](MIGRATION.md#migration-memory-requirements) for the separate
`noeviction` policy requirement and an example budget.

### S3 settings

| Property | Default | Effect |
|---|---|---|
| `awsS3Region` | `null` | Required region, including for a local S3 endpoint. |
| `s3BucketName` | `null` | Bucket to use. |
| `s3AccessKeyId` | `null` | Access key ID for static credentials. |
| `s3SecretAccessKey` | `null` | Secret for static credentials. |
| `useWebIdentityTokenFile` | `false` | Use a web identity token for AWS S3 authentication. |
| `localS3` | `false` | Use a local S3 endpoint. |
| `localS3Endpoint` | `null` | Host for local S3. |
| `localS3Port` | `0` | A positive value adds an explicit port to the local endpoint. |
| `s3UseTlsConnection` | `true` | Set to `false` to use HTTP for local S3. |
| `createBucketIfNotPresentYet` | `false` | Create the bucket if missing. Requires permission to create buckets. |

### Configuration util

Pass a `JsonObject` in the deployment options. In top-level JSON use `redisHosts` and `redisPorts`
as in [redis-conf.json](redis-conf.json). The singular JSON fields `redisHost` and `redisPort`
are recognized as input only inside `clusterMigrationSource`. The Java getters return the
first host and port, so these names can also appear in serialized JSON. Using them alone at the
top level leaves the default endpoint `localhost:6379` in effect.

In Java, the fluent setters on `ModuleConfiguration` accept a single host and port.

```java
ModuleConfiguration config = new ModuleConfiguration()
        .storageType(ModuleConfiguration.StorageType.redis)
        .redisHost("anotherhost")
        .redisPort(1234)
        .editorConfig(Map.of("myKey", "myValue"));

vertx.deployVerticle(new RestStorageMod(), new DeploymentOptions().setConfig(config.asJsonObject()))
        .onFailure(error -> log.error("REST Storage startup failed", error));
```

For a JSON file, replace `config.asJsonObject()` with `new JsonObject(Files.readString(path))`.
Use `new ModuleConfiguration().asJsonObject()` for the default filesystem settings.
`asJsonObject()` includes configured credentials and can include `clusterMigrationSource: null`.
Use the masked `toString()` for logging. Keep the original configuration for deployment.

### Upgrading normal Redis

Keep `storageType: "redis"` with your existing `STANDALONE` or `SENTINEL` client, endpoints and
key prefixes. No data copy is required. For a direct connection to one cluster-enabled primary
that owns all 16,384 slots, use `STANDALONE` to keep the plain layout. Never point this client at
one shard of a multi-primary cluster.

Before upgrading, check these behavior changes.

* `redis` with a `CLUSTER` client now fails startup, even on a single primary. To change the layout,
  follow the [migration guide](MIGRATION.md) before serving traffic.
* [Cleanup](#redis-cleanup) now enforces small and nonpositive limits, reports errors with HTTP 500
  and rejects expiry entries outside the configured resource namespace. Give each layout its own
  expiry index. Check any jobs that relied on a zero or negative limit to delete documents.
* Redis listings now treat glob characters in custom prefixes literally. Use explicit strings
  for custom key prefixes. A JSON `null` selects the default.

### Redis Cluster support

![Redis Cluster path-based partitioning](docs/images/redis-cluster-partitioning.svg)

The Lua scripts used by this module (`get`, `put`, `del`, `cleanup`, `storageExpand`) access several Redis keys
(resources, collections, locks, expirable set) per call. Redis Cluster requires that all keys touched by a single
Lua script/EVALSHA call live on the same hash slot ("CROSSSLOT" error otherwise), which by default is not the case
here because the various key prefixes hash independently.

`RedisClusterStorage` extends `RedisStorage` with partitioned keys, cluster-specific scripts and root handling.

| storageType    | Implementation                                          | Key layout                              | Use for                       |
|:---------------|:--------------------------------------------------------|:----------------------------------------|:------------------------------|
| `redis`        | `org.swisspush.reststorage.redis.RedisStorage`          | original (unchanged)                    | single-node Redis / Sentinel  |
| `rediscluster` | `org.swisspush.reststorage.redis.cluster.RedisClusterStorage` | hash-tagged per top-level path segment | Redis Cluster                 |

For a fresh Redis Cluster or a previously migrated layout, select the `rediscluster` layout
and the `CLUSTER` client. **If you plan to copy plain keys, start with the
[migration procedure](#data-migration-for-cluster-partitioning).** Starting this example on an
empty target registers the layout and prevents a later copy into it.

```json
{
  "storageType": "rediscluster",
  "redisClientType": "CLUSTER",
  "redisHosts": ["node1", "node2", "node3"],
  "redisPorts": [6379, 6379, 6379]
}
```

`storageType: "redis"` with `redisClientType: "CLUSTER"` fails startup with an `IllegalArgumentException`
before the module connects to Redis. The plain layout can put keys used by one script in different slots.
`storageType: "rediscluster"` with `redisClientType: "STANDALONE"` remains supported on a standalone
Redis for testing or [switching key layouts](MIGRATION.md#switching-the-key-layout-of-a-single-redis).

`RedisClusterStorage` fixes the CROSSSLOT problem by wrapping the first path segment of every resource
path in a [Redis Cluster hash tag](https://redis.io/docs/latest/operations/cluster-tuning/#hash-tags) (e.g. path
`/project/server/test` produces the key `:{project}:server:test` instead of `:project:server:test`). Because Redis
Cluster only uses the substring inside the first `{}` for slot hashing, every key derived from the same top-level
path segment (resources, collections, locks, and its portion of the expirable set) is routed to the same slot,
making `get`, `put` and `del` cluster-safe for non-root paths **without any changes to `get.lua`** (see below for
the dedicated `put-cluster.lua`/`del-cluster.lua` variants and the special handling of the root path). Different
top-level path segments can land on different slots and nodes. Multiple tags can share a slot.

Cluster requests require exactly one slash between the URL prefix and the first path segment.
For `prefix="/api"`, use `/api/team/item`. Both `/apiteam/item` and `/api//team/item` return HTTP 400.
Plain Redis can hold distinct documents at paths that differ in their leading slashes.
Check [legacy paths and key prefixes](MIGRATION.md#overview) before migrating.

For [cleanup](#redis-cleanup), `RedisClusterStorage` uses `cleanup-cluster.lua` and declares the
partition's hash-tagged expiry index as a key for routing. `RedisStorage` uses `cleanup.lua`
with the global expiry index.

The root path (`/`) has no top-level segment. `RedisClusterStorage` treats it as a collection of partitions.

* A root `PUT` returns HTTP 500. Store documents under a named path.
* `put-cluster.lua` and `del-cluster.lua` skip the shared, untagged root collection.
  A PUT registers its partition before writing the document and fails if registration fails.
* A root `GET` checks the registered partitions in sequence. It excludes expired documents
  and collections with no live children, sorts by name, then applies `offset` and `limit`.
  A failed partition lookup returns HTTP 500 so a partial listing cannot appear complete.
* A root `DELETE` processes partitions independently and stops at the first rejection.
  With `confirmCollectionDelete` enabled, a non-empty root requires `recursive=true` before any deletion.
* Partition tags stay registered after deletion. This keeps a concurrent PUT visible to root requests
  and cleanup even if the deleting instance stops. Empty partitions do not appear in listings.
  Root operations and cleanup still check them, so their cost grows with the number of distinct
  top-level names used over time.
* Root `storageExpand` requests return HTTP 409, including requests with `listOnly=true`.
* `storageExpand` with `listOnly=true` below the root runs one `SCAN` per page in a Lua script.
  The tagged path routes the script and subsequent cursor requests to the partition's primary.

Notes:
* `storageType: "redis"` (`RedisStorage`) keeps the original key layout on standalone Redis and Sentinel.
* With `storageType: "rediscluster"`, data keys default to `rest-storage:cluster:*` and `delta:cluster:*`.
  The first path segment becomes a Redis hash tag. The cleanup job uses `rest-storage:cluster:lock:storageCleanupTask`.
  Explicit data prefixes are preserved. Cluster prefixes must leave the first `{` for the partition tag.
  A migration also requires a target `lockPrefix` without `}`.
  The migration lock, pending journal and completion flag under `rest-storage:migration:*`
  include the target resources prefix. Configure `clusterMigrationSource` to copy plain Redis data on startup.
  If you already have cluster data, check the [prefixes in use](MIGRATION.md#overview) before upgrading.
* Cluster cleanup visits registered partitions and shares one limit across them. If any
  partition fails, `POST /_cleanup` returns HTTP 500. Earlier deletions can still have taken effect.
* You can also use the [cluster key layout on standalone Redis](MIGRATION.md#switching-the-key-layout-of-a-single-redis).
* During a copy, instances without `clusterMigrationSource` also wait for completion. They reject failed or
  interrupted migrations. An owner that records a task failure leaves a permanent marker at the migration lock
  (`rest-storage:migration:{rest-storage:cluster:resources}:lock` with default prefixes).
  Follow the [recovery steps](MIGRATION.md#migration-fails-and-stays-failed-on-every-restart).
* Without a source or a migration record, [cluster startup](MIGRATION.md#startup-behavior) requires prefixes
  disjoint from the plain defaults and scans each primary for unmigrated data, including active locks.
  The target records all six prefixes in `rest-storage:migration:layouts` even for a new cluster.
  Preserve that registry and keep the same prefixes on each restart.

#### Data Migration for Cluster Partitioning

**The first live copy requires a full application restart.** A rolling update can leave old writers
active during migration. [Preview the migration](MIGRATION.md#preview-a-migration), stop all old
instances and cleanup jobs, and keep Redis running. Use this live configuration only after the
[full stop](MIGRATION.md#full-restart-required-for-the-first-copy).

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

For a [read-only preview](MIGRATION.md#preview-a-migration), replace the stop confirmation with `"clusterMigrationDryRun": true` alongside
`clusterMigrationSource` on one instance. The deployment logs a report and leaves HTTP and event-bus
handlers disabled. The preview and actual copy each report their duration in milliseconds (`elapsedMs`).
Verify the counts and `memory.safeToMigrate`. After stopping all writers, replace the preview flag
with `"clusterMigrationSourceStopped": true` and redeploy. **A real copy of an empty
source sets the completion flag**, so correcting the source alone will not trigger another copy.

During a live migration, `MigrateTool` coordinates the copy across instances. `RestStorageMod` waits for
`ClusterPartitionMigrationTask` to finish before serving traffic. For example, the task copies
`rest-storage:resources:project:a` to `rest-storage:cluster:resources:{project}:a` using `DUMP` and `RESTORE`
to preserve binary values. The copy accounts for transfer time when restoring expiring keys.
The source uses the plain Redis defaults for unset prefixes and prefixes equal to the cluster
defaults. Other target overrides carry over. Set custom source prefixes in `clusterMigrationSource`.

* Require `maxmemory-policy noeviction` on every destination primary. For `maxmemory=0`, set a
  positive `clusterMigrationMemoryBudgetBytes`. Review the [migration memory requirements](MIGRATION.md#migration-memory-requirements).
* Keep all six target prefixes unchanged after migration. Check the
  [upgrade procedure for older completion flags](MIGRATION.md#upgrading-a-completed-migration).
* Configure the same source and target prefixes on all nodes for the first startup. Starting a node
  without a source first can register a fresh cluster layout and block the copy.
* A cluster-enabled source must be a direct connection to the primary that owns all 16,384 slots.
  Preview and live migration check the source's slot ownership even with a `STANDALONE` client.
* The destination Redis version must support the source's `DUMP` format. On a shared server the source and
  destination prefixes must be disjoint. The defaults meet this requirement.
* The copy preserves the source. Keep it available for rollback. Subsequent cluster writes and deletes stay
  on the cluster. Once verified, remove `clusterMigrationSource` and `clusterMigrationSourceStopped`.
  Rolling restarts can then resume.
* Literal braces in top-level names are escaped. For example, `/team/item` and `/{team}/item` have distinct
  cluster keys. A document stored directly at `/` must be moved to a named path before migration.

See the [production examples](docs/ClusterPartitionMigrationTask.MD#production-migration-examples)
for a single cluster node or a standalone source and multi-node target. [MIGRATION.md](MIGRATION.md)
covers permissions, recovery and rollback.

## Storage types
`storageType` accepts `filesystem`, `s3`, `redis` and [`rediscluster`](#redis-cluster-support).

### File System Storage
The data is stored hierarchically on the file system. This is the default storage type when not overridden in the configuration.

### S3 storage
The data is stored in a S3 instance.

#### AWS S3
See https://aws.amazon.com/s3 it is also possible to use a local instance using https://docs.localstack.cloud/user-guide/aws/s3/


docker run --rm -p 4566:4566 -v ./s3:/var/lib/localstack localstack/localstack:s3-latest


### Redis Storage
The data is stored in a redis database.
Caution: The redis storage implementation does not currently support streaming. Avoid transferring too big payloads since they will be entirely copied in memory.

## Dependencies
The build targets **Java 11** and uses **Vert.x 5.2.3**. See [pom.xml](pom.xml) for the dependency versions.
