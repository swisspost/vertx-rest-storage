# vertx-rest-storage

[![Java CI with Maven](https://github.com/swisspost/vertx-rest-storage/actions/workflows/maven.yml/badge.svg)](https://github.com/swisspost/vertx-rest-storage/actions/workflows/maven.yml)
[![codecov](https://codecov.io/gh/swisspost/vertx-rest-storage/branch/master/graph/badge.svg?token=ufyTWmGbC6)](https://codecov.io/gh/swisspost/vertx-rest-storage)
[![GitHub contributors](https://img.shields.io/github/contributors/swisspost/vertx-rest-storage)](https://github.com/swisspost/vertx-rest-storage/graphs/contributors)

[![GitHub release](https://img.shields.io/github/v/release/swisspost/vertx-rest-storage)](https://github.com/swisspost/vertx-rest-storage/releases/latest)
[![Maven Central](https://img.shields.io/maven-central/v/org.swisspush/rest-storage.svg)]()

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
1. clone the repository
2. Install and start Redis
  * Debian/Ubuntu: `apt-get install redis-server`
  * Fedora/RedHat/CentOS: `yum install redis`
  * OS X: `brew install redis`
  * [Windows](https://github.com/MSOpenTech/redis/releases/download/win-2.8.2400/Redis-x64-2.8.2400.zip)
  * [Other](http://redis.io/download)
3. run `mvn install -Dmaven.test.skip=true`
4. run the fatjar with `java -jar build/libs/rest-storage-x.x.x-all.jar
5. you get a rest-storage, that stores to the filesystem in the directory where you started it. If you want to use the rest-storage with redis, you have to pass the configuration over a json file with `-conf conf.json`

## Redis version compatibility

Each Redis storage instance reads `INFO server` once at startup and keeps the server version in memory for its lifetime.
Requests and reconnects do not trigger another version lookup. The Redis user must have permission to run `INFO`.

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
Invoking GET request on a leave (document) returns the content of the resource.
> GET /storage/resources/resource_1

Invoking GET request on a collection returns a list of collection members.
> GET /storage/resources/

#### Parameters

| Parameter | Description                                                                                                     |
|:----------|:----------------------------------------------------------------------------------------------------------------|
| limit     | defines the amount of returned resources                                                                        |
| offset    | defines the amount of resources to skip. Can be used in combination with limit to provide paging functionality |

##### Examples
Given a collection of ten items (res1-res10) under the path /server/tests/offset/resources/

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

The returned json response look like this:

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
Invoking DELETE request on a leave (document) deletes the resource.
> DELETE /storage/resources/resource_1

Invoking DELETE request on a collection deletes the collection and all its children.
> DELETE /storage/resources/

#### Parameters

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

To use the StorageExpand feature you have to make a POST request to the desired collection to expand having the url parameter **storageExpand=true**. Also, you wil have
to send the names of the sub resources in the body of the request. Using the example above, the request would look like this:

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

To limit the amount of returned paths, add the optional **limit** URL parameter. When omitted, up to 500
paths are requested per page. Requesting a value greater than 500 results in a _400 Bad Request_ response. When
combined with **filter**, the filter is applied first (natively, e.g. as part of the Redis key scan):

**POST /yourStorageURL/collection?storageExpand=true&listOnly=true&limit=50**

Each response is a single page of results. The **nextCursor** field is a non-negative integer indicating whether
more results are available: a value of `0` means there are no more results, while any other value is an opaque
numeric cursor that must be sent back as the optional **cursor** URL parameter to fetch the next page:

**POST /yourStorageURL/collection?storageExpand=true&listOnly=true&limit=50&cursor=17**

The **cursor** value returned by one call is only valid for subsequent calls against the same collection and the
same storage backend. A negative or non-numeric **cursor** results in a _400 Bad Request_ response.

For Redis storage, **limit** only controls the requested `SCAN` batch size (`COUNT`); it is a hint, not a hard
cap. A page may therefore contain fewer or, occasionally, more than **limit** paths - Redis may return fewer
results even when more paths are available, and conversely a single `SCAN` round can return more matches than
requested. Pages are never truncated to avoid silently dropping paths. Continue requesting pages with
**nextCursor** until its value is `0`.

Redis `SCAN` may return the same path more than once, within a page or across successive pages.
The server does not track previously returned paths, so this is not an exactly-once listing.
Clients must deduplicate paths across the entire iteration before scheduling work that should run once per document.
The listing is not a snapshot: paths added or removed during iteration may or may not be returned.

`Attention:` When using Redis storage, this operation is not Redis Cluster safe. The current implementation uses Redis `SCAN`, which is node-local in Redis Cluster.


### Reject PUT requests on low memory (redis only)
The redis storage provides a feature to reject PUT requests when the memory gets low. The information about the used memory is provided by the
redis _INFO_ command.

`Attention:` The stats received by the _INFO_ command depend on the redis version. The required stats are _used_memory_ and either _total_system_memory_ or _maxmemory_. When _total_system_memory_ is unavailable (e.g., older Redis versions, Valkey, or certain cluster configurations), _maxmemory_ is used as a fallback. Without at least one of these stats, the feature is disabled!

#### Configuration
To enable the feature, set the _rejectStorageWriteOnLowMemory_ property (ModuleConfiguration) to _true_. Additionally, the _freeMemoryCheckIntervalMs_ property can be
changed to modify the interval for current memory usage calculation.

#### Usage
To define the _importance level_ of PUT requests, add the following header:
> x-importance-level: 75

The value defines the percentage of used memory which is not allowed to be exceeded to accept the PUT request. In the example above, the Request will only be acepted when
the currently used memory is lower than 75%. When the currently used memory is higher than 75%, the request will be rejected with a status code _507 Insufficient Storage_.

The higher the _x-importance-level_ value, the more important the request. When no _x-importance-level_ header is provided, the request is handled with the highest importance.

### Lock Mechanism
The lock mechanism allows you to lock a resource for a specified time. This way only the owner of the lock is able to write or delete the given resource.
To lock a resource, you have to add the following headers to your PUT / DELETE request.

| Headers             | Type   | Default value | Description                                                                                                           |
|:--------------------|:-------|:--------------|:----------------------------------------------------------------------------------------------------------------------|
| x-lock              | String |               | The owner of the lock.                                                                                                |
| x-lock-mode         | silent | **silent**    | Any PUT or DELETE performed on this resource without the valid owner will have no effect and get *200 OK* back.       |
|                     | reject |               | Any PUT or DELETE performed on this resource without the valid owner will have no effect and get *409 Conflict* back. |
| x-lock-expire-after | long   | **300**       | Defines the lock lifetime. The default value is set to *300* seconds.                                                 |
| x-expire-after      | long   |               | Defines the lifetime of a resource                                                                                    |

`Warning:` The lock will always be removed if you perform a DELETE on a collection containing a locked resource. There is no check for locks in collections.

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
* Compressed resources cannot be used in _storageExpand_ requests. _storageExpand_ requests to a collection containing a compressed resource will be rejected.
* If a resource is already stored in a different compression state (state = not compressed, compressed) as the compression of sent resource, the stored resource will be overwritten in every case. Like this we prevent unexpected behaviour considering the etag mechanism. 

## Configuration

The following configuration values are available:

| Property                                | Type   | Default value            | Description                                                                                                                           | 
|:----------------------------------------|:-------|:-------------------------|:--------------------------------------------------------------------------------------------------------------------------------------|
| root                                    | common | .                        | The prefix for the directory or redis key                                                                                             |
| storageType                             | common | filesystem               | The storage implementation to use. Choose between filesystem or redis                                                                 |
| port                                    | common | 8989                     | The port the mod listens to when HTTP API is enabled.                                                                                 |
| httpRequestHandlerEnabled               | common | true                     | When set to _false_, the storage is accessible throught the event bus only.                                                           |
| httpRequestHandlerAuthenticationEnabled | common | false                    | Enable / disable authentication for the HTTP API                                                                                      |
| httpRequestHandlerUsername              | common |                          | The username for the HTTP API authentication                                                                                          |
| httpRequestHandlerPassword              | common |                          | The password for the HTTP API authentication                                                                                          |
| prefix                                  | common | /                        | The part of the URL path before this handler (aka "context path" in JEE terminology)                                                  |
| storageAddress                          | common | resource-storage         | The eventbus address the mod listens to.                                                                                              |
| editorConfig                            | common |                          | Additional configuration values for the editor                                                                                        |
| confirmCollectionDelete                 | common | false                    | When set to _true_, an additional _recursive=true_ url parameter has to be set to delete collections                                  |
| maxStorageExpandSubresources            | common | 1000                     | The amount of sub resources to expand. When limit exceeded, _413 Payload Too Large_ is returned                                       |
| redisHost                               | redis  | localhost                | The host where redis is running on                                                                                                    |
| redisPort                               | redis  | 6379                     | The port where redis is running on                                                                                                    |
| redisReconnectAttempts                  | redis  | 0                        | Automatic reconnect attempts after connection loss. Use _-1_ for unlimited attempts or _0_ to disable automatic reconnects. While an automatic reconnect is pending, requests fail fast; at most one request-triggered probe connection is allowed every 10 seconds, and a successful probe restores the connection and cancels the pending retry. Requests can still establish a new connection after retries stop. |
| redisReconnectDelaySec                  | redis  | 30                       | Initial reconnect delay in seconds; doubles after each failed attempt, capped at 5 minutes (or the initial delay if that is larger). |
| redisPoolRecycleTimeoutMs               | redis  | 180000                   | The timeout [ms] when the connection pool is recycled. Use **-1** when having reconnect feature enabled.                              |
| expirablePrefix                         | redis  | rest-storage:expirable   | The prefix for expirable data redis keys                                                                                              |
| resourcesPrefix                         | redis  | rest-storage:resources   | The prefix for resources redis keys                                                                                                   |
| collectionsPrefix                       | redis  | rest-storage:collections | The prefix for collections redis keys                                                                                                 |
| deltaResourcesPrefix                    | redis  | delta:resources          | The prefix for delta resources redis keys                                                                                             |
| deltaEtagsPrefix                        | redis  | delta:etags              | The prefix for delta etags redis keys                                                                                                 |
| lockPrefix                              | redis  | rest-storage:locks       | The prefix for lock redis keys                                                                                                        |
| resourceCleanupAmount                   | redis  | 100000                   | The maximum amount of resources to clean in a single cleanup run                                                                      |
| resourceCleanupIntervalSec              | redis  |                          | The interval (in seconds) how often to perform the storage cleanup. When set to _null_ no periodic storage cleanup is performed       |
| rejectStorageWriteOnLowMemory           | redis  | false                    | When set to _true_, PUT requests with the x-importance-level header can be rejected when memory gets low                              |
| freeMemoryCheckIntervalMs               | redis  | 60000                    | The interval in milliseconds to calculate the actual memory usage                                                                     |
| redisReadyCheckIntervalMs               | redis  | -1                       | The interval in milliseconds to calculate the "ready state" of redis. When value < 1, no "ready state" will be calculated             |
| redisClusterPartitioningEnabled         | redis  | false                    | Enables path-based partitioning for Redis Cluster compatibility. See "Redis Cluster support" below                                    |
| awsS3Region                             | s3     |                          | The region of AWS S3 server, with local service such localstack, also need set a valid region                                         |
| s3BucketName                            | s3     |                          | The S3 bucket name                                                                                                                    |
| s3AccessKeyId                           | s3     |                          | The s3 access key Id                                                                                                                  |
| s3SecretAccessKey                       | s3     |                          | The s3 secret access key                                                                                                              |
| localS3                                 | s3     |                          | Set to true in order to use a local S3 instance instead of AWS                                                                        |
| localS3Endpoint                         | s3     |                          | The endpoint/host to use in case that localS3 is set to true, e.g. 127.0.0.1 (in my case it had to be an IP)                          |
| localS3Port                             | s3     |                          | The port to use in case that localS3 is set to true, e.g. 4566                                                                        |
| createBucketIfNotExist                  | s3     |                          | create bucket if bucket not exist, related permission required                                                                        |


### Configuration util

The configurations have to be passed as JsonObject to the module. For a simplified configuration the _ModuleConfigurationBuilder_ can be used.

Example:

```java
ModuleConfiguration config = with()
		.redisHost("anotherhost")
		.redisPort(1234)
		.editorConfig(new JsonObject().put("myKey", "myValue"))
		.build();

JsonObject json = config.asJsonObject();
```

### Redis Cluster support

![Redis Cluster path-based partitioning](docs/images/redis-cluster-partitioning.svg)

The Lua scripts used by this module (`get`, `put`, `del`, `cleanup`, `storageExpand`) access several Redis keys
(resources, collections, locks, expirable set) per call. Redis Cluster requires that all keys touched by a single
Lua script/EVALSHA call live on the same hash slot ("CROSSSLOT" error otherwise), which by default is not the case
here because the various key prefixes hash independently.

Setting `redisClusterPartitioningEnabled` to `true` fixes this by wrapping the first path segment of every resource
path in a [Redis Cluster hash tag](https://redis.io/docs/latest/operations/cluster-tuning/#hash-tags) (e.g. path
`/project/server/test` produces the key `:{project}:server:test` instead of `:project:server:test`). Because Redis
Cluster only uses the substring inside the first `{}` for slot hashing, every key derived from the same top-level
path segment (resources, collections, locks, and its portion of the expirable set) is routed to the same slot,
making `get`, `put` and `del` cluster-safe for non-root paths **without any changes to `get.lua`** (see below for
the dedicated `put-cluster.lua`/`del-cluster.lua` variants and the special handling of the root path). Different
top-level path segments naturally land on different slots/nodes, so data is still distributed across the cluster.

The periodic `cleanup` job is one exception: it needs to declare the (per-partition, hash-tagged) expirable set
as a Redis Cluster key so the command is routed to the node owning that slot. To keep this cluster-only concern out
of the plain `cleanup.lua` used for non-cluster/Sentinel deployments, a dedicated `cleanup-cluster.lua` (identical
logic, cluster-routing aware) is used instead whenever `redisClusterPartitioningEnabled` is `true`; `cleanup.lua`
itself is never changed by enabling this flag.

The root path (`/`) is the other exception. It has no top-level path segment to hash-tag, so its own key would
land on an unrelated slot from the (tagged) keys every partition actually writes to. Rather than tagging root with
an artificial value (which would just break root listing, since every partition's `PUT` implicitly touches the
same shared, untagged root collection entry), root `GET`, `PUT` and `DELETE` are handled specially when
`redisClusterPartitioningEnabled` is `true`:
* `put-cluster.lua` and `del-cluster.lua` are cluster-safe variants of `put.lua`/`del.lua` that skip touching the
  shared untagged root collection entry entirely (they are otherwise identical to `put.lua`/`del.lua`, which
  remain unchanged for non-cluster/Sentinel deployments). They are used for all writes/deletes below the root when
  partitioning is enabled.
* A root `GET` (listing) is resolved in Java by scattering single-key, cluster-safe `EXISTS` checks across every
  known partition tag (tracked in a plain Redis set, updated on every successful `PUT`) and gathering the results
  into a collection listing, instead of relying on the shared root key.
* A root `DELETE` is resolved the same way: each known partition tag is deleted independently (via
  `del-cluster.lua`), pruning the partition-tag registry as each partition becomes empty. Processing stops
  at the first partition that rejects the delete (e.g. `notEmpty`), rather than continuing to delete
  further, unrelated partitions after a rejection has already been decided.
* `storageExpand` at the root path is **not supported** when partitioning is enabled (unlike GET/PUT/DELETE,
  it has no scatter/gather fallback yet) and fails explicitly instead of silently behaving as if the root
  collection were empty.

Notes:
* This flag is **disabled by default** to keep existing single-node/Sentinel deployments unaffected.
* Enabling it **changes the physical Redis key names** (the top-level path segment becomes part of a hash tag), so
  existing data written before enabling this flag will not be found afterwards. Plan a migration (e.g. re-write
  existing keys, or start with a fresh keyspace) before switching this on for a deployment with existing data.
* When enabled, the periodic `cleanup` job iterates over every partition (top-level path segment) that has ever
  received a successful `PUT`, instead of scanning a single global expirable set, and aggregates the results,
  using `cleanup-cluster.lua` (see above) for each partition.
* This setting is only relevant when running against Redis Cluster. It is safe, but unnecessary, to enable
  against a single-node Redis or Sentinel setup.
* If `redisClusterPartitioningEnabled` is `true`, `RestStorageMod` runs the migration (see below) on every
  boot before serving traffic. If that migration fails, startup itself fails rather than silently
  continuing with partitioning enabled - proceeding anyway could make pre-existing, not-yet-migrated data
  permanently invisible to tagged-key-only reads/writes/deletes. A genuine migration failure leaves a
  permanent (non-expiring) lock marker in Redis, so every instance keeps failing to start until an
  operator fixes the underlying issue and manually deletes `rest-storage:migration:lock` - see
  [MIGRATION.md](MIGRATION.md) and [docs/MigrateTool.md](docs/MigrateTool.md) for details.

#### Data Migration for Cluster Partitioning

When enabling cluster partitioning on a deployment with existing data, use the `MigrateTool` to rewrite
keys from non-cluster layout to cluster-compatible layout.

**Quick Start:**
```java
MigrateTool migrateTool = new MigrateTool(vertx, redisProvider, "instance-1");
migrateTool.addTask(new ClusterPartitionMigrationTask(redisProvider, config));
migrateTool.start()
    .onComplete(ar -> {
        if (ar.succeeded()) {
            // Enable redisClusterPartitioningEnabled = true
        }
    });
```

**Key features:**
* Uses distributed Redis lock to ensure only one migration runs across cluster nodes
* Automatically chains multiple tasks sequentially
* Provides `Task` interface for custom migration logic
* Handles multi-instance deployments safely
* Idempotent: already-tagged keys are skipped, so re-running is a no-op

**Important:** run the migration against the *pre-cluster* Redis (single-node or Sentinel), before switching
the deployment to Redis Cluster. Keys are moved with server-side `RENAME` (atomic, binary-safe,
TTL-preserving), which cannot move keys across hash slots. See [MIGRATION.md](MIGRATION.md) for the full key
mapping and constraints.

**For detailed migration instructions:** see [MIGRATION.md](MIGRATION.md)

Properties not overridden will not be changed. Thus remaining default.

To use default values only, the _ModuleConfiguration_ constructor without parameters can be used:

```java
JsonObject json  = new ModuleConfiguration().asJsonObject();
```

## Storage types
Currently, there are three storage types supported. File system storage, S3 storage and redis storage.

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
- Starting from 2.6.x rest-storage requires **Java 11**.

- This module uses Vert.x v3.3.3 (or later), so **Java 8** is required.
