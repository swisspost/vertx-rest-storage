package org.swisspush.reststorage.redis.cluster;

import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Vertx;
import io.vertx.redis.client.RedisAPI;
import io.vertx.redis.client.Response;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.swisspush.reststorage.CollectionResource;
import org.swisspush.reststorage.DocumentResource;
import org.swisspush.reststorage.PathListResource;
import org.swisspush.reststorage.lock.impl.RedisBasedLock;
import org.swisspush.reststorage.Resource;
import org.swisspush.reststorage.exception.RestStorageExceptionFactory;
import org.swisspush.reststorage.redis.RedisProvider;
import org.swisspush.reststorage.redis.RedisStorage;
import org.swisspush.reststorage.util.LockMode;
import org.swisspush.reststorage.util.ModuleConfiguration;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

/**
 * Redis storage using the hash-tagged, partitioned key layout required by Redis Cluster
 * ({@code storageType: "rediscluster"}).
 *
 * <p>Extends the original {@link RedisStorage} and only changes the key layout: the first path segment of
 * every resource path is wrapped in a Redis Cluster hash tag (see {@link PartitionContext#forPath(String, String)}),
 * so all keys touched by a single Lua script (resource, collections, locks and the partition's own expirable
 * set) hash to the same slot, and the cluster variants of the put/delete/cleanup Lua scripts are used.
 * Root operations and cleanup iterate an append-only partition registry. Its key and the partition
 * data can be in different slots, so a delete cannot atomically check for new writes and remove a tag.</p>
 *
 * <p>Data written by {@link RedisStorage} (the original, untagged key layout) is converted to this layout on
 * startup by {@link org.swisspush.reststorage.migration.tasks.ClusterPartitionMigrationTask}.</p>
 */
public class RedisClusterStorage extends RedisStorage {

    private static final String REDIS_PROVIDER_FAIL_MSG = "redisProvider.redis() failed";
    private static final String AMBIGUOUS_PATH = "Repeated leading slashes are not supported in cluster paths";

    private final Logger log = LoggerFactory.getLogger(RedisClusterStorage.class);

    // RedisStorage keeps its state private, so keep own references
    private final RedisProvider redisProvider;
    private final RestStorageExceptionFactory exceptionFactory;
    private final String storageIdentifier;
    private final String redisResourcesPrefix;
    private final String redisCollectionsPrefix;
    private final String expirableSet;
    private final String partitionRegistryKey;
    private String lastCleanupStart;
    private volatile ClusterMemoryUsage memory = ClusterMemoryUsage.EMPTY;
    private Future<Optional<Float>> memorySample;

    public RedisClusterStorage(
        Vertx vertx,
        ModuleConfiguration config,
        RedisProvider redisProvider,
        RestStorageExceptionFactory exceptionFactory
    ) {
        super(vertx, config, new ClusterScriptRedisProvider(redisProvider), exceptionFactory,
                RedisBasedLock.CLUSTER_STORAGE_PREFIX);
        this.redisProvider = redisProvider;
        this.exceptionFactory = exceptionFactory;
        this.storageIdentifier = config.getIdentifier();
        this.redisResourcesPrefix = config.getResourcesPrefix();
        this.redisCollectionsPrefix = config.getCollectionsPrefix();
        this.expirableSet = config.getExpirablePrefix();
        this.partitionRegistryKey = partitionRegistryKey(config.getLockPrefix());
        startMemoryMonitoring(config);
    }

    @Override
    public Optional<Float> getCurrentMemoryUsage(String path) {
        if (path.startsWith("//")) {
            return Optional.empty();
        }
        PartitionContext partition = partitionContextFor(path);
        // Root PUT has no destination primary. Let the normal unsupported-root check handle it.
        return partition.getTag() == null ? Optional.empty() : memory.forKey(redisResourcesPrefix + partition.getKey());
    }

    @Override
    public synchronized Future<Optional<Float>> calculateCurrentMemoryUsage() {
        // A slow poll must not overlap the next tick and overwrite newer readings.
        if (memorySample == null || memorySample.isComplete()) {
            memorySample = ClusterMemoryUsage.sample(redisProvider, api -> readMemoryUsage(api, true))
                    .recover(error -> {
                        log.warn("Cannot determine memory usage for Redis cluster {}", storageIdentifier, error);
                        return Future.succeededFuture(ClusterMemoryUsage.EMPTY);
                    }).map(snapshot -> {
                        memory = snapshot;
                        return snapshot.maximum();
                    });
        }
        return memorySample;
    }

    /**
     * The (untagged, global) Redis set holding every partition tag in use.
     *
     * @param lockPrefix the configured {@code lockPrefix}
     */
    public static String partitionRegistryKey(String lockPrefix) {
        return lockPrefix + "-partitions";
    }

    @Override
    protected String luaScriptFile(LuaScript luaScript) {
        switch (luaScript) {
            case PUT:
                return "put-cluster.lua";
            case DELETE:
                return "del-cluster.lua";
            case CLEANUP:
                return "cleanup-cluster.lua";
            default:
                return super.luaScriptFile(luaScript);
        }
    }

    /**
     * Encodes the path into its hash-tagged key, see {@link PartitionContext#forPath(String, String)}.
     */
    @Override
    protected String encodePath(String path) {
        return partitionContextFor(path).getKey();
    }

    @Override
    protected String expirableSetFor(String key) {
        String tag = PartitionContext.tagOfKey(key);
        return tag == null ? expirableSet : expirableSet + ":{" + tag + "}";
    }

    /**
     * Reports the paths found by {@code list} without the hash tag.
     */
    @Override
    protected String decodeResourceKey(String resourceKey) {
        String key = resourceKey.substring(redisResourcesPrefix.length());
        return super.decodeResourceKey(redisResourcesPrefix + PartitionContext.untagKey(key));
    }

    /**
     * A failing {@code del-cluster.lua} evalsha is reported as error, instead of falling through to a
     * successful deletion like the original key layout does.
     */
    @Override
    protected boolean failDeleteOnEvalshaError() {
        return true;
    }

    /**
     * A root DELETE must stop when a partition is silently locked, even though the response is successful.
     */
    @Override
    protected Resource silentlyLockedDeleteResult() {
        return new SilentlyLockedResource();
    }

    static boolean isSilentlyLocked(Resource result) {
        return result instanceof SilentlyLockedResource;
    }

    /**
     * The result of a DELETE which deleted nothing because of a {@link LockMode#SILENT} lock of a different owner.
     */
    static final class SilentlyLockedResource extends Resource {
    }

    /**
     * {@code cleanup-cluster.lua} reads the (per-partition) expirable set from {@code KEYS[1]}, so Redis
     * Cluster can route the command to the node owning that slot.
     */
    @Override
    protected List<String> cleanupScriptKeys(String expirableSetKey) {
        return Collections.singletonList(expirableSetKey);
    }

    /**
     * Builds the {@link PartitionContext} of the given (not yet encoded) path. See
     * {@link PartitionContext#forPath(String, String)} for details.
     */
    private PartitionContext partitionContextFor(String path) {
        return PartitionContext.forPath(super.encodePath(path), expirableSet);
    }

    // Storage can also be called directly, without the HTTP path checks.
    private boolean rejectAmbiguousPath(String path, Handler<Resource> handler) {
        if (!path.startsWith("//")) {
            return false;
        }
        error(handler, AMBIGUOUS_PATH);
        return true;
    }

    /** Root DELETE calls the ordinary path encoder again, so pass it the original partition name. */
    private static String partitionPath(String tag) {
        return "/" + PartitionContext.unescapeBraces(tag);
    }

    @Override
    public void get(String path, String etag, int offset, int limit, final Handler<Resource> handler) {
        if (rejectAmbiguousPath(path, handler)) {
            return;
        }
        if (partitionContextFor(path).getTag() == null) {
            // Root ("/") has no partition tag to route a single tagged GET by (see
            // PartitionContext#forPath); scatter the listing across every known partition instead.
            getAllPartitionsAsRootCollection(offset, limit, handler);
            return;
        }
        super.get(path, etag, offset, limit, handler);
    }

    @Override
    public void storageExpand(String path, String etag, List<String> subResources, Handler<Resource> handler) {
        if (rejectAmbiguousPath(path, handler)) {
            return;
        }
        if (partitionContextFor(path).getTag() == null) {
            // Root has no single tag to route this by (see PartitionContext#forPath), and unlike GET/DELETE
            // (which scatter across every registered partition), storageExpand would need to group
            // subResources by the tag each one individually maps to and merge per-tag results - not
            // supported yet. Fail loudly instead of silently evaluating against the never-populated
            // untagged root key (which would look like an empty collection).
            error(handler, "storageExpand at root is not supported with storageType rediscluster");
            return;
        }
        super.storageExpand(path, etag, subResources, handler);
    }

    /** Lists the resources below a path within its partition. */
    @Override
    public void list(String path, int limit, String filter, long cursor, Handler<PathListResource> handler) {
        boolean ambiguous = path.startsWith("//");
        if (ambiguous || partitionContextFor(path).getTag() == null) {
            // Same as storageExpand: root spans all partitions, which a single SCAN cursor cannot cover.
            PathListResource r = new PathListResource();
            r.error = true;
            r.errorMessage = ambiguous ? AMBIGUOUS_PATH : "listOnly at root is not supported with storageType rediscluster";
            r.paths = Collections.emptyList();
            handler.handle(r);
            return;
        }
        super.list(path, limit, filter, cursor, handler);
    }

    @Override
    protected Future<Response> scanResourceKeys(RedisAPI redisAPI, String key, long cursor, String matchPattern, int limit) {
        // SCAN has no routing key. Declare the tagged path as KEYS[1] so every cursor is resumed
        // on the primary that owns this partition. Run just one SCAN round per request.
        return redisAPI.eval(List.of("return redis.call('SCAN', ARGV[1], 'MATCH', ARGV[2], 'COUNT', ARGV[3])",
                "1", redisResourcesPrefix + key, String.valueOf(cursor), matchPattern, String.valueOf(limit)));
    }

    @Override
    public void put(String path, String etag, boolean merge, long expire, String lockOwner, LockMode lockMode,
                    long lockExpire, boolean storeCompressed, Handler<Resource> handler) {
        if (rejectAmbiguousPath(path, handler)) {
            return;
        }
        String tag = partitionContextFor(path).getTag();
        if (tag == null) {
            // Root has no partition tag to route a PUT by (see PartitionContext#forPath). Unlike GET/DELETE,
            // there's no meaningful scatter/gather for a single-resource PUT, and silently writing to the
            // never-populated untagged root key would create an orphan invisible to root GET/DELETE. Fail
            // loudly instead, matching storageExpand's root guard.
            error(handler, "PUT at root is not supported with storageType rediscluster");
            return;
        }
        // A successful write must already be discoverable, even if the process stops immediately afterward.
        redisProvider.redis()
                .compose(redisAPI -> redisAPI.sadd(Arrays.asList(partitionRegistryKey, tag)))
                .onComplete(registered -> {
                    if (registered.failed()) {
                        log.error("Redis: could not register partition tag '{}' in storage {}", tag, storageIdentifier,
                                exceptionFactory.newException("redisAPI.sadd() failed", registered.cause()));
                        error(handler, "could not register partition: " + registered.cause().getMessage());
                        return;
                    }
                    super.put(path, etag, merge, expire, lockOwner, lockMode, lockExpire, storeCompressed, handler);
                });
    }

    @Override
    public void delete(String path, String lockOwner, LockMode lockMode, long lockExpire, boolean confirmCollectionDelete,
                       boolean deleteRecursive, final Handler<Resource> handler) {
        if (rejectAmbiguousPath(path, handler)) {
            return;
        }
        if (partitionContextFor(path).getTag() == null) {
            // Root ("/") has no partition tag to route a single tagged DELETE by (see
            // PartitionContext#forPath); scatter the recursive delete across every known partition instead.
            deleteAllPartitions(lockOwner, lockMode, lockExpire, confirmCollectionDelete, deleteRecursive, handler);
            return;
        }
        super.delete(path, lockOwner, lockMode, lockExpire, confirmCollectionDelete, deleteRecursive, handler);
    }

    /**
     * Handles a recursive DELETE targeting the root path ("/"). Root has no partition tag (see
     * {@link PartitionContext#forPath}), so there is no single tagged key to route a DELETE by; instead
     * this scatters the deletion across every partition tag ever registered in {@link #partitionRegistryKey}
     * (the same registry the cleanup uses) and gathers the results into a single outcome,
     * mirroring a plain (non-partitioned) DELETE's return semantics.
     */
    private void deleteAllPartitions(final String lockOwner, final LockMode lockMode, final long lockExpire,
                                     final boolean confirmCollectionDelete, final boolean deleteRecursive,
                                     final Handler<Resource> handler) {
        redisProvider.redis().onComplete(ev -> {
            if (ev.failed()) {
                log.error("Redis: deleteAllPartitions failed in storage {}", storageIdentifier,
                        exceptionFactory.newException(REDIS_PROVIDER_FAIL_MSG, ev.cause()));
                error(handler, REDIS_PROVIDER_FAIL_MSG);
                return;
            }
            var redisAPI = ev.result();
            redisAPI.smembers(partitionRegistryKey).onComplete(membersEv -> {
                if (membersEv.failed()) {
                    log.error("Redis: could not read partition registry '{}' in storage {}", partitionRegistryKey,
                            storageIdentifier, exceptionFactory.newException("redisAPI.smembers() failed", membersEv.cause()));
                    error(handler, "redisAPI.smembers() failed");
                    return;
                }
                List<String> tags = new ArrayList<>();
                if (membersEv.result() != null) {
                    membersEv.result().forEach(response -> tags.add(response.toString()));
                }
                if (tags.isEmpty()) {
                    notFound(handler);
                    return;
                }
                if (confirmCollectionDelete && !deleteRecursive) {
                    // Root is a collection: like del.lua, refuse before deleting anything. Deleting partition by
                    // partition would only refuse partitions being collections, but delete top-level documents.
                    resolveRootChildrenSequentially(redisAPI, tags, 0, new ArrayList<>(), handler, items -> {
                        if (items.isEmpty()) {
                            notFound(handler);
                        } else {
                            notEmpty(handler);
                        }
                    });
                    return;
                }
                deletePartitionsSequentially(tags, 0, lockOwner, lockMode, lockExpire,
                        confirmCollectionDelete, deleteRecursive, false, handler);
            });
        });
    }

    /**
     * Processes partition tags one at a time for a root DELETE (see {@link #deleteAllPartitions}).
     * {@code anyDeleted} tracks whether at least one partition actually had something deleted, so that
     * a root DELETE where every known partition turns out to already be empty still reports "not found"
     * like a plain DELETE of a non-existent resource would.
     *
     * <p><b>Stops at the first "interesting" (lock-rejected / silently-locked / notEmpty / error)
     * outcome</b> instead of continuing through the remaining tags: each partition tag is a separate Redis Cluster slot, so
     * there is no way to make this scattered delete atomic across all of them, but once one partition
     * has already refused to be deleted (e.g. {@code notEmpty} without {@code confirmCollectionDelete}),
     * ploughing on and destroying further, unrelated partitions anyway - while still reporting that
     * rejection back to the caller as if nothing had happened - would make the blast radius of a single
     * rejected root DELETE unbounded and silently data-destructive. Halting immediately keeps the
     * (still unavoidable) partial-deletion window limited to exactly the partitions already processed
     * strictly before the one that was rejected.</p>
     */
    private void deletePartitionsSequentially(final List<String> tags, final int index,
                                              final String lockOwner, final LockMode lockMode, final long lockExpire,
                                              final boolean confirmCollectionDelete, final boolean deleteRecursive,
                                              final boolean anyDeleted,
                                              final Handler<Resource> handler) {
        if (index >= tags.size()) {
            if (anyDeleted) {
                handler.handle(new Resource());
            } else {
                notFound(handler);
            }
            return;
        }
        String tag = tags.get(index);
        super.delete(partitionPath(tag), lockOwner, lockMode, lockExpire, confirmCollectionDelete, deleteRecursive,
                result -> {
                    if (result.rejected || result.error || isSilentlyLocked(result)) {
                        handler.handle(result);
                        return;
                    }
                    deletePartitionsSequentially(tags, index + 1, lockOwner, lockMode, lockExpire,
                            confirmCollectionDelete, deleteRecursive, anyDeleted || result.exists, handler);
                });
    }

    /**
     * Handles a GET targeting the root path ("/"). Root has no partition tag (see
     * {@link PartitionContext#forPath}), so - unlike every other GET - it cannot be answered by a single
     * tagged {@code get.lua} call: get.lua would need to read the single, global, untagged
     * {@code collectionsPrefix} root key, which is never populated in cluster mode (see
     * put-cluster.lua/del-cluster.lua) since writing to it would itself be a cross-slot access.
     * Instead, this lists every partition tag known to {@link #partitionRegistryKey} (the same registry
     * the cleanup uses) and, for each, checks with a plain (single-key, cluster-safe)
     * EXISTS whether it is itself a resource or a collection, assembling the aggregated result exactly
     * like get.lua would for a "TYPE_COLLECTION" listing.
     */
    private void getAllPartitionsAsRootCollection(final int offset, final int limit, final Handler<Resource> handler) {
        redisProvider.redis().onComplete(ev -> {
            if (ev.failed()) {
                log.error("Redis: getAllPartitionsAsRootCollection failed in storage {}", storageIdentifier,
                        exceptionFactory.newException(REDIS_PROVIDER_FAIL_MSG, ev.cause()));
                error(handler, REDIS_PROVIDER_FAIL_MSG);
                return;
            }
            var redisAPI = ev.result();
            redisAPI.smembers(partitionRegistryKey).onComplete(membersEv -> {
                if (membersEv.failed()) {
                    log.error("Redis: could not read partition registry '{}' in storage {}", partitionRegistryKey,
                            storageIdentifier, exceptionFactory.newException("redisAPI.smembers() failed", membersEv.cause()));
                    error(handler, "redisAPI.smembers() failed");
                    return;
                }
                List<String> tags = new ArrayList<>();
                if (membersEv.result() != null) {
                    membersEv.result().forEach(response -> tags.add(response.toString()));
                }
                if (tags.isEmpty()) {
                    notFound(handler);
                    return;
                }
                resolveRootChildrenSequentially(redisAPI, tags, 0, new ArrayList<>(), handler, items -> {
                    if (items.isEmpty()) {
                        notFound(handler);
                        return;
                    }
                    Collections.sort(items);
                    List<Resource> page = items;
                    // same as get.lua: the offset applies on its own, a limit of -1 means "all"
                    if (offset > -1) {
                        int from = Math.min(offset, page.size());
                        int to = limit > -1 ? from + Math.min(limit, page.size() - from) : page.size();
                        page = page.subList(from, to);
                    }
                    CollectionResource r = new CollectionResource();
                    r.items = new ArrayList<>(page);
                    handler.handle(r);
                });
            });
        });
    }

    /**
     * Resolves, for each registered partition tag, whether it is currently a resource or a collection
     * (or - for a stale/already fully-deleted tag - neither, in which case it is silently omitted from
     * the listing), using only single-key commands so no cross-slot access ever occurs. Like get.lua lists
     * the root collection, expired entries are omitted: a document whose expiration has passed, and a
     * collection without any child that has not expired yet.
     */
    private void resolveRootChildrenSequentially(final RedisAPI redisAPI, final List<String> tags, final int index,
                                                 final List<Resource> acc, final Handler<Resource> onError,
                                                 final Consumer<List<Resource>> onDone) {
        if (index >= tags.size()) {
            onDone.accept(acc);
            return;
        }
        String tag = tags.get(index);
        resolveRootChild(redisAPI, tag).onComplete(result -> {
            if (result.failed()) {
                log.error("Could not read partition '{}' in storage {}", tag, storageIdentifier, result.cause());
                error(onError, "Could not read root partition");
                return;
            }
            if (result.result() != null) {
                acc.add(result.result());
            }
            resolveRootChildrenSequentially(redisAPI, tags, index + 1, acc, onError, onDone);
        });
    }

    /** Only a successful lookup can establish that a partition is empty or expired. */
    private Future<Resource> resolveRootChild(RedisAPI redisAPI, String tag) {
        String taggedKey = ":{" + tag + "}";
        String resourceKey = redisResourcesPrefix + taggedKey;
        String displayName = PartitionContext.unescapeBraces(tag);
        String now = String.valueOf(System.currentTimeMillis());
        return redisAPI.exists(Collections.singletonList(resourceKey)).compose(exists -> {
            if (exists.toLong() > 0) {
                return redisAPI.zscore(expirableSetFor(taggedKey), resourceKey).map(score -> {
                    if (isExpired(score, now)) {
                        return null;
                    }
                    DocumentResource document = new DocumentResource();
                    document.name = displayName;
                    return document;
                });
            }
            return redisAPI.zcount(redisCollectionsPrefix + taggedKey, now, "+inf").map(count -> {
                if (count.toLong() == 0) {
                    return null;
                }
                CollectionResource collection = new CollectionResource();
                collection.name = displayName;
                return collection;
            });
        });
    }

    private static boolean isExpired(Response score, String now) {
        return score != null && Double.parseDouble(score.toString()) < Double.parseDouble(now);
    }

    /**
     * Runs the cleanup once per known partition tag (registered before writing),
     * since a partitioned {@code expirableSet} only tracks resources belonging to one partition/slot.
     * Results are aggregated into a single {@link DocumentResource} once every partition has been processed.
     *
     * <p><b>Note:</b> partitions are processed strictly sequentially (not concurrently) so that
     * {@code maxdel} can be enforced as a single shared budget across all partitions
     * (see {@link #cleanupPartitionsSequentially}), rather than being applied independently per partition
     * (which would allow up to {@code maxdel * numberOfPartitions} resources to be cleaned in one run).
     * This is an accepted trade-off: a cleanup run's total duration grows with the number of registered
     * partitions.</p>
     */
    @Override
    public void cleanupRecursive(final Handler<DocumentResource> handler, final long cleanedLastRun, final long maxdel,
                                 final int bulkSize) {
        redisProvider.redis().onComplete(ev -> {
            if (ev.failed()) {
                log.error("Redis: cleanupRecursive failed in storage {}", storageIdentifier,
                        exceptionFactory.newException(REDIS_PROVIDER_FAIL_MSG, ev.cause()));
                handler.handle(cleanupError(REDIS_PROVIDER_FAIL_MSG));
                return;
            }
            var redisAPI = ev.result();
            redisAPI.smembers(partitionRegistryKey).onComplete(membersEv -> {
                if (membersEv.failed()) {
                    log.error("Redis: could not read partition registry '{}' in storage {}", partitionRegistryKey,
                            storageIdentifier, exceptionFactory.newException("redisAPI.smembers() failed", membersEv.cause()));
                    handler.handle(cleanupError("redisAPI.smembers() failed"));
                    return;
                }
                List<String> tags = new ArrayList<>();
                if (membersEv.result() != null) {
                    membersEv.result().forEach(response -> tags.add(response.toString()));
                }
                if (maxdel > cleanedLastRun && !tags.isEmpty()) {
                    rotateCleanupStart(tags);
                }
                cleanupPartitionsSequentially(handler, tags, 0, maxdel, bulkSize, cleanedLastRun, 0, null);
            });
        });
    }

    // SMEMBERS has no stable ordering. Advance past the last starting tag even if that
    // partition was removed. Count-only requests must not consume a turn.
    private synchronized void rotateCleanupStart(List<String> tags) {
        Collections.sort(tags);
        if (lastCleanupStart != null) {
            int previous = Collections.binarySearch(tags, lastCleanupStart);
            int next = previous < 0 ? -previous - 1 : previous + 1;
            Collections.rotate(tags, -next);
        }
        lastCleanupStart = tags.get(0);
    }

    /**
     * Processes partition tags one at a time, sharing a single {@code maxdel} budget across all of them:
     * {@code totalCleaned} carries over from one partition to the next, and each partition is only allowed
     * to clean up {@code maxdel - totalCleaned} additional resources. Once the shared budget is exhausted,
     * remaining partitions are only zcounted (not cleaned) so {@code expiredResourcesLeft} in the final
     * result stays accurate. Continue after an error but report the first failure instead of partial totals.
     */
    private void cleanupPartitionsSequentially(final Handler<DocumentResource> handler, final List<String> tags,
                                               final int index, final long maxdel, final int bulkSize,
                                               final long totalCleaned, final int totalLeft,
                                               final DocumentResource firstFailure) {
        if (index >= tags.size()) {
            handler.handle(firstFailure != null ? firstFailure : cleanupResult(totalCleaned, totalLeft));
            return;
        }
        String tag = tags.get(index);
        String taggedExpirableSet = expirableSet + ":{" + tag + "}";
        long remainingBudget = maxdel - totalCleaned;

        BiConsumer<Long, Integer> onPartitionDone = (cleaned, left) ->
                cleanupPartitionsSequentially(handler, tags, index + 1, maxdel, bulkSize,
                        totalCleaned + cleaned, totalLeft + left, firstFailure);
        BiConsumer<DocumentResource, Long> onPartitionError = (failure, used) -> {
            log.warn("cleanup of partition '{}' failed in storage {}: {}, continuing with remaining partitions",
                    tag, storageIdentifier, failure.errorMessage);
            cleanupPartitionsSequentially(handler, tags, index + 1, maxdel, bulkSize, totalCleaned + used, totalLeft,
                    firstFailure != null ? firstFailure : failure);
        };

        if (remainingBudget <= 0) {
            // Shared budget already exhausted by previous partitions: don't clean this partition,
            // just zcount it so expiredResourcesLeft in the aggregated result stays accurate.
            zcountExpired(taggedExpirableSet, count -> onPartitionDone.accept(0L, count),
                    failure -> onPartitionError.accept(failure, 0L));
            return;
        }
        cleanupRecursive(taggedExpirableSet, onPartitionError, onPartitionDone, 0, remainingBudget, bulkSize);
    }

    /**
     * Counts the expired (but not yet cleaned) resources tracked by {@code expirableSetKey}.
     */
    private void zcountExpired(final String expirableSetKey, final Consumer<Integer> onDone,
                               final Handler<DocumentResource> onError) {
        redisProvider.redis().onComplete(ev -> {
            if (ev.failed()) {
                log.error("Redis: zcountExpired failed in storage {}", storageIdentifier,
                        exceptionFactory.newException(REDIS_PROVIDER_FAIL_MSG, ev.cause()));
                onError.handle(cleanupError(REDIS_PROVIDER_FAIL_MSG));
                return;
            }
            ev.result().zcount(expirableSetKey, "0", String.valueOf(System.currentTimeMillis())).onComplete(zcountEv -> {
                if (zcountEv.failed()) {
                    onError.handle(cleanupError(zcountEv.cause().getMessage()));
                    return;
                }
                Long result = zcountEv.result().toLong();
                onDone.accept(result != null && result.intValue() >= 0 ? result.intValue() : 0);
            });
        });
    }

    private DocumentResource cleanupError(String message) {
        DocumentResource r = new DocumentResource();
        r.invalid = r.rejected = r.error = true;
        r.errorMessage = message;
        return r;
    }

    private void notFound(Handler<Resource> handler) {
        Resource r = new Resource();
        r.exists = false;
        handler.handle(r);
    }

    private void notEmpty(Handler<Resource> handler) {
        Resource r = new Resource();
        r.error = true;
        r.errorMessage = "directory not empty. Use recursive=true parameter to delete";
        handler.handle(r);
    }

    private void error(Handler<Resource> handler, String errorMessage) {
        Resource r = new Resource();
        r.error = true;
        r.errorMessage = errorMessage;
        handler.handle(r);
    }
}
