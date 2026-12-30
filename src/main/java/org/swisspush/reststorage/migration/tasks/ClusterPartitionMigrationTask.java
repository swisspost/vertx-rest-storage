package org.swisspush.reststorage.migration.tasks;

import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import io.vertx.redis.client.RedisAPI;
import io.vertx.redis.client.Response;
import org.apache.commons.codec.binary.Hex;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.swisspush.reststorage.lock.impl.RedisBasedLock;
import org.swisspush.reststorage.redis.RedisProvider;
import org.swisspush.reststorage.redis.RedisUtils;
import org.swisspush.reststorage.redis.cluster.PartitionContext;
import org.swisspush.reststorage.redis.cluster.RedisClusterStorage;
import org.swisspush.reststorage.util.ModuleConfiguration;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.ToLongFunction;

import static java.lang.Math.min;

/**
 * Copies an existing rest-storage keyspace from a non-cluster Redis using the plain key layout of
 * {@code RedisStorage} ({@code storageType: "redis"}) into a Redis (Cluster) using the hash-tagged key layout of
 * {@link RedisClusterStorage} ({@code storageType: "rediscluster"}).
 *
 * <p>{@code RestStorageMod} runs this task on startup when {@code storageType} is {@code rediscluster} and a
 * {@code clusterMigrationSource} is configured, before the {@link RedisClusterStorage} is created. In dry-run
 * mode it calls {@link #dryRun()} directly and leaves storage disabled. A live copy requires stopping all
 * source writers and setting {@link ModuleConfiguration#clusterMigrationSourceStopped(boolean)}.</p>
 *
 * <h2>What it writes to the target</h2>
 * <p>With the default key prefixes (explicitly configured ones are kept, see
 * {@link ModuleConfiguration#toNonClusterKeyLayoutConfiguration()}):</p>
 * <table>
 *   <caption>Key layout source/target</caption>
 *   <tr><th>Key</th><th>Source</th><th>Target</th></tr>
 *   <tr><td>resource</td><td>{@code rest-storage:resources:project:a}</td><td>{@code rest-storage:cluster:resources:{project}:a}</td></tr>
 *   <tr><td>collection</td><td>{@code rest-storage:collections:project:a}</td><td>{@code rest-storage:cluster:collections:{project}:a}</td></tr>
 *   <tr><td>lock</td><td>{@code rest-storage:locks:project:a}</td><td>{@code rest-storage:cluster:locks:{project}:a}</td></tr>
 *   <tr><td>delta resource</td><td>{@code delta:resources:project:a}</td><td>{@code delta:cluster:resources:{project}:a}</td></tr>
 *   <tr><td>delta ETag</td><td>{@code delta:etags:project:a}</td><td>{@code delta:cluster:etags:{project}:a}</td></tr>
 *   <tr><td>expirable</td><td>one global ZSET {@code rest-storage:expirable}</td>
 *       <td>one ZSET per partition {@code rest-storage:cluster:expirable:{project}}, members rewritten</td></tr>
 *   <tr><td>root collection</td><td>ZSET {@code rest-storage:collections}</td>
 *       <td><i>not copied</i>; its members seed the partition registry</td></tr>
 *   <tr><td>partition registry</td><td>&mdash;</td><td>SET {@code rest-storage:cluster:locks-partitions}</td></tr>
 * </table>
 *
 * <h2>How keys are copied</h2>
 * <p>Each key is read with {@code DUMP}/{@code PTTL} from the source and written with {@code RESTORE ... REPLACE}
 * under its tagged name to the target. This works across hash slots and nodes, keeps the value (which may be
 * gzip-compressed binary) byte-for-byte, and accounts for transfer time when restoring expiring keys.
 * Synchronize the source and target Redis clocks. The target must support the source DUMP format.</p>
 *
 * <p>Switching back to plain Redis reads the original keys. Changes made on the cluster after the copy
 * are not synchronized back. On a shared Redis the two key spaces must be disjoint. A document at the
 * bare resources prefix cannot be represented on the cluster and prevents the copy.</p>
 *
 * <h2>Batching</h2>
 * <p>SCAN and ZSCAN request {@link #SCAN_COUNT} entries per page. The task waits for each batch of at most
 * {@link #BATCH_SIZE} operations, subject to the configured byte limit. The read-only preflight estimates
 * memory on every primary. The owner checks each batch and verifies the destination before publishing
 * completion. It also retains the partition tags and per-slot write permits for this run.</p>
 *
 * <h2>Completion flag and lock</h2>
 * <p>Once the copy finishes successfully, a permanent completion flag
 * {@code rest-storage:migration:{<target resources prefix>}:tasks:cluster-partition-migration:done} is set on the
 * target, so every target key namespace is migrated on its own. Every subsequent {@link #run(MigrationLease)}
 * (e.g. after a restart with {@code clusterMigrationSource} still configured) checks that flag first and skips the
 * whole copy if all six target prefixes match. A failure can leave a permanent lock marker that requires operator intervention.</p>
 *
 * <p>{@link MigrationWriteGuard} verifies ownership and fences each destination slot. An interrupted copy
 * leaves a pending journal so the next owner can revoke its permissions before writing any data.</p>
 */
public class ClusterPartitionMigrationTask implements Task {

    private static final Logger log = LoggerFactory.getLogger(ClusterPartitionMigrationTask.class);

    private static final String TASK_KEY = "cluster-partition-migration";
    /** All keys of the migration itself live below this prefix, for both key layouts. */
    private static final String MIGRATION_KEY_PREFIX = "rest-storage:migration:";
    private static final String COMPLETION_SUFFIX = "}:tasks:" + TASK_KEY + ":done";
    private static final String FULL_RESTART_REQUIRED = "Cluster migration requires a full stop and restart. "
            + "Rolling migration is unsafe. Stop all old instances, cleanup jobs and other source writers, "
            + "then set clusterMigrationSourceStopped=true for the migration.";
    private static final int SCAN_COUNT = 1000;
    /** Max number of keys/entries copied concurrently for one SCAN/ZSCAN page. */
    private static final int BATCH_SIZE = 50;
    /** Largest magnitude a {@code double} can still represent every integer up to, i.e. 2^53. */
    private static final double MAX_EXACT_INTEGRAL_DOUBLE = 9007199254740992.0;
    // Redis before 7 has no PEXPIRETIME. Sample the TTL and the source clock in one read-only script.
    private static final String EXPIRY_TIME_SCRIPT =
            "local ttl = redis.call('PTTL', KEYS[1]) " +
            "if ttl <= 0 then return ttl end " +
            "local now = redis.call('TIME') " +
            "return now[1] * 1000 + math.floor(now[2] / 1000) + ttl";
    // Check the deadline on the destination, after any delay in the client queue or network.
    // Use a relative RESTORE TTL for Redis 4. Zero is reserved for persistent keys.
    private static final String RESTORE_SCRIPT =
            "local payload = string.gsub(ARGV[3], '%x%x', function(hex) return string.char(tonumber(hex, 16)) end) " +
            "local ttl = tonumber(ARGV[2]) " +
            "if ttl > 0 then " +
            "  local now = redis.call('TIME') " +
            "  ttl = ttl - (now[1] * 1000 + math.floor(now[2] / 1000)) " +
            "  if ttl <= 0 then return 0 end " +
            "end " +
            "redis.call('RESTORE', KEYS[1], ttl, payload, 'REPLACE') " +
            // RESTORE cannot clear an old application deadline stored separately in a sorted set.
            "if KEYS[3] then redis.call('ZREM', KEYS[3], KEYS[1]) end " +
            "return 1";
    private static final String EXPIRE_SCRIPT = "return redis.call('ZADD', KEYS[1], ARGV[2], ARGV[3])";
    private static final String REGISTER_SCRIPT = "return redis.call('SADD', KEYS[1], unpack(ARGV, 2))";

    private final RedisProvider sourceProvider;
    private final RedisProvider targetProvider;
    private final KeyPrefixes sourcePrefixes;
    private final KeyPrefixes targetPrefixes;
    private final String partitionRegistryKey;
    private final String lockKey;
    /** Permanent completion record containing the six effective target prefixes. */
    private final String doneKey;
    private final String overlap;
    private final MigrationMemoryGuard.Settings memorySettings;
    private final boolean sourceStopped;
    // A prepared plan retains the initial eviction counters across lock acquisition. Direct connections
    // are closed after preflight, including when another owner wins the race and run() is never called.
    private volatile MigrationMemoryGuard prepared;

    /**
     * The Redis key prefixes of one side of the copy.
     */
    public static final class KeyPrefixes {
        final String resources;
        final String collections;
        final String deltaResources;
        final String deltaEtags;
        final String expirable;
        final String lock;

        public KeyPrefixes(String resources, String collections, String deltaResources, String deltaEtags,
                           String expirable, String lock) {
            this.resources = resources;
            this.collections = collections;
            this.deltaResources = deltaResources;
            this.deltaEtags = deltaEtags;
            this.expirable = expirable;
            this.lock = lock;
        }

        public static KeyPrefixes of(ModuleConfiguration config) {
            // A trailing slash is stripped along with the URL prefix. The old HTTP handler then
            // writes e.g. "docsteam:item", outside the "docs:*" namespace scanned by migration.
            String url = config.getPrefix();
            if (url != null && url.endsWith("/") && !url.equals("/")) {
                throw new IllegalArgumentException("URL prefix must not end with '/' except at root. "
                        + "Check for legacy keys missing the separator before changing the prefix.");
            }
            return new KeyPrefixes(config.getResourcesPrefix(), config.getCollectionsPrefix(),
                    config.getDeltaResourcesPrefix(), config.getDeltaEtagsPrefix(), config.getExpirablePrefix(),
                    config.getLockPrefix());
        }

        // Bind completion to the whole layout, including the lock namespace and its partition registry.
        String completion() {
            return new JsonObject().put("version", 1).put("resourcesPrefix", resources)
                    .put("collectionsPrefix", collections).put("deltaResourcesPrefix", deltaResources)
                    .put("deltaEtagsPrefix", deltaEtags).put("expirablePrefix", expirable)
                    .put("lockPrefix", lock).encode();
        }

        List<String> all() {
            return Arrays.asList(resources, collections, deltaResources, deltaEtags, expirable, lock);
        }
    }

    /**
     * Convenience constructor reading the source with the
     * {@link ModuleConfiguration#toNonClusterKeyLayoutConfiguration() non-cluster key prefixes} of the given
     * configuration.
     *
     * @param sourceProvider the non-cluster Redis holding the data in the plain key layout
     * @param targetProvider the Redis (Cluster) to copy the data to; may be the very same provider as
     *                       {@code sourceProvider}
     * @param targetConfig   the configuration the {@link RedisClusterStorage} is (or will be) configured with
     */
    public ClusterPartitionMigrationTask(RedisProvider sourceProvider, RedisProvider targetProvider,
                                         ModuleConfiguration targetConfig) {
        this(sourceProvider, targetProvider, targetConfig.toNonClusterKeyLayoutConfiguration(), targetConfig);
    }

    /**
     * @param sourceConfig the configuration the source keys were written with ({@code storageType: "redis"})
     * @param targetConfig the configuration the {@link RedisClusterStorage} is (or will be) configured with
     */
    public ClusterPartitionMigrationTask(RedisProvider sourceProvider, RedisProvider targetProvider,
                                         ModuleConfiguration sourceConfig, ModuleConfiguration targetConfig) {
        this(sourceProvider, targetProvider, KeyPrefixes.of(sourceConfig), KeyPrefixes.of(targetConfig), targetConfig);
    }

    /**
     * Uses the safe defaults for a preview. To run a live copy, pass the confirmed target configuration
     * to the five-argument constructor.
     *
     * @throws IllegalArgumentException if target prefixes overlap each other, or overlap a source prefix
     *                                  when using the same provider
     */
    public ClusterPartitionMigrationTask(RedisProvider sourceProvider, RedisProvider targetProvider,
                                         KeyPrefixes sourcePrefixes, KeyPrefixes targetPrefixes) {
        this(sourceProvider, targetProvider, sourcePrefixes, targetPrefixes, new ModuleConfiguration());
    }

    /** Explicit prefixes and target settings, including the full-stop confirmation for a live copy. */
    public ClusterPartitionMigrationTask(RedisProvider sourceProvider, RedisProvider targetProvider,
                                         KeyPrefixes sourcePrefixes, KeyPrefixes targetPrefixes,
                                         ModuleConfiguration config) {
        sourceStopped = config.isClusterMigrationSourceStopped();
        memorySettings = new MigrationMemoryGuard.Settings(config);
        List<String> targets = checkedTargetPrefixes(targetPrefixes);
        String conflict = findOverlap(sourcePrefixes, targets);
        if (sourceProvider == targetProvider && conflict != null) {
            throw new IllegalArgumentException(conflict);
        }
        // Only a new in-place copy needs the additional legacy-path check. A completed copy
        // can still restart under its registered prefixes without writing to the source again.
        overlap = conflict != null ? conflict : findRelativePathOverlap(sourcePrefixes, targets);
        this.sourceProvider = sourceProvider;
        this.targetProvider = targetProvider;
        this.sourcePrefixes = sourcePrefixes;
        this.targetPrefixes = targetPrefixes;
        this.partitionRegistryKey = RedisClusterStorage.partitionRegistryKey(targetPrefixes.lock);
        this.lockKey = lockKey(targetPrefixes.resources);
        this.doneKey = doneKey(targetPrefixes.resources);
    }

    /**
     * The key of the {@code MigrateTool} lock this task has to be run under for a target configured with
     * {@code targetConfig}. Every target key namespace (identified by its resources prefix) has its own lock and
     * completion flag, so migrating one namespace does not make another one skip its migration. Both keys share a
     * hash tag, so the completion flag can be set atomically with checking the lock, also on a Redis Cluster.
     */
    public static String lockKey(ModuleConfiguration targetConfig) {
        return lockKey(targetConfig.getResourcesPrefix());
    }

    private static String lockKey(String targetResourcesPrefix) {
        return migrationKeyPrefix(targetResourcesPrefix) + "lock";
    }

    private static String doneKey(String targetResourcesPrefix) {
        return migrationKeyPrefix(targetResourcesPrefix) + "tasks:" + TASK_KEY + ":done";
    }

    static boolean isCompletionKey(String key) {
        return key.startsWith(MIGRATION_KEY_PREFIX + "{") && key.endsWith(COMPLETION_SUFFIX);
    }

    // A deployment upgrading from a pre-registry release may have changed resourcesPrefix,
    // which also changes the key used by startupState(). Check other records discovered by SCAN.
    static KeyPrefixes completedLayout(String key, Response value) {
        try {
            JsonObject record = new JsonObject(value.toString());
            KeyPrefixes prefixes = new KeyPrefixes(record.getString("resourcesPrefix"), record.getString("collectionsPrefix"),
                    record.getString("deltaResourcesPrefix"), record.getString("deltaEtagsPrefix"),
                    record.getString("expirablePrefix"), record.getString("lockPrefix"));
            if (prefixes.completion().equals(value.toString()) && key.equals(doneKey(prefixes.resources))) {
                return prefixes;
            }
        } catch (RuntimeException invalid) {
            throw new IllegalStateException(layoutMismatch(key), invalid);
        }
        throw new IllegalStateException(layoutMismatch(key));
    }

    /**
     * {@code rest-storage:migration:{<target resources prefix>}:}, with {@code %}, <code>{</code> and
     * <code>}</code> of the prefix percent-encoded, so the hash tag always spans the whole prefix.
     */
    private static String migrationKeyPrefix(String targetResourcesPrefix) {
        return MIGRATION_KEY_PREFIX + "{" + namespace(targetResourcesPrefix) + "}:";
    }

    private static String namespace(String targetResourcesPrefix) {
        String namespace = targetResourcesPrefix.replace("%", "%25").replace("{", "%7B").replace("}", "%7D");
        if (namespace.isEmpty()) {
            // an empty hash tag would not be one, the keys could then end up in different slots
            namespace = "%";
        }
        return namespace;
    }

    private static String pendingKey(String targetResourcesPrefix) {
        return migrationKeyPrefix(targetResourcesPrefix) + "tasks:" + TASK_KEY + ":pending";
    }

    static boolean overlaps(String a, String b) {
        return a.equals(b) || a.startsWith(b + ":") || b.startsWith(a + ":");
    }

    // Two writes to the same target can both look safe in a read-only preview on an empty Redis.
    // Validate the layout before acquiring a lock, even when the source is on another server.
    private static List<String> checkedTargetPrefixes(KeyPrefixes prefixes) {
        List<String> targets = new ArrayList<>(prefixes.all());
        // Redis takes the first opening brace in the key. Even an unmatched one in a prefix
        // would hide the partition tag and route the document away from its indexes.
        for (String prefix : targets) {
            if (prefix.contains("{")) {
                throw new IllegalArgumentException("Target key prefix '" + prefix
                        + "' contains '{' and overrides the partition hash tag.");
            }
        }
        targets.add(RedisClusterStorage.partitionRegistryKey(prefixes.lock));
        targets.add(MIGRATION_KEY_PREFIX.substring(0, MIGRATION_KEY_PREFIX.length() - 1));
        String cleanup = RedisBasedLock.CLUSTER_STORAGE_PREFIX;
        targets.add(cleanup.substring(0, cleanup.length() - 1));
        for (int i = 0; i < targets.size(); i++) {
            for (int j = i + 1; j < targets.size(); j++) {
                if (overlaps(targets.get(i), targets.get(j))) {
                    throw new IllegalArgumentException("Target key prefix '" + targets.get(i)
                            + "' overlaps target key prefix '" + targets.get(j) + "'. Use disjoint target prefixes.");
                }
            }
        }
        return targets;
    }

    /**
     * When copying within the same Redis, the target keys must never be source keys as well: a target key could
     * otherwise overwrite a different, not yet copied source key (e.g. with identical prefixes, resource
     * {@code /team/item} is copied to {@code <prefix>:{team}:item}, which is the source key of resource
     * <code>/{team}/item</code>), and the source SCAN would pick up the copies again. So no target key prefix
     * may be equal to a source key prefix, nor be a {@code :}-separated prefix of one or vice versa.
     */
    private static String findOverlap(KeyPrefixes sourcePrefixes, List<String> targets) {
        for (String target : targets) {
            for (String source : sourcePrefixes.all()) {
                if (overlaps(target, source)) {
                    return "Target key prefix '" + target + "' overlaps source key prefix '" + source
                            + "'. Use disjoint prefixes when migrating on one Redis.";
                }
            }
        }
        return null;
    }

    // An old relative path "Cluster/{team}/item" under "tenant" already owns the proposed
    // destination "tenantCluster:{team}:item". The global expiry index has no path suffix.
    private static String findRelativePathOverlap(KeyPrefixes source, List<String> targets) {
        for (String prefix : List.of(source.resources, source.collections, source.deltaResources,
                source.deltaEtags, source.lock)) {
            for (String target : targets) {
                if (!prefix.isEmpty() && target.startsWith(prefix)) {
                    return "Target key prefix '" + target + "' starts with source key prefix '" + prefix
                            + "'. Choose disjoint prefixes to preserve legacy relative paths on the same Redis.";
                }
            }
        }
        return null;
    }

    /**
     * Check source slot coverage and any ambiguous key prefixes before taking the lock. Different host names,
     * Sentinel names and provider objects may point to the same Redis. A completed copy needs no source.
     */
    public Future<Void> validateSource() {
        return targetProvider.redis().compose(target -> isAlreadyDone(target).compose(done -> done
                ? Future.succeededFuture()
                : sourceProvider.redis().compose(source -> checkServers(source, target)).mapEmpty()));
    }

    private Future<Boolean> needsCopy(RedisAPI target) {
        return exists(target, lockKey).compose(locked -> locked
                ? Future.succeededFuture(false) : isAlreadyDone(target).map(done -> !done));
    }

    @Override
    public Future<Boolean> preflight() {
        prepared = null;
        return targetProvider.redis().compose(target -> needsCopy(target).compose(needed -> {
            if (!needed) {
                return Future.succeededFuture(false);
            }
            // Old releases do not participate in our lease. Even an idle source may accept
            // writes after the last verification pass, so require an explicit maintenance window.
            if (!sourceStopped) {
                return Future.failedFuture(FULL_RESTART_REQUIRED);
            }
            return sourceProvider.redis().compose(source -> checkServers(source, target)
                    .compose(v -> plan(source, target)))
                    // Another instance can start or complete while we scan. Its copy consumes memory
                    // already accounted for in our plan. In that case wait for verified completion.
                    .transform(result -> needsCopy(target).compose(stillNeeded -> {
                        if (!stillNeeded) {
                            return Future.succeededFuture(false);
                        }
                        if (result.failed()) {
                            return Future.failedFuture(result.cause());
                        }
                        prepared = result.result();
                        return Future.succeededFuture(true);
                    }));
        }));
    }

    private Future<MigrationMemoryGuard> plan(RedisAPI source, RedisAPI target) {
        return MigrationMemoryGuard.discover(memorySettings, targetProvider, target).compose(memory ->
                memory.checkPlan()
                        .compose(v -> new Estimate(source, memory).estimate())
                        .compose(v -> memory.checkPlan())
                        .map(memory)
                        .eventually(memory::close));
    }

    private Future<ClusterLayoutRegistry> checkServers(RedisAPI source, RedisAPI target) {
        // The untagged registry key becomes the hash tag of its migration permit. A closing
        // brace would truncate that tag and make the guarded SADD fail after copying the data.
        if (targetPrefixes.lock.contains("}")) {
            return Future.failedFuture("Target lockPrefix cannot contain '}' during cluster migration");
        }
        return MigrationTopology.verifySource(source).compose(v -> sourceProvider == targetProvider
                ? Future.succeededFuture(true)
                : serverId(source).compose(a -> serverId(target).map(a::equals))).compose(inPlace -> {
            if (inPlace && overlap != null) {
                return Future.failedFuture(overlap);
            }
            ClusterLayoutRegistry registry = ClusterLayoutRegistry.copy(targetPrefixes, sourcePrefixes, inPlace);
            // Changing resourcesPrefix also changes doneKey. Check older namespaces even when
            // the target already has some registered layouts, before locking and again under lease.
            return registry.isRegistered(target).compose(registered -> MigrationTopology.scanPrimaries(
                    targetProvider, target, MIGRATION_KEY_PREFIX + "{*" + COMPLETION_SUFFIX,
                    keys -> registry.verifyCompletions(target, keys))).map(registry);
        });
    }

    private Future<String> serverId(RedisAPI api) {
        return api.info(List.of("server")).map(response -> response.toString().lines()
                .filter(line -> line.startsWith("run_id:")).map(line -> line.substring("run_id:".length()).trim())
                .filter(id -> !id.isEmpty()).findFirst()
                .orElseThrow(() -> new IllegalStateException("Cannot verify Redis server identities.")));
    }

    @Override
    public String getTaskKey() {
        return TASK_KEY;
    }

    private static long elapsedMs(long startedNanos) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedNanos);
    }

    @Override
    public Future<Boolean> run(MigrationLease lease) {
        if (!lockKey.equals(lease.lockKey())) {
            log.error("Cluster partition migration must run under the lock '{}', not '{}'", lockKey, lease.lockKey());
            return Future.succeededFuture(false);
        }
        long startedNanos = System.nanoTime();
        log.info("Starting cluster partition migration");
        return targetProvider.redis().compose(target -> isAlreadyDone(target).compose(done -> {
            if (done) {
                log.info("Cluster partition migration already marked done ('{}' exists), skipping, elapsedMs={}",
                        doneKey, elapsedMs(startedNanos));
                return Future.succeededFuture(true);
            }
            if (!sourceStopped) {
                return Future.failedFuture(FULL_RESTART_REQUIRED);
            }
            MigrationMemoryGuard previous = prepared;
            prepared = null;
            return sourceProvider.redis().compose(source -> checkServers(source, target).compose(registry -> {
                Future<MigrationMemoryGuard> capacity = previous == null ? plan(source, target) : Future.succeededFuture(previous);
                return capacity.compose(memory -> memory.checkPlan()
                        .compose(v -> new Copy(source, target, lease, memory).run(startedNanos, registry))
                        .eventually(memory::close));
            }));
        })).otherwise(err -> {
            log.error("Cluster partition migration failed, elapsedMs={}", elapsedMs(startedNanos), err);
            return false;
        });
    }

    @Override
    public Future<Boolean> isDone() {
        return targetProvider.redis().compose(target -> isAlreadyDone(target));
    }

    /**
     * Preview the same source scan and destination mapping as a real copy, without acquiring a lock
     * or issuing any writes. Invoke directly, outside MigrateTool. Counts are estimates if either
     * database changes during the scan.
     * A completed namespace skips source access, just as it does during normal startup.
     * Every successful report includes {@code elapsedMs} measured from the start of this call.
     */
    public Future<JsonObject> dryRun() {
        long startedNanos = System.nanoTime();
        return targetProvider.redis().compose(target -> exists(target, lockKey).compose(locked -> {
            if (locked) {
                return Future.failedFuture("Cannot preview a running or failed migration. Check " + lockKey);
            }
            return isAlreadyDone(target).compose(done -> {
                if (done) {
                    return Future.succeededFuture(new JsonObject().put("alreadyDone", true).put("keys", 0L));
                }
                return sourceProvider.redis().compose(source -> checkServers(source, target)
                        .compose(v -> MigrationMemoryGuard.discover(memorySettings, targetProvider, target))
                        .compose(memory -> memory.refresh()
                                .compose(v -> new Preview(source, target, memory).run())
                                .eventually(memory::close)));
            });
        })).map(report -> report.put("elapsedMs", elapsedMs(startedNanos)));
    }

    // Read the owner, completion flag and journal in the same slot to avoid a race at lock release.
    private static final String STARTUP_STATE =
            "local owner = redis.call('GET', KEYS[1]) " +
            "if owner and string.sub(owner, -7) == ':FAILED' then return 'failed' end " +
            "local done = redis.call('GET', KEYS[2]) " +
            "if done then if done ~= ARGV[1] then return 'mismatch' end return 'done' end " +
            "if owner then return 'running' end " +
            "if redis.call('EXISTS', KEYS[3]) == 1 then return 'interrupted' end " +
            "return 'empty'";

    /** Check without waiting when used outside a Vert.x deployment. */
    public static Future<Void> verifyNoUnmigratedData(RedisProvider provider, ModuleConfiguration config) {
        return verifyNoUnmigratedData(null, provider, config);
    }

    /** A source-less node must also wait for a copy started by another node in the same namespace. */
    public static Future<Void> verifyNoUnmigratedData(Vertx vertx, RedisProvider provider, ModuleConfiguration config) {
        KeyPrefixes layout = KeyPrefixes.of(config);
        return provider.redis().compose(redis -> {
            List<String> targets = checkedTargetPrefixes(layout);
            return startupState(redis, layout).compose(state -> {
                if (!"empty".equals(state)) {
                    return awaitCompletion(vertx, redis, layout, state);
                }
                // A registered tag alone cannot prove ownership of a literal plain key such as
                // rest-storage:resources:{team}:item. Only a matching completion record can
                // establish that a separate-source copy intentionally reused the plain prefixes.
                KeyPrefixes defaults = KeyPrefixes.of(new ModuleConfiguration()
                        .storageType(ModuleConfiguration.StorageType.redis));
                String overlap = findOverlap(defaults, targets);
                if (overlap != null) {
                    return Future.failedFuture("Cannot rule out unmigrated data without a migration record. " + overlap);
                }
                // SCAN can take time. If a copy started meanwhile, its outcome takes precedence
                // over the (possibly partial) layout observed during the inspection.
                KeyPrefixes inferred = KeyPrefixes.of(config.toNonClusterKeyLayoutConfiguration());
                Future<Void> inspection = new UnmigratedDataCheck(redis, defaults, inferred, layout).verify(provider);
                return inspection.transform(result -> startupState(redis, layout).compose(current ->
                        "empty".equals(current) ? inspection : awaitCompletion(vertx, redis, layout, current)));
            });
        });
    }

    /** Bind all six prefixes before a service can register a handler or schedule cleanup. */
    public static Future<Void> registerLayout(RedisProvider provider, ModuleConfiguration config) {
        KeyPrefixes layout = KeyPrefixes.of(config);
        return provider.redis().compose(redis -> startupState(redis, layout).compose(state -> {
            if (!"empty".equals(state) && !"done".equals(state)) {
                return Future.failedFuture("Migration state changed before startup: " + state);
            }
            if ("empty".equals(state) && config.getClusterMigrationSource() != null) {
                return Future.failedFuture("Migration completion record disappeared before startup");
            }
            return ClusterLayoutRegistry.startup(layout, "done".equals(state)).register(redis, null);
        }));
    }

    private static Future<String> startupState(RedisAPI redis, KeyPrefixes layout) {
        String prefix = layout.resources;
        return redis.eval(List.of(STARTUP_STATE, "3", lockKey(prefix), doneKey(prefix), pendingKey(prefix),
                layout.completion())).map(Response::toString);
    }

    private static Future<Void> awaitCompletion(Vertx vertx, RedisAPI redis, KeyPrefixes layout, String state) {
        Promise<Void> ready = Promise.promise();
        checkCompletion(vertx, redis, layout, state, ready);
        return ready.future();
    }

    private static void checkCompletion(Vertx vertx, RedisAPI redis, KeyPrefixes layout, String state, Promise<Void> ready) {
        if ("done".equals(state)) {
            ready.complete();
        } else if ("mismatch".equals(state)) {
            ready.fail(layoutMismatch(doneKey(layout.resources)));
        } else if ("running".equals(state) && vertx != null) {
            vertx.setTimer(500, id -> startupState(redis, layout).onFailure(ready::fail)
                    .onSuccess(next -> checkCompletion(vertx, redis, layout, next, ready)));
        } else {
            ready.fail("Cluster partition migration for '" + layout.resources + "' has not completed (" + state
                    + "). Check clusterMigrationSource and the migration lock");
        }
    }

    private static String layoutMismatch(String key) {
        return "Target prefixes do not match the migration completion record at " + key
                + " or it predates prefix validation. Verify all six original target prefixes before startup.";
    }

    private Future<Boolean> isAlreadyDone(RedisAPI redis) {
        return redis.get(doneKey).map(value -> {
            if (value != null && !targetPrefixes.completion().equals(value.toString())) {
                throw new IllegalStateException(layoutMismatch(doneKey));
            }
            return value != null;
        });
    }

    private static Future<Boolean> exists(RedisAPI redisAPI, String key) {
        return redisAPI.exists(Collections.singletonList(key)).map(resp -> resp != null && resp.toInteger() > 0);
    }

    private static final class Expiry {
        final String index;
        final String member;
        final String score;
        final long bytes;

        Expiry(String index, String member, String score) {
            this.index = index;
            this.member = member;
            this.score = score;
            this.bytes = MigrationMemoryGuard.size(index) + MigrationMemoryGuard.size(member) + score.length();
        }
    }

    static final class SourceKey {
        final String name;
        final String target;
        final String expiryIndex;
        final long bytes;

        SourceKey(String name, String target, String expiryIndex, long bytes) {
            this.name = name;
            this.target = target;
            this.expiryIndex = expiryIndex;
            this.bytes = bytes;
        }
    }

    /** Source discovery and key mapping are identical for the preview and the guarded copy. */
    private abstract class Scan {
        final RedisAPI source;
        // Updated from callbacks of both the source and the target connection, which may run on different threads.
        final Set<String> tags = Collections.synchronizedSet(new LinkedHashSet<>());
        final AtomicLong keys = new AtomicLong();
        final AtomicLong vanished = new AtomicLong();
        final AtomicLong expirableEntries = new AtomicLong();
        final AtomicLong skippedExpirations = new AtomicLong();
        final JsonObject keysByType = new JsonObject();

        Scan(RedisAPI source) {
            this.source = source;
        }

        /** Returns false if the key expired while in transit. */
        abstract Future<Boolean> processKey(SourceKey key, AtomicLong payloadBytes);
        abstract Future<Void> processExpiry(Expiry entry);

        final Future<Void> scan() {
            return exists(source, sourcePrefixes.resources)
                    .compose(root -> root ? Future.<Void>failedFuture("Cannot migrate a document at '/'. "
                            + "Move the root document to a named path before migration.") : Future.succeededFuture())
                    .compose(v -> copyKeySpace("resources", sourcePrefixes.resources, targetPrefixes.resources))
                    .compose(v -> copyKeySpace("collections", sourcePrefixes.collections, targetPrefixes.collections))
                    .compose(v -> copyKeySpace("deltaResources", sourcePrefixes.deltaResources, targetPrefixes.deltaResources))
                    .compose(v -> copyKeySpace("deltaEtags", sourcePrefixes.deltaEtags, targetPrefixes.deltaEtags))
                    .compose(v -> copyKeySpace("locks", sourcePrefixes.lock, targetPrefixes.lock))
                    .compose(v -> copyExpirableSet())
                    .compose(v -> collectRootCollectionTags());
        }

        // ------------------------------------------------------------------
        // key spaces (resources / collections / delta / locks)
        // ------------------------------------------------------------------

        private Future<Void> copyKeySpace(String type, String sourcePrefix, String targetPrefix) {
            long before = keys.get();
            return scanAndProcess(source, RedisUtils.escapeRedisGlob(sourcePrefix) + ":*",
                    page -> inGroups(page, group -> measure(group, sourcePrefix, targetPrefix)))
                    .map(v -> {
                        keysByType.put(type, keys.get() - before);
                        return null;
                    });
        }

        // Size a bounded group before fetching any DUMPs. Large values cannot fill all 50 pipeline slots.
        private Future<Void> measure(List<String> group, String sourcePrefix, String targetPrefix) {
            List<Future<SourceKey>> reads = new ArrayList<>();
            for (String key : group) {
                if (!key.startsWith(sourcePrefix + ":")) {
                    continue;
                }
                PartitionContext ctx = PartitionContext.forPath(key.substring(sourcePrefix.length()), targetPrefixes.expirable);
                if (ctx.getTag() == null) {
                    return Future.failedFuture("Source key has no partition: " + key);
                }
                tags.add(ctx.getTag());
                reads.add(source.memory(List.of("USAGE", key, "SAMPLES", "0")).map(size -> {
                    if (size == null) {
                        vanished.incrementAndGet();
                        return null;
                    }
                    if (size.toLong() <= 0) {
                        throw new IllegalStateException("Invalid MEMORY USAGE for " + key);
                    }
                    String index = targetPrefix.equals(targetPrefixes.resources) ? ctx.getExpirableSetKey() : null;
                    return new SourceKey(key, targetPrefix + ctx.getKey(), index, size.toLong());
                }));
            }
            return Future.join(reads).compose(v -> {
                List<SourceKey> measured = new ArrayList<>(reads.size());
                for (Future<SourceKey> read : reads) {
                    if (read.result() != null) {
                        measured.add(read.result());
                    }
                }
                return byteGroups(measured, BATCH_SIZE, key -> key.bytes, this::processBatch);
            });
        }

        Future<Void> processBatch(List<SourceKey> batch) {
            AtomicLong payloadBytes = new AtomicLong();
            return forEachBatched(batch, key -> processKey(key, payloadBytes).map(copied -> {
                (copied ? keys : vanished).incrementAndGet();
                return null;
            }));
        }

        Future<Boolean> readPayload(SourceKey key, AtomicLong payloadBytes,
                                    BiFunction<Boolean, byte[], Future<Boolean>> process) {
            // Only distinguish expiring keys here. A client timestamp would count queue delays twice.
            return source.pttl(key.name).compose(ttl -> {
                if (ttl == null || ttl.toLong() == -2 || ttl.toLong() == 0) {
                    return Future.succeededFuture(false);
                }
                return source.dump(key.name).compose(payload -> {
                    if (payload == null) {
                        return Future.succeededFuture(false);
                    }
                    byte[] bytes = payload.toBytes();
                    if (payloadBytes.addAndGet(bytes.length) > memorySettings.batchBytes) {
                        return Future.failedFuture("Serialized DUMPs exceed clusterMigrationMaxBatchBytes");
                    }
                    return process.apply(ttl.toLong() > 0, bytes);
                });
            });
        }

        // The source ZSCAN below covers positive deadlines. Also check the inverse for copied
        // resources, including a stale index member whose old resource no longer exists.
        Future<Boolean> staleExpiry(RedisAPI target, SourceKey key) {
            if (key.expiryIndex == null) {
                return Future.succeededFuture(false);
            }
            return target.zscore(key.expiryIndex, key.target).compose(score -> score == null
                    ? Future.succeededFuture(false)
                    : source.zscore(sourcePrefixes.expirable, key.name).map(original -> original == null));
        }

        /**
         * Splits the single global expirable ZSET into one ZSET per partition. Its members are resource
         * <i>key names</i>, so they have to be rewritten to their tagged form as they are redistributed.
         */
        private Future<Void> copyExpirableSet() {
            return genericScan((cursor, count) -> source.zscan(List.of(sourcePrefixes.expirable, cursor, "COUNT", String.valueOf(count))),
                    page -> {
                        List<Expiry> entries = new ArrayList<>();
                        for (int i = 0; i + 1 < page.size(); i += 2) {
                            String member = page.get(i).toString();
                            if (!member.startsWith(sourcePrefixes.resources + ":")) {
                                skippedExpirations.incrementAndGet();
                                log.warn("Skipping expiry outside the resource prefix: {}", member);
                                continue;
                            }
                            PartitionContext ctx = PartitionContext.forPath(member.substring(sourcePrefixes.resources.length()),
                                    targetPrefixes.expirable);
                            if (ctx.getTag() == null) {
                                skippedExpirations.incrementAndGet();
                                continue;
                            }
                            tags.add(ctx.getTag());
                            entries.add(new Expiry(ctx.getExpirableSetKey(), targetPrefixes.resources + ctx.getKey(),
                                    formatScore(page.get(i + 1))));
                        }
                        return byteGroups(entries, BATCH_SIZE, entry -> entry.bytes, this::processExpiries);
                    });
        }

        Future<Void> processExpiries(List<Expiry> group) {
            return forEachBatched(group, entry -> processExpiry(entry).map(v -> {
                expirableEntries.incrementAndGet();
                return null;
            }));
        }

        // ------------------------------------------------------------------
        // root collection -> partition registry
        // ------------------------------------------------------------------

        /**
         * In cluster mode the shared, untagged root collection key is never written (see put-cluster.lua), and root
         * listings are served from the partition registry instead. The root collection's members are exactly the
         * top-level path segments, i.e. the partition tags, so they seed the registry.
         */
        private Future<Void> collectRootCollectionTags() {
            return source.zrange(Arrays.asList(sourcePrefixes.collections, "0", "-1")).map(response -> {
                if (response != null) {
                    for (Response member : response) {
                        String tag = PartitionContext.derivePartitionTag(PartitionContext.PATH_SEP + member.toString());
                        if (tag != null) {
                            tags.add(tag);
                        }
                    }
                }
                return null;
            });
        }
    }

    /** Plan without downloading values or inspecting unrelated target data before taking the lease. */
    private class Estimate extends Scan {
        final MigrationMemoryGuard memory;

        Estimate(RedisAPI source, MigrationMemoryGuard memory) {
            super(source);
            this.memory = memory;
        }

        Future<Void> estimate() {
            return scan().compose(v -> MigrationTopology.verifySource(source)).map(v -> {
                for (String tag : tags) {
                    memory.addPartition(tag, partitionRegistryKey, pendingKey(targetPrefixes.resources));
                }
                return null;
            });
        }

        @Override
        Future<Void> processBatch(List<SourceKey> batch) {
            memory.addBatch(batch);
            return super.processBatch(batch);
        }

        @Override
        Future<Boolean> processKey(SourceKey key, AtomicLong payloadBytes) {
            return Future.succeededFuture(true);
        }

        @Override
        Future<Void> processExpiry(Expiry entry) {
            memory.addExpiry(entry.index, entry.bytes);
            return Future.succeededFuture();
        }
    }

    /** Only inspect the destination. The source DUMPs are never sent to it. */
    private final class Preview extends Estimate {
        private final RedisAPI target;
        private final AtomicLong replacements = new AtomicLong();
        private final AtomicLong staleExpirations = new AtomicLong();
        private final AtomicLong dumpBytes = new AtomicLong();
        private final AtomicLong keysWithTtl = new AtomicLong();

        Preview(RedisAPI source, RedisAPI target, MigrationMemoryGuard memory) {
            super(source, memory);
            this.target = target;
        }

        Future<JsonObject> run() {
            return estimate()
                    .compose(v -> memory.refresh())
                    // SCARD also checks that the registry can accept SADD.
                    .compose(v -> tags.isEmpty() ? Future.succeededFuture() : target.scard(partitionRegistryKey))
                    .compose(v -> target.scard(pendingKey(targetPrefixes.resources)))
                    .map(pending -> new JsonObject()
                            .put("alreadyDone", false).put("pending", pending.toLong() > 0)
                            .put("keys", keys.get()).put("keysByType", keysByType)
                            .put("wouldReplace", replacements.get()).put("dumpBytes", dumpBytes.get())
                            .put("wouldRemoveExpirations", staleExpirations.get())
                            .put("keysWithTtl", keysWithTtl.get()).put("vanished", vanished.get())
                            .put("expirableEntries", expirableEntries.get()).put("skippedExpirations", skippedExpirations.get())
                            .put("partitions", tags.size()).put("memory", memory.report()));
        }

        @Override
        Future<Boolean> processKey(SourceKey key, AtomicLong payloadBytes) {
            if (key.bytes > memorySettings.batchBytes) {
                // Still report unsafe capacity and replacement counts without downloading an oversized value.
                return inspect(key, false);
            }
            return readPayload(key, payloadBytes, (hasTtl, payload) -> {
                dumpBytes.addAndGet(payload.length);
                return inspect(key, hasTtl);
            });
        }

        private Future<Boolean> inspect(SourceKey key, boolean hasTtl) {
            if (hasTtl) {
                keysWithTtl.incrementAndGet();
            }
            return exists(target, key.target).compose(found -> {
                if (found) {
                    replacements.incrementAndGet();
                }
                return staleExpiry(target, key);
            }).map(stale -> {
                if (stale) {
                    staleExpirations.incrementAndGet();
                }
                return true;
            });
        }

        @Override
        Future<Void> processExpiry(Expiry entry) {
            memory.addExpiry(entry.index, entry.bytes);
            // Verify the destination index is a sorted set or absent.
            return target.zscore(entry.index, entry.member).mapEmpty();
        }
    }

    private final class Copy extends Scan {
        private final MigrationWriteGuard guard;
        private final MigrationMemoryGuard memory;
        private final RedisAPI target;
        private volatile boolean useLegacyExpiryScript;

        Copy(RedisAPI source, RedisAPI target, MigrationLease lease, MigrationMemoryGuard memory) {
            super(source);
            this.target = target;
            this.memory = memory;
            this.guard = new MigrationWriteGuard(target, lease, pendingKey(targetPrefixes.resources), doneKey,
                    MIGRATION_KEY_PREFIX + "permit:" + namespace(targetPrefixes.resources) + ":");
        }

        Future<Boolean> run(long startedNanos, ClusterLayoutRegistry registry) {
            return guard.begin()
                    .compose(v -> registry.register(target, guard))
                    .compose(v -> scan())
                    .compose(v -> writePartitionRegistry())
                    .compose(v -> guard.revokePermits())
                    .compose(v -> new Verify(source, target).verify(tags))
                    .compose(v -> MigrationTopology.verifySource(source))
                    .compose(v -> memory.checkBatch(Map.of()))
                    .compose(v -> guard.commit(targetPrefixes.completion()))
                    .map(v -> {
                        log.info("Cluster partition migration finished: elapsedMs={}, {} key(s) copied, "
                                        + "{} vanished before they could be copied, {} expirable entry/entries "
                                        + "redistributed, {} partition(s): {}",
                                elapsedMs(startedNanos), keys, vanished, expirableEntries, tags.size(), tags);
                        return true;
                    });
        }

        @Override
        Future<Void> processBatch(List<SourceKey> batch) {
            Map<String, Long> writes = new HashMap<>();
            for (SourceKey key : batch) {
                if (key.bytes > memorySettings.batchBytes) {
                    return Future.failedFuture("Source key exceeds clusterMigrationMaxBatchBytes");
                }
                writes.merge(key.target, key.bytes + 512 + MigrationMemoryGuard.size(key.target), Math::addExact);
            }
            return memory.checkBatch(writes).compose(v -> super.processBatch(batch));
        }

        @Override
        Future<Boolean> processKey(SourceKey key, AtomicLong payloadBytes) {
            return readPayload(key, payloadBytes, (hasTtl, payload) -> restore(key, hasTtl, payload));
        }

        private Future<Boolean> restore(SourceKey key, boolean hasTtl, byte[] payload) {
            Future<Long> deadline = hasTtl ? sourceDeadline(key.name) : Future.succeededFuture(0L);
            return deadline.compose(expiresAt -> {
                if (hasTtl && expiresAt <= 0) {
                    // A key that expired after DUMP must never become a permanent lock.
                    return Future.succeededFuture(false);
                }
                // A document's logical expiry is independent of the Redis TTL of its hash. Clear
                // the exact member in the guarded RESTORE only when the source has no such deadline.
                Future<String> clearIndex = key.expiryIndex == null ? Future.succeededFuture()
                        : source.zscore(sourcePrefixes.expirable, key.name).map(score -> score == null ? key.expiryIndex : null);
                return clearIndex.compose(index -> guard.write(key.target, index, RESTORE_SCRIPT,
                                List.of(String.valueOf(expiresAt), Hex.encodeHexString(payload))))
                        .map(result -> result.toInteger() == 1);
            });
        }

        private Future<Long> sourceDeadline(String key) {
            if (useLegacyExpiryScript) {
                return legacyDeadline(key);
            }
            return source.pexpiretime(key).map(Response::toLong).recover(failure -> {
                String message = failure.getMessage();
                if (message == null || !message.startsWith("ERR unknown command")) {
                    return Future.failedFuture(failure);
                }
                useLegacyExpiryScript = true;
                return legacyDeadline(key);
            });
        }

        private Future<Long> legacyDeadline(String key) {
            return source.eval(List.of(EXPIRY_TIME_SCRIPT, "1", key)).map(Response::toLong);
        }

        @Override
        Future<Void> processExpiries(List<Expiry> group) {
            Map<String, Long> writes = new HashMap<>();
            for (Expiry entry : group) {
                if (entry.bytes > memorySettings.batchBytes) {
                    return Future.failedFuture("Expiry entry exceeds clusterMigrationMaxBatchBytes");
                }
                writes.merge(entry.index, 512 + entry.bytes, Math::addExact);
            }
            return memory.checkBatch(writes).compose(v -> super.processExpiries(group));
        }

        @Override
        Future<Void> processExpiry(Expiry entry) {
            return guard.write(entry.index, EXPIRE_SCRIPT, List.of(entry.score, entry.member)).mapEmpty();
        }

        private Future<Void> writePartitionRegistry() {
            if (tags.isEmpty()) {
                log.info("No partitions discovered, partition registry '{}' left untouched", partitionRegistryKey);
                return Future.succeededFuture();
            }
            // Bound Lua unpack() and the size of each registry write.
            return byteGroups(new ArrayList<>(tags), SCAN_COUNT, MigrationMemoryGuard::size, page -> {
                long bytes = page.stream().mapToLong(MigrationMemoryGuard::size).sum();
                if (bytes > memorySettings.batchBytes) {
                    return Future.failedFuture("Partition tag exceeds clusterMigrationMaxBatchBytes");
                }
                return memory.checkBatch(Map.of(partitionRegistryKey, bytes + 128L * page.size()))
                        .compose(v -> guard.write(partitionRegistryKey, REGISTER_SCRIPT, page).mapEmpty());
            });
        }
    }

    /** Revisit the frozen source, so a missing target cannot hide behind successful RESTORE replies. */
    private final class Verify extends Scan {
        private final RedisAPI target;

        Verify(RedisAPI source, RedisAPI target) {
            super(source);
            this.target = target;
        }

        Future<Void> verify(Set<String> copiedTags) {
            return scan().compose(v -> {
                tags.addAll(copiedTags);
                return forEachBatched(new ArrayList<>(tags), tag -> target.sismember(partitionRegistryKey, tag)
                        .compose(present -> present.toInteger() == 1 ? Future.succeededFuture()
                                : Future.failedFuture("Missing migrated partition: " + tag)));
            });
        }

        @Override
        Future<Boolean> processKey(SourceKey key, AtomicLong payloadBytes) {
            if (key.bytes > memorySettings.batchBytes) {
                return Future.failedFuture("Source key grew beyond clusterMigrationMaxBatchBytes");
            }
            return readPayload(key, payloadBytes, (hasTtl, bytes) -> target.dump(key.target).compose(value -> {
                if (value == null && hasTtl) {
                    // A lock can expire after the second source DUMP but before the target read.
                    return exists(source, key.name).compose(live -> live ? missing(key) : Future.succeededFuture(false));
                }
                if (value == null) {
                    return missing(key);
                }
                Future<Boolean> equal = Arrays.equals(bytes, value.toBytes())
                        ? Future.succeededFuture(true) : MigrationValueVerifier.sameValue(source, key.name, target, key.target);
                return equal.compose(matches -> {
                    if (!matches) {
                        return missing(key);
                    }
                    return target.pttl(key.target).compose(ttl -> {
                        if (hasTtl && ttl.toLong() == -2) {
                            return exists(source, key.name).compose(live -> live ? missing(key) : Future.succeededFuture(false));
                        }
                        return (hasTtl ? ttl.toLong() >= 0 : ttl.toLong() == -1)
                                ? Future.succeededFuture(true) : missing(key);
                    });
                });
            })).compose(verified -> {
                if (!verified) {
                    return Future.succeededFuture(false);
                }
                return staleExpiry(target, key).compose(stale -> stale
                        ? Future.failedFuture("Unexpected expiry for migrated resource " + key.target)
                        : Future.succeededFuture(true));
            });
        }

        private Future<Boolean> missing(SourceKey key) {
            return Future.failedFuture("Missing or inconsistent migrated value or TTL at " + key.target);
        }

        @Override
        Future<Void> processExpiry(Expiry entry) {
            return target.zscore(entry.index, entry.member).compose(value ->
                    value != null && entry.score.equals(formatScore(value)) ? Future.succeededFuture()
                            : Future.failedFuture("Missing or inconsistent migrated expiry at " + entry.index));
        }
    }

    // ------------------------------------------------------------------
    // helpers
    // ------------------------------------------------------------------

    // Oversized items form a batch of one so preview can explain why the live copy must be refused.
    private <T> Future<Void> byteGroups(List<T> items, int count, ToLongFunction<T> size,
                                        Function<List<T>, Future<Void>> action) {
        Future<Void> chain = Future.succeededFuture();
        for (int first = 0; first < items.size();) {
            int end = first;
            long bytes = 0;
            while (end < items.size() && end - first < count) {
                long next = size.applyAsLong(items.get(end));
                if (end > first && next > memorySettings.batchBytes - bytes) {
                    break;
                }
                bytes += next;
                end++;
            }
            List<T> group = items.subList(first, end);
            chain = chain.compose(v -> action.apply(group));
            first = end;
        }
        return chain;
    }

    /**
     * Renders a score so it can be fed straight back into {@code ZADD}. RESP3 delivers scores as
     * doubles, whose {@code toString()} uses scientific notation (e.g. {@code 1.893456E12}) for the
     * large epoch-millis values this storage uses; integral scores are therefore rendered as plain
     * integers to keep the copied set byte-identical to what {@code put.lua} would have written.
     */
    private static String formatScore(Response score) {
        if (score == null) {
            return "0";
        }
        Double value;
        try {
            value = score.toDouble();
        } catch (RuntimeException e) {
            return score.toString();
        }
        if (value == null || value.isNaN() || value.isInfinite()) {
            return score.toString();
        }
        if (value == Math.rint(value) && Math.abs(value) <= MAX_EXACT_INTEGRAL_DOUBLE) {
            return Long.toString(value.longValue());
        }
        return value.toString();
    }

    /**
     * Runs a {@code SCAN}-family cursor loop, invoking {@code scanCall} for each page (starting at
     * cursor {@code "0"}) and {@code pageHandler} with that page's raw items (member/score pairs for
     * {@code ZSCAN}, or plain keys for {@code SCAN}), advancing to the next cursor only once the
     * current page has been fully processed.
     */
    private static Future<Void> genericScan(BiFunction<String, Integer, Future<Response>> scanCall,
                                            Function<List<Response>, Future<Void>> pageHandler) {
        Promise<Void> promise = Promise.promise();
        genericScanPage("0", scanCall, pageHandler, promise);
        return promise.future();
    }

    private static void genericScanPage(String cursor,
                                        BiFunction<String, Integer, Future<Response>> scanCall,
                                        Function<List<Response>, Future<Void>> pageHandler,
                                        Promise<Void> promise) {
        scanCall.apply(cursor, SCAN_COUNT).onComplete(ar -> {
            if (ar.failed()) {
                promise.fail(ar.cause());
                return;
            }
            Response response = ar.result();
            String nextCursor = response.get(0).toString();
            Response items = response.get(1);
            List<Response> page = new ArrayList<>();
            if (items != null) {
                for (Response item : items) {
                    page.add(item);
                }
            }
            // A malformed path can fail validation synchronously, including in the expiry index.
            Future<Void> pageFuture = page.isEmpty() ? Future.succeededFuture()
                    : Future.succeededFuture(page).compose(pageHandler);
            pageFuture.onComplete(pageResult -> {
                if (pageResult.failed()) {
                    promise.fail(pageResult.cause());
                } else if ("0".equals(nextCursor)) {
                    promise.complete();
                } else {
                    genericScanPage(nextCursor, scanCall, pageHandler, promise);
                }
            });
        });
    }

    /**
     * {@code SCAN ... MATCH <pattern>} variant of {@link #genericScan}: pages are delivered as plain
     * key name strings.
     */
    static Future<Void> scanAndProcess(RedisAPI redisAPI, String pattern,
                                       Function<List<String>, Future<Void>> pageHandler) {
        return genericScan(
                (cursor, count) -> redisAPI.scan(Arrays.asList(cursor, "MATCH", pattern, "COUNT", String.valueOf(count))),
                page -> {
                    List<String> keys = new ArrayList<>(page.size());
                    for (Response key : page) {
                        keys.add(key.toString());
                    }
                    return pageHandler.apply(keys);
                });
    }

    private static <T> Future<Void> inGroups(List<T> items, Function<List<T>, Future<Void>> action) {
        Future<Void> chain = Future.succeededFuture();
        for (int i = 0; i < items.size(); i += BATCH_SIZE) {
            List<T> group = items.subList(i, min(i + BATCH_SIZE, items.size()));
            chain = chain.compose(v -> action.apply(group));
        }
        return chain;
    }

    /**
     * Applies {@code action} to each item in bounded-concurrency batches of {@link #BATCH_SIZE}. All
     * actions within one batch are started concurrently, awaited together, and only then does the next
     * batch start.
     */
    static <T> Future<Void> forEachBatched(List<T> items, Function<T, Future<Void>> action) {
        return inGroups(items, group -> {
            List<Future<?>> batch = new ArrayList<>(group.size());
            for (T item : group) {
                batch.add(action.apply(item));
            }
            return Future.join(batch).mapEmpty();
        });
    }
}
