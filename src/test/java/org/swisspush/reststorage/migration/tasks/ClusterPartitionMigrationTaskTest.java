package org.swisspush.reststorage.migration.tasks;

import io.vertx.core.DeploymentOptions;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.eventbus.ReplyException;
import io.vertx.core.eventbus.ReplyFailure;
import io.vertx.core.http.HttpClient;
import io.vertx.core.http.HttpClientRequest;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.unit.Async;
import io.vertx.ext.unit.TestContext;
import io.vertx.ext.unit.junit.VertxUnitRunner;
import io.vertx.redis.client.Command;
import io.vertx.redis.client.RedisAPI;
import io.vertx.redis.client.RedisClientType;
import io.vertx.redis.client.Response;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assume;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.swisspush.reststorage.CollectionResource;
import org.swisspush.reststorage.DocumentResource;
import org.swisspush.reststorage.Resource;
import org.swisspush.reststorage.RestStorageMod;
import org.swisspush.reststorage.Storage;
import org.swisspush.reststorage.exception.RestStorageExceptionFactory;
import org.swisspush.reststorage.migration.MigrateTool;
import org.swisspush.reststorage.redis.DefaultRedisProvider;
import org.swisspush.reststorage.redis.RedisProvider;
import org.swisspush.reststorage.redis.RedisStorage;
import org.swisspush.reststorage.redis.cluster.RedisClusterStorage;
import org.swisspush.reststorage.util.LockMode;
import org.swisspush.reststorage.util.ModuleConfiguration;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.FixedHostPortGenericContainer;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.Pipeline;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/**
 * Tests for {@link ClusterPartitionMigrationTask} against real Redis servers started with Testcontainers: a
 * standalone Redis as the copy source (plain key layout, as written by {@link RedisStorage}) and a single-node
 * Redis <b>Cluster</b> as the copy target. The single cluster node owns every hash slot but still rejects
 * cross-slot multi-key commands, so the target side is exercised exactly like a real cluster.
 *
 * <p>Uses its own source and target configurations. Local runs skip these tests when Docker is
 * unavailable. CI requires the containers to start.</p>
 */
@RunWith(VertxUnitRunner.class)
public class ClusterPartitionMigrationTaskTest {

    private static final String REDIS_IMAGE = "redis:7.2-alpine";
    private static final int REDIS_PORT = 6379;

    private static final String RESOURCES = "rest-storage:resources";
    private static final String COLLECTIONS = "rest-storage:collections";
    private static final String EXPIRABLE = "rest-storage:expirable";
    private static final String LOCKS = "rest-storage:locks";
    private static final String DELTA_RESOURCES = "delta:resources";
    private static final String DELTA_ETAGS = "delta:etags";
    // default key prefixes of storageType rediscluster
    private static final String CLUSTER_RESOURCES = "rest-storage:cluster:resources";
    private static final String CLUSTER_COLLECTIONS = "rest-storage:cluster:collections";
    private static final String CLUSTER_EXPIRABLE = "rest-storage:cluster:expirable";
    private static final String CLUSTER_LOCKS = "rest-storage:cluster:locks";
    private static final String CLUSTER_DELTA_RESOURCES = "delta:cluster:resources";
    private static final String CLUSTER_DELTA_ETAGS = "delta:cluster:etags";
    /** Must match {@link RedisClusterStorage#partitionRegistryKey(String)}. */
    private static final String REGISTRY = "rest-storage:cluster:locks-partitions";
    /** Must match {@link ClusterPartitionMigrationTask#lockKey(ModuleConfiguration)} for the default prefixes. */
    private static final String LOCK_KEY = "rest-storage:migration:{rest-storage:cluster:resources}:lock";
    /** The completion flag of the default target key namespace, in the same slot as {@link #LOCK_KEY}. */
    static final String DONE_KEY =
            "rest-storage:migration:{rest-storage:cluster:resources}:tasks:cluster-partition-migration:done";
    private static final String PENDING_KEY = DONE_KEY.replace(":done", ":pending");

    private static GenericContainer<?> sourceContainer;
    private static GenericContainer<?> clusterContainer;
    private static int clusterPort;

    private Vertx vertx;
    /** Standalone Redis holding the data in the plain key layout. */
    private Jedis source;
    /** The single cluster node; every key lives on it, so plain Jedis can be used for assertions. */
    private Jedis target;
    private RedisProvider sourceProvider;
    private RedisProvider targetProvider;

    @BeforeClass
    public static void startContainers() throws Exception {
        if (!Boolean.getBoolean("reststorage.test.requireDocker")) {
            Assume.assumeTrue("Docker is required", DockerClientFactory.instance().isDockerAvailable());
        }

        sourceContainer = new GenericContainer<>(REDIS_IMAGE).withExposedPorts(REDIS_PORT)
                .withCommand("redis-server", "--maxmemory", "512mb", "--maxmemory-policy", "noeviction");
        sourceContainer.start();

        // A cluster node announces its own address to clients (CLUSTER SLOTS), so the port it is reachable on from
        // the host must be known up front and announced.
        clusterPort = freePort();
        clusterContainer = new FixedHostPortGenericContainer<>(REDIS_IMAGE)
                .withFixedExposedPort(clusterPort, REDIS_PORT)
                .withCommand("redis-server", "--port", String.valueOf(REDIS_PORT),
                        "--cluster-enabled", "yes", "--maxmemory", "512mb", "--maxmemory-policy", "noeviction",
                        "--cluster-announce-ip", "127.0.0.1",
                        "--cluster-announce-port", String.valueOf(clusterPort))
                .waitingFor(Wait.forLogMessage(".*Ready to accept connections.*\\n", 1));
        clusterContainer.start();
        redisCli(clusterContainer, "cluster", "addslotsrange", "0", "16383");
        long deadline = System.currentTimeMillis() + 30_000;
        while (!redisCli(clusterContainer, "cluster", "info").contains("cluster_state:ok")) {
            if (System.currentTimeMillis() > deadline) {
                throw new IllegalStateException("Redis Cluster did not become ready");
            }
            Thread.sleep(100);
        }
    }

    @AfterClass
    public static void stopContainers() {
        if (clusterContainer != null) {
            clusterContainer.stop();
        }
        if (sourceContainer != null) {
            sourceContainer.stop();
        }
    }

    @Before
    public void setUp() {
        vertx = Vertx.vertx();
        source = new Jedis(sourceContainer.getHost(), sourceContainer.getMappedPort(REDIS_PORT));
        target = new Jedis("127.0.0.1", clusterPort);
        source.flushAll();
        target.flushAll();
        RestStorageExceptionFactory exceptionFactory = RestStorageExceptionFactory.newRestStorageThriftyExceptionFactory();
        sourceProvider = new DefaultRedisProvider(vertx, sourceConfig(), exceptionFactory);
        targetProvider = new DefaultRedisProvider(vertx, targetConfig(), exceptionFactory);
    }

    @After
    public void tearDown(TestContext context) {
        source.close();
        target.close();
        vertx.close().onComplete(context.asyncAssertSuccess());
    }

    // ------------------------------------------------------------------
    // helpers
    // ------------------------------------------------------------------

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static String redisCli(GenericContainer<?> container, String... args) throws Exception {
        String[] command = new String[args.length + 1];
        command[0] = "redis-cli";
        System.arraycopy(args, 0, command, 1, args.length);
        Container.ExecResult result = container.execInContainer(command);
        if (result.getExitCode() != 0 || result.getStdout().startsWith("ERR")) {
            throw new IllegalStateException("redis-cli " + String.join(" ", args) + " failed: "
                    + result.getStdout() + result.getStderr());
        }
        return result.getStdout();
    }

    private ModuleConfiguration sourceConfig() {
        return new ModuleConfiguration()
                .storageType(ModuleConfiguration.StorageType.redis)
                .redisHost(sourceContainer.getHost())
                .redisPort(sourceContainer.getMappedPort(REDIS_PORT));
    }

    private ModuleConfiguration targetConfig() {
        return new ModuleConfiguration()
                .storageType(ModuleConfiguration.StorageType.rediscluster)
                .clusterMigrationSourceStopped(true)
                .redisClientType(RedisClientType.CLUSTER)
                .redisHost("127.0.0.1")
                .redisPort(clusterPort);
    }

    private ClusterPartitionMigrationTask task() {
        return new ClusterPartitionMigrationTask(sourceProvider, targetProvider, targetConfig());
    }

    private <T> T await(TestContext context, Supplier<Future<T>> action) {
        Async async = context.async();
        Object[] result = new Object[1];
        Throwable[] failure = new Throwable[1];
        action.get().onComplete(ar -> {
            if (ar.succeeded()) {
                result[0] = ar.result();
            } else {
                failure[0] = ar.cause();
            }
            async.complete();
        });
        async.awaitSuccess(60_000);
        if (failure[0] != null) {
            context.fail(failure[0]);
        }
        @SuppressWarnings("unchecked")
        T typed = (T) result[0];
        return typed;
    }

    private Throwable awaitFailure(TestContext context, Supplier<Future<?>> action) {
        Async async = context.async();
        Throwable[] failure = new Throwable[1];
        action.get().onComplete(ar -> {
            failure[0] = ar.cause();
            async.complete();
        });
        async.awaitSuccess(60_000);
        context.assertNotNull(failure[0], "expected the future to fail");
        return failure[0];
    }

    private void migrate(TestContext context) {
        migrate(context, task());
    }

    private void migrate(TestContext context, ClusterPartitionMigrationTask task) {
        migrate(context, task, target, targetConfig());
    }

    private void migrate(TestContext context, ClusterPartitionMigrationTask task, Jedis lockRedis,
                         ModuleConfiguration targetConfig) {
        TestLease lease = new TestLease(ClusterPartitionMigrationTask.lockKey(targetConfig));
        context.assertEquals(Boolean.TRUE, runUnderLock(context, task, lockRedis, lease),
                "migration task must report success");
    }

    /**
     * Runs the task like {@code MigrateTool} would: with the lock key set to the lease's token while running, and
     * removed again afterwards.
     */
    private Boolean runUnderLock(TestContext context, ClusterPartitionMigrationTask task, Jedis lockRedis,
                                 TestLease lease) {
        lockRedis.set(lease.lockKey(), lease.token());
        try {
            return await(context, () -> task.run(lease));
        } finally {
            lockRedis.del(lease.lockKey());
        }
    }

    /** A lease that is held as long as {@link #remainingChecks} allows, without any refresh timer. */
    private static final class TestLease implements MigrationLease {
        private final String lockKey;
        private final String token = UUID.randomUUID().toString();
        private final AtomicInteger remainingChecks;

        TestLease(String lockKey) {
            this(lockKey, Integer.MAX_VALUE);
        }

        TestLease(String lockKey, int heldForChecks) {
            this.lockKey = lockKey;
            this.remainingChecks = new AtomicInteger(heldForChecks);
        }

        @Override
        public boolean isHeld() {
            return remainingChecks.getAndDecrement() > 0;
        }

        @Override
        public String lockKey() {
            return lockKey;
        }

        @Override
        public String token() {
            return token;
        }
    }

    private Storage newStorage(TestContext context, boolean cluster) {
        RestStorageExceptionFactory exceptionFactory = RestStorageExceptionFactory.newRestStorageThriftyExceptionFactory();
        Storage storage = cluster
                ? new RedisClusterStorage(vertx, targetConfig(), targetProvider, exceptionFactory)
                : new RedisStorage(vertx, sourceConfig(), sourceProvider, exceptionFactory);
        // The storage loads its Lua scripts asynchronously from its constructor; give that a moment
        // so the first put/get does not race the SCRIPT LOAD round-trips.
        pause(context, 1_000);
        return storage;
    }

    private void pause(TestContext context, long millis) {
        Async async = context.async();
        vertx.setTimer(millis, id -> async.complete());
        async.awaitSuccess(millis + 10_000);
    }

    private void putDocument(TestContext context, Storage storage, String path, String content, String etag, long expire) {
        Async async = context.async();
        storage.put(path, etag, false, expire, resource -> {
            context.assertFalse(resource.error, "put failed: " + resource.errorMessage);
            DocumentResource d = (DocumentResource) resource;
            d.endHandler = event -> async.complete();
            d.addErrorHandler(context::fail);
            d.writeStream.write(Buffer.buffer(content));
            d.closeHandler.handle(null);
        });
        async.awaitSuccess(30_000);
    }

    private Resource getResource(TestContext context, Storage storage, String path) {
        Async async = context.async();
        Resource[] ref = new Resource[1];
        storage.get(path, null, 0, -1, resource -> {
            ref[0] = resource;
            async.complete();
        });
        async.awaitSuccess(30_000);
        return ref[0];
    }

    private Resource delete(TestContext context, Storage storage, String path) {
        Async async = context.async();
        Resource[] ref = new Resource[1];
        storage.delete(path, "", LockMode.SILENT, 0, false, true, resource -> {
            ref[0] = resource;
            async.complete();
        });
        async.awaitSuccess(30_000);
        return ref[0];
    }

    static Map<String, String> snapshot(Jedis jedis) {
        Map<String, String> snapshot = new HashMap<>();
        for (String key : jedis.keys("*")) {
            snapshot.put(key, Arrays.toString(jedis.dump(key)));
        }
        return snapshot;
    }

    // A snapshot alone would miss a temporary lock or a write followed by a delete.
    private static RedisProvider readOnly(RedisProvider provider) {
        Set<Command> reads = Set.of(Command.EXISTS, Command.SCAN, Command.PTTL, Command.PEXPIRETIME, Command.DUMP, Command.ZSCAN,
                Command.ZRANGE, Command.ZSCORE, Command.SCARD, Command.INFO, Command.MEMORY, Command.GET,
                Command.CLUSTER, Command.TYPE, Command.HGETALL, Command.LRANGE, Command.SMEMBERS);
        return () -> provider.redis().map(delegate -> new RedisAPI() {
            @Override
            public void close() {
                delegate.close();
            }

            @Override
            public Future<Response> send(Command command, String... args) {
                if (!reads.contains(command)) {
                    return Future.failedFuture("Unexpected command on a read-only connection: " + command);
                }
                return delegate.send(command, args);
            }
        });
    }

    @Test
    public void dryRunReportsEveryKeySpaceWithoutWritingToEitherServer(TestContext context) {
        String path = ":team:item";
        source.hset(RESOURCES + path, "resource", "original");
        source.hset(RESOURCES + ":{team}:item", "resource", "braced");
        source.zadd(COLLECTIONS + ":team", 42, "item");
        source.zadd(COLLECTIONS, 42, "rootOnly");
        source.set(DELTA_RESOURCES + path, "42");
        source.set(DELTA_ETAGS + path, "v1");
        source.hset(LOCKS + path, "owner", "owner");
        source.pexpire(LOCKS + path, 600_000);
        source.zadd(EXPIRABLE, 42, RESOURCES + path);
        source.zadd(EXPIRABLE, 43, "unrelated");
        target.hset(CLUSTER_RESOURCES + ":{team}:item", "resource", "would be replaced");
        target.sadd(REGISTRY, "existing");
        Map<String, String> original = snapshot(source);
        Map<String, String> destination = snapshot(target);

        ClusterPartitionMigrationTask preview = new ClusterPartitionMigrationTask(
                readOnly(sourceProvider), readOnly(targetProvider), targetConfig());
        JsonObject report = await(context, preview::dryRun);
        context.assertFalse(report.getBoolean("alreadyDone"));
        context.assertTrue(report.getLong("elapsedMs") >= 0L);
        context.assertFalse(report.getBoolean("pending"));
        context.assertEquals(6L, report.getLong("keys"));
        context.assertEquals(new JsonObject().put("resources", 2L).put("collections", 1L)
                .put("deltaResources", 1L).put("deltaEtags", 1L).put("locks", 1L), report.getJsonObject("keysByType"));
        context.assertEquals(1L, report.getLong("wouldReplace"));
        context.assertEquals(1L, report.getLong("keysWithTtl"));
        context.assertEquals(1L, report.getLong("expirableEntries"));
        context.assertEquals(1L, report.getLong("skippedExpirations"));
        context.assertEquals(3, report.getInteger("partitions"));
        context.assertTrue(report.getLong("dumpBytes") > 0);
        context.assertEquals(original, snapshot(source));
        context.assertEquals(destination, snapshot(target));
        context.assertFalse(await(context, preview::isDone));

        migrate(context);
        context.assertEquals("original", target.hget(CLUSTER_RESOURCES + ":{team}:item", "resource"));
        context.assertEquals(original, snapshot(source));
        context.assertTrue(await(context, preview::isDone));
    }

    @Test
    public void dryRunMeasuresTimeWaitingForRedisInMilliseconds(TestContext context) {
        RedisAPI targetApi = await(context, targetProvider::redis);
        Promise<RedisAPI> connection = Promise.promise();
        ClusterPartitionMigrationTask preview = new ClusterPartitionMigrationTask(
                sourceProvider, connection::future, targetConfig());

        long before = System.nanoTime();
        Future<JsonObject> running = preview.dryRun();
        long waiting = System.nanoTime();
        pause(context, 50);
        long delayMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - waiting);
        connection.complete(targetApi);
        long elapsedMs = await(context, () -> running).getLong("elapsedMs");
        long totalMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - before);

        context.assertTrue(elapsedMs >= delayMs && elapsedMs <= totalMs,
                "Expected elapsedMs between " + delayMs + " and " + totalMs + ", got " + elapsedMs);
    }

    @Test
    public void dryRunOnSharedRedisKeepsBothLayoutsAndRejectsOverlappingPrefixes(TestContext context) {
        source.hset(RESOURCES + ":team:item", "resource", "original");
        source.hset(CLUSTER_RESOURCES + ":{team}:item", "resource", "cluster");
        Map<String, String> before = snapshot(source);
        RedisProvider shared = readOnly(sourceProvider);
        ClusterPartitionMigrationTask preview = new ClusterPartitionMigrationTask(shared, shared, targetConfig());
        JsonObject report = await(context, preview::dryRun);
        context.assertEquals(1L, report.getLong("keys"));
        context.assertEquals(1L, report.getLong("wouldReplace"));

        // Two different provider objects can still refer to the same database.
        ClusterPartitionMigrationTask overlap = new ClusterPartitionMigrationTask(shared, readOnly(sourceProvider),
                sourceConfig(), targetConfig().resourcesPrefix(RESOURCES));
        context.assertTrue(awaitFailure(context, overlap::dryRun).getMessage().contains("overlaps"));
        context.assertEquals(before, snapshot(source));
    }

    @Test
    public void dryRunHonoursLockAndCompletionWithoutTouchingTheSource(TestContext context) {
        ClusterPartitionMigrationTask preview = new ClusterPartitionMigrationTask(
                () -> Future.failedFuture("must not connect"), readOnly(targetProvider), targetConfig());
        for (String owner : Set.of("owner", "owner:FAILED")) {
            target.set(LOCK_KEY, owner);
            context.assertTrue(awaitFailure(context, preview::dryRun).getMessage().contains(LOCK_KEY));
            context.assertEquals(owner, target.get(LOCK_KEY));
        }
        target.del(LOCK_KEY);
        String previous = ClusterPartitionMigrationTask.KeyPrefixes.of(targetConfig()).completion();
        target.set(DONE_KEY, previous);
        JsonObject report = await(context, preview::dryRun);
        context.assertTrue(report.getBoolean("alreadyDone"));
        context.assertTrue(report.getLong("elapsedMs") >= 0L);
        context.assertEquals(0L, report.getLong("keys"));
        context.assertEquals(previous, target.get(DONE_KEY));
    }

    @Test
    public void dryRunValidatesBothLayoutsAndLeavesInterruptedMigrationIntact(TestContext context) {
        target.sadd(PENDING_KEY, "", "old-permit");
        JsonObject empty = await(context, task()::dryRun);
        context.assertEquals(0L, empty.getLong("keys"));
        context.assertTrue(empty.getBoolean("pending"));

        source.hset(RESOURCES, "resource", "cannot migrate root");
        context.assertTrue(awaitFailure(context, task()::dryRun).getMessage().contains("document at '/'"));
        source.del(RESOURCES);
        source.zadd(EXPIRABLE, 42, RESOURCES + ":team:item");
        target.set(CLUSTER_EXPIRABLE + ":{team}", "wrong type");
        Map<String, String> before = snapshot(target);
        context.assertTrue(awaitFailure(context, task()::dryRun).getMessage().contains("WRONGTYPE"));
        context.assertEquals(before, snapshot(target));
        context.assertEquals(Set.of("", "old-permit"), target.smembers(PENDING_KEY));
        context.assertFalse(target.exists(DONE_KEY));
    }

    // ------------------------------------------------------------------
    // resources
    // ------------------------------------------------------------------

    @Test
    public void resourceIsCopiedTaggedAndSourceIsLeftUntouched(TestContext context) {
        source.hset(RESOURCES + ":project:server:test", "resource", "{\"foo\":\"bar\"}");
        source.hset(RESOURCES + ":project:server:test", "etag", "etag-1");
        Map<String, String> sourceBefore = snapshot(source);

        migrate(context, new ClusterPartitionMigrationTask(readOnly(sourceProvider), targetProvider, targetConfig()));

        context.assertEquals("{\"foo\":\"bar\"}", target.hget(CLUSTER_RESOURCES + ":{project}:server:test", "resource"));
        context.assertEquals("etag-1", target.hget(CLUSTER_RESOURCES + ":{project}:server:test", "etag"));
        context.assertEquals(-1L, target.pttl(CLUSTER_RESOURCES + ":{project}:server:test"), "a key without TTL must stay without");
        context.assertFalse(target.exists(RESOURCES + ":project:server:test"), "the untagged key must not be written to the target");
        context.assertEquals(sourceBefore, snapshot(source), "the source must never be modified");
    }

    /**
     * Resource payloads are stored as ISO-8859-1 strings and may be gzip-compressed, i.e. arbitrary bytes. This
     * test would fail if the DUMP payload were ever transcoded (e.g. as UTF-8) on its way to the target.
     */
    @Test
    public void binaryResourceValueSurvivesCopyByteForByte(TestContext context) {
        byte[] field = "resource".getBytes(StandardCharsets.UTF_8);
        // gzip magic bytes plus a deliberately invalid UTF-8 sequence
        byte[] value = {(byte) 0x1f, (byte) 0x8b, 0x08, 0x00, (byte) 0xC3, (byte) 0x28, (byte) 0xFF, (byte) 0xFE};
        source.hset((RESOURCES + ":project:binary").getBytes(StandardCharsets.UTF_8), field, value);

        migrate(context);

        byte[] copied = target.hget((CLUSTER_RESOURCES + ":{project}:binary").getBytes(StandardCharsets.UTF_8), field);
        context.assertNotNull(copied, "copied binary resource must exist");
        context.assertTrue(Arrays.equals(value, copied), "binary payload must survive the copy unchanged");
    }

    // ------------------------------------------------------------------
    // collections + partition registry
    // ------------------------------------------------------------------

    @Test
    public void collectionIsCopiedTagged(TestContext context) {
        source.zadd(COLLECTIONS + ":project:server", 99_999d, "test");

        migrate(context);

        context.assertEquals(1L, target.zcard(CLUSTER_COLLECTIONS + ":{project}:server"));
        context.assertEquals(99_999d, target.zscore(CLUSTER_COLLECTIONS + ":{project}:server", "test"));
        context.assertFalse(target.exists(COLLECTIONS + ":project:server"));
    }

    @Test
    public void rootCollectionIsNotCopiedButSeedsPartitionRegistry(TestContext context) {
        source.zadd(COLLECTIONS, 1_234d, "project");
        source.zadd(COLLECTIONS, 1_234d, "other");

        migrate(context);

        context.assertFalse(target.exists(COLLECTIONS),
                "the shared untagged root collection is never used in cluster mode and must not be copied");
        Set<String> registry = target.smembers(REGISTRY);
        context.assertEquals(2, registry.size());
        context.assertTrue(registry.contains("project"));
        context.assertTrue(registry.contains("other"));
        context.assertTrue(source.exists(COLLECTIONS));
    }

    @Test
    public void partitionRegistryOnTargetIsMergedNotReplaced(TestContext context) {
        target.sadd(REGISTRY, "preexisting");
        source.hset(RESOURCES + ":project:a", "resource", "x");

        migrate(context);

        Set<String> registry = target.smembers(REGISTRY);
        context.assertTrue(registry.contains("preexisting"), "pre-existing registry entries must be kept");
        context.assertTrue(registry.contains("project"));
    }

    // ------------------------------------------------------------------
    // expirable set
    // ------------------------------------------------------------------

    @Test
    public void previewCountsOnlyStaleExpiriesOnCopiedResourcesAndLeavesBothLayoutsIntact(TestContext context) {
        String index = "custom:expiry:{team}";
        String prefix = CLUSTER_RESOURCES + ":{team}:";
        source.hset(RESOURCES + ":team:persistent", "resource", "plain");
        source.hset(RESOURCES + ":team:temporary", "resource", "expiring");
        source.zadd(EXPIRABLE, 12345, RESOURCES + ":team:temporary");
        source.hset(LOCKS + ":team:other", "owner", "owner");
        // Even without the old hash an orphaned expiry would apply to a newly restored hash.
        target.zadd(index, 1, prefix + "persistent");
        target.zadd(index, 2, prefix + "temporary");
        target.zadd(index, 3, prefix + "other");
        Map<String, String> original = snapshot(source);
        Map<String, String> destination = snapshot(target);
        ModuleConfiguration config = targetConfig().expirablePrefix("custom:expiry");
        ClusterPartitionMigrationTask preview = new ClusterPartitionMigrationTask(readOnly(sourceProvider),
                readOnly(targetProvider), sourceConfig(), config);
        JsonObject report = await(context, preview::dryRun);
        context.assertEquals(0L, report.getLong("wouldReplace"));
        context.assertEquals(1L, report.getLong("wouldRemoveExpirations"));
        context.assertEquals(original, snapshot(source));
        context.assertEquals(destination, snapshot(target));

        migrate(context, new ClusterPartitionMigrationTask(sourceProvider, targetProvider, sourceConfig(), config));
        context.assertNull(target.zscore(index, prefix + "persistent"));
        context.assertEquals(12345d, target.zscore(index, prefix + "temporary"));
        context.assertEquals(3d, target.zscore(index, prefix + "other"));
        context.assertEquals(original, snapshot(source));
    }

    @Test
    public void globalExpirableSetIsSplitPerPartitionWithRewrittenMembers(TestContext context) {
        long scoreA = 1_893_456_000_000L;
        long scoreB = 1_893_456_999_000L;
        source.zadd(EXPIRABLE, scoreA, RESOURCES + ":project:a");
        source.zadd(EXPIRABLE, scoreB, RESOURCES + ":other:b");

        migrate(context);

        context.assertFalse(target.exists(EXPIRABLE), "the global expirable set must not be copied");
        context.assertEquals(1L, target.zcard(CLUSTER_EXPIRABLE + ":{project}"));
        context.assertEquals(1L, target.zcard(CLUSTER_EXPIRABLE + ":{other}"));
        context.assertEquals((double) scoreA, target.zscore(CLUSTER_EXPIRABLE + ":{project}", CLUSTER_RESOURCES + ":{project}:a"),
                "member must be rewritten to its tagged form and keep its score");
        context.assertEquals((double) scoreB, target.zscore(CLUSTER_EXPIRABLE + ":{other}", CLUSTER_RESOURCES + ":{other}:b"));
        context.assertEquals(2L, source.zcard(EXPIRABLE));
    }

    // ------------------------------------------------------------------
    // locks + delta
    // ------------------------------------------------------------------

    @Test
    public void lockIsCopiedTaggedWithItsTtl(TestContext context) {
        source.hset(LOCKS + ":project:server:test", "owner", "someowner");
        source.hset(LOCKS + ":project:server:test", "mode", "silent");
        source.pexpire(LOCKS + ":project:server:test", 60_000L);

        migrate(context);

        context.assertEquals("someowner", target.hget(CLUSTER_LOCKS + ":{project}:server:test", "owner"));
        Long pttl = target.pttl(CLUSTER_LOCKS + ":{project}:server:test");
        context.assertTrue(pttl > 0L && pttl <= 60_000L, "TTL must survive the copy, was " + pttl);
    }

    @Test
    public void queuedTtlReadDoesNotDropALiveLock(TestContext context) {
        String key = LOCKS + ":project:lock";
        Promise<Void> queued = Promise.promise();
        Promise<Void> release = Promise.promise();
        RedisProvider delayed = () -> sourceProvider.redis().map(delegate -> new RedisAPI() {
            @Override
            public void close() { delegate.close(); }

            @Override
            public Future<Response> send(Command command, String... args) {
                if (command == Command.PTTL && key.equals(args[0])) {
                    queued.tryComplete();
                    return release.future().compose(v -> delegate.send(command, args));
                }
                return delegate.send(command, args);
            }
        });
        TestLease lease = new TestLease(LOCK_KEY);
        target.set(LOCK_KEY, lease.token());
        await(context, sourceProvider::redis);
        await(context, targetProvider::redis);
        source.hset(key, "owner", "original");
        source.pexpire(key, 4000);
        Future<Boolean> copy = new ClusterPartitionMigrationTask(delayed, targetProvider, targetConfig()).run(lease);
        await(context, queued::future);
        // More than half the TTL elapses before Redis receives the PTTL command.
        pause(context, 2300);
        release.complete();
        context.assertTrue(await(context, () -> copy));
        target.del(LOCK_KEY);
        assertMatchingLockDeadline(context, key, CLUSTER_LOCKS + ":{project}:lock");
    }

    private RedisProvider sourceRejectingExpiryTime(String error) {
        return () -> sourceProvider.redis().map(delegate -> new RedisAPI() {
            @Override
            public void close() { delegate.close(); }

            @Override
            public Future<Response> send(Command command, String... args) {
                if (command == Command.PEXPIRETIME) {
                    return Future.failedFuture(error);
                }
                return delegate.send(command, args);
            }
        });
    }

    @Test
    public void deniedExpiryReadFailsCopyWithoutChangingTheSourceOrBypassingPermissions(TestContext context) {
        String lock = LOCKS + ":project:lock";
        source.hset(RESOURCES + ":project:item", "resource", "original");
        source.hset(lock, "owner", "original");
        source.pexpire(lock, 60_000);
        Map<String, String> before = snapshot(source);
        RedisProvider denied = sourceRejectingExpiryTime("NOPERM no permission for 'pexpiretime'");
        ClusterPartitionMigrationTask copy = new ClusterPartitionMigrationTask(denied, targetProvider, targetConfig());

        context.assertFalse(runUnderLock(context, copy, target, new TestLease(LOCK_KEY)));
        context.assertEquals("original", target.hget(CLUSTER_RESOURCES + ":{project}:item", "resource"));
        context.assertFalse(target.exists(CLUSTER_LOCKS + ":{project}:lock"));
        context.assertFalse(target.exists(DONE_KEY));
        context.assertTrue(target.exists(PENDING_KEY));
        context.assertEquals(before, snapshot(source));
        context.assertTrue(source.pttl(lock) > 0);
        awaitFailure(context, () -> ClusterPartitionMigrationTask.verifyNoUnmigratedData(targetProvider, targetConfig()));

        // The source is still frozen. Retry with restored read access and the existing pending journal.
        migrate(context);
        context.assertTrue(target.exists(DONE_KEY));
        context.assertFalse(target.exists(PENDING_KEY));
        context.assertTrue(target.keys("rest-storage:migration:permit:*").isEmpty());
        context.assertEquals(before, snapshot(source));
        assertMatchingLockDeadline(context, lock, CLUSTER_LOCKS + ":{project}:lock");
    }

    @Test
    public void legacyRedisUsesTheSourceClockForExpiringKeys(TestContext context) {
        RedisProvider legacy = sourceRejectingExpiryTime("ERR unknown command 'PEXPIRETIME'");
        String key = LOCKS + ":project:lock";
        source.hset(key, "owner", "original");
        source.pexpire(key, 60_000);
        migrate(context, new ClusterPartitionMigrationTask(legacy, targetProvider, targetConfig()));
        assertMatchingLockDeadline(context, key, CLUSTER_LOCKS + ":{project}:lock");
    }

    private void assertMatchingLockDeadline(TestContext context, String sourceKey, String targetKey) {
        long sourceTtl = source.pttl(sourceKey);
        long targetTtl = target.pttl(targetKey);
        context.assertTrue(sourceTtl > 0 && targetTtl > 0 && Math.abs(sourceTtl - targetTtl) <= 100,
                "expected matching remaining TTLs, source=" + sourceTtl + ", target=" + targetTtl);
        context.assertEquals("original", target.hget(targetKey, "owner"));
    }

    @Test
    public void delayedRestoreDoesNotExtendALiveLock(TestContext context) {
        copyLockWithDelay(context, 60_000);
        long sourceTtl = source.pttl(LOCKS + ":project:lock");
        long targetTtl = target.pttl(CLUSTER_LOCKS + ":{project}:lock");
        context.assertTrue(targetTtl > 0 && targetTtl <= sourceTtl + 100,
                "transfer time must count against the lock TTL, source=" + sourceTtl + ", target=" + targetTtl);
    }

    @Test
    public void delayedRestoreSkipsALockThatExpiredInTransit(TestContext context) {
        copyLockWithDelay(context, 2_000);
        context.assertFalse(source.exists(LOCKS + ":project:lock"));
        context.assertFalse(target.exists(CLUSTER_LOCKS + ":{project}:lock"));
    }

    private void copyLockWithDelay(TestContext context, long ttl) {
        String key = LOCKS + ":project:lock";
        Promise<Void> queued = Promise.promise();
        Promise<Void> release = Promise.promise();
        RedisProvider slow = delayWrite(CLUSTER_LOCKS + ":{project}:lock", queued, release);
        TestLease lease = new TestLease(LOCK_KEY);
        target.set(LOCK_KEY, lease.token());
        await(context, sourceProvider::redis);
        await(context, targetProvider::redis);
        source.hset(key, "owner", "old");
        source.pexpire(key, ttl);
        Future<Boolean> copy = new ClusterPartitionMigrationTask(sourceProvider, slow, targetConfig()).run(lease);
        await(context, () -> Future.any(queued.future(), copy));
        context.assertTrue(queued.future().isComplete(), "the restore should reach the destination queue");
        // Hold the actual EVAL after authorization, beyond the short lock's deadline.
        pause(context, 2_100);
        release.complete();
        context.assertTrue(await(context, () -> copy));
        context.assertTrue(target.exists(DONE_KEY));
        target.del(LOCK_KEY);
    }

    @Test
    public void deltaKeysAreCopiedTagged(TestContext context) {
        source.set(DELTA_RESOURCES + ":project:server:test", "42");
        source.set(DELTA_ETAGS + ":project:server:test", "etag-7");

        migrate(context);

        context.assertEquals("42", target.get(CLUSTER_DELTA_RESOURCES + ":{project}:server:test"));
        context.assertEquals("etag-7", target.get(CLUSTER_DELTA_ETAGS + ":{project}:server:test"));
    }

    // ------------------------------------------------------------------
    // whole-keyspace behaviour
    // ------------------------------------------------------------------

    @Test
    public void allPartitionsAndNestingLevelsAreCopied(TestContext context) {
        source.hset(RESOURCES + ":alpha:one", "resource", "1");
        source.hset(RESOURCES + ":alpha:two:three", "resource", "2");
        source.hset(RESOURCES + ":beta:x", "resource", "3");
        source.zadd(COLLECTIONS + ":alpha", 1d, "one");
        source.zadd(COLLECTIONS + ":alpha:two", 1d, "three");
        source.zadd(COLLECTIONS + ":beta", 1d, "x");
        source.zadd(COLLECTIONS, 1d, "alpha");
        source.zadd(COLLECTIONS, 1d, "beta");

        migrate(context);

        context.assertTrue(target.exists(CLUSTER_RESOURCES + ":{alpha}:one"));
        context.assertTrue(target.exists(CLUSTER_RESOURCES + ":{alpha}:two:three"));
        context.assertTrue(target.exists(CLUSTER_RESOURCES + ":{beta}:x"));
        context.assertTrue(target.exists(CLUSTER_COLLECTIONS + ":{alpha}"));
        context.assertTrue(target.exists(CLUSTER_COLLECTIONS + ":{alpha}:two"));
        context.assertTrue(target.exists(CLUSTER_COLLECTIONS + ":{beta}"));
        context.assertEquals(Set.of(CLUSTER_RESOURCES + ":{alpha}:one", CLUSTER_RESOURCES + ":{alpha}:two:three", CLUSTER_RESOURCES + ":{beta}:x",
                        CLUSTER_COLLECTIONS + ":{alpha}", CLUSTER_COLLECTIONS + ":{alpha}:two", CLUSTER_COLLECTIONS + ":{beta}",
                        REGISTRY, DONE_KEY, ClusterLayoutRegistry.KEY), target.keys("*"));
        context.assertEquals(Set.of("alpha", "beta"), target.smembers(REGISTRY));
    }

    @Test
    public void emptyKeyspaceRecordsLayoutAndCompletion(TestContext context) {
        migrate(context);

        context.assertEquals(Set.of(DONE_KEY, ClusterLayoutRegistry.KEY), target.keys("*"));
        context.assertTrue(source.keys("*").isEmpty());
    }

    // ------------------------------------------------------------------
    // completion flag / re-runs
    // ------------------------------------------------------------------

    @Test
    public void doneFlagIsSetOnTargetOnly(TestContext context) {
        source.hset(RESOURCES + ":project:server:test", "resource", "v1");
        context.assertFalse(await(context, () -> task().isDone()));

        migrate(context);

        context.assertTrue(target.exists(DONE_KEY), "the completion flag must be set on the target");
        context.assertFalse(source.exists(DONE_KEY), "the source must never be modified");
        context.assertTrue(await(context, () -> task().isDone()));
    }

    /**
     * Data written to the source <i>after</i> a successful run is not copied by a second run, proving the second
     * run short-circuited on the completion flag.
     */
    @Test
    public void secondRunSkipsEntirelyOnceDoneFlagIsSet(TestContext context) {
        source.hset(RESOURCES + ":project:server:test", "resource", "v1");
        migrate(context);

        source.hset(RESOURCES + ":other:server:test", "resource", "v2");
        migrate(context);

        context.assertFalse(target.exists(CLUSTER_RESOURCES + ":{other}:server:test"),
                "a run skipped due to the completion flag must not copy anything");
    }

    /**
     * Removing the completion flag allows a full re-copy (e.g. after the source was changed again before the
     * switch-over), which overwrites what was copied before and produces the very same result.
     */
    @Test
    public void reRunAfterRemovingDoneFlagOverwritesWithIdenticalResult(TestContext context) {
        source.hset(RESOURCES + ":project:server:test", "resource", "{\"foo\":\"bar\"}");
        source.zadd(COLLECTIONS + ":project:server", 1d, "test");
        source.zadd(COLLECTIONS, 1d, "project");
        source.zadd(EXPIRABLE, 1_893_456_000_000d, RESOURCES + ":project:server:test");

        migrate(context);
        target.del(DONE_KEY);
        Map<String, String> afterFirstRun = snapshot(target);

        source.hset(RESOURCES + ":project:server:test", "resource", "{\"foo\":\"changed\"}");
        migrate(context);
        target.del(DONE_KEY);

        context.assertEquals(afterFirstRun.keySet(), snapshot(target).keySet(), "re-running must not create other keys");
        context.assertEquals("{\"foo\":\"changed\"}", target.hget(CLUSTER_RESOURCES + ":{project}:server:test", "resource"),
                "re-running must overwrite previously copied keys with the current source content");
    }

    @Test
    public void unreachableSourceFailsWithoutSettingDoneFlag(TestContext context) throws IOException {
        ModuleConfiguration unreachable = new ModuleConfiguration()
                .redisHost("127.0.0.1")
                .redisPort(freePort())
                .redisReconnectAttempts(0);
        RedisProvider unreachableProvider = new DefaultRedisProvider(vertx, unreachable,
                RestStorageExceptionFactory.newRestStorageThriftyExceptionFactory());

        Boolean result = runUnderLock(context, new ClusterPartitionMigrationTask(unreachableProvider, targetProvider,
                targetConfig()), target, new TestLease(LOCK_KEY));

        context.assertEquals(Boolean.FALSE, result);
        context.assertFalse(target.exists(DONE_KEY), "a failed run must be retried, i.e. must not set the flag");
    }

    // ------------------------------------------------------------------
    // migration lock
    // ------------------------------------------------------------------

    /**
     * Once the lock is lost, another instance may be copying concurrently: the copy must stop writing and must not
     * set the completion flag.
     */
    @Test
    public void copyStopsWithoutSettingDoneFlagOnceLockIsLost(TestContext context) {
        int totalKeys = 500;
        Pipeline pipeline = source.pipelined();
        for (int i = 0; i < totalKeys; i++) {
            pipeline.hset(RESOURCES + ":project:item" + i, "resource", "v" + i);
        }
        pipeline.sync();

        Boolean result = runUnderLock(context, task(), target, new TestLease(LOCK_KEY, 100));

        context.assertEquals(Boolean.FALSE, result);
        context.assertFalse(target.exists(DONE_KEY));
        int copied = target.keys(CLUSTER_RESOURCES + ":{project}:*").size();
        context.assertTrue(copied <= 100, "no key may be written once the lease is lost, copied " + copied);
    }

    /**
     * The completion flag is only set while the lock in Redis still holds this run's token, even if the local
     * view of the lease is outdated (e.g. after a stall right before setting the flag).
     */
    @Test
    public void doneFlagIsNotSetOnceLockWasTakenOverByAnotherInstance(TestContext context) {
        source.hset(RESOURCES + ":project:a", "resource", "x");
        TestLease lease = new TestLease(LOCK_KEY);
        target.set(LOCK_KEY, "other-instance:other-token");
        target.hset(CLUSTER_RESOURCES + ":{project}:a", "resource", "new");

        Boolean result = await(context, () -> task().run(lease));

        context.assertEquals(Boolean.FALSE, result);
        context.assertFalse(target.exists(DONE_KEY));
        context.assertEquals("other-instance:other-token", target.get(LOCK_KEY));
        context.assertEquals("new", target.hget(CLUSTER_RESOURCES + ":{project}:a", "resource"));
    }

    @Test
    public void runFailsUnderTheLockOfAnotherNamespace(TestContext context) {
        source.hset(RESOURCES + ":project:a", "resource", "x");

        Boolean result = runUnderLock(context, task(), target, new TestLease("rest-storage:migration:lock"));

        context.assertEquals(Boolean.FALSE, result);
        context.assertTrue(target.keys("*").isEmpty(), "nothing may be written without the right lock");
    }

    /**
     * Every target key namespace has its own lock and completion flag: migrating one must not make another one
     * skip its migration.
     */
    @Test
    public void targetNamespacesAreMigratedIndependently(TestContext context) {
        source.hset(RESOURCES + ":project:a", "resource", "x");
        migrate(context);
        ModuleConfiguration otherNamespace = targetConfig()
                .resourcesPrefix("ns2:resources")
                .collectionsPrefix("ns2:collections")
                .expirablePrefix("ns2:expirable")
                .lockPrefix("ns2:locks")
                .deltaResourcesPrefix("ns2-delta:resources")
                .deltaEtagsPrefix("ns2-delta:etags");
        ClusterPartitionMigrationTask otherTask = new ClusterPartitionMigrationTask(sourceProvider, targetProvider,
                sourceConfig(), otherNamespace);
        context.assertFalse(await(context, otherTask::isDone), "another namespace's flag must not count");

        migrate(context, otherTask, target, otherNamespace);

        context.assertEquals("x", target.hget("ns2:resources:{project}:a", "resource"));
        context.assertTrue(target.exists("rest-storage:migration:{ns2:resources}:tasks:cluster-partition-migration:done"));
        context.assertTrue(await(context, otherTask::isDone));
        context.assertTrue(await(context, () -> task().isDone()));
    }

    /** Braces in the prefix must not end the hash tag early, it would not keep lock and flag in one slot then. */
    @Test
    public void lockKeyHashTagSpansTheWholeResourcesPrefix(TestContext context) {
        context.assertEquals("rest-storage:migration:{%7Dodd%7B%25:resources}:lock",
                ClusterPartitionMigrationTask.lockKey(targetConfig().resourcesPrefix("}odd{%:resources")));
    }

    // ------------------------------------------------------------------
    // same Redis as source and target
    // ------------------------------------------------------------------

    /**
     * Switching the key layout within a single (non-cluster) Redis with the default prefixes: the tagged copies are
     * written into the separate cluster key namespace next to the untouched originals.
     */
    @Test
    public void sameRedisAsSourceAndTargetKeepsOriginalsAndAddsTaggedCopies(TestContext context) {
        source.hset(RESOURCES + ":project:server:test", "resource", "v1");
        source.zadd(COLLECTIONS + ":project:server", 1d, "test");
        source.zadd(COLLECTIONS, 1d, "project");
        source.zadd(EXPIRABLE, 1_893_456_000_000d, RESOURCES + ":project:server:test");
        source.set(DELTA_RESOURCES + ":project:server:test", "42");
        source.set(DELTA_ETAGS + ":project:server:test", "etag-7");
        ModuleConfiguration sameRedisClusterLayout = sourceConfig().storageType(ModuleConfiguration.StorageType.rediscluster)
                .clusterMigrationSourceStopped(true);
        ClusterPartitionMigrationTask sameRedisTask =
                new ClusterPartitionMigrationTask(sourceProvider, sourceProvider, sameRedisClusterLayout);

        migrate(context, sameRedisTask, source, sameRedisClusterLayout);
        source.del(DONE_KEY);
        migrate(context, sameRedisTask, source, sameRedisClusterLayout);

        context.assertEquals(Set.of(
                        RESOURCES + ":project:server:test", COLLECTIONS + ":project:server", COLLECTIONS, EXPIRABLE,
                        DELTA_RESOURCES + ":project:server:test", DELTA_ETAGS + ":project:server:test",
                        CLUSTER_RESOURCES + ":{project}:server:test", CLUSTER_COLLECTIONS + ":{project}:server",
                        CLUSTER_EXPIRABLE + ":{project}", CLUSTER_DELTA_RESOURCES + ":{project}:server:test",
                        CLUSTER_DELTA_ETAGS + ":{project}:server:test", REGISTRY, DONE_KEY, ClusterLayoutRegistry.KEY),
                source.keys("*"), "originals must be kept next to the copies in the cluster key namespace");
        context.assertEquals("v1", source.hget(RESOURCES + ":project:server:test", "resource"));
        context.assertEquals("v1", source.hget(CLUSTER_RESOURCES + ":{project}:server:test", "resource"));
        context.assertEquals("42", source.get(DELTA_RESOURCES + ":project:server:test"));
        context.assertEquals("42", source.get(CLUSTER_DELTA_RESOURCES + ":{project}:server:test"));
        context.assertEquals("etag-7", source.get(DELTA_ETAGS + ":project:server:test"));
        context.assertEquals("etag-7", source.get(CLUSTER_DELTA_ETAGS + ":{project}:server:test"));
        context.assertEquals(1_893_456_000_000d, source.zscore(CLUSTER_EXPIRABLE + ":{project}",
                CLUSTER_RESOURCES + ":{project}:server:test"));
    }

    /**
     * Same Redis with explicitly configured, identical prefixes for both key layouts: the copy of resource
     * {@code /team/item} would be written to the source key of resource <code>/{team}/item</code>, overwriting it
     * before it got copied. Such a configuration is rejected before anything is read or written.
     */
    @Test
    public void sameRedisWithIdenticalPrefixesIsRejected(TestContext context) {
        source.hset(RESOURCES + ":team:item", "resource", "plain");
        source.hset(RESOURCES + ":{team}:item", "resource", "braced");
        Map<String, String> before = snapshot(source);

        try {
            new ClusterPartitionMigrationTask(sourceProvider, sourceProvider, sourceConfig(), sourceConfig());
            context.fail("identical prefixes on the same Redis must be rejected");
        } catch (IllegalArgumentException e) {
            context.assertTrue(e.getMessage().contains("'" + RESOURCES + "'"), e.getMessage());
        }

        context.assertEquals(before, snapshot(source));
    }

    /** A target key space nested below a source key space (or vice versa) collides just the same. */
    @Test
    public void sameRedisWithNestedPrefixesIsRejected(TestContext context) {
        ModuleConfiguration nestedTarget = sourceConfig().storageType(ModuleConfiguration.StorageType.rediscluster)
                .resourcesPrefix(COLLECTIONS + ":cluster");
        try {
            new ClusterPartitionMigrationTask(sourceProvider, sourceProvider, sourceConfig(), nestedTarget);
            context.fail("a target prefix nested below a source prefix on the same Redis must be rejected");
        } catch (IllegalArgumentException e) {
            context.assertTrue(e.getMessage().contains("'" + COLLECTIONS + ":cluster'"), e.getMessage());
        }
        // different Redis servers: the very same prefixes are fine
        new ClusterPartitionMigrationTask(sourceProvider, targetProvider, sourceConfig(), sourceConfig());
    }

    // ------------------------------------------------------------------
    // batching / multi-page SCAN + ZSCAN
    // ------------------------------------------------------------------

    /**
     * Forces several {@code SCAN} pages ({@code SCAN_COUNT = 1000}) and dozens of {@code BATCH_SIZE = 50} batches;
     * a bug in the cursor loop or the batch runner would surface as a missing key here.
     */
    @Test
    public void largeKeyspaceSpanningMultipleScanPagesIsFullyCopied(TestContext context) {
        int totalKeys = 2_500;
        String[] partitions = {"alpha", "beta", "gamma"};
        Pipeline pipeline = source.pipelined();
        for (int i = 0; i < totalKeys; i++) {
            pipeline.hset(RESOURCES + ":" + partitions[i % partitions.length] + ":item" + i, "resource", "v" + i);
        }
        pipeline.sync();

        migrate(context);

        long taggedCount = 0;
        for (String partition : partitions) {
            taggedCount += target.keys(CLUSTER_RESOURCES + ":{" + partition + "}:*").size();
        }
        context.assertEquals((long) totalKeys, taggedCount, "every key must be copied exactly once");
        context.assertEquals(Set.of(partitions), target.smembers(REGISTRY));
    }

    @Test
    public void largeExpirableSetSpanningMultipleZscanPagesIsFullyRedistributed(TestContext context) {
        int totalEntries = 2_500;
        String[] partitions = {"alpha", "beta", "gamma"};
        Pipeline pipeline = source.pipelined();
        for (int i = 0; i < totalEntries; i++) {
            pipeline.zadd(EXPIRABLE, (double) i, RESOURCES + ":" + partitions[i % partitions.length] + ":item" + i);
        }
        pipeline.sync();

        migrate(context);

        long total = 0;
        for (String partition : partitions) {
            total += target.zcard(CLUSTER_EXPIRABLE + ":{" + partition + "}");
        }
        context.assertEquals((long) totalEntries, total, "every expirable entry must be redistributed exactly once");
    }

    // ------------------------------------------------------------------
    // Takeover, startup and source compatibility
    // ------------------------------------------------------------------

    @Test
    public void delayedRestoreCannotOverwriteTheNewOwnersWrites(TestContext context) {
        String destination = CLUSTER_RESOURCES + ":{project}:a";
        String index = CLUSTER_EXPIRABLE + ":{project}";
        source.hset(RESOURCES + ":project:a", "resource", "old");
        target.zadd(index, 1d, destination);
        takeOverBeforeWrite(context, destination, () -> {
            context.assertNull(target.zscore(index, destination));
            target.hset(destination, "resource", "new");
            target.zadd(index, 2000d, destination);
        });
        context.assertEquals("new", target.hget(destination, "resource"));
        context.assertEquals(2000d, target.zscore(index, destination));
    }

    @Test
    public void delayedExpiryCannotReinstateAnOldDeadline(TestContext context) {
        String destination = CLUSTER_EXPIRABLE + ":{project}";
        String member = CLUSTER_RESOURCES + ":{project}:a";
        source.zadd(EXPIRABLE, 1000d, RESOURCES + ":project:a");
        takeOverBeforeWrite(context, destination, () -> target.zadd(destination, 2000d, member));
        context.assertEquals(2000d, target.zscore(destination, member));
    }

    @Test
    public void delayedRegistrationCannotRecreateARemovedPartition(TestContext context) {
        source.zadd(COLLECTIONS, 1d, "project");
        takeOverBeforeWrite(context, REGISTRY, () -> target.srem(REGISTRY, "project"));
        context.assertFalse(target.sismember(REGISTRY, "project"));
    }

    private RedisProvider delayWrite(String destination, Promise<Void> queued, Promise<Void> release) {
        return () -> targetProvider.redis().map(delegate -> new RedisAPI() {
            @Override
            public void close() {
                delegate.close();
            }

            @Override
            public Future<Response> send(Command cmd, String... args) {
                if (cmd == Command.EVAL && destination.equals(args[2])) {
                    queued.complete();
                    return release.future().compose(v -> delegate.send(cmd, args));
                }
                return delegate.send(cmd, args);
            }
        });
    }

    private void takeOverBeforeWrite(TestContext context, String destination, Runnable afterCopy) {
        Promise<Void> queued = Promise.promise();
        Promise<Void> release = Promise.promise();
        RedisProvider slow = delayWrite(destination, queued, release);
        TestLease first = new TestLease(LOCK_KEY);
        target.set(LOCK_KEY, first.token());
        Future<Boolean> old = new ClusterPartitionMigrationTask(sourceProvider, slow, targetConfig()).run(first);
        await(context, queued::future);
        // Simulate lease expiry after the write has left the migration task.
        target.del(LOCK_KEY);
        awaitFailure(context, () -> ClusterPartitionMigrationTask.verifyNoUnmigratedData(targetProvider, targetConfig()));
        migrate(context);
        afterCopy.run();
        String done = target.get(DONE_KEY);
        release.complete();
        context.assertFalse(await(context, () -> old));
        context.assertEquals(done, target.get(DONE_KEY));
        context.assertEquals(Set.of(DONE_KEY, ClusterLayoutRegistry.KEY), target.keys("rest-storage:migration:*"));
    }

    @Test
    public void unconfiguredInstanceAwaitsTheOwnerAndRejectsFailure(TestContext context) {
        target.set(LOCK_KEY, "owner");
        Future<Void> waiting = ClusterPartitionMigrationTask.verifyNoUnmigratedData(vertx, targetProvider, targetConfig());
        pause(context, 200);
        context.assertFalse(waiting.isComplete());
        target.set(LOCK_KEY, "owner:FAILED");
        awaitFailure(context, () -> waiting);
        awaitFailure(context, () -> ClusterPartitionMigrationTask.verifyNoUnmigratedData(targetProvider, targetConfig()));

        target.set(LOCK_KEY, "next");
        Future<Void> retry = ClusterPartitionMigrationTask.verifyNoUnmigratedData(vertx, targetProvider, targetConfig());
        pause(context, 200);
        context.assertFalse(retry.isComplete());
        target.set(DONE_KEY, ClusterPartitionMigrationTask.KeyPrefixes.of(targetConfig()).completion());
        target.del(LOCK_KEY);
        await(context, () -> retry);
    }

    @Test
    public void rootDocumentPreventsStartupAndCompletion(TestContext context) {
        source.hset(RESOURCES, "resource", "root");
        source.hset(RESOURCES + ":other", "resource", "other");
        context.assertFalse(runUnderLock(context, task(), target, new TestLease(LOCK_KEY)));
        context.assertFalse(target.exists(DONE_KEY));
        context.assertFalse(target.exists(CLUSTER_RESOURCES + ":{other}"));
        context.assertEquals("root", source.hget(RESOURCES, "resource"));

        // A fresh target containing only a bare document must also reject a source-less startup.
        awaitFailure(context, () -> ClusterPartitionMigrationTask.verifyNoUnmigratedData(sourceProvider, targetConfig()));
    }

    @Test
    public void configuredSourcePrefixesAreLiteralInScanPatterns(TestContext context) {
        String prefix = "foo[1]*?\\:res";
        source.hset(prefix + ":project:a", "resource", "literal");
        source.hset("foo1x:res:project:a", "resource", "other");
        migrate(context, new ClusterPartitionMigrationTask(sourceProvider, targetProvider,
                sourceConfig().resourcesPrefix(prefix), targetConfig()));
        context.assertEquals("literal", target.hget(CLUSTER_RESOURCES + ":{project}:a", "resource"));
    }

    @Test
    public void identicalPrefixesRemainUsableOnDifferentServers(TestContext context) {
        ModuleConfiguration config = targetConfig().resourcesPrefix(RESOURCES);
        source.hset(RESOURCES + ":project:a", "resource", "literal");
        ClusterPartitionMigrationTask copy =
                new ClusterPartitionMigrationTask(sourceProvider, targetProvider, sourceConfig(), config);
        await(context, copy::validateSource);
        migrate(context, copy, target, config);
        context.assertEquals("literal", target.hget(RESOURCES + ":{project}:a", "resource"));
        await(context, () -> ClusterPartitionMigrationTask.verifyNoUnmigratedData(targetProvider, config));
    }

    @Test
    public void differentAddressesForOneRedisCannotBypassPrefixChecks(TestContext context) throws IOException {
        source.hset(RESOURCES + ":team:item", "resource", "first");
        source.hset(RESOURCES + ":next:{team}:item", "resource", "second");
        Map<String, String> before = snapshot(source);
        JsonObject config = new JsonObject()
                .put("port", freePort())
                .put("storageType", "rediscluster")
                .put("clusterMigrationSourceStopped", true)
                .put("resourcesPrefix", RESOURCES + ":next")
                .put("redisHosts", new JsonArray().add("127.0.0.1"))
                .put("redisPorts", new JsonArray().add(sourceContainer.getMappedPort(REDIS_PORT)))
                .put("clusterMigrationSource", new JsonObject().put("redisHost", "localhost")
                        .put("resourcesPrefix", RESOURCES)
                        .put("redisPort", sourceContainer.getMappedPort(REDIS_PORT)));
        Throwable failure = awaitFailure(context,
                () -> vertx.deployVerticle(new RestStorageMod(), new DeploymentOptions().setConfig(config)));
        context.assertTrue(failure.getMessage().contains("overlaps"), failure.toString());
        context.assertEquals(before, snapshot(source));
    }

    @Test
    public void bracedAndUnbracedNamesRemainIndependentAfterMigration(TestContext context) {
        Storage plain = newStorage(context, false);
        putDocument(context, plain, "/team/item", "plain", "plain-etag", 3600);
        putDocument(context, plain, "/{team}/item", "braced", "braced-etag", 3600);
        Map<String, String> before = snapshot(source);
        migrate(context);
        Storage cluster = newStorage(context, true);
        context.assertEquals("plain-etag", ((DocumentResource) getResource(context, cluster, "/team/item")).etag);
        context.assertEquals("braced-etag", ((DocumentResource) getResource(context, cluster, "/{team}/item")).etag);
        context.assertEquals(2L, target.scard(REGISTRY));
        context.assertEquals(2, target.keys(CLUSTER_EXPIRABLE + ":*").size());
        CollectionResource root = (CollectionResource) getResource(context, cluster, "/");
        context.assertTrue(root.items.stream().anyMatch(item -> "team".equals(item.name)));
        context.assertTrue(root.items.stream().anyMatch(item -> "{team}".equals(item.name)));

        putDocument(context, cluster, "/{team}/item", "updated", "new-etag", -1);
        context.assertEquals("plain-etag", ((DocumentResource) getResource(context, cluster, "/team/item")).etag);
        context.assertFalse(delete(context, cluster, "/team").error);
        context.assertFalse(getResource(context, cluster, "/team/item").exists);
        context.assertEquals("new-etag", ((DocumentResource) getResource(context, cluster, "/{team}/item")).etag);
        context.assertFalse(delete(context, cluster, "/").error);
        context.assertFalse(getResource(context, cluster, "/{team}/item").exists);
        context.assertEquals(before, snapshot(source));
    }

    @Test
    public void verifyPassesOnEmptyCluster(TestContext context) {
        await(context, () -> ClusterPartitionMigrationTask.verifyNoUnmigratedData(targetProvider, targetConfig()));
    }

    @Test
    public void verifyFailsIfRootCollectionOfPlainLayoutExists(TestContext context) {
        target.zadd(COLLECTIONS, 1d, "project");

        Throwable failure = awaitFailure(context,
                () -> ClusterPartitionMigrationTask.verifyNoUnmigratedData(targetProvider, targetConfig()));

        context.assertTrue(failure.getMessage().contains("clusterMigrationSource"), failure.getMessage());
    }

    @Test
    public void verifyFailsIfGlobalExpirableSetOfPlainLayoutExists(TestContext context) {
        target.zadd(EXPIRABLE, 1d, RESOURCES + ":project:a");

        awaitFailure(context, () -> ClusterPartitionMigrationTask.verifyNoUnmigratedData(targetProvider, targetConfig()));
    }

    @Test
    public void startupChecksMigrationStateAgainAfterScanningAndSkipsScanOnceDone(TestContext context) {
        Promise<Void> scanning = Promise.promise();
        Promise<Void> release = Promise.promise();
        RedisProvider delayed = () -> targetProvider.redis().map(delegate -> new RedisAPI() {
            @Override
            public void close() { delegate.close(); }

            @Override
            public Future<Response> send(Command command, String... args) {
                if (command == Command.SCAN) {
                    if (!scanning.tryComplete()) {
                        return Future.failedFuture("Unexpected scan of a completed migration");
                    }
                    return release.future().compose(v -> delegate.send(command, args));
                }
                return delegate.send(command, args);
            }
        });
        Future<Void> startup = ClusterPartitionMigrationTask.verifyNoUnmigratedData(delayed, targetConfig());
        await(context, scanning::future);
        target.sadd(PENDING_KEY, "");
        release.complete();
        Throwable failure = awaitFailure(context, () -> startup);
        context.assertTrue(failure.getMessage().contains("interrupted"), failure.toString());

        target.del(PENDING_KEY);
        target.set(DONE_KEY, ClusterPartitionMigrationTask.KeyPrefixes.of(targetConfig()).completion());
        await(context, () -> ClusterPartitionMigrationTask.verifyNoUnmigratedData(delayed, targetConfig()));
    }

    @Test
    public void standaloneStartupFindsPlainKeysEvenWithoutRootIndexes(TestContext context) {
        // Explicit overrides must not suppress the defaults. Glob characters are literal.
        String custom = "tenant[1]*?:locks";
        ModuleConfiguration config = targetConfig().lockPrefix(custom).collectionsPrefix("tenant:collections")
                .expirablePrefix("tenant:expiry");
        for (String key : List.of(RESOURCES + ":team:item", COLLECTIONS + ":team", DELTA_RESOURCES + ":team:item",
                DELTA_ETAGS + ":team:item", LOCKS + ":team:item", custom + ":team:item", custom + ":{team}:item",
                COLLECTIONS, EXPIRABLE)) {
            source.set(key, "original");
            Throwable failure = awaitFailure(context,
                    () -> ClusterPartitionMigrationTask.verifyNoUnmigratedData(sourceProvider, config));
            context.assertTrue(failure.getMessage().contains("unmigrated data"), failure.toString());
            context.assertEquals("original", source.get(key));
            source.del(key);
        }
        source.set(custom + "-other:team:item", "unrelated");
        await(context, () -> ClusterPartitionMigrationTask.verifyNoUnmigratedData(sourceProvider, config));
    }

    @Test
    public void verifyPassesOncePlainLayoutWasMigrated(TestContext context) {
        target.zadd(COLLECTIONS, 1d, "project");
        target.set(DONE_KEY, ClusterPartitionMigrationTask.KeyPrefixes.of(targetConfig()).completion());

        await(context, () -> ClusterPartitionMigrationTask.verifyNoUnmigratedData(targetProvider, targetConfig()));
    }

    // ------------------------------------------------------------------
    // RestStorageMod startup
    // ------------------------------------------------------------------

    private JsonObject modConfig(int httpPort) {
        return new JsonObject()
                .put("port", httpPort)
                .put("storageType", "rediscluster")
                .put("clusterMigrationSourceStopped", true)
                .put("redisClientType", "CLUSTER")
                .put("redisHosts", new JsonArray().add("127.0.0.1"))
                .put("redisPorts", new JsonArray().add(clusterPort));
    }

    @Test
    public void targetPrefixCannotOverrideThePartitionHashTag(TestContext context) throws IOException {
        source.hset(RESOURCES + ":team:item", "resource", "original");
        JsonObject config = modConfig(freePort()).put("resourcesPrefix", "tenant:{fixed}:resources")
                .put("clusterMigrationSource", new JsonObject().put("redisHost", sourceContainer.getHost())
                        .put("redisPort", sourceContainer.getMappedPort(REDIS_PORT)).put("resourcesPrefix", RESOURCES));
        for (boolean preview : List.of(true, false)) {
            config.put("clusterMigrationDryRun", preview);
            Throwable failure = awaitFailure(context, () -> vertx.deployVerticle(
                    new RestStorageMod(), new DeploymentOptions().setConfig(config)));
            context.assertTrue(failure.getMessage().contains("hash tag"), failure.toString());
            context.assertEquals(0L, target.dbSize());
            context.assertEquals("original", source.hget(RESOURCES + ":team:item", "resource"));
        }
    }

    @Test
    public void invalidSourceConfigurationFailsDeploymentBeforeAnyWrites(TestContext context) throws IOException {
        JsonObject config = modConfig(freePort()).put("clusterMigrationSource",
                new JsonObject().put("redisClientType", "UNKNOWN"));
        for (boolean preview : List.of(false, true)) {
            config.put("clusterMigrationDryRun", preview);
            Throwable failure = awaitFailure(context, () -> vertx.deployVerticle(
                    new RestStorageMod(), new DeploymentOptions().setConfig(config)).timeout(5, TimeUnit.SECONDS));
            while (failure.getCause() != null) {
                failure = failure.getCause();
            }
            context.assertTrue(failure.getMessage().contains("UNKNOWN"), failure.toString());
            context.assertEquals(0L, target.dbSize());
        }
    }

    @Test
    public void failedInPlaceCopyAllowsNormalStartupOnTheSameClusterNodeAndPort(TestContext context) throws IOException {
        // The single cluster primary owns every slot. The original service connects to it directly.
        assertInPlaceFallback(context, target, modConfig(freePort()));
    }

    @Test
    public void failedLayoutSwitchWithSharedStandaloneConnectionAllowsNormalStartup(TestContext context) throws IOException {
        JsonObject config = modConfig(freePort()).put("redisClientType", "STANDALONE")
                .put("redisHosts", new JsonArray().add(sourceContainer.getHost()))
                .put("redisPorts", new JsonArray().add(sourceContainer.getMappedPort(REDIS_PORT)));
        assertInPlaceFallback(context, source, config);
    }

    private void assertInPlaceFallback(TestContext context, Jedis redis, JsonObject layout) throws IOException {
        int port = layout.getInteger("port");
        JsonObject plain = layout.copy().put("storageType", "redis").put("redisClientType", "STANDALONE");
        JsonObject cluster = layout.copy().put("storageAddress", "failed-migration")
                .put("clusterMigrationSource", new JsonObject().put("redisClientType", "STANDALONE"));
        String key = RESOURCES + ":team:item";
        redis.hset(key, Map.of("resource", "original", "etag", "etag-42"));
        redis.hset(RESOURCES + ":{team}:item", "resource", "literal braces");
        long deadline = System.currentTimeMillis() + 3_600_000;
        redis.zadd(COLLECTIONS, deadline, "team");
        redis.zadd(COLLECTIONS + ":team", deadline, "item");
        redis.zadd(EXPIRABLE, deadline, key);
        redis.set(DELTA_RESOURCES + ":team:item", "delta");
        redis.set(DELTA_ETAGS + ":team:item", "etag-42");
        Map<String, String> originals = snapshot(redis);

        // ZADD fails after the hashes, collections and delta keys have been copied.
        redis.set(CLUSTER_EXPIRABLE + ":{team}", "wrong type");
        awaitFailure(context, () -> vertx.deployVerticle(new RestStorageMod(),
                new DeploymentOptions().setConfig(cluster)));
        context.assertEquals("original", redis.hget(CLUSTER_RESOURCES + ":{team}:item", "resource"));
        context.assertEquals("delta", redis.get(CLUSTER_DELTA_RESOURCES + ":{team}:item"));
        context.assertTrue(redis.get(LOCK_KEY).endsWith(":FAILED"));
        context.assertTrue(redis.exists(PENDING_KEY));
        context.assertFalse(redis.exists(DONE_KEY));
        context.assertTrue(snapshot(redis).entrySet().containsAll(originals.entrySet()));
        try (ServerSocket unused = new ServerSocket(port)) {
            context.assertEquals(port, unused.getLocalPort());
        }
        Throwable noHandler = awaitFailure(context,
                () -> vertx.eventBus().request("failed-migration", Buffer.buffer()));
        context.assertEquals(ReplyFailure.NO_HANDLERS, ((ReplyException) noHandler).failureType());
        // A peer without migration settings must also refuse the partial layout.
        Throwable blocked = awaitFailure(context, () -> vertx.deployVerticle(new RestStorageMod(),
                new DeploymentOptions().setConfig(layout)));
        context.assertTrue(blocked.getMessage().contains("has not completed (failed)"), blocked.toString());

        await(context, () -> vertx.deployVerticle(new RestStorageMod(), new DeploymentOptions().setConfig(plain)));
        HttpClient client = vertx.createHttpClient();
        Buffer body = await(context, () -> client.request(HttpMethod.GET, port, "127.0.0.1", "/team/item")
                .compose(HttpClientRequest::send).compose(response -> {
                    context.assertEquals(200, response.statusCode());
                    context.assertEquals("etag-42", response.getHeader("ETag"));
                    return response.body();
                }));
        context.assertEquals("original", body.toString());
        context.assertTrue(snapshot(redis).entrySet().containsAll(originals.entrySet()));
        int status = await(context, () -> client.request(HttpMethod.PUT, port, "127.0.0.1", "/team/item")
                .compose(request -> request.send("resumed")).map(response -> response.statusCode()));
        context.assertEquals(200, status);
        context.assertEquals("resumed", redis.hget(key, "resource"));
        context.assertEquals("literal braces", redis.hget(RESOURCES + ":{team}:item", "resource"));
        context.assertEquals("original", redis.hget(CLUSTER_RESOURCES + ":{team}:item", "resource"));
        context.assertTrue(redis.get(LOCK_KEY).endsWith(":FAILED"));
    }

    @Test
    public void overlappingTargetPrefixesFailPreviewAndStartupBeforeWriting(TestContext context) throws IOException {
        source.hset(RESOURCES + ":team:item", "resource", "original");
        source.set(DELTA_RESOURCES + ":team:item", "delta");
        Map<String, String> before = snapshot(source);
        JsonObject config = modConfig(freePort()).put("deltaResourcesPrefix", CLUSTER_RESOURCES)
                .put("clusterMigrationSource", new JsonObject().put("redisHost", sourceContainer.getHost())
                        .put("redisPort", sourceContainer.getMappedPort(REDIS_PORT))
                        .put("deltaResourcesPrefix", DELTA_RESOURCES));
        for (boolean preview : List.of(true, false)) {
            config.put("clusterMigrationDryRun", preview);
            Throwable failure = awaitFailure(context,
                    () -> vertx.deployVerticle(new RestStorageMod(), new DeploymentOptions().setConfig(config)));
            while (failure.getCause() != null) {
                failure = failure.getCause();
            }
            context.assertTrue(failure.getMessage().contains("overlaps target key prefix"), failure.getMessage());
            context.assertEquals(0L, target.dbSize(), "no copy, lock, journal or completion flag");
            context.assertEquals(before, snapshot(source));
        }
        for (String prefix : List.of(CLUSTER_RESOURCES + ":nested", REGISTRY, "rest-storage:migration")) {
            ModuleConfiguration targetLayout = targetConfig().deltaEtagsPrefix(prefix);
            Throwable failure = awaitFailure(context,
                    () -> ClusterPartitionMigrationTask.verifyNoUnmigratedData(targetProvider, targetLayout));
            context.assertTrue(failure.getMessage().contains("overlaps target key prefix"), failure.getMessage());
        }
    }

    @Test
    public void inPlaceCleanupKeepsBracedOriginalAndActiveMigratedLock(TestContext context) throws IOException {
        String original = ":{team}:item";
        target.hset(":team:item", "resource", "plain");
        target.hset(original, "resource", "braced");
        target.hset(LOCKS + ":team:item", Map.of("owner", "user", "mode", "reject"));
        target.pexpire(LOCKS + ":team:item", 600_000);
        target.zadd(EXPIRABLE, 1, ":team:item");
        int port = freePort();
        JsonObject config = modConfig(port).put("lockPrefix", "custom:locks")
                .put("clusterMigrationSource", new JsonObject().put("redisHost", "127.0.0.1")
                        .put("redisPort", clusterPort).put("resourcesPrefix", "").put("lockPrefix", LOCKS));
        await(context, () -> vertx.deployVerticle(new RestStorageMod(), new DeploymentOptions().setConfig(config)));
        String lock = "custom:locks" + original;
        long before = target.pttl(lock);
        context.assertTrue(before > 0);
        HttpClient client = vertx.createHttpClient();
        int status = await(context, () -> client.request(HttpMethod.POST, port, "127.0.0.1", "/_cleanup")
                .compose(HttpClientRequest::send).map(response -> response.statusCode()));
        context.assertEquals(200, status);
        context.assertFalse(target.exists(CLUSTER_RESOURCES + original));
        context.assertEquals("user", target.hget(lock, "owner"));
        long remaining = target.pttl(lock);
        context.assertTrue(remaining > 0 && remaining <= before);
        int put = await(context, () -> client.request(HttpMethod.PUT, port, "127.0.0.1", "/team/item")
                .compose(request -> request.putHeader("x-lock", "other").send("conflicting"))
                .map(response -> response.statusCode()));
        context.assertEquals(409, put);
        context.assertEquals("user", target.hget(LOCKS + ":team:item", "owner"));
        context.assertEquals("plain", target.hget(":team:item", "resource"));
        context.assertEquals("braced", target.hget(original, "resource"));
    }

    @Test
    public void peerFinishingDuringPreflightDoesNotTriggerAnotherLockOrCopy(TestContext context) {
        source.hset(RESOURCES + ":team:item", "resource", "original");
        Promise<Void> checking = Promise.promise();
        Promise<RedisAPI> paused = Promise.promise();
        RedisProvider delayed = () -> {
            checking.complete();
            return paused.future();
        };
        RedisProvider readOnly = readOnly(targetProvider);
        ClusterPartitionMigrationTask waiting = new ClusterPartitionMigrationTask(delayed, readOnly, targetConfig());
        Future<Void> startup = new MigrateTool(vertx, readOnly, "waiter", LOCK_KEY).addTask(waiting).start();
        await(context, checking::future);
        migrate(context);
        target.hset(CLUSTER_RESOURCES + ":{team}:item", "resource", "newer");
        paused.fail("source retired after cutover");
        await(context, () -> startup);
        context.assertEquals("newer", target.hget(CLUSTER_RESOURCES + ":{team}:item", "resource"));
        context.assertFalse(target.exists(LOCK_KEY));
    }

    @Test
    public void losingSourceSlotVisibilityBeforeCommitLeavesTheOriginalIntact(TestContext context) {
        String original = RESOURCES + ":team:item";
        target.hset(original, "resource", "original");
        Promise<Void> queued = Promise.promise();
        Promise<Void> release = Promise.promise();
        // Read the plain layout directly on this cluster's only primary, as during in-place cutover.
        ModuleConfiguration direct = sourceConfig().redisHost("127.0.0.1").redisPort(clusterPort);
        DefaultRedisProvider connection = new DefaultRedisProvider(vertx, direct,
                RestStorageExceptionFactory.newRestStorageThriftyExceptionFactory());
        RedisProvider sourceWithRevokedAccess = () -> connection.redis().map(delegate -> new RedisAPI() {
            @Override
            public void close() { delegate.close(); }

            @Override
            public Future<Response> send(Command command, String... args) {
                if (command == Command.CLUSTER && release.future().isComplete()) {
                    return Future.failedFuture("NOPERM CLUSTER SLOTS");
                }
                return delegate.send(command, args);
            }
        });
        RedisProvider delayed = delayWrite(REGISTRY, queued, release);
        ClusterPartitionMigrationTask copy = new ClusterPartitionMigrationTask(sourceWithRevokedAccess, delayed,
                direct, targetConfig());
        Future<Void> startup = new MigrateTool(vertx, targetProvider, "owner", LOCK_KEY).addTask(copy).start();
        await(context, queued::future);
        context.assertEquals("original", target.hget(CLUSTER_RESOURCES + ":{team}:item", "resource"));
        release.complete();
        awaitFailure(context, () -> startup);
        context.assertFalse(target.exists(DONE_KEY));
        context.assertTrue(target.exists(PENDING_KEY));
        context.assertTrue(target.get(LOCK_KEY).endsWith(":FAILED"));
        context.assertEquals("original", target.hget(original, "resource"));
        await(context, connection::close);
    }

    @Test
    public void missingMemoryPermissionsFailClosedBeforeLocking(TestContext context) {
        source.hset(RESOURCES + ":team:item", "resource", "original");
        RedisProvider denied = () -> sourceProvider.redis().map(delegate -> new RedisAPI() {
            @Override
            public void close() { delegate.close(); }

            @Override
            public Future<Response> send(Command command, String... args) {
                if (command == Command.MEMORY) {
                    return Future.failedFuture("NOPERM MEMORY USAGE");
                }
                return delegate.send(command, args);
            }
        });
        ClusterPartitionMigrationTask copy = new ClusterPartitionMigrationTask(denied, targetProvider, targetConfig());
        context.assertTrue(awaitFailure(context, copy::dryRun).getMessage().contains("NOPERM"));
        Throwable failure = awaitFailure(context, () -> new MigrateTool(vertx, targetProvider, "test", LOCK_KEY)
                .addTask(copy).start());
        context.assertTrue(failure.getMessage().contains("NOPERM"));
        context.assertEquals(0L, target.dbSize());
    }

    @Test
    public void logicalVerificationHandlesDifferentHashAndSetOrderingAndBinaryValues(TestContext context) {
        RedisAPI from = await(context, sourceProvider::redis);
        RedisAPI to = await(context, targetProvider::redis);
        for (Jedis redis : List.of(source, target)) {
            redis.set("string", "value");
            redis.rpush("list", "a", "b");
            redis.zadd("scores", Map.of("a", 1.25, "b", 2.5));
            redis.hset("hash".getBytes(StandardCharsets.UTF_8), "binary".getBytes(StandardCharsets.UTF_8),
                    new byte[] {0, 1, -1, -2});
        }
        source.hset("hash", "other", "same");
        target.hset("hash", "other", "same");
        source.sadd("set", "a", "b");
        target.sadd("set", "b", "a");
        for (String key : List.of("hash", "set", "list", "string", "scores")) {
            context.assertTrue(await(context, () -> MigrationValueVerifier.sameValue(from, key, to, key)), key);
        }
        target.zadd("scores", 2.75, "a");
        context.assertFalse(await(context, () -> MigrationValueVerifier.sameValue(from, "scores", to, "scores")));
    }

    @Test
    public void changedTargetLayoutCannotBypassAnActiveLockOnRestart(TestContext context) throws IOException {
        source.hset(RESOURCES + ":team:item", "resource", "locked");
        source.hset(LOCKS + ":team:item", Map.of("owner", "alice", "mode", "reject"));
        source.pexpire(LOCKS + ":team:item", 600_000);
        migrate(context);
        String record = target.get(DONE_KEY);
        for (String field : List.of("lockPrefix", "collectionsPrefix", "deltaResourcesPrefix", "deltaEtagsPrefix",
                "expirablePrefix")) {
            JsonObject changed = modConfig(freePort()).put(field, "changed:prefix");
            for (boolean configured : List.of(false, true)) {
                if (configured) {
                    changed.put("clusterMigrationSource", new JsonObject().put("redisPort", 1));
                }
                Throwable failure = awaitFailure(context, () -> vertx.deployVerticle(new RestStorageMod(),
                        new DeploymentOptions().setConfig(changed)));
                context.assertTrue(failure.getMessage().contains("Target prefixes"), failure.toString());
            }
        }
        context.assertEquals(record, target.get(DONE_KEY));
        context.assertFalse(target.exists(LOCK_KEY));
        context.assertTrue(target.pttl(CLUSTER_LOCKS + ":{team}:item") > 0);
        int port = freePort();
        await(context, () -> vertx.deployVerticle(new RestStorageMod(), new DeploymentOptions().setConfig(modConfig(port))));
        int status = await(context, () -> vertx.createHttpClient().request(HttpMethod.PUT, port, "127.0.0.1", "/team/item")
                .compose(request -> request.send("unauthorized")).map(response -> response.statusCode()));
        context.assertEquals(409, status);
    }

    @Test
    public void legacyCompletionWithoutPrefixesNeedsOperatorVerification(TestContext context) {
        target.set(DONE_KEY, "1700000000000");
        awaitFailure(context, () -> task().dryRun());
        awaitFailure(context, () -> task().preflight());
        awaitFailure(context, () -> ClusterPartitionMigrationTask.verifyNoUnmigratedData(targetProvider, targetConfig()));
        context.assertEquals("1700000000000", target.get(DONE_KEY));
        context.assertEquals(1L, target.dbSize());
    }

    @Test
    public void dryRunAndLiveMigrationRecheckPolicyBeforeTheFirstWrite(TestContext context) {
        source.hset(RESOURCES + ":team:item", "resource", "source");
        ClusterPartitionMigrationTask task = task();
        JsonObject safe = await(context, task::dryRun).getJsonObject("memory");
        context.assertTrue(safe.getBoolean("safeToMigrate"));
        context.assertEquals(85, safe.getInteger("maxMemoryUsagePercent"));
        context.assertEquals(25, safe.getInteger("safetyMarginPercent"));
        context.assertEquals(16777216L, safe.getLong("maxBatchBytes"));
        JsonObject primary = safe.getJsonArray("primaries").getJsonObject(0);
        context.assertTrue(primary.getLong("estimatedAdditionalBytes") > 0);
        context.assertEquals(primary.getLong("budgetBytes") - primary.getLong("ceilingBytes"),
                primary.getLong("reserveBytes"));
        target.configSet("maxmemory-policy", "allkeys-lru");
        try {
            Throwable failure = awaitFailure(context, () -> new MigrateTool(vertx, targetProvider, "test", LOCK_KEY)
                    .addTask(task).start());
            context.assertTrue(failure.getMessage().contains("noeviction"), failure.toString());
            JsonObject unsafe = await(context, task::dryRun).getJsonObject("memory");
            context.assertFalse(unsafe.getBoolean("safeToMigrate"));
            context.assertTrue(unsafe.getJsonArray("reasons").encode().contains("noeviction"));
            context.assertEquals(0L, target.dbSize());
            context.assertEquals("source", source.hget(RESOURCES + ":team:item", "resource"));
        } finally {
            target.configSet("maxmemory-policy", "noeviction");
        }
    }

    @Test
    public void unlimitedRedisRequiresAnExplicitPerPrimaryBudget(TestContext context) {
        target.configSet("maxmemory", "0");
        try {
            source.set(DELTA_RESOURCES + ":team:1", "v1");
            JsonObject memory = await(context, () -> task().dryRun()).getJsonObject("memory");
            context.assertFalse(memory.getBoolean("safeToMigrate"));
            context.assertTrue(awaitFailure(context, () -> task().preflight()).getMessage()
                    .contains("clusterMigrationMemoryBudgetBytes"));
            context.assertEquals(0L, target.dbSize());
            ModuleConfiguration config = targetConfig().clusterMigrationMemoryBudgetBytes(128L * 1024 * 1024);
            migrate(context, new ClusterPartitionMigrationTask(sourceProvider, targetProvider, config));
            context.assertEquals("v1", target.get(CLUSTER_DELTA_RESOURCES + ":{team}:1"));
        } finally {
            target.configSet("maxmemory", "512mb");
        }
    }

    @Test
    public void byteLimitRejectsAnOversizedKeyAndSplitsSmallerOnes(TestContext context) {
        for (int i = 0; i < 20; i++) {
            source.set(DELTA_RESOURCES + ":team:" + i, "x".repeat(2048));
        }
        ClusterPartitionMigrationTask oversized = new ClusterPartitionMigrationTask(sourceProvider, targetProvider,
                targetConfig().clusterMigrationMaxBatchBytes(1024));
        JsonObject memory = await(context, oversized::dryRun).getJsonObject("memory");
        context.assertFalse(memory.getBoolean("safeToMigrate"));
        context.assertTrue(memory.getLong("largestKeyBytes") > 1024);
        awaitFailure(context, oversized::preflight);
        context.assertEquals(0L, target.dbSize());
        migrate(context, new ClusterPartitionMigrationTask(sourceProvider, targetProvider,
                targetConfig().clusterMigrationMaxBatchBytes(4096)));
        context.assertEquals(20, target.keys(CLUSTER_DELTA_RESOURCES + ":{team}:*").size());
    }

    @Test
    public void preflightPreservesNormalWritesWhenBothLayoutsWouldNotFit(TestContext context) throws IOException {
        String key = RESOURCES + ":team:item";
        target.hset(key, Map.of("resource", "original", "etag", "v1"));
        for (int i = 0; i < 160; i++) {
            target.hset(RESOURCES + ":team:" + i, "resource", "x".repeat(16384));
        }
        long used = Long.parseLong(target.info("memory").lines().filter(line -> line.startsWith("used_memory:"))
                .findFirst().orElseThrow().split(":")[1]);
        Map<String, String> before = snapshot(target);
        int port = freePort();
        JsonObject config = modConfig(port).put("clusterMigrationSource", new JsonObject());
        // Enough free space for the reserve and normal PUTs, too little for the data copy.
        target.configSet("maxmemory", Long.toString(used + 2_500_000));
        try {
            Throwable failure = awaitFailure(context, () -> vertx.deployVerticle(new RestStorageMod(),
                    new DeploymentOptions().setConfig(config)));
            context.assertTrue(failure.getMessage().contains("migration ceiling"), failure.toString());
            context.assertEquals(before, snapshot(target));
            JsonObject plain = config.copy().put("storageType", "redis").put("redisClientType", "STANDALONE")
                    .put("clusterMigrationMaxMemoryUsagePercent", 0);
            await(context, () -> vertx.deployVerticle(new RestStorageMod(), new DeploymentOptions().setConfig(plain)));
            HttpClient client = vertx.createHttpClient();
            int status = await(context, () -> client.request(HttpMethod.PUT, port, "127.0.0.1", "/team/new")
                    .compose(request -> request.send("resumed")).map(response -> response.statusCode()));
            context.assertEquals(200, status);
            context.assertEquals("resumed", target.hget(RESOURCES + ":team:new", "resource"));
            context.assertEquals("original", target.hget(key, "resource"));
        } finally {
            target.configSet("maxmemory", "512mb");
        }
    }

    @Test
    public void corruptedDataOrNewEvictionsBeforeCompletionBlockCommit(TestContext context) {
        String key = RESOURCES + ":team:item";
        source.hset(key, "resource", "original");
        for (String problem : List.of("missing", "corrupt", "staleExpiry", "evictions", "policy", "capacity")) {
            target.flushAll();
            Promise<Void> queued = Promise.promise();
            Promise<Void> release = Promise.promise();
            RedisProvider slow = delayWrite(REGISTRY, queued, release);
            RedisProvider monitored = () -> slow.redis().map(delegate -> new RedisAPI() {
                @Override
                public void close() { delegate.close(); }

                @Override
                public Future<Response> send(Command cmd, String... args) {
                    if (cmd == Command.INFO && release.future().isComplete() && problem.equals("evictions")) {
                        return delegate.send(cmd, args).map(info -> {
                            Response changed = org.mockito.Mockito.mock(Response.class);
                            org.mockito.Mockito.when(changed.toString()).thenReturn(
                                    info.toString().replaceFirst("evicted_keys:[0-9]+", "evicted_keys:98765"));
                            return changed;
                        });
                    }
                    return delegate.send(cmd, args);
                }
            });
            TestLease lease = new TestLease(LOCK_KEY);
            target.set(LOCK_KEY, lease.token());
            Future<Boolean> copy = new ClusterPartitionMigrationTask(sourceProvider, monitored, targetConfig()).run(lease);
            await(context, queued::future);
            String tagged = CLUSTER_RESOURCES + ":{team}:item";
            context.assertTrue(target.exists(tagged));
            try {
                if (problem.equals("missing")) {
                    target.del(tagged);
                } else if (problem.equals("corrupt")) {
                    target.hset(tagged, "resource", "tampered");
                } else if (problem.equals("staleExpiry")) {
                    target.zadd(CLUSTER_EXPIRABLE + ":{team}", 1, tagged);
                } else if (problem.equals("policy")) {
                    target.configSet("maxmemory-policy", "volatile-lru");
                } else if (problem.equals("capacity")) {
                    long used = Long.parseLong(target.info("memory").lines()
                            .filter(line -> line.startsWith("used_memory:")).findFirst().orElseThrow().split(":")[1]);
                    target.configSet("maxmemory", Long.toString(used + 100_000));
                }
                release.complete();
                context.assertFalse(await(context, () -> copy), problem);
                context.assertFalse(target.exists(DONE_KEY));
                context.assertTrue(target.exists(PENDING_KEY));
                context.assertEquals("original", source.hget(key, "resource"));
            } finally {
                target.configSet("maxmemory-policy", "noeviction");
                target.configSet("maxmemory", "512mb");
            }
        }
    }

    @Test
    public void plainCleanupPreservesAnIndependentRejectLockUntilItsDeadline(TestContext context) throws IOException {
        String path = ":team:item";
        source.hset(RESOURCES + path, "resource", "expired");
        source.zadd(EXPIRABLE, 1, RESOURCES + path);
        source.set(path, "unrelated");
        String lock = "custom:locks" + path;
        source.hset(lock, Map.of("owner", "alice", "mode", "reject"));
        source.pexpire(lock, 600_000);
        int port = freePort();
        JsonObject config = sourceConfig().port(port).lockPrefix("custom:locks").asJsonObject();
        await(context, () -> vertx.deployVerticle(new RestStorageMod(), new DeploymentOptions().setConfig(config)));
        HttpClient client = vertx.createHttpClient();
        int cleanup = await(context, () -> client.request(HttpMethod.POST, port, "127.0.0.1", "/_cleanup")
                .compose(HttpClientRequest::send).map(response -> response.statusCode()));
        context.assertEquals(200, cleanup);
        context.assertFalse(source.exists(RESOURCES + path));
        context.assertEquals("unrelated", source.get(path));
        context.assertTrue(source.pttl(lock) > 0);
        int put = await(context, () -> client.request(HttpMethod.PUT, port, "127.0.0.1", "/team/item")
                .compose(request -> request.send("other")).map(response -> response.statusCode()));
        context.assertEquals(409, put);
    }

    @Test
    public void plainRedisStillServesRequestsWithDryRunFlag(TestContext context) throws IOException {
        int port = freePort();
        JsonObject config = sourceConfig().port(port).clusterMigrationDryRun(true).asJsonObject();
        await(context, () -> vertx.deployVerticle(new RestStorageMod(), new DeploymentOptions().setConfig(config)));
        HttpClient client = vertx.createHttpClient();
        int status = await(context, () -> client.request(HttpMethod.PUT, port, "127.0.0.1", "/team/item")
                .compose(request -> request.send("plain")).map(response -> response.statusCode()));
        context.assertEquals(200, status);
        context.assertEquals("plain", source.hget(RESOURCES + ":team:item", "resource"));
        context.assertTrue(source.keys("rest-storage:migration:*").isEmpty());
    }

    @Test
    public void dryRunDeploymentRequiresSourceAndNeverRegistersStorage(TestContext context) throws IOException {
        int httpPort = freePort();
        JsonObject config = modConfig(httpPort).put("clusterMigrationDryRun", true)
                .put("storageAddress", "preview").put("resourceCleanupIntervalSec", 1);
        Throwable missingSource = awaitFailure(context,
                () -> vertx.deployVerticle(new RestStorageMod(), new DeploymentOptions().setConfig(config)));
        context.assertTrue(missingSource.getMessage().contains("clusterMigrationSource"));

        source.hset(RESOURCES + ":team:item", "resource", "original");
        config.put("clusterMigrationSource", new JsonObject().put("redisHost", sourceContainer.getHost())
                .put("redisPort", sourceContainer.getMappedPort(REDIS_PORT)));
        RestStorageMod preview = new RestStorageMod(readOnly(targetProvider),
                RestStorageExceptionFactory.newRestStorageThriftyExceptionFactory());
        await(context, () -> vertx.deployVerticle(preview, new DeploymentOptions().setConfig(config)));
        try (ServerSocket unused = new ServerSocket(httpPort)) {
            context.assertEquals(httpPort, unused.getLocalPort());
        }
        Throwable noHandler = awaitFailure(context, () -> vertx.eventBus().request("preview", Buffer.buffer()));
        context.assertEquals(ReplyFailure.NO_HANDLERS, ((ReplyException) noHandler).failureType());
        context.assertEquals(0L, target.dbSize());
        context.assertEquals("original", source.hget(RESOURCES + ":team:item", "resource"));
    }

    @Test
    public void restStorageModCopiesFromClusterMigrationSourceOnStartup(TestContext context) throws IOException {
        String body = "{\"hello\":\"world\"}";
        putDocument(context, newStorage(context, false), "/project/server/test", body, "etag-42", -1);
        await(context, () -> ((DefaultRedisProvider) sourceProvider).close());
        int httpPort = freePort();
        JsonObject config = modConfig(httpPort).put("clusterMigrationSource", new JsonObject()
                .put("redisHost", sourceContainer.getHost())
                .put("redisPort", sourceContainer.getMappedPort(REDIS_PORT)));

        await(context, () -> vertx.deployVerticle(new RestStorageMod(), new DeploymentOptions().setConfig(config)));

        context.assertTrue(target.exists(DONE_KEY));
        HttpClient client = vertx.createHttpClient();
        Buffer response = await(context, () -> client.request(HttpMethod.GET, httpPort, "localhost", "/project/server/test")
                .compose(HttpClientRequest::send)
                .compose(resp -> {
                    context.assertEquals(200, resp.statusCode());
                    return resp.body();
                }));
        context.assertEquals(body, response.toString());
        // the connection to the source is closed once the copy is done; only our own Jedis connection remains
        long deadline = System.currentTimeMillis() + 10_000;
        while (source.clientList().trim().split("\n").length > 1 && System.currentTimeMillis() < deadline) {
            pause(context, 100);
        }
        context.assertEquals(1, source.clientList().trim().split("\n").length, source.clientList());
    }

    /**
     * An in-place migration (same Redis) with overlapping prefixes is refused before the migration lock is taken,
     * so no permanent failure marker has to be removed manually after fixing the configuration.
     */
    @Test
    public void restStorageModRefusesInPlaceMigrationWithOverlappingPrefixes(TestContext context) throws IOException {
        source.hset(RESOURCES + ":team:item", "resource", "plain");
        Map<String, String> before = snapshot(source);
        JsonObject config = new JsonObject()
                .put("port", freePort())
                .put("storageType", "rediscluster")
                .put("clusterMigrationSourceStopped", true)
                .put("resourcesPrefix", RESOURCES)
                .put("redisHosts", new JsonArray().add(sourceContainer.getHost()))
                .put("redisPorts", new JsonArray().add(sourceContainer.getMappedPort(REDIS_PORT)))
                .put("clusterMigrationSource", new JsonObject()
                        .put("redisHost", sourceContainer.getHost())
                        .put("redisPort", sourceContainer.getMappedPort(REDIS_PORT)));

        Throwable failure = awaitFailure(context,
                () -> vertx.deployVerticle(new RestStorageMod(), new DeploymentOptions().setConfig(config)));

        StringBuilder messages = new StringBuilder();
        for (Throwable t = failure; t != null; t = t.getCause()) {
            messages.append(t.getMessage()).append('\n');
        }
        context.assertTrue(messages.toString().contains("overlaps"), messages.toString());
        context.assertEquals(before, snapshot(source), "neither data nor a migration lock may be written");
    }

    @Test
    public void rollingUpgradeCannotStartACopyWhileOldStorageStillWrites(TestContext context) throws IOException {
        int oldPort = freePort();
        JsonObject plain = modConfig(oldPort).put("storageType", "redis").put("redisClientType", "STANDALONE")
                .put("storageAddress", "old-service");
        String old = await(context, () -> vertx.deployVerticle(new RestStorageMod(),
                new DeploymentOptions().setConfig(plain)));
        HttpClient client = vertx.createHttpClient();
        int port = freePort();
        JsonObject config = modConfig(port).put("storageAddress", "new-service")
                .put("clusterMigrationSource", new JsonObject());
        config.remove("clusterMigrationSourceStopped");

        for (String value : List.of("before", "during")) {
            int status = await(context, () -> client.request(HttpMethod.PUT, oldPort, "127.0.0.1", "/team/item")
                    .compose(request -> request.send(value)).map(response -> response.statusCode()));
            context.assertEquals(200, status);
            Map<String, String> before = snapshot(target);
            Throwable failure = awaitFailure(context, () -> vertx.deployVerticle(new RestStorageMod(),
                    new DeploymentOptions().setConfig(config)));
            context.assertTrue(failure.getMessage().contains("full stop and restart"), failure.toString());
            context.assertTrue(failure.getMessage().contains("clusterMigrationSourceStopped"), failure.toString());
            context.assertEquals(before, snapshot(target));
            try (ServerSocket unused = new ServerSocket(port)) {
                context.assertEquals(port, unused.getLocalPort());
            }
            Throwable noHandler = awaitFailure(context,
                    () -> vertx.eventBus().request("new-service", Buffer.buffer()));
            context.assertEquals(ReplyFailure.NO_HANDLERS, ((ReplyException) noHandler).failureType());
            config.put("clusterMigrationSourceStopped", false);
        }

        await(context, () -> vertx.undeploy(old));
        config.put("clusterMigrationSourceStopped", true);
        String owner = await(context, () -> vertx.deployVerticle(new RestStorageMod(),
                new DeploymentOptions().setConfig(config)));
        context.assertEquals("during", target.hget(RESOURCES + ":team:item", "resource"));
        context.assertEquals("during", target.hget(CLUSTER_RESOURCES + ":{team}:item", "resource"));
        context.assertTrue(target.exists(DONE_KEY));
        await(context, () -> vertx.undeploy(owner));

        // A subsequent rolling restart must skip the copy, even if the source has gone away.
        config.remove("clusterMigrationSourceStopped");
        config.put("clusterMigrationSource", new JsonObject().put("redisPort", 1));
        await(context, () -> vertx.deployVerticle(new RestStorageMod(), new DeploymentOptions().setConfig(config)));
        context.assertFalse(target.exists(LOCK_KEY));
    }

    @Test
    public void previewIsReadOnlyAndRunningTheTaskDirectlyAlsoRequiresAFullStop(TestContext context) {
        source.hset(RESOURCES + ":team:item", "resource", "original");
        ClusterPartitionMigrationTask copy = new ClusterPartitionMigrationTask(sourceProvider, targetProvider,
                targetConfig().clusterMigrationSourceStopped(false));
        context.assertEquals(1L, await(context, copy::dryRun).getLong("keys"));
        context.assertTrue(awaitFailure(context, copy::preflight).getMessage().contains("full stop and restart"));
        context.assertFalse(runUnderLock(context, copy, target, new TestLease(LOCK_KEY)));
        context.assertEquals(0L, target.dbSize());
    }

    @Test
    public void registeredCustomFallbackPrefixesCannotBeReusedWithAnotherResourcesPrefix(TestContext context)
            throws IOException {
        String original = "tenant:docs:{team}:item";
        target.hset(original, Map.of("resource", "original", "etag", "old"));
        target.zadd("tenant:cols", 4102444800000d, "{team}");
        target.zadd("tenant:cols:{team}", 4102444800000d, "item");
        JsonObject config = modConfig(freePort()).put("clusterMigrationSource", new JsonObject()
                .put("resourcesPrefix", "tenant:docs").put("collectionsPrefix", "tenant:cols"));
        String owner = await(context, () -> vertx.deployVerticle(new RestStorageMod(),
                new DeploymentOptions().setConfig(config)));
        context.assertTrue(target.exists(DONE_KEY));
        target.sadd(REGISTRY, "team");
        await(context, () -> vertx.undeploy(owner));
        Map<String, String> before = snapshot(target);
        JsonObject changed = modConfig(freePort()).put("resourcesPrefix", "tenant:docs");
        for (boolean disjointRegistry : List.of(false, true)) {
            if (disjointRegistry) {
                changed.put("lockPrefix", "second:locks").put("collectionsPrefix", "second:collections")
                        .put("expirablePrefix", "second:expiry").put("deltaResourcesPrefix", "second:delta")
                        .put("deltaEtagsPrefix", "second:etags");
            }
            Throwable failure = awaitFailure(context, () -> vertx.deployVerticle(new RestStorageMod(),
                    new DeploymentOptions().setConfig(changed)));
            context.assertTrue(failure.getMessage().contains("registered Redis layout"), failure.toString());
            context.assertEquals(before, snapshot(target));
        }
    }

    @Test
    public void configuredCopyRechecksOlderCompletionsUnderLeaseAndKeepsBothLocks(TestContext context) {
        ModuleConfiguration changed = targetConfig().resourcesPrefix("second:docs");
        String lockKey = ClusterPartitionMigrationTask.lockKey(changed);
        String oldLock = CLUSTER_LOCKS + ":{team}:item";
        String sourceLock = LOCKS + ":team:item";
        source.hset(sourceLock, Map.of("owner", "bob", "mode", "reject"));
        source.pexpire(sourceLock, 600_000);
        ClusterPartitionMigrationTask copy = new ClusterPartitionMigrationTask(sourceProvider, targetProvider,
                sourceConfig(), changed);
        context.assertTrue(await(context, copy::preflight));
        // A pre-registry migration becomes visible after our read-only preflight.
        target.set(DONE_KEY, ClusterPartitionMigrationTask.KeyPrefixes.of(targetConfig()).completion());
        target.hset(oldLock, Map.of("owner", "alice", "mode", "reject"));
        target.pexpire(oldLock, 600_000);
        target.zadd(CLUSTER_COLLECTIONS + ":{team}", 4102444800000d, "item");
        Map<String, String> original = snapshot(source);
        Map<String, String> destination = snapshot(target);
        context.assertFalse(runUnderLock(context, copy, target, new TestLease(lockKey)));
        ClusterPartitionMigrationTask preview = new ClusterPartitionMigrationTask(readOnly(sourceProvider),
                readOnly(targetProvider), sourceConfig(), changed);
        context.assertTrue(awaitFailure(context, preview::dryRun).getMessage().contains("registered Redis layout"));
        Throwable failure = awaitFailure(context, () -> new MigrateTool(vertx, targetProvider, "second", lockKey)
                .addTask(copy).start());
        context.assertTrue(failure.getMessage().contains("registered Redis layout"), failure.toString());
        context.assertEquals(original, snapshot(source));
        context.assertEquals(destination, snapshot(target));
        context.assertTrue(target.pttl(oldLock) > 0);
        context.assertTrue(source.pttl(sourceLock) > 0);
    }

    @Test
    public void inPlaceCopyCannotTreatAnOlderClusterAsItsPlainSource(TestContext context) {
        ModuleConfiguration previous = targetConfig().resourcesPrefix("old:docs").collectionsPrefix("old:cols")
                .lockPrefix("old:locks").expirablePrefix("old:expiry")
                .deltaResourcesPrefix("old:delta").deltaEtagsPrefix("old:etags");
        String marker = DONE_KEY.replace(CLUSTER_RESOURCES, previous.getResourcesPrefix());
        target.set(marker, ClusterPartitionMigrationTask.KeyPrefixes.of(previous).completion());
        target.hset("old:docs:{team}:item", "resource", "original");
        Map<String, String> before = snapshot(target);
        ClusterPartitionMigrationTask copy = new ClusterPartitionMigrationTask(targetProvider, targetProvider,
                sourceConfig().resourcesPrefix("old:docs"), targetConfig());
        context.assertTrue(awaitFailure(context, copy::dryRun).getMessage().contains("registered Redis layout"));
        context.assertTrue(awaitFailure(context, copy::preflight).getMessage().contains("registered Redis layout"));
        context.assertEquals(before, snapshot(target));
    }

    @Test
    public void changingResourcesPrefixCannotHideAPreRegistryCompletion(TestContext context) throws IOException {
        target.set(DONE_KEY, ClusterPartitionMigrationTask.KeyPrefixes.of(targetConfig()).completion());
        target.sadd(REGISTRY, "team");
        target.hset("legacy:docs:{team}:item", "resource", "fallback");
        Map<String, String> before = snapshot(target);
        JsonObject changed = modConfig(freePort()).put("resourcesPrefix", "legacy:docs");
        Throwable failure = awaitFailure(context, () -> vertx.deployVerticle(new RestStorageMod(),
                new DeploymentOptions().setConfig(changed)));
        context.assertTrue(failure.getMessage().contains("registered Redis layout"), failure.toString());
        context.assertEquals(before, snapshot(target));

        // Starting the original layout adopts its existing record without copying or changing the fallback.
        await(context, () -> vertx.deployVerticle(new RestStorageMod(),
                new DeploymentOptions().setConfig(modConfig(changed.getInteger("port")))));
        context.assertEquals(1L, target.scard(ClusterLayoutRegistry.KEY));
        context.assertEquals("fallback", target.hget("legacy:docs:{team}:item", "resource"));
    }

    @Test
    public void customTargetPrefixesCannotExposeALiteralBracedOriginal(TestContext context) throws IOException {
        target.hset(RESOURCES + ":{team}:item", Map.of("resource", "original", "etag", "e1"));
        target.zadd(COLLECTIONS, 4102444800000d, "{team}");
        target.zadd(COLLECTIONS + ":{team}", 4102444800000d, "item");
        JsonObject config = modConfig(freePort()).put("resourcesPrefix", RESOURCES)
                .put("collectionsPrefix", "tenant:collections").put("expirablePrefix", "tenant:expiry");
        for (boolean withRoot : List.of(true, false)) {
            if (!withRoot) {
                target.del(COLLECTIONS);
                target.del(COLLECTIONS + ":{team}");
                // The registry is scoped to lockPrefix and may belong to another resource layout.
                target.sadd(REGISTRY, "team");
            }
            Map<String, String> before = snapshot(target);
            Throwable failure = awaitFailure(context, () -> vertx.deployVerticle(new RestStorageMod(),
                    new DeploymentOptions().setConfig(config)));
            context.assertTrue(failure.getMessage().contains("unmigrated data"), failure.toString());
            context.assertEquals(before, snapshot(target));
        }
    }

    @Test
    public void lockAloneRequiresMigrationAndStillRejectsAnotherWriterAfterCopy(TestContext context) throws IOException {
        String key = LOCKS + ":team:item";
        target.hset(key, Map.of("owner", "alice", "mode", "reject"));
        target.pexpire(key, 600_000);
        int port = freePort();
        JsonObject config = modConfig(port);
        Throwable failure = awaitFailure(context, () -> vertx.deployVerticle(new RestStorageMod(),
                new DeploymentOptions().setConfig(config)));
        context.assertTrue(failure.getMessage().contains("unmigrated data"), failure.toString());
        context.assertEquals(Set.of(key), target.keys("*"));

        config.put("clusterMigrationSource", new JsonObject().put("redisClientType", "STANDALONE"));
        await(context, () -> vertx.deployVerticle(new RestStorageMod(), new DeploymentOptions().setConfig(config)));
        HttpClient client = vertx.createHttpClient();
        int status = await(context, () -> client.request(HttpMethod.PUT, port, "127.0.0.1", "/team/item")
                .compose(request -> request.send("another writer")).map(response -> response.statusCode()));
        context.assertEquals(409, status);
        context.assertTrue(target.pttl(key) > 0);
        context.assertTrue(target.pttl(CLUSTER_LOCKS + ":{team}:item") > 0);
        context.assertEquals("alice", target.hget(key, "owner"));
        context.assertTrue(target.exists(DONE_KEY));
    }

    @Test
    public void restStorageModRefusesToStartOnUnmigratedDataWithoutClusterMigrationSource(TestContext context)
            throws IOException {
        // what RedisStorage would have left behind when previously run against the same Redis
        target.zadd(COLLECTIONS, 1d, "project");
        JsonObject config = modConfig(freePort());

        Throwable failure = awaitFailure(context,
                () -> vertx.deployVerticle(new RestStorageMod(), new DeploymentOptions().setConfig(config)));

        context.assertTrue(String.valueOf(failure.getMessage()).contains("clusterMigrationSource"), String.valueOf(failure));
        context.assertFalse(target.exists(DONE_KEY));
    }

    // ------------------------------------------------------------------
    // end-to-end acceptance
    // ------------------------------------------------------------------

    /**
     * The test that actually matters: write through a non-cluster {@link RedisStorage}, copy, then use the very
     * same paths through a {@link RedisClusterStorage} on a real Redis Cluster - reads, root listing, writes and
     * deletes, none of which may fail with CROSSSLOT.
     */
    @Test
    public void dataWrittenInNonClusterModeIsUsableInClusterModeAfterMigration(TestContext context) {
        String body = "{\"hello\":\"world\"}";
        Storage nonClusterStorage = newStorage(context, false);
        putDocument(context, nonClusterStorage, "/project/server/test", body, "etag-42", -1);
        putDocument(context, nonClusterStorage, "/other/expiring", body, "etag-43", 3_600);
        context.assertTrue(source.exists(RESOURCES + ":project:server:test"), "sanity: plain key layout");

        migrate(context);

        Storage clusterStorage = newStorage(context, true);

        Resource document = getResource(context, clusterStorage, "/project/server/test");
        context.assertTrue(document.exists, "copied document must be found in cluster mode");
        context.assertTrue(document instanceof DocumentResource);
        context.assertEquals("etag-42", ((DocumentResource) document).etag);
        context.assertEquals((long) body.length(), ((DocumentResource) document).length);
        context.assertTrue(getResource(context, clusterStorage, "/other/expiring").exists);
        context.assertEquals(1L, target.zcard(CLUSTER_EXPIRABLE + ":{other}"));

        Resource root = getResource(context, clusterStorage, "/");
        context.assertTrue(root instanceof CollectionResource,
                "root listing must be served from the partition registry");
        context.assertEquals(2, ((CollectionResource) root).items.size());

        putDocument(context, clusterStorage, "/project/server/new", body, "etag-44", -1);
        context.assertTrue(getResource(context, clusterStorage, "/project/server/new").exists);
        Resource deleted = delete(context, clusterStorage, "/project/server/test");
        context.assertFalse(deleted.error, "delete failed: " + deleted.errorMessage);
        context.assertFalse(getResource(context, clusterStorage, "/project/server/test").exists);

        context.assertTrue(source.exists(RESOURCES + ":project:server:test"),
                "the source must stay untouched by the cluster storage");
    }
}
