package org.swisspush.reststorage.migration.tasks;

import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.redis.client.Command;
import io.vertx.redis.client.RedisAPI;
import io.vertx.redis.client.RedisClientType;
import io.vertx.redis.client.Response;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.swisspush.reststorage.exception.RestStorageExceptionFactory;
import org.swisspush.reststorage.migration.MigrateTool;
import org.swisspush.reststorage.redis.DefaultRedisProvider;
import org.swisspush.reststorage.redis.cluster.RedisClusterTestBase;
import org.swisspush.reststorage.util.ModuleConfiguration;
import org.testcontainers.containers.GenericContainer;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisCluster;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.junit.Assert.*;
import static org.swisspush.reststorage.migration.tasks.ClusterPartitionMigrationTaskTest.DONE_KEY;
import static org.swisspush.reststorage.migration.tasks.ClusterPartitionMigrationTaskTest.snapshot;

/** Exercises the migration protocol across separate primaries, including real Redis process loss. */
public class ClusterMigrationRecoveryTest extends RedisClusterTestBase {
    private static final GenericContainer<?> STANDALONE = new GenericContainer<>(REDIS_IMAGE).withExposedPorts(6379);
    private static final RestStorageExceptionFactory ERRORS = RestStorageExceptionFactory.newRestStorageThriftyExceptionFactory();
    // With redis-cli's three slot ranges, alpha is on primary 0, the registry on 1 and the lease on 2.
    private static final String DOCUMENT = "rest-storage:cluster:resources:{alpha}:item";
    private static final String EXPIRY = "rest-storage:cluster:expirable:{alpha}";
    private static final String REGISTRY = "mig:locks-partitions";
    private static final String PENDING = DONE_KEY.replace(":done", ":pending");
    private static final double DEADLINE = 4102444800000d;

    private final ModuleConfiguration config = new ModuleConfiguration()
            .storageType(ModuleConfiguration.StorageType.rediscluster).redisClientType(RedisClientType.CLUSTER)
            .redisHost("127.0.0.1").redisPort(ports[0]).lockPrefix("mig:locks").clusterMigrationSourceStopped(true);
    private final String lock = ClusterPartitionMigrationTask.lockKey(config);
    private Vertx vertx;
    private DefaultRedisProvider sourceProvider;
    private PausedTarget first;
    private Jedis source;
    private JedisCluster target;
    private Map<String, String> originals;

    @BeforeClass
    public static void startCluster() throws Exception {
        startCluster(true);
        STANDALONE.start();
    }

    @AfterClass
    public static void stopSource() {
        STANDALONE.stop();
    }

    @Before
    public void setUp() {
        vertx = Vertx.vertx();
        ModuleConfiguration plain = new ModuleConfiguration().storageType(ModuleConfiguration.StorageType.redis)
                .redisHost(STANDALONE.getHost()).redisPort(STANDALONE.getMappedPort(6379));
        sourceProvider = new DefaultRedisProvider(vertx, plain, ERRORS);
        source = new Jedis(plain.getRedisHost(), plain.getRedisPort());
        source.flushAll();
        source.hset("rest-storage:resources:alpha:item", "resource", "original");
        source.zadd("rest-storage:expirable", DEADLINE, "rest-storage:resources:alpha:item");
        source.hset("rest-storage:resources:beta:item", "resource", "coordinator primary");
        source.hset("rest-storage:resources:delta:item", "resource", "other primary");
        originals = snapshot(source);
        reconnect();
    }

    @After
    public void tearDown() throws Exception {
        if (first != null) {
            first.release.tryFail("test finished");
        }
        if (target != null) {
            target.close();
        }
        if (source != null) {
            source.close();
        }
        if (vertx != null) {
            result(vertx.close());
        }
    }

    private void reconnect() {
        if (target != null) {
            target.close();
        }
        target = new JedisCluster(new HostAndPort("127.0.0.1", ports[0]));
    }

    private static <T> T result(Future<T> future) throws Exception {
        return future.toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS);
    }

    /** Pause after authorization, just before the destination receives the guarded Lua write. */
    private static final class PausedTarget extends DefaultRedisProvider {
        final Promise<Void> queued = Promise.promise();
        final Promise<Void> release = Promise.promise();
        final String destination;
        volatile Throwable delayedWriteFailure;

        PausedTarget(Vertx vertx, ModuleConfiguration config, String destination) {
            super(vertx, config, ERRORS);
            this.destination = destination;
        }

        @Override
        public Future<RedisAPI> redis() {
            return super.redis().map(delegate -> new RedisAPI() {
                @Override
                public void close() {
                    delegate.close();
                }

                @Override
                public Future<Response> send(Command cmd, String... args) {
                    if (cmd == Command.EVAL && args.length > 2 && destination.equals(args[2]) && queued.tryComplete()) {
                        return release.future().compose(v -> delegate.send(cmd, args))
                                .onFailure(error -> delayedWriteFailure = error);
                    }
                    return delegate.send(cmd, args);
                }
            });
        }
    }

    private Future<Boolean> pauseCopy(String destination) throws Exception {
        first = new PausedTarget(vertx, config, destination);
        MigrationLease lease = new ClusterPartitionMigrationTaskTest.TestLease(lock);
        target.set(lock, lease.token());
        Future<Boolean> copy = new ClusterPartitionMigrationTask(sourceProvider, first, config).run(lease);
        copy.onComplete(ignored -> first.queued.tryFail("Copy finished before reaching " + destination));
        result(first.queued.future());
        assertFalse(copy.isComplete());
        assertFalse(target.exists(DONE_KEY));
        // Plain Jedis does not follow MOVED. These checks also verify the three distinct owners.
        try (Jedis documents = new Jedis("127.0.0.1", ports[0]);
             Jedis registry = new Jedis("127.0.0.1", ports[1]);
             Jedis coordinator = new Jedis("127.0.0.1", ports[2])) {
            assertEquals(lease.token(), coordinator.get(lock));
            assertTrue(coordinator.scard(PENDING) > 1);
            assertFalse(registry.exists(REGISTRY));
            assertEquals(!DOCUMENT.equals(destination), documents.exists(DOCUMENT));
        }
        return copy;
    }

    private void startMigration(String instance, boolean interrupted) throws Exception {
        DefaultRedisProvider next = new DefaultRedisProvider(vertx, config, ERRORS);
        try {
            if (interrupted) {
                ExecutionException blocked = assertThrows(ExecutionException.class, () ->
                        result(ClusterPartitionMigrationTask.verifyNoUnmigratedData(next, config)));
                assertTrue(blocked.toString(), blocked.getCause().getMessage().contains("interrupted"));
            }
            result(new MigrateTool(vertx, next, instance, lock)
                    .addTask(new ClusterPartitionMigrationTask(sourceProvider, next, config)).start());
        } finally {
            result(next.close());
        }
    }

    private void recover() throws Exception {
        // Simulate expiry of the first owner's lease without notifying that owner.
        assertEquals(1L, target.del(lock).longValue());
        assertFalse(target.exists(DONE_KEY));
        assertEquals(originals, snapshot(source));
        startMigration("replacement", true);
        assertTrue(target.exists(DONE_KEY));
        assertFalse(target.exists(PENDING));
        assertFalse(target.exists(lock));
        assertEquals("original", target.hget(DOCUMENT, "resource"));
        assertEquals(DEADLINE, target.zscore(EXPIRY, DOCUMENT), 0);
        assertEquals("other primary", target.hget("rest-storage:cluster:resources:{delta}:item", "resource"));
        assertEquals("coordinator primary", target.hget("rest-storage:cluster:resources:{beta}:item", "resource"));
        assertEquals(Set.of("alpha", "beta", "delta"), target.smembers(REGISTRY));
        for (int port : ports) {
            try (Jedis node = new Jedis("127.0.0.1", port)) {
                assertTrue(node.keys("rest-storage:migration:permit:*").isEmpty());
            }
        }
        assertEquals(originals, snapshot(source));
    }

    private void takeOver(String destination, Runnable change) throws Exception {
        Future<Boolean> stale = pauseCopy(destination);
        recover();
        String done = target.get(DONE_KEY);
        change.run();
        first.release.complete();
        assertFalse(result(stale));
        assertNotNull(first.delayedWriteFailure);
        assertTrue(first.delayedWriteFailure.toString(),
                first.delayedWriteFailure.getMessage().contains("Migration permit revoked"));
        assertEquals(done, target.get(DONE_KEY));
        assertFalse(target.exists(PENDING));
        assertEquals(originals, snapshot(source));
    }

    @Test
    public void takeoverFencesDelayedDocumentOnAnotherPrimary() throws Exception {
        takeOver(DOCUMENT, () -> target.hset(DOCUMENT, "resource", "replacement"));
        assertEquals("replacement", target.hget(DOCUMENT, "resource"));
    }

    @Test
    public void takeoverFencesDelayedExpiryOnAnotherPrimary() throws Exception {
        takeOver(EXPIRY, () -> target.zadd(EXPIRY, DEADLINE + 1000, DOCUMENT));
        assertEquals(DEADLINE + 1000, target.zscore(EXPIRY, DOCUMENT), 0);
    }

    @Test
    public void takeoverFencesDelayedRegistrationOnAnotherPrimary() throws Exception {
        takeOver(REGISTRY, () -> target.srem(REGISTRY, "alpha"));
        assertEquals(Set.of("beta", "delta"), target.smembers(REGISTRY));
    }

    private static String runId(int port) {
        try (Jedis node = new Jedis("127.0.0.1", port)) {
            return node.info("server").lines().filter(s -> s.startsWith("run_id:")).findFirst().orElseThrow();
        }
    }

    private void crashAndRestart(int port) throws Exception {
        String previous = runId(port);
        crashNode(port);
        startDurableNode(port);
        await().ignoreExceptions().atMost(30, TimeUnit.SECONDS).until(() -> {
            try (Jedis node = new Jedis("127.0.0.1", port)) {
                return !previous.equals(runId(port)) && node.clusterInfo().contains("cluster_state:ok");
            }
        });
        reconnect();
    }

    @Test
    public void primaryCrashDuringCopyRestoresJournalAndPermitsBeforeRetry() throws Exception {
        Future<Boolean> copy = pauseCopy(REGISTRY);
        Set<String> journal = target.smembers(PENDING);
        String betaPermit = journal.stream().filter(key -> key.endsWith(":{beta}")).findFirst().orElseThrow();
        String permit = "rest-storage:migration:permit:rest-storage:cluster:resources:" + betaPermit;
        assertEquals(target.get(lock), target.get(permit));
        // The coordinator holds the lease, pending journal and completion record in one slot.
        crashAndRestart(ports[2]);
        assertEquals(journal, target.smembers(PENDING));
        assertTrue(target.exists(lock));
        assertEquals(target.get(lock), target.get(permit));
        assertEquals(-1L, target.pttl(permit).longValue());
        first.release.complete();
        assertFalse("restarted primary must invalidate the previous memory sample", result(copy));
        assertFalse(target.exists(DONE_KEY));
        recover();
    }

    @Test
    public void completedCopySurvivesRedisRestartWithoutReplayingTheSource() throws Exception {
        startMigration("owner", false);
        String done = target.get(DONE_KEY);
        assertNotNull(done);
        target.hset(DOCUMENT, "resource", "after cutover");
        crashAndRestart(ports[0]);
        crashAndRestart(ports[2]);
        assertEquals(done, target.get(DONE_KEY));
        assertFalse(target.exists(PENDING));
        assertEquals("after cutover", target.hget(DOCUMENT, "resource"));
        startMigration("restart", false);
        assertEquals("after cutover", target.hget(DOCUMENT, "resource"));
        assertEquals(DEADLINE, target.zscore(EXPIRY, DOCUMENT), 0);
        assertEquals(originals, snapshot(source));
    }

    private static void assertClusterViews(String nodeId, String role, String primaryId) {
        for (int port : ports) {
            try (Jedis view = new Jedis("127.0.0.1", port)) {
                String nodes = view.clusterNodes();
                String[] fields = nodes.lines().filter(line -> line.startsWith(nodeId + " "))
                        .findFirst().orElse("").split(" ");
                String context = "CLUSTER NODES on port " + port + " for " + nodeId + "\n" + nodes;
                assertTrue(context, fields.length >= 8);
                assertEquals(context, role, fields[2]);
                assertEquals(context, primaryId, fields[3]);
                assertEquals(context, "connected", fields[7]);
                if ("master".equals(role)) {
                    assertTrue("Expected assigned slots in " + context, fields.length > 8);
                }
            }
        }
    }

    @Test
    public void promotingASynchronizedReplicaDuringCopyBlocksCompletionUntilRetry() throws Exception {
        int primary = ports[1];
        startDurableNode(sparePort);
        await().ignoreExceptions().atMost(15, TimeUnit.SECONDS).until(() -> "PONG".equals(redisCli(sparePort, "ping").trim()));
        String primaryId = redisCli(primary, "cluster", "myid").trim();
        String replicaId = redisCli(sparePort, "cluster", "myid").trim();
        redisCli(sparePort, "cluster", "meet", "127.0.0.1", Integer.toString(primary));
        await().atMost(30, TimeUnit.SECONDS).until(() -> redisCli(sparePort, "cluster", "nodes").contains(primaryId));
        redisCli(sparePort, "cluster", "replicate", primaryId);
        // The replication link can be up before the primary recognizes the replica on the cluster bus.
        // A manual failover requested in that window can time out even though Redis replies OK.
        await("replica synchronization and cluster membership").atMost(30, TimeUnit.SECONDS).untilAsserted(() -> {
            try (Jedis replica = new Jedis("127.0.0.1", sparePort)) {
                String replication = replica.info("replication");
                assertTrue(replication, replication.contains("master_link_status:up"));
                assertTrue(replication, replication.contains("master_sync_in_progress:0"));
                String cluster = replica.clusterInfo();
                assertTrue(cluster, cluster.contains("cluster_state:ok"));
            }
            assertClusterViews(replicaId, "slave", primaryId);
        });

        Future<Boolean> copy = pauseCopy(REGISTRY);
        // A normal CLUSTER FAILOVER waits for synchronization with the old primary.
        assertEquals("OK", redisCli(sparePort, "cluster", "failover").trim());
        await("replica promotion and replicated data").atMost(30, TimeUnit.SECONDS).untilAsserted(() -> {
            assertClusterViews(replicaId, "master", "-");
            try (Jedis promoted = new Jedis("127.0.0.1", sparePort)) {
                String replication = promoted.info("replication");
                assertTrue(replication, replication.contains("role:master"));
                assertEquals("other primary", promoted.hget("rest-storage:cluster:resources:{delta}:item", "resource"));
            }
        });
        // Use the new owner for cleanup and for any subsequent tests in this fixture.
        ports[1] = sparePort;
        reconnect();
        first.release.complete();
        assertFalse("slot ownership changed during the copy", result(copy));
        assertFalse(target.exists(DONE_KEY));
        recover();
    }
}
