package org.swisspush.reststorage.migration;

import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.ext.unit.Async;
import io.vertx.ext.unit.TestContext;
import io.vertx.ext.unit.junit.VertxUnitRunner;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.swisspush.reststorage.JedisFactory;
import org.swisspush.reststorage.exception.RestStorageExceptionFactory;
import org.swisspush.reststorage.migration.tasks.MigrationLease;
import org.swisspush.reststorage.migration.tasks.Task;
import org.swisspush.reststorage.redis.DefaultRedisProvider;
import org.swisspush.reststorage.redis.RedisProvider;
import org.swisspush.reststorage.util.ModuleConfiguration;
import redis.clients.jedis.Jedis;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Integration tests for {@link MigrateTool}'s task orchestration and distributed lock.
 * Requires a Redis listening on localhost:6379 (same prerequisite as the other integration tests).
 */
@RunWith(VertxUnitRunner.class)
public class MigrateToolTest {

    private static final String MIGRATION_LOCK_KEY = "rest-storage:migration:lock";

    private Vertx vertx;
    private Jedis jedis;
    private RedisProvider redisProvider;

    @Before
    public void setUp() {
        vertx = Vertx.vertx();
        jedis = JedisFactory.createJedis();
        jedis.flushAll();
        ModuleConfiguration config = new ModuleConfiguration()
                .storageType(ModuleConfiguration.StorageType.redis)
                .redisHost("localhost")
                .redisPort(6379);
        redisProvider = new DefaultRedisProvider(vertx, config,
                RestStorageExceptionFactory.newRestStorageThriftyExceptionFactory());
    }

    @After
    public void tearDown(TestContext context) {
        jedis.flushAll();
        jedis.close();
        vertx.close().onComplete(context.asyncAssertSuccess());
    }

    // ------------------------------------------------------------------
    // helpers
    // ------------------------------------------------------------------

    /** A task that records its execution order into {@code log} and then succeeds. */
    private static Task recordingTask(String key, List<String> log) {
        AtomicBoolean completed = new AtomicBoolean(false);
        return new Task() {
            @Override
            public String getTaskKey() {
                return key;
            }

            @Override
            public Future<Boolean> run(MigrationLease lease) {
                log.add(key);
                completed.set(true);
                return Future.succeededFuture(true);
            }

            @Override
            public Future<Boolean> isDone() {
                return Future.succeededFuture(completed.get());
            }
        };
    }

    private static Task failingTask(String key) {
        return new Task() {
            @Override
            public String getTaskKey() {
                return key;
            }

            @Override
            public Future<Boolean> run(MigrationLease lease) {
                return Future.succeededFuture(false);
            }

            @Override
            public Future<Boolean> isDone() {
                return Future.succeededFuture(false);
            }
        };
    }

    /** Blocks the test thread until {@code future} settles, returning whether it succeeded. */
    private boolean await(TestContext context, Future<Void> future) {
        Async async = context.async();
        boolean[] succeeded = new boolean[1];
        future.onComplete(ar -> {
            succeeded[0] = ar.succeeded();
            async.complete();
        });
        async.awaitSuccess(30_000);
        return succeeded[0];
    }

    // ------------------------------------------------------------------
    // tests
    // ------------------------------------------------------------------

    @Test
    public void completesImmediatelyWhenNoTasksRegistered(TestContext context) {
        MigrateTool tool = new MigrateTool(vertx, redisProvider, "instance-1");

        context.assertTrue(await(context, tool.start()));
        // No lock must be taken when there is nothing to do.
        context.assertFalse(jedis.exists(MIGRATION_LOCK_KEY));
    }

    @Test
    public void runsTasksSequentiallyInRegistrationOrder(TestContext context) {
        List<String> executionOrder = Collections.synchronizedList(new ArrayList<>());
        MigrateTool tool = new MigrateTool(vertx, redisProvider, "instance-1")
                .addTask(recordingTask("first", executionOrder))
                .addTask(recordingTask("second", executionOrder))
                .addTask(recordingTask("third", executionOrder));

        context.assertTrue(await(context, tool.start()));
        context.assertEquals(Arrays.asList("first", "second", "third"), new ArrayList<>(executionOrder));
    }

    @Test
    public void releasesLockAfterSuccessfulRun(TestContext context) {
        MigrateTool tool = new MigrateTool(vertx, redisProvider, "instance-1")
                .addTask(recordingTask("only", Collections.synchronizedList(new ArrayList<>())));

        context.assertTrue(await(context, tool.start()));
        context.assertFalse(jedis.exists(MIGRATION_LOCK_KEY), "lock must be released after a successful run");
    }

    @Test
    public void secondInstanceWaitsInsteadOfRerunningTasks(TestContext context) {
        AtomicInteger executions = new AtomicInteger();
        AtomicBoolean completed = new AtomicBoolean(false);
        Task slowTask = new Task() {
            @Override
            public String getTaskKey() {
                return "slow";
            }

            @Override
            public Future<Boolean> run(MigrationLease lease) {
                executions.incrementAndGet();
                Promise<Boolean> promise = Promise.promise();
                vertx.setTimer(1_000, id -> {
                    completed.set(true);
                    promise.complete(true);
                });
                return promise.future();
            }

            @Override
            public Future<Boolean> isDone() {
                return Future.succeededFuture(completed.get());
            }
        };

        MigrateTool toolA = new MigrateTool(vertx, redisProvider, "instance-a").addTask(slowTask);
        MigrateTool toolB = new MigrateTool(vertx, redisProvider, "instance-b").addTask(slowTask);

        Async async = context.async(2);
        toolA.start().onComplete(ar -> {
            context.assertTrue(ar.succeeded());
            async.countDown();
        });
        toolB.start().onComplete(ar -> {
            context.assertTrue(ar.succeeded());
            async.countDown();
        });
        async.awaitSuccess(30_000);

        context.assertEquals(1, executions.get(),
                "only the lock holder may run the task; the other instance must just wait");
        context.assertFalse(jedis.exists(MIGRATION_LOCK_KEY));
    }

    @Test
    public void waitingInstanceDoesNotMistakeALockThatExpiredAfterAHardCrashForSuccess(TestContext context) {
        // Regression test: if the lock-holding instance crashes hard (e.g. OOM-killed) mid-task rather
        // than failing a task cleanly, no ":FAILED" marker is ever written and the lock simply expires
        // via its TTL - by lock state alone this is indistinguishable from a normal release after
        // success. A waiting instance must not trust "lock gone" alone; it must verify the task's own
        // completion flag (Task#isDone) before declaring success.
        jedis.set(MIGRATION_LOCK_KEY, "crashed-instance:some-token", redis.clients.jedis.params.SetParams.setParams().nx().px(30_000));

        Task neverCompletedTask = failingTask("never-completed");
        MigrateTool waitingTool = new MigrateTool(vertx, redisProvider, "instance-waiting")
                .addTask(neverCompletedTask);

        // Simulate the crashed instance's lock expiring (TTL running out) without ever having
        // completed the task or written a :FAILED marker - i.e. the lock simply disappears.
        vertx.setTimer(500, id -> jedis.del(MIGRATION_LOCK_KEY));

        context.assertFalse(await(context, waitingTool.start()),
                "a lock that disappeared without the task ever reporting completion must not be mistaken "
                        + "for a successful migration");
    }

    @Test
    public void refreshAndReleaseNeverTouchALockTakenOverByAnotherInstance(TestContext context) {
        // Simulates a stalled instance whose lock TTL expired and was legitimately re-acquired by a
        // different instance (different token) while our task was still running. Neither the periodic
        // refresh nor the final release must ever mutate that other instance's lock.
        String foreignToken = "instance-foreign:takeover-token";
        List<Boolean> leaseHeld = Collections.synchronizedList(new ArrayList<>());
        Task longRunningTask = new Task() {
            @Override
            public String getTaskKey() {
                return "long-running";
            }

            @Override
            public Future<Boolean> run(MigrationLease lease) {
                Promise<Boolean> promise = Promise.promise();
                leaseHeld.add(lease.isHeld());
                // Simulate the takeover shortly after our own lock was acquired, well before our
                // first refresh tick (refresh interval is 2s), and keep running past it so the
                // refresh timer has a chance to observe the mismatch.
                vertx.setTimer(300, id -> {
                    jedis.set(MIGRATION_LOCK_KEY, foreignToken);
                    jedis.pexpire(MIGRATION_LOCK_KEY, 30_000);
                });
                vertx.setTimer(3_500, id -> {
                    leaseHeld.add(lease.isHeld());
                    promise.complete(true);
                });
                return promise.future();
            }

            @Override
            public Future<Boolean> isDone() {
                return Future.succeededFuture(false);
            }
        };

        MigrateTool tool = new MigrateTool(vertx, redisProvider, "instance-a").addTask(longRunningTask);

        context.assertFalse(await(context, tool.start()),
                "migration result must not be trusted once lock ownership was lost mid-run");
        context.assertEquals(foreignToken, jedis.get(MIGRATION_LOCK_KEY),
                "the other instance's lock (different token) must survive both our refresh and release");
        context.assertEquals(Arrays.asList(true, false), new ArrayList<>(leaseHeld),
                "the task must see the lease as held at first, and as lost once the takeover was detected");
    }

    @Test
    public void failingTaskFailsMigrationAndLeavesLockAsPermanentFailureMarker(TestContext context) {
        List<String> executionOrder = Collections.synchronizedList(new ArrayList<>());
        MigrateTool tool = new MigrateTool(vertx, redisProvider, "instance-1")
                .addTask(recordingTask("before", executionOrder))
                .addTask(failingTask("boom"))
                .addTask(recordingTask("after", executionOrder));

        context.assertFalse(await(context, tool.start()), "a task returning false must fail the migration");
        // The task after the failing one must not have run.
        context.assertEquals(Collections.singletonList("before"), new ArrayList<>(executionOrder));
        // The lock must be left in place (never released/expired) as a permanent failure marker, so
        // any instance waiting on it can tell the difference between "still running" and "failed" -
        // instead of a normal release/expiry being mistaken for a successfully completed migration.
        context.assertTrue(jedis.exists(MIGRATION_LOCK_KEY),
                "lock must NOT be released when a task fails - it becomes a permanent failure marker instead");
        context.assertTrue(jedis.get(MIGRATION_LOCK_KEY).endsWith(":FAILED"),
                "lock value must be marked as failed");
        context.assertEquals(-1L, jedis.ttl(MIGRATION_LOCK_KEY),
                "the failure marker must have no TTL - it must never expire on its own");
    }

    @Test
    public void waitingInstanceAlsoFailsWhenTheLockOwnersTaskFailed(TestContext context) {
        // instance-a runs a task that fails; instance-b was merely waiting on the lock. Both must
        // fail - instance-b must not mistake the (now permanent) failure marker for a completed
        // migration just because it's a lock key it can no longer acquire.
        MigrateTool toolA = new MigrateTool(vertx, redisProvider, "instance-a").addTask(failingTask("boom"));
        Task slowTask = new Task() {
            @Override
            public String getTaskKey() {
                return "slow";
            }

            @Override
            public Future<Boolean> run(MigrationLease lease) {
                Promise<Boolean> promise = Promise.promise();
                vertx.setTimer(1_000, id -> promise.complete(true));
                return promise.future();
            }

            @Override
            public Future<Boolean> isDone() {
                return Future.succeededFuture(false);
            }
        };
        MigrateTool toolB = new MigrateTool(vertx, redisProvider, "instance-b").addTask(slowTask);

        Async async = context.async(2);
        toolA.start().onComplete(ar -> {
            context.assertTrue(ar.failed());
            async.countDown();
        });
        // Give instance-a a brief head start so it wins the SET NX race deterministically.
        vertx.setTimer(100, id -> toolB.start().onComplete(ar -> {
            context.assertTrue(ar.failed(),
                    "a waiting instance must fail too once it observes the lock's permanent failure marker");
            async.countDown();
        }));
        async.awaitSuccess(30_000);

        context.assertTrue(jedis.exists(MIGRATION_LOCK_KEY), "failure marker must still be present afterwards");
    }

    /** Wraps a real {@link RedisProvider}, letting the first {@code allowedCalls} calls through and failing every
     *  call after that - used to simulate a Redis connection failure kicking in partway through a flow. */
    private static RedisProvider failingAfter(RedisProvider delegate, int allowedCalls) {
        AtomicInteger callCount = new AtomicInteger();
        return () -> {
            if (callCount.getAndIncrement() >= allowedCalls) {
                return Future.failedFuture(new RuntimeException("simulated redis connection failure"));
            }
            return delegate.redis();
        };
    }

    @Test
    public void sustainedRedisConnectivityLossDuringRefreshIsTreatedAsLockOwnershipLoss(TestContext context) {
        // A refresh tick that merely fails to reach the CAS check (Redis connection down, or the eval
        // call itself failing) must not be silently ignored forever: if enough consecutive ticks fail
        // to span the lock's TTL window, the lock may well have already expired on Redis's side and
        // been re-acquired by someone else - this must be treated the same as a CAS-detected ownership
        // loss (i.e. the migration result must not be trusted), not left undetected.
        // Refresh interval is 2s and the lock TTL is 10s, so 5 consecutive failed ticks (>=10s) must
        // trip detection; run the task a bit longer than that to give it a chance to fire.
        List<Boolean> leaseHeld = Collections.synchronizedList(new ArrayList<>());
        Task longRunningTask = new Task() {
            @Override
            public String getTaskKey() {
                return "long-running";
            }

            @Override
            public Future<Boolean> run(MigrationLease lease) {
                Promise<Boolean> promise = Promise.promise();
                leaseHeld.add(lease.isHeld());
                // Before the 5th failed tick, but the TTL confirmed on acquisition (10s, minus a 2s margin) ran out:
                // the task must stop writing by then already.
                vertx.setTimer(9_000, id -> leaseHeld.add(lease.isHeld()));
                vertx.setTimer(11_000, id -> promise.complete(true));
                return promise.future();
            }

            @Override
            public Future<Boolean> isDone() {
                return Future.succeededFuture(false);
            }
        };

        // Allow exactly the acquireLock() call through, then fail every subsequent redis() call - i.e.
        // every refresh tick from then on.
        RedisProvider flakyProvider = failingAfter(redisProvider, 1);
        MigrateTool tool = new MigrateTool(vertx, flakyProvider, "instance-a").addTask(longRunningTask);

        context.assertFalse(await(context, tool.start()),
                "sustained refresh failures spanning the lock TTL must not be reported as a trustworthy success");
        context.assertEquals(Arrays.asList(true, false), new ArrayList<>(leaseHeld),
                "the lease must expire with the last confirmed TTL, not only once the failures were counted");
    }

    @Test
    public void markLockAsFailedRetriesTransientRedisFailuresBeforeGivingUp(TestContext context) {
        // A transient Redis blip while attempting to mark the lock as FAILED must not be given up on
        // immediately - stopping the refresh timer right away and then failing to mark the lock would
        // leave it un-refreshed and let it expire on its own, causing other instances' pollLockKey to
        // see it simply gone and mistake the genuinely failed migration for a completed one. Instead,
        // the mark-as-failed attempt must be retried a bounded number of times (keeping the refresh
        // timer alive throughout) before giving up.
        AtomicInteger callCount = new AtomicInteger();
        // Call #0 is acquireLock's own redis() call (must succeed); calls #1 and #2 (the first two
        // markLockAsFailed attempts) simulate a transient failure; call #3 onwards (including the
        // eventual successful markLockAsFailed attempt, and any refresh ticks) succeed normally.
        RedisProvider flakyThenRecoveringProvider = () -> {
            int n = callCount.getAndIncrement();
            if (n >= 1 && n <= 2) {
                return Future.failedFuture(new RuntimeException("simulated transient redis failure"));
            }
            return redisProvider.redis();
        };

        MigrateTool tool = new MigrateTool(vertx, flakyThenRecoveringProvider, "instance-a")
                .addTask(failingTask("boom"));

        context.assertFalse(await(context, tool.start()), "a task returning false must fail the migration");
        context.assertTrue(jedis.exists(MIGRATION_LOCK_KEY),
                "lock must eventually be marked as failed despite the transient retries");
        context.assertTrue(jedis.get(MIGRATION_LOCK_KEY).endsWith(":FAILED"),
                "lock value must be marked as failed once the retries recover");
        context.assertEquals(-1L, jedis.ttl(MIGRATION_LOCK_KEY),
                "the failure marker must have no TTL - it must never expire on its own");
    }

    @Test
    public void failsWhenPollingForOtherInstancesMigrationCompletionFails(TestContext context) {
        AtomicBoolean completed = new AtomicBoolean(false);
        Task slowTask = new Task() {
            @Override
            public String getTaskKey() {
                return "slow";
            }

            @Override
            public Future<Boolean> run(MigrationLease lease) {
                Promise<Boolean> promise = Promise.promise();
                vertx.setTimer(3_000, id -> {
                    completed.set(true);
                    promise.complete(true);
                });
                return promise.future();
            }

            @Override
            public Future<Boolean> isDone() {
                return Future.succeededFuture(completed.get());
            }
        };

        // instance-a genuinely acquires and holds the lock for a while.
        MigrateTool toolA = new MigrateTool(vertx, redisProvider, "instance-a").addTask(slowTask);
        // instance-b's provider allows exactly one call (its own, failed, acquireLock attempt) and then
        // fails every subsequent call - i.e. every call made while polling for instance-a's completion.
        RedisProvider flakyProvider = failingAfter(redisProvider, 1);
        MigrateTool toolBFlaky = new MigrateTool(vertx, flakyProvider, "instance-b").addTask(slowTask);

        Async async = context.async(2);
        toolA.start().onComplete(ar -> {
            context.assertTrue(ar.succeeded());
            async.countDown();
        });
        toolBFlaky.start().onComplete(ar -> {
            context.assertTrue(ar.failed(),
                    "a Redis failure while waiting for another instance's migration must not be reported as success");
            async.countDown();
        });
        async.awaitSuccess(30_000);
    }
}
