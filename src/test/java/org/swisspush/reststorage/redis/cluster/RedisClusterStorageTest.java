package org.swisspush.reststorage.redis.cluster;

import io.vertx.core.DeploymentOptions;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.unit.Async;
import io.vertx.ext.unit.TestContext;
import io.vertx.ext.unit.junit.VertxUnitRunner;
import io.vertx.redis.client.Command;
import io.vertx.redis.client.RedisAPI;
import io.vertx.redis.client.RedisClientType;
import io.vertx.redis.client.Response;
import io.vertx.redis.client.impl.types.BulkType;
import io.vertx.redis.client.impl.types.MultiType;
import io.vertx.redis.client.impl.types.NumberType;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.swisspush.reststorage.DocumentResource;
import org.swisspush.reststorage.Resource;
import org.swisspush.reststorage.RestStorageMod;
import org.swisspush.reststorage.exception.RestStorageExceptionFactory;
import org.swisspush.reststorage.redis.RedisProvider;
import org.swisspush.reststorage.redis.RedisStorage;
import org.swisspush.reststorage.util.ModuleConfiguration;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static org.junit.Assert.*;

/**
 * Tests for the Redis Cluster path-based partitioning of {@link RedisClusterStorage}
 * ({@code storageType: "rediscluster"}), plus a few contrast tests showing that the original
 * {@link RedisStorage} ({@code storageType: "redis"}) keeps the plain key layout.
 *
 * <p>These tests use a hand-written {@link RedisAPI} fake (built directly on the {@code send(Command, String...)}
 * method that every other {@code RedisAPI} command defaults onto) instead of Mockito, because the Mockito version
 * pinned in this project (1.10.19 / cglib) is incompatible with the JDK used to run these tests in this
 * environment (see {@code RedisStorageTest} - unrelated, pre-existing issue).</p>
 */
@RunWith(VertxUnitRunner.class)
public class RedisClusterStorageTest {

    private Vertx vertx;
    private RestStorageExceptionFactory exceptionFactory;

    @Before
    public void setUp() {
        vertx = Vertx.vertx();
        exceptionFactory = RestStorageExceptionFactory.newRestStorageThriftyExceptionFactory();
    }

    @After
    public void tearDown(TestContext context) {
        vertx.close().onComplete(context.asyncAssertSuccess());
    }

    // ------------------------------------------------------------------
    // helpers
    // ------------------------------------------------------------------

    private static Response bulk(String s) {
        return BulkType.create(Buffer.buffer(s), false);
    }

    private static Response number(long n) {
        return NumberType.create(n);
    }

    private static Response multiResponse(Response... items) {
        MultiType m = MultiType.create(items.length, false);
        for (Response r : items) {
            m.add(r);
        }
        return m;
    }

    /**
     * Minimal, dependency-free fake of {@link RedisAPI}. Every RedisAPI command (evalsha, sadd, smembers,
     * zcount, script, ...) is a default method that ends up calling the single abstract
     * {@link #send(Command, String...)} method, so overriding just that (plus {@link #close()}) is enough
     * to intercept every command used by the Redis storages.
     */
    private static class FakeRedisAPI implements RedisAPI {
        final List<Invocation> invocations = new ArrayList<>();
        private final Function<Invocation, Response> handler;

        FakeRedisAPI(Function<Invocation, Response> handler) {
            this.handler = handler;
        }

        @Override
        public void close() {
            // no-op
        }

        @Override
        public Future<Response> send(Command command, String... args) {
            Invocation invocation = new Invocation(command, Arrays.asList(args));
            invocations.add(invocation);
            // "script exists" is always answered positively so the storage's constructor-time
            // script preload never tries to actually load a script body through this fake.
            if (command == Command.SCRIPT && !invocation.args.isEmpty() && "exists".equals(invocation.args.get(0))) {
                return Future.succeededFuture(multiResponse(number(1)));
            }
            try {
                return Future.succeededFuture(handler.apply(invocation));
            } catch (RuntimeException e) {
                return Future.failedFuture(e);
            }
        }

        List<Invocation> byCommand(Command command) {
            List<Invocation> result = new ArrayList<>();
            for (Invocation invocation : invocations) {
                if (invocation.command == command) {
                    result.add(invocation);
                }
            }
            return result;
        }
    }

    private static class Invocation {
        final Command command;
        final List<String> args;

        Invocation(Command command, List<String> args) {
            this.command = command;
            this.args = args;
        }
    }

    private RedisClusterStorage newClusterStorage(FakeRedisAPI api) {
        RedisProvider provider = () -> Future.succeededFuture(api);
        ModuleConfiguration config = new ModuleConfiguration().storageType(ModuleConfiguration.StorageType.rediscluster);
        return new RedisClusterStorage(vertx, config, provider, exceptionFactory);
    }

    private RedisStorage newOriginalStorage(FakeRedisAPI api) {
        RedisProvider provider = () -> Future.succeededFuture(api);
        ModuleConfiguration config = new ModuleConfiguration().storageType(ModuleConfiguration.StorageType.redis);
        return new RedisStorage(vertx, config, provider, exceptionFactory);
    }

    @Test
    public void memorySamplingUsesStandaloneFallbackAndSkipsRootWrites() {
        FakeRedisAPI api = new FakeRedisAPI(inv -> {
            if (inv.command == Command.INFO && inv.args.contains("cluster")) {
                return bulk("cluster_enabled:0\r\n");
            }
            if (inv.command == Command.INFO && inv.args.contains("memory")) {
                return bulk("used_memory:30\r\nmaxmemory:0\r\ntotal_system_memory:120\r\n");
            }
            return bulk("redis_version:7.2.0\r\n");
        });
        ModuleConfiguration config = new ModuleConfiguration().storageType(ModuleConfiguration.StorageType.rediscluster)
                .rejectStorageWriteOnLowMemory(true);
        RedisClusterStorage storage = new RedisClusterStorage(vertx, config, () -> Future.succeededFuture(api), exceptionFactory);
        assertEquals(Optional.of(25f), storage.getCurrentMemoryUsage("/team/item"));
        assertEquals(Optional.of(25f), storage.getCurrentMemoryUsage("/other/item"));
        assertEquals(Optional.empty(), storage.getCurrentMemoryUsage("/"));
        assertTrue(api.byCommand(Command.CLUSTER).isEmpty());
    }

    @Test
    public void discardReadingsWhenSlotOwnershipChangesDuringSampling(TestContext context) {
        AtomicInteger slotQueries = new AtomicInteger();
        FakeRedisAPI api = new FakeRedisAPI(inv -> {
            if (inv.command == Command.INFO && inv.args.contains("cluster")) {
                return bulk("cluster_enabled:1\r\n");
            }
            if (inv.command == Command.INFO && inv.args.contains("memory")) {
                return bulk("used_memory:75\r\nmaxmemory:100\r\ntotal_system_memory:1000\r\n");
            }
            if (inv.command == Command.CLUSTER && inv.args.contains("MYID")) {
                return bulk("original");
            }
            if (inv.command == Command.CLUSTER && inv.args.contains("SLOTS")) {
                String owner = slotQueries.incrementAndGet() == 4 ? "replacement" : "original";
                return multiResponse(multiResponse(number(0), number(16383),
                        multiResponse(bulk("127.0.0.1"), number(6379), bulk(owner))));
            }
            return bulk("redis_version:7.2.0\r\n");
        });
        RedisClusterStorage storage = newClusterStorage(api);
        storage.calculateCurrentMemoryUsage().compose(first -> {
            context.assertEquals(Optional.of(75f), first);
            context.assertEquals(first, storage.getCurrentMemoryUsage("/team/item"));
            return storage.calculateCurrentMemoryUsage();
        }).onComplete(context.asyncAssertSuccess(second -> {
            context.assertEquals(Optional.empty(), second);
            context.assertEquals(Optional.empty(), storage.getCurrentMemoryUsage("/team/item"));
        }));
    }

    @Test
    public void plainStorageRejectsClusterClientBeforeConnecting(TestContext context) {
        ModuleConfiguration config = new ModuleConfiguration()
                .storageType(ModuleConfiguration.StorageType.redis)
                .redisClientType(RedisClientType.CLUSTER);
        RedisProvider provider = () -> {
            throw new AssertionError("Invalid storage configuration must fail before connecting to Redis");
        };

        assertThrows(IllegalArgumentException.class, () -> new RedisStorage(vertx, config, provider, exceptionFactory));

        RestStorageMod module = new RestStorageMod(provider, exceptionFactory);
        vertx.deployVerticle(module, new DeploymentOptions().setConfig(config.asJsonObject()))
                .onComplete(context.asyncAssertFailure(error -> {
                    context.assertTrue(error instanceof IllegalArgumentException, error.toString());
                    context.assertTrue(error.getMessage().contains("redisClientType=CLUSTER"));
                    context.assertTrue(error.getMessage().contains("storageType=rediscluster"));
                }));
    }

    // ------------------------------------------------------------------
    // PartitionContext (public class) - derivePartitionTag() / forPath()
    // ------------------------------------------------------------------

    @Test
    public void derivePartitionTagReturnsFirstSegment() {
        assertEquals("project", PartitionContext.derivePartitionTag(":project:server:test"));
        assertEquals("project", PartitionContext.derivePartitionTag("project:server:test"));
        assertEquals("a", PartitionContext.derivePartitionTag(":a"));
    }

    @Test
    public void derivePartitionTagReturnsNullForEmptyOrRootPath() {
        assertNull(PartitionContext.derivePartitionTag(""));
        assertNull(PartitionContext.derivePartitionTag(":"));
        assertNull(PartitionContext.derivePartitionTag("::"));
    }

    @Test
    public void literalBracesAreDistinctFromStoredHashTags() {
        PartitionContext plain = PartitionContext.forPath(":team:item", "exp");
        PartitionContext braced = PartitionContext.forPath(":{team}:item", "exp");
        assertEquals(":{team}:item", plain.getKey());
        assertNotEquals(plain.getTag(), braced.getTag());
        assertNotEquals(plain.getKey(), braced.getKey());
        assertNotEquals(plain.getExpirableSetKey(), braced.getExpirableSetKey());
        assertEquals(braced.getTag(), PartitionContext.tagOfKey(braced.getKey()));
        assertEquals(":{team}:item", PartitionContext.untagKey(braced.getKey()));
        assertNotNull(PartitionContext.derivePartitionTag(":{}:server"));
    }

    @Test
    public void derivePartitionTagEscapesStrayLiteralBracesToAvoidCollisions() {
        // "foo" and "fo{o}" must never collapse onto the same tag/key: the stray (not single-wrapping)
        // braces in "fo{o}" are escaped, not stripped.
        String plain = PartitionContext.derivePartitionTag(":foo:server");
        String withStrayBraces = PartitionContext.derivePartitionTag(":fo{o}:server");
        assertEquals("foo", plain);
        assertNotEquals(plain, withStrayBraces);
    }

    @Test
    public void derivePartitionTagEscapeSchemeIsInjectiveEvenWhenRawSegmentContainsTheEscapeMarker() {
        // A naive fixed one-for-one character substitution (e.g. always replacing '{' with a fixed
        // placeholder character) would collide whenever a raw segment already contains that literal
        // placeholder character. The actual (JSON-Pointer-style) scheme escapes the marker itself
        // first, so this must never collide, regardless of what the raw segment already contains.
        String segmentWithLiteralBrace = ":fo{o:server"; // segment "fo{o" (unbalanced brace)
        String segmentWithLiteralMarkerCharacter = ":fo\u00A61o:server"; // segment "fo¦1o"
        assertNotEquals(
                PartitionContext.derivePartitionTag(segmentWithLiteralBrace),
                PartitionContext.derivePartitionTag(segmentWithLiteralMarkerCharacter));
    }

    @Test
    public void unescapeBracesIsTheExactInverseOfEscapeBracesForOrdinaryRawSegments() throws Exception {
        assertRoundTrips("{team}");
        assertRoundTrips("foo");
        assertRoundTrips("fo{o}");
        assertRoundTrips("{}");
        assertRoundTrips("fo\u00A61o");
        assertRoundTrips("fo{o");
        assertRoundTrips("weird\u00A6\u00A6}{}}");
    }

    private static void assertRoundTrips(String rawSegment) throws Exception {
        Method escapeBraces = PartitionContext.class.getDeclaredMethod("escapeBraces", String.class);
        escapeBraces.setAccessible(true);
        String escaped = (String) escapeBraces.invoke(null, rawSegment);
        String roundTripped = PartitionContext.unescapeBraces(escaped);
        assertEquals(rawSegment, roundTripped);
    }

    @Test
    public void forPathTagsKeyAndExpirableSet() {
        PartitionContext ctx = PartitionContext.forPath(":project:server:test", "rest-storage:cluster:expirable");
        assertEquals(":{project}:server:test", ctx.getKey());
        assertEquals("rest-storage:cluster:expirable:{project}", ctx.getExpirableSetKey());
        assertEquals("project", ctx.getTag());
    }

    @Test
    public void forPathRootPathStaysUntagged() {
        PartitionContext ctx = PartitionContext.forPath("", "rest-storage:cluster:expirable");
        assertEquals("", ctx.getKey());
        assertEquals("rest-storage:cluster:expirable", ctx.getExpirableSetKey());
        assertNull(ctx.getTag());
    }

    @Test
    public void forPathPreservesLeadingSeparatorsAndHierarchy() {
        PartitionContext ctx = PartitionContext.forPath(":invoices:2024:01:doc1", "rest-storage:cluster:expirable");
        // Same number of ':' separated segments as before, only the first real segment is wrapped.
        assertEquals(":{invoices}:2024:01:doc1", ctx.getKey());
        assertEquals(
                countOccurrences(":invoices:2024:01:doc1", ':'),
                countOccurrences(ctx.getKey(), ':')
        );
    }

    private static long countOccurrences(String s, char c) {
        return s.chars().filter(ch -> ch == c).count();
    }

    // ------------------------------------------------------------------
    // registerPartitionTag()
    // ------------------------------------------------------------------

    @Test
    public void registerPartitionTagNoOpWhenTagIsNull() {
        FakeRedisAPI api = new FakeRedisAPI(inv -> number(1));
        RedisClusterStorage storage = newClusterStorage(api);
        int before = api.invocations.size();
        storage.registerPartitionTag(api, null);
        assertEquals(before, api.invocations.size());
    }

    @Test
    public void registerPartitionTagSaddsTagIntoRegistry() {
        FakeRedisAPI api = new FakeRedisAPI(inv -> number(1));
        RedisClusterStorage storage = newClusterStorage(api);
        storage.registerPartitionTag(api, "project");

        List<Invocation> saddCalls = api.byCommand(Command.SADD);
        assertEquals(1, saddCalls.size());
        assertEquals(Arrays.asList("rest-storage:cluster:locks-partitions", "project"), saddCalls.get(0).args);
    }

    // ------------------------------------------------------------------
    // end-to-end: get()/put()/delete()/storageExpand() key tagging
    // ------------------------------------------------------------------

    @Test
    public void getUsesTaggedKeyAndExpirableSet(TestContext context) {
        Async async = context.async();
        FakeRedisAPI api = new FakeRedisAPI(inv -> bulk("notFound"));
        RedisClusterStorage storage = newClusterStorage(api);

        storage.get("/project/server/test", null, 0, -1, resource -> {
            List<Invocation> evalshaCalls = api.byCommand(Command.EVALSHA);
            context.assertEquals(1, evalshaCalls.size());
            List<String> args = evalshaCalls.get(0).args;
            // args layout: [sha, numkeys, key1, resourcesPrefix, collectionsPrefix, expirableSet, ...]
            context.assertEquals("1", args.get(1));
            context.assertEquals(":{project}:server:test", args.get(2));
            context.assertEquals("rest-storage:cluster:resources", args.get(3));
            context.assertEquals("rest-storage:cluster:collections", args.get(4));
            context.assertEquals("rest-storage:cluster:expirable:{project}", args.get(5));
            async.complete();
        });
    }

    @Test
    public void getUsesPlainKeyWithOriginalRedisStorage(TestContext context) {
        Async async = context.async();
        FakeRedisAPI api = new FakeRedisAPI(inv -> bulk("notFound"));
        RedisStorage storage = newOriginalStorage(api);

        storage.get("/project/server/test", null, 0, -1, resource -> {
            List<Invocation> evalshaCalls = api.byCommand(Command.EVALSHA);
            context.assertEquals(1, evalshaCalls.size());
            List<String> args = evalshaCalls.get(0).args;
            context.assertEquals(":project:server:test", args.get(2));
            context.assertEquals("rest-storage:resources", args.get(3));
            context.assertEquals("rest-storage:collections", args.get(4));
            context.assertEquals("rest-storage:expirable", args.get(5));
            async.complete();
        });
    }

    @Test
    public void storageExpandUsesTaggedKey(TestContext context) {
        Async async = context.async();
        FakeRedisAPI api = new FakeRedisAPI(inv -> bulk("notFound"));
        RedisClusterStorage storage = newClusterStorage(api);

        storage.storageExpand("/invoices/2024", null, List.of("doc1"), resource -> {
            List<Invocation> evalshaCalls = api.byCommand(Command.EVALSHA);
            context.assertEquals(1, evalshaCalls.size());
            List<String> args = evalshaCalls.get(0).args;
            context.assertEquals(":{invoices}:2024", args.get(2));
            async.complete();
        });
    }

    @Test
    public void storageExpandAtRootFailsInsteadOfSilentlyLookingEmpty(TestContext context) {
        Async async = context.async();
        FakeRedisAPI api = new FakeRedisAPI(inv -> bulk("notFound"));
        RedisClusterStorage storage = newClusterStorage(api);

        storage.storageExpand("/", null, List.of("project", "invoices"), resource -> {
            context.assertTrue(resource.error);
            // Must never have evaluated STORAGE_EXPAND against the never-populated untagged root key.
            context.assertTrue(api.byCommand(Command.EVALSHA).isEmpty());
            async.complete();
        });
    }

    @Test
    public void listScansTaggedKeysAndReportsUntaggedPaths(TestContext context) {
        Async async = context.async();
        FakeRedisAPI api = new FakeRedisAPI(inv -> {
            if (inv.command == Command.INFO) {
                return bulk("redis_version:7.0.0\r\n");
            } else if (inv.command == Command.EVAL) {
                return multiResponse(bulk("0"), multiResponse(
                        bulk("rest-storage:cluster:resources:{project}:server:a"),
                        bulk("rest-storage:cluster:resources:{project}:server:sub:b")));
            } else if (inv.command == Command.ZMSCORE) {
                return multiResponse(bulk(String.valueOf(Long.MAX_VALUE)), bulk(String.valueOf(Long.MAX_VALUE)));
            }
            return bulk("ok");
        });
        RedisClusterStorage storage = newClusterStorage(api);

        storage.list("/project/server", 10, null, 17, result -> {
            context.assertFalse(result.error, result.errorMessage);
            context.assertEquals(Arrays.asList("/project/server/a", "/project/server/sub/b"), result.paths);
            context.assertTrue(api.byCommand(Command.SCAN).isEmpty());
            List<Invocation> scanCalls = api.byCommand(Command.EVAL);
            context.assertEquals(1, scanCalls.size());
            context.assertEquals(List.of("1", "rest-storage:cluster:resources:{project}:server", "17",
                    "rest-storage:cluster:resources:{project}:server:*", "10"), scanCalls.get(0).args.subList(1, 6));
            List<Invocation> zmscoreCalls = api.byCommand(Command.ZMSCORE);
            context.assertEquals(1, zmscoreCalls.size());
            context.assertEquals("rest-storage:cluster:expirable:{project}", zmscoreCalls.get(0).args.get(0));
            async.complete();
        });
    }

    @Test
    public void listAtRootFailsInsteadOfScanningAcrossPartitions(TestContext context) {
        Async async = context.async();
        FakeRedisAPI api = new FakeRedisAPI(inv -> bulk("ok"));
        RedisClusterStorage storage = newClusterStorage(api);

        storage.list("/", 10, null, 0, result -> {
            context.assertTrue(result.error);
            context.assertTrue(api.byCommand(Command.SCAN).isEmpty());
            context.assertTrue(api.byCommand(Command.EVAL).isEmpty());
            async.complete();
        });
    }

    @Test
    public void putAtRootFailsInsteadOfSilentlyWritingToTheUntaggedRootKey(TestContext context) {
        Async async = context.async();
        FakeRedisAPI api = new FakeRedisAPI(inv -> bulk("ok"));
        RedisClusterStorage storage = newClusterStorage(api);

        storage.put("/", null, false, -1, resource -> {
            context.assertTrue(resource.error);
            // Must never have evaluated PUT against the never-populated untagged root key.
            context.assertTrue(api.byCommand(Command.EVALSHA).isEmpty());
            async.complete();
        });
    }

    @Test
    public void deleteUsesTaggedKeyAndExpirableSet(TestContext context) {
        Async async = context.async();
        FakeRedisAPI api = new FakeRedisAPI(inv -> bulk("ok"));
        RedisClusterStorage storage = newClusterStorage(api);

        storage.delete("/project/server/test", "", org.swisspush.reststorage.util.LockMode.SILENT, 0,
                false, false, resource -> {
            List<Invocation> evalshaCalls = api.byCommand(Command.EVALSHA);
            context.assertEquals(1, evalshaCalls.size());
            List<String> args = evalshaCalls.get(0).args;
            context.assertEquals(":{project}:server:test", args.get(2));
            context.assertEquals("delta:cluster:resources", args.get(5));
            context.assertEquals("delta:cluster:etags", args.get(6));
            context.assertEquals("rest-storage:cluster:expirable:{project}", args.get(7));
            context.assertEquals("rest-storage:cluster:locks", args.get(12));
            async.complete();
        });
    }

    @Test
    public void deleteReportsErrorInsteadOfSilentSuccessWhenEvalshaFailsWithGenuineRedisError(TestContext context) {
        // A non-NOSCRIPT evalsha failure (e.g. a real Redis/Lua error, or CROSSSLOT) must be surfaced as
        // an error, not fall through to a bare `new Resource()` (which defaults to exists=true, i.e.
        // reported as a successful deletion) - this is the safety net the root-DELETE halt-on-error fix
        // (see deleteRootStopsAtFirstRejectedPartitionInsteadOfDestroyingTheRest) depends on.
        Async async = context.async();
        FakeRedisAPI api = new FakeRedisAPI(inv -> bulk("ok")) {
            @Override
            public Future<Response> send(Command command, String... args) {
                if (command == Command.EVALSHA) {
                    invocations.add(new Invocation(command, Arrays.asList(args)));
                    return Future.failedFuture(new RuntimeException("simulated redis error"));
                }
                return super.send(command, args);
            }
        };
        RedisClusterStorage storage = newClusterStorage(api);

        storage.delete("/project/server/test", "", org.swisspush.reststorage.util.LockMode.SILENT, 0,
                false, false, resource -> {
            context.assertTrue(resource.error,
                    "a genuine (non-NOSCRIPT) evalsha failure must be reported as an error, not silent success");
            context.assertEquals("redisAPI.evalsha() failed", resource.errorMessage);
            // Only one attempt must have been made - a genuine error must not be treated as NOSCRIPT and
            // trigger a script-reload retry loop.
            context.assertEquals(1, api.byCommand(Command.EVALSHA).size());
            async.complete();
        });
    }

    @Test
    public void deleteDirectlyOnPartitionTopLevelPathPrunesRegistryOnSuccess(TestContext context) {
        // Unlike a root DELETE (deleteAllPartitions), a direct DELETE targeting exactly a partition's
        // top-level path (e.g. "/project") never went through deletePartitionsSequentially, so it must
        // prune the partition registry itself once the whole partition is confirmed deleted - otherwise
        // the tag would stay registered forever, forcing every future root GET/DELETE/cleanup to keep
        // iterating over a now-nonexistent partition.
        Async async = context.async();
        FakeRedisAPI api = new FakeRedisAPI(inv -> bulk("deleted"));
        RedisClusterStorage storage = newClusterStorage(api);

        storage.delete("/project", "", org.swisspush.reststorage.util.LockMode.SILENT, 0, false, true, resource -> {
            context.assertTrue(resource.exists);
            context.assertFalse(resource.error);

            List<Invocation> sremCalls = api.byCommand(Command.SREM);
            context.assertEquals(1, sremCalls.size());
            context.assertEquals(Arrays.asList("rest-storage:cluster:locks-partitions", "project"), sremCalls.get(0).args);
            async.complete();
        });
    }

    @Test
    public void deleteOnNestedPathDoesNotPruneRegistryEvenOnSuccess(TestContext context) {
        // A DELETE on a path nested inside a partition (not the partition's own top-level segment) only
        // ever removes part of that partition's data - the partition itself may still have other data
        // left, so its tag must stay registered.
        Async async = context.async();
        FakeRedisAPI api = new FakeRedisAPI(inv -> bulk("deleted"));
        RedisClusterStorage storage = newClusterStorage(api);

        storage.delete("/project/server/test", "", org.swisspush.reststorage.util.LockMode.SILENT, 0,
                false, true, resource -> {
            context.assertTrue(resource.exists);
            context.assertTrue(api.byCommand(Command.SREM).isEmpty(),
                    "a nested (non-top-level) delete must never prune the partition registry");
            async.complete();
        });
    }

    @Test
    public void deleteOnNestedPathWhoseLastSegmentEndsInClosingBraceDoesNotPruneRegistry(TestContext context) {
        // Regression test: pruning must be decided structurally (PartitionContext#isTopLevel), not via
        // a getKey().endsWith("}") string heuristic - otherwise an ordinary nested resource whose own
        // last path segment happens to literally end in '}' (e.g. "/project/name}") would be
        // mis-detected as "the whole 'project' partition was deleted", wrongly SREM-ing the still-live
        // "project" tag out of the registry while the rest of its data remains present.
        Async async = context.async();
        FakeRedisAPI api = new FakeRedisAPI(inv -> bulk("deleted"));
        RedisClusterStorage storage = newClusterStorage(api);

        storage.delete("/project/name}", "", org.swisspush.reststorage.util.LockMode.SILENT, 0,
                false, true, resource -> {
            context.assertTrue(resource.exists);
            context.assertTrue(api.byCommand(Command.SREM).isEmpty(),
                    "a nested delete whose last segment ends in '}' must never prune the partition registry");
            async.complete();
        });
    }

    @Test
    public void deleteDirectlyOnPartitionTopLevelPathPrunesRegistryOnNotFound(TestContext context) {
        // Self-healing: if a direct DELETE targets exactly a partition's top-level path but the
        // underlying data is already gone (e.g. previously emptied via a nested delete, which does not
        // itself prune the registry - see deleteOnNestedPathDoesNotPruneRegistryEvenOnSuccess),
        // the stale tag must still be pruned, mirroring deletePartitionsSequentially's same self-healing
        // behavior for the root-scatter DELETE path.
        Async async = context.async();
        FakeRedisAPI api = new FakeRedisAPI(inv -> bulk("notFound"));
        RedisClusterStorage storage = newClusterStorage(api);

        storage.delete("/project", "", org.swisspush.reststorage.util.LockMode.SILENT, 0, false, true, resource -> {
            context.assertFalse(resource.exists);
            context.assertFalse(resource.error);

            List<Invocation> sremCalls = api.byCommand(Command.SREM);
            context.assertEquals(1, sremCalls.size());
            context.assertEquals(Arrays.asList("rest-storage:cluster:locks-partitions", "project"), sremCalls.get(0).args);
            async.complete();
        });
    }

    @Test
    public void deleteDirectlyOnPartitionTopLevelPathDoesNotPruneRegistryWhenResourceReappearedConcurrently(
            TestContext context) {
        // Regression test for the registry SREM/SADD race: if a concurrent PUT to a sibling resource
        // under the same tag lands (and its own SADD registers the tag) strictly between this DELETE's
        // Lua script finishing and its registry-pruning step, the tag must NOT be pruned - otherwise the
        // still-live data would become invisible to root GET/DELETE/cleanup until yet another PUT
        // happens to re-register it. This is simulated by having the pre-SREM EXISTS re-check on the
        // tagged resources key report the resource as (again) present.
        Async async = context.async();
        FakeRedisAPI api = new FakeRedisAPI(inv -> {
            if (inv.command == Command.EXISTS) {
                if ("rest-storage:cluster:resources:{project}".equals(inv.args.get(0))) {
                    return number(1);
                }
                return number(0);
            }
            return bulk("deleted");
        });
        RedisClusterStorage storage = newClusterStorage(api);

        storage.delete("/project", "", org.swisspush.reststorage.util.LockMode.SILENT, 0, false, true, resource -> {
            context.assertTrue(resource.exists);
            context.assertTrue(api.byCommand(Command.SREM).isEmpty(),
                    "must not prune a tag whose data reappeared concurrently before the SREM was issued");
            async.complete();
        });
    }

    @Test
    public void deleteDirectlyOnPartitionTopLevelPathDoesNotPruneRegistryWhenCollectionReappearedConcurrently(
            TestContext context) {
        // Same race as above, but the sibling resource that concurrently reappeared under the tag is a
        // collection rather than a top-level document.
        Async async = context.async();
        FakeRedisAPI api = new FakeRedisAPI(inv -> {
            if (inv.command == Command.EXISTS) {
                if (inv.args.contains("rest-storage:cluster:collections:{project}")) {
                    return number(1);
                }
                return number(0);
            }
            return bulk("deleted");
        });
        RedisClusterStorage storage = newClusterStorage(api);

        storage.delete("/project", "", org.swisspush.reststorage.util.LockMode.SILENT, 0, false, true, resource -> {
            context.assertTrue(resource.exists);
            context.assertTrue(api.byCommand(Command.SREM).isEmpty(),
                    "must not prune a tag whose data reappeared concurrently before the SREM was issued");
            async.complete();
        });
    }

    @Test
    public void deleteDirectlyOnPartitionTopLevelPathDoesNotPruneRegistryWhenSilentlyLocked(TestContext context) {
        // A "silent" result (LockMode.SILENT lock held by a different owner - nothing was actually
        // deleted) must not be mistaken for a successful, whole-partition removal, the same as a
        // rejected delete already isn't.
        Async async = context.async();
        FakeRedisAPI api = new FakeRedisAPI(inv -> bulk(org.swisspush.reststorage.util.LockMode.SILENT.text()));
        RedisClusterStorage storage = newClusterStorage(api);

        storage.delete("/project", "", org.swisspush.reststorage.util.LockMode.SILENT, 0, false, true, resource -> {
            context.assertTrue(RedisClusterStorage.isSilentlyLocked(resource));
            context.assertTrue(api.byCommand(Command.SREM).isEmpty(),
                    "a silently-locked delete must never prune the partition registry");
            async.complete();
        });
    }

    @Test
    public void deleteDirectlyOnPartitionTopLevelPathDoesNotPruneRegistryWhenRejected(TestContext context) {
        // A rejected/errored delete must not be mistaken for a successful, whole-partition removal.
        Async async = context.async();
        FakeRedisAPI api = new FakeRedisAPI(inv -> bulk(org.swisspush.reststorage.util.LockMode.REJECT.text()));
        RedisClusterStorage storage = newClusterStorage(api);

        storage.delete("/project", "", org.swisspush.reststorage.util.LockMode.SILENT, 0, false, true, resource -> {
            context.assertTrue(resource.rejected);
            context.assertTrue(api.byCommand(Command.SREM).isEmpty(),
                    "a rejected delete must never prune the partition registry");
            async.complete();
        });
    }

    @Test
    public void putRegistersPartitionTagOnSuccess(TestContext context) {
        Async async = context.async();
        FakeRedisAPI api = new FakeRedisAPI(inv -> {
            if (inv.command == Command.EVALSHA) {
                return bulk("OK");
            }
            return number(1);
        });
        RedisClusterStorage storage = newClusterStorage(api);

        storage.put("/project/server/test", "someetag", false, -1, resource -> {
            DocumentResource d = (DocumentResource) resource;
            d.endHandler = event -> {
                List<Invocation> evalshaCalls = api.byCommand(Command.EVALSHA);
                context.assertEquals(1, evalshaCalls.size());
                context.assertEquals(":{project}:server:test", evalshaCalls.get(0).args.get(2));

                List<Invocation> saddCalls = api.byCommand(Command.SADD);
                // registered before writing, and again once written (see pruneRegistryTagIfEmpty)
                context.assertEquals(2, saddCalls.size());
                context.assertEquals(Arrays.asList("rest-storage:cluster:locks-partitions", "project"), saddCalls.get(0).args);
                context.assertTrue(api.invocations.indexOf(saddCalls.get(0)) < api.invocations.indexOf(evalshaCalls.get(0)));
                async.complete();
            };
            d.closeHandler.handle(null);
        });
    }

    @Test
    public void putFailsWithoutWritingWhenPartitionCannotBeRegistered(TestContext context) {
        Async async = context.async();
        FakeRedisAPI api = new FakeRedisAPI(inv -> {
            if (inv.command == Command.SADD) {
                throw new IllegalStateException("CLUSTERDOWN");
            }
            return bulk("OK");
        });
        RedisClusterStorage storage = newClusterStorage(api);

        storage.put("/project/server/test", "someetag", false, -1, resource -> {
            context.assertTrue(resource.error);
            context.assertTrue(resource.errorMessage.contains("CLUSTERDOWN"), resource.errorMessage);
            context.assertTrue(api.byCommand(Command.EVALSHA).isEmpty(), "nothing may be written");
            async.complete();
        });
    }

    @Test
    public void putDoesNotRegisterPartitionTagWithOriginalRedisStorage(TestContext context) {
        Async async = context.async();
        FakeRedisAPI api = new FakeRedisAPI(inv -> {
            if (inv.command == Command.EVALSHA) {
                return bulk("OK");
            }
            return number(1);
        });
        RedisStorage storage = newOriginalStorage(api);

        storage.put("/project/server/test", "someetag", false, -1, resource -> {
            DocumentResource d = (DocumentResource) resource;
            d.endHandler = event -> {
                context.assertEquals(":project:server:test", api.byCommand(Command.EVALSHA).get(0).args.get(2));
                context.assertTrue(api.byCommand(Command.SADD).isEmpty());
                async.complete();
            };
            d.closeHandler.handle(null);
        });
    }

    // ------------------------------------------------------------------
    // cleanup() / cleanupRecursive()
    // ------------------------------------------------------------------

    @Test
    public void cleanupUsesSingleGlobalExpirableSetWithOriginalRedisStorage(TestContext context) {
        Async async = context.async();
        FakeRedisAPI api = new FakeRedisAPI(inv -> {
            if (inv.command == Command.EVALSHA) {
                return number(0); // nothing cleaned this run -> triggers zcount and completion
            }
            if (inv.command == Command.ZCOUNT) {
                return number(0);
            }
            return bulk("");
        });
        RedisStorage storage = newOriginalStorage(api);

        storage.cleanup(resource -> {
            // the original key layout must never touch the partition registry
            context.assertTrue(api.byCommand(Command.SMEMBERS).isEmpty());
            List<Invocation> zcountCalls = api.byCommand(Command.ZCOUNT);
            context.assertEquals(1, zcountCalls.size());
            context.assertEquals("rest-storage:expirable", zcountCalls.get(0).args.get(0));
            async.complete();
        }, "100");
    }

    @Test
    public void cleanupRotatesBusyPartitionsDespiteRegistryOrderAndCountOnlyCalls(TestContext context) {
        List<String> visited = new ArrayList<>();
        FakeRedisAPI api = new FakeRedisAPI(inv -> {
            if (inv.command == Command.SMEMBERS) {
                return visited.size() == 1
                        ? multiResponse(bulk("gamma"), bulk("alpha"), bulk("beta"))
                        : multiResponse(bulk("alpha"), bulk("beta"), bulk("gamma"));
            }
            if (inv.command == Command.EVALSHA) {
                visited.add(inv.args.get(2));
                return number(1); // Every partition always has enough work to spend the entire budget.
            }
            if (inv.command == Command.ZCOUNT) {
                return number(10);
            }
            return bulk("");
        });
        RedisClusterStorage storage = newClusterStorage(api);
        Future<Void> runs = Future.succeededFuture();
        for (String limit : List.of("1", "0", "1", "1", "1")) {
            runs = runs.compose(v -> {
                Promise<Void> done = Promise.promise();
                storage.cleanup(result -> {
                    if (result.error) {
                        done.fail(result.errorMessage);
                    } else {
                        done.complete();
                    }
                }, limit);
                return done.future();
            });
        }
        runs.onComplete(context.asyncAssertSuccess(v -> {
            String prefix = "rest-storage:cluster:expirable:";
            context.assertEquals(List.of(prefix + "{alpha}", prefix + "{beta}", prefix + "{gamma}",
                    prefix + "{alpha}"), visited);
            context.assertEquals(15, api.byCommand(Command.ZCOUNT).size());
        }));
    }

    @Test
    public void failedCleanupBatchCannotSpendItsBudgetAgainOnTheNextPartition(TestContext context) {
        Async async = context.async();
        FakeRedisAPI api = new FakeRedisAPI(inv -> {
            if (inv.command == Command.SMEMBERS) {
                return multiResponse(bulk("first"), bulk("second"));
            }
            if (inv.command == Command.EVALSHA) {
                if (inv.args.get(2).endsWith("{first}")) {
                    throw new IllegalStateException("lost reply");
                }
                return number(1);
            }
            if (inv.command == Command.ZCOUNT) {
                return number(0);
            }
            return bulk("");
        });
        newClusterStorage(api).cleanup(result -> {
            context.assertTrue(result.error);
            List<Invocation> calls = api.byCommand(Command.EVALSHA);
            context.assertEquals(2, calls.size());
            // EVALSHA, one routing key, then ARGV[11] is the maximum number of deletions.
            context.assertEquals("200", calls.get(0).args.get(13));
            context.assertEquals("1", calls.get(1).args.get(13));
            async.complete();
        }, "201");
    }

    @Test
    public void cleanupIteratesAllRegisteredPartitions(TestContext context) {
        Async async = context.async();
        FakeRedisAPI api = new FakeRedisAPI(inv -> {
            if (inv.command == Command.SMEMBERS) {
                return multiResponse(bulk("project"), bulk("invoices"));
            }
            if (inv.command == Command.EVALSHA) {
                return number(0); // nothing cleaned this run for either partition
            }
            if (inv.command == Command.ZCOUNT) {
                String expirableSetArg = inv.args.get(0);
                if ("rest-storage:cluster:expirable:{project}".equals(expirableSetArg)) {
                    return number(3);
                } else if ("rest-storage:cluster:expirable:{invoices}".equals(expirableSetArg)) {
                    return number(2);
                }
                return number(0);
            }
            return bulk("");
        });
        RedisClusterStorage storage = newClusterStorage(api);

        storage.cleanup(resource -> {
            context.assertEquals(1, api.byCommand(Command.SMEMBERS).size());

            List<Invocation> zcountCalls = api.byCommand(Command.ZCOUNT);
            context.assertEquals(2, zcountCalls.size());

            List<Invocation> evalshaCalls = api.byCommand(Command.EVALSHA);
            context.assertEquals(2, evalshaCalls.size());
            for (Invocation invocation : evalshaCalls) {
                List<String> args = invocation.args;
                context.assertEquals("1", args.get(1));
                context.assertTrue(
                        "rest-storage:cluster:expirable:{project}".equals(args.get(2))
                                || "rest-storage:cluster:expirable:{invoices}".equals(args.get(2))
                );
            }

            DocumentResource d = resource;
            Buffer buf = Buffer.buffer();
            d.readStream.endHandler(nothing -> {
                JsonObject json = new JsonObject(buf.toString());
                context.assertEquals(0L, json.getLong("cleanedResources"));
                context.assertEquals(5, json.getInteger("expiredResourcesLeft"));
                async.complete();
            });
            d.readStream.handler(buf::appendBuffer);
        }, "100");
    }

    @Test
    public void cleanupWithNoRegisteredPartitionsCompletesWithZeroResult(TestContext context) {
        Async async = context.async();
        FakeRedisAPI api = new FakeRedisAPI(inv -> {
            if (inv.command == Command.SMEMBERS) {
                return multiResponse();
            }
            return bulk("");
        });
        RedisClusterStorage storage = newClusterStorage(api);

        storage.cleanup(resource -> {
            DocumentResource d = resource;
            Buffer buf = Buffer.buffer();
            d.readStream.endHandler(nothing -> {
                JsonObject json = new JsonObject(buf.toString());
                context.assertEquals(0L, json.getLong("cleanedResources"));
                context.assertEquals(0, json.getInteger("expiredResourcesLeft"));
                async.complete();
            });
            d.readStream.handler(buf::appendBuffer);
        }, "100");
    }

    // ------------------------------------------------------------------
    // root ("/") GET/DELETE scatter-gather
    // ------------------------------------------------------------------

    @Test
    public void rootReadAndDeleteCheckFailOnPartitionReadErrors(TestContext context) {
        for (Command failing : Arrays.asList(Command.EXISTS, Command.ZSCORE, Command.ZCOUNT)) {
            FakeRedisAPI api = new FakeRedisAPI(inv -> {
                if (inv.command == Command.SMEMBERS) {
                    return multiResponse(bulk("project"));
                }
                if (inv.command == failing) {
                    throw new IllegalStateException("CLUSTERDOWN");
                }
                if (inv.command == Command.EXISTS) {
                    return number(failing == Command.ZSCORE ? 1 : 0);
                }
                return bulk("");
            });
            RedisClusterStorage storage = newClusterStorage(api);
            Async reads = context.async(2);
            storage.get("/", null, 0, -1, resource -> {
                context.assertTrue(resource.error);
                reads.countDown();
            });
            storage.delete("/", "", org.swisspush.reststorage.util.LockMode.SILENT, 0, true, false, resource -> {
                context.assertTrue(resource.error);
                context.assertTrue(api.byCommand(Command.EVALSHA).isEmpty());
                reads.countDown();
            });
        }
    }

    @Test
    public void getRootScattersAcrossRegisteredPartitions(TestContext context) {
        Async async = context.async();
        FakeRedisAPI api = new FakeRedisAPI(inv -> {
            if (inv.command == Command.SMEMBERS) {
                return multiResponse(bulk("project"), bulk("invoices"));
            }
            if (inv.command == Command.EXISTS) {
                String key = inv.args.get(0);
                if ("rest-storage:cluster:resources:{project}".equals(key)) {
                    return number(1);
                }
                return number(0);
            }
            if (inv.command == Command.ZSCORE) {
                return null;
            }
            if (inv.command == Command.ZCOUNT) {
                return number("rest-storage:cluster:collections:{invoices}".equals(inv.args.get(0)) ? 1 : 0);
            }
            return bulk("");
        });
        RedisClusterStorage storage = newClusterStorage(api);

        storage.get("/", null, 0, -1, resource -> {
            // root GET must never invoke the tagged get.lua script (there is no single tag to route by)
            context.assertTrue(api.byCommand(Command.EVALSHA).isEmpty());
            context.assertEquals(1, api.byCommand(Command.SMEMBERS).size());

            context.assertTrue(resource instanceof org.swisspush.reststorage.CollectionResource);
            List<Resource> items = ((org.swisspush.reststorage.CollectionResource) resource).items;
            context.assertEquals(2, items.size());
            for (Resource item : items) {
                if ("project".equals(item.name)) {
                    context.assertTrue(item instanceof DocumentResource);
                } else if ("invoices".equals(item.name)) {
                    context.assertTrue(item instanceof org.swisspush.reststorage.CollectionResource);
                } else {
                    context.fail("unexpected item: " + item.name);
                }
            }
            async.complete();
        });
    }

    @Test
    public void getRootUnescapesPartitionTagBackToOriginalNameWhenListingChildren(TestContext context) {
        // Regression test: the partition registry stores the *escaped* tag (see
        // PartitionContext#escapeBraces), but a root GET listing must show clients the original,
        // unescaped path segment name they created - not PartitionContext's internal encoded form.
        Async async = context.async();
        // "foo{bar}" escapes to "foo¦1bar¦2" (see PartitionContext#escapeBraces).
        String escapedTag = "foo\u00A61bar\u00A62";
        FakeRedisAPI api = new FakeRedisAPI(inv -> {
            if (inv.command == Command.SMEMBERS) {
                return multiResponse(bulk(escapedTag));
            }
            if (inv.command == Command.EXISTS) {
                String key = inv.args.get(0);
                if (("rest-storage:cluster:resources:{" + escapedTag + "}").equals(key)) {
                    return number(1);
                }
                return number(0);
            }
            if (inv.command == Command.ZSCORE) {
                return null;
            }
            return bulk("");
        });
        RedisClusterStorage storage = newClusterStorage(api);

        storage.get("/", null, 0, -1, resource -> {
            context.assertTrue(resource instanceof org.swisspush.reststorage.CollectionResource);
            List<Resource> items = ((org.swisspush.reststorage.CollectionResource) resource).items;
            context.assertEquals(1, items.size());
            context.assertEquals("foo{bar}", items.get(0).name,
                    "root listing must show the original raw path segment, not the internal escaped tag");
            async.complete();
        });
    }

    @Test
    public void getRootReturnsNotFoundWhenNoPartitionsRegistered(TestContext context) {
        Async async = context.async();
        FakeRedisAPI api = new FakeRedisAPI(inv -> {
            if (inv.command == Command.SMEMBERS) {
                return multiResponse();
            }
            return bulk("");
        });
        RedisClusterStorage storage = newClusterStorage(api);

        storage.get("/", null, 0, -1, resource -> {
            context.assertFalse(resource.exists);
            async.complete();
        });
    }

    @Test
    public void getRootOmitsExpiredEntriesAndAppliesOffsetWithUnlimitedOrLargeLimit(TestContext context) {
        Async async = context.async(2);
        long now = System.currentTimeMillis();
        FakeRedisAPI api = new FakeRedisAPI(inv -> {
            if (inv.command == Command.SMEMBERS) {
                return multiResponse(bulk("expiredDoc"), bulk("doc"), bulk("expiredCol"), bulk("col1"), bulk("col2"));
            }
            if (inv.command == Command.EXISTS) {
                String key = inv.args.get(0);
                return number(key.endsWith("{expiredDoc}") || key.endsWith("{doc}") ? 1 : 0);
            }
            if (inv.command == Command.ZSCORE) {
                if ("rest-storage:cluster:expirable:{expiredDoc}".equals(inv.args.get(0))) {
                    return bulk(String.valueOf(now - 60_000));
                }
                return bulk(String.valueOf(now + 60_000));
            }
            if (inv.command == Command.ZCOUNT) {
                return number(inv.args.get(0).endsWith("{expiredCol}") ? 0 : 1);
            }
            return bulk("");
        });
        RedisClusterStorage storage = newClusterStorage(api);

        for (int limit : List.of(-1, Integer.MAX_VALUE)) {
            storage.get("/", null, 1, limit, resource -> {
                context.assertTrue(resource instanceof org.swisspush.reststorage.CollectionResource);
                List<Resource> items = ((org.swisspush.reststorage.CollectionResource) resource).items;
                List<String> names = new ArrayList<>();
                items.forEach(item -> names.add(item.name));
                // listed: col1, col2, doc; the offset skips the first one
                context.assertEquals(Arrays.asList("col2", "doc"), names);
                async.countDown();
            });
        }
    }

    @Test
    public void deleteRootWithConfirmCollectionDeleteButNotRecursiveDeletesNothing(TestContext context) {
        Async async = context.async();
        FakeRedisAPI api = new FakeRedisAPI(inv -> {
            if (inv.command == Command.SMEMBERS) {
                return multiResponse(bulk("doc"));
            }
            if (inv.command == Command.EXISTS) {
                return number("rest-storage:cluster:resources:{doc}".equals(inv.args.get(0)) ? 1 : 0);
            }
            if (inv.command == Command.ZSCORE) {
                return null;
            }
            return bulk("deleted");
        });
        RedisClusterStorage storage = newClusterStorage(api);

        storage.delete("/", "", org.swisspush.reststorage.util.LockMode.SILENT, 0, true, false, resource -> {
            context.assertTrue(resource.error);
            context.assertTrue(resource.errorMessage.contains("not empty"), resource.errorMessage);
            context.assertTrue(api.byCommand(Command.EVALSHA).isEmpty(), "nothing may be deleted");
            context.assertTrue(api.byCommand(Command.SREM).isEmpty());
            async.complete();
        });
    }

    @Test
    public void deleteKeepsThePartitionForCleanupWhenOnlyTheExpiryIndexRemains(TestContext context) {
        Async async = context.async();
        FakeRedisAPI api = new FakeRedisAPI(inv -> {
            if (inv.command == Command.EXISTS) {
                return number(inv.args.contains("rest-storage:cluster:expirable:{project}") ? 1 : 0);
            }
            return bulk("deleted");
        });
        RedisClusterStorage storage = newClusterStorage(api);
        storage.delete("/project", "", org.swisspush.reststorage.util.LockMode.SILENT, 0, false, true, resource -> {
            context.assertTrue(resource.exists);
            context.assertTrue(api.byCommand(Command.SREM).isEmpty());
            async.complete();
        });
    }

    @Test
    public void pruneRegistersTagAgainWhenDataAppearsWhilePruning(TestContext context) {
        // A concurrent PUT may write (and register) between the first EXISTS and the SREM.
        Async async = context.async();
        boolean[] removed = {false};
        FakeRedisAPI api = new FakeRedisAPI(inv -> {
            if (inv.command == Command.SREM) {
                removed[0] = true;
            }
            if (inv.command == Command.EXISTS) {
                return number(removed[0] && inv.args.contains("rest-storage:cluster:resources:{project}") ? 1 : 0);
            }
            return bulk("deleted");
        });
        RedisClusterStorage storage = newClusterStorage(api);

        storage.delete("/project", "", org.swisspush.reststorage.util.LockMode.SILENT, 0, false, true, resource -> {
            context.assertEquals(1, api.byCommand(Command.SREM).size());
            List<Invocation> saddCalls = api.byCommand(Command.SADD);
            context.assertEquals(1, saddCalls.size());
            context.assertEquals(Arrays.asList("rest-storage:cluster:locks-partitions", "project"), saddCalls.get(0).args);
            async.complete();
        });
    }

    @Test
    public void deleteRootScattersAcrossRegisteredPartitionsAndPrunesRegistry(TestContext context) {
        Async async = context.async();
        FakeRedisAPI api = new FakeRedisAPI(inv -> {
            if (inv.command == Command.SMEMBERS) {
                return multiResponse(bulk("project"), bulk("invoices"));
            }
            if (inv.command == Command.EVALSHA) {
                return bulk("deleted");
            }
            return bulk("");
        });
        RedisClusterStorage storage = newClusterStorage(api);

        storage.delete("/", "", org.swisspush.reststorage.util.LockMode.SILENT, 0, false, true, resource -> {
            context.assertTrue(resource.exists);
            context.assertFalse(resource.error);
            context.assertFalse(resource.rejected);

            List<Invocation> evalshaCalls = api.byCommand(Command.EVALSHA);
            context.assertEquals(2, evalshaCalls.size());
            for (Invocation invocation : evalshaCalls) {
                context.assertTrue(
                        ":{project}".equals(invocation.args.get(2)) || ":{invoices}".equals(invocation.args.get(2)));
            }

            List<Invocation> sremCalls = api.byCommand(Command.SREM);
            context.assertEquals(2, sremCalls.size());
            for (Invocation invocation : sremCalls) {
                context.assertEquals("rest-storage:cluster:locks-partitions", invocation.args.get(0));
            }
            async.complete();
        });
    }

    @Test
    public void deleteRootDoesNotPruneATagWhoseDataReappearedConcurrentlyDuringTheScatterDelete(TestContext context) {
        // Same registry SREM/SADD race as deleteDirectlyOnPartitionTopLevelPathDoesNotPruneRegistryWhenResourceReappearedConcurrently,
        // but exercised via the root-scatter DELETE path (deletePartitionsSequentially) instead of a
        // direct top-level DELETE: "invoices" must still be pruned normally, while "project" - whose
        // tagged resources key the pre-SREM EXISTS re-check reports as (again) present, simulating a
        // concurrent sibling PUT's SADD landing in between - must be left registered.
        Async async = context.async();
        FakeRedisAPI api = new FakeRedisAPI(inv -> {
            if (inv.command == Command.SMEMBERS) {
                return multiResponse(bulk("project"), bulk("invoices"));
            }
            if (inv.command == Command.EVALSHA) {
                return bulk("deleted");
            }
            if (inv.command == Command.EXISTS) {
                if ("rest-storage:cluster:resources:{project}".equals(inv.args.get(0))) {
                    return number(1);
                }
                return number(0);
            }
            return bulk("");
        });
        RedisClusterStorage storage = newClusterStorage(api);

        storage.delete("/", "", org.swisspush.reststorage.util.LockMode.SILENT, 0, false, true, resource -> {
            context.assertTrue(resource.exists);
            context.assertFalse(resource.error);

            List<Invocation> sremCalls = api.byCommand(Command.SREM);
            context.assertEquals(1, sremCalls.size());
            context.assertEquals(Arrays.asList("rest-storage:cluster:locks-partitions", "invoices"), sremCalls.get(0).args);
            async.complete();
        });
    }

    @Test
    public void deleteRootReturnsNotFoundWhenNoPartitionsRegistered(TestContext context) {
        Async async = context.async();
        FakeRedisAPI api = new FakeRedisAPI(inv -> {
            if (inv.command == Command.SMEMBERS) {
                return multiResponse();
            }
            return bulk("");
        });
        RedisClusterStorage storage = newClusterStorage(api);

        storage.delete("/", "", org.swisspush.reststorage.util.LockMode.SILENT, 0, false, true, resource -> {
            context.assertFalse(resource.exists);
            async.complete();
        });
    }

    @Test
    public void deleteRootStopsAtFirstRejectedPartitionInsteadOfDestroyingTheRest(TestContext context) {
        // "project" is scanned before "invoices" (SMEMBERS returns them in that order below) and refuses
        // the delete (notEmpty); this must not be papered over by continuing on and deleting "invoices"
        // anyway - the scan has to stop right there.
        Async async = context.async();
        FakeRedisAPI api = new FakeRedisAPI(inv -> {
            if (inv.command == Command.SMEMBERS) {
                return multiResponse(bulk("project"), bulk("invoices"));
            }
            if (inv.command == Command.EVALSHA) {
                if (":{project}".equals(inv.args.get(2))) {
                    return bulk("notEmpty");
                }
                return bulk("deleted");
            }
            return bulk("");
        });
        RedisClusterStorage storage = newClusterStorage(api);

        storage.delete("/", "", org.swisspush.reststorage.util.LockMode.SILENT, 0, false, true, resource -> {
            context.assertTrue(resource.error);

            List<Invocation> evalshaCalls = api.byCommand(Command.EVALSHA);
            context.assertEquals(1, evalshaCalls.size());
            context.assertEquals(":{project}", evalshaCalls.get(0).args.get(2));

            // "invoices" must never have been touched (no delete attempt, no registry pruning).
            context.assertTrue(api.byCommand(Command.SREM).isEmpty());
            async.complete();
        });
    }

    @Test
    public void deleteRootStopsAtFirstSilentlyLockedPartitionInsteadOfPruningItsRegistryEntry(TestContext context) {
        // "project" is scanned before "invoices" and is silently lock-protected (nothing actually
        // deleted); this must be treated the same as "notEmpty"/rejected - halt immediately, and must
        // NOT prune "project"'s still-fully-intact registry entry, nor continue on to "invoices".
        Async async = context.async();
        FakeRedisAPI api = new FakeRedisAPI(inv -> {
            if (inv.command == Command.SMEMBERS) {
                return multiResponse(bulk("project"), bulk("invoices"));
            }
            if (inv.command == Command.EVALSHA) {
                if (":{project}".equals(inv.args.get(2))) {
                    return bulk(org.swisspush.reststorage.util.LockMode.SILENT.text());
                }
                return bulk("deleted");
            }
            return bulk("");
        });
        RedisClusterStorage storage = newClusterStorage(api);

        storage.delete("/", "", org.swisspush.reststorage.util.LockMode.SILENT, 0, false, true, resource -> {
            context.assertTrue(RedisClusterStorage.isSilentlyLocked(resource));

            List<Invocation> evalshaCalls = api.byCommand(Command.EVALSHA);
            context.assertEquals(1, evalshaCalls.size());
            context.assertEquals(":{project}", evalshaCalls.get(0).args.get(2));

            // Neither "project" (silently locked, still fully intact) nor "invoices" (never reached)
            // may be pruned from the registry.
            context.assertTrue(api.byCommand(Command.SREM).isEmpty());
            async.complete();
        });
    }
}
