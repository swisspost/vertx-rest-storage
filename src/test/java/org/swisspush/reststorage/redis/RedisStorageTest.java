package org.swisspush.reststorage.redis;

import io.vertx.core.*;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.buffer.impl.BufferImpl;
import io.vertx.ext.unit.Async;
import io.vertx.ext.unit.TestContext;
import io.vertx.ext.unit.junit.VertxUnitRunner;
import io.vertx.redis.client.RedisAPI;
import io.vertx.redis.client.Response;
import io.vertx.redis.client.impl.types.BulkType;
import io.vertx.redis.client.impl.types.MultiType;
import io.vertx.redis.client.impl.types.NumberType;
import io.vertx.redis.client.impl.types.SimpleStringType;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.swisspush.reststorage.exception.RestStorageExceptionFactory;
import org.swisspush.reststorage.util.LockMode;
import org.swisspush.reststorage.util.ModuleConfiguration;
import org.swisspush.reststorage.util.RedisVersion;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.mockito.Matchers.any;
import static org.mockito.Matchers.eq;
import static org.mockito.Mockito.*;
import static org.swisspush.reststorage.exception.RestStorageExceptionFactory.newRestStorageWastefulExceptionFactory;

/**
 * Tests for the {@link RedisStorage} class
 *
 * @author https://github.com/mcweba [Marc-Andre Weber]
 */
@RunWith(VertxUnitRunner.class)
public class RedisStorageTest {

    private RedisAPI redisAPI;
    private RedisProvider redisProvider;
    private RedisStorage storage;
    private RestStorageExceptionFactory exceptionFactory;

    @Before
    public void setUp(TestContext context) {
        redisAPI = Mockito.mock(RedisAPI.class);
        redisProvider = Mockito.mock(RedisProvider.class);
        when(redisProvider.redis()).thenReturn(Future.succeededFuture(redisAPI));
        exceptionFactory = Mockito.spy(newRestStorageWastefulExceptionFactory());

        stubRedisVersion("4.0.14");
        storage = new RedisStorage(mock(Vertx.class), new ModuleConfiguration(), redisProvider, exceptionFactory);
    }

    @Test
    public void testStorageGetWithRedisErrorCallsHandler(TestContext testContext) {
        Async async = testContext.async();

        when(redisProvider.redis()).thenReturn(Future.failedFuture("Booooom"));

        storage.get("/some/path/resource", "", 0, 100, event -> {
            String msg = "redisProvider.redis() failed";
            testContext.assertTrue(event.error);
            testContext.assertEquals(msg, event.errorMessage);

            ArgumentCaptor<Throwable> throwableArgument = ArgumentCaptor.forClass(Throwable.class);

            verify(exceptionFactory, times(1)).newException(eq(msg), throwableArgument.capture());
            testContext.assertTrue(throwableArgument.getValue().getMessage().contains("Booooom"));
            async.complete();
        });
    }

    @Test
    public void testStorageDeleteWithRedisErrorCallsHandler(TestContext testContext) {
        Async async = testContext.async();

        when(redisProvider.redis()).thenReturn(Future.failedFuture("Booooom"));

        storage.delete("/some/path/resource", "", LockMode.SILENT, 300L, true, true, event -> {
            String msg = "redisProvider.redis() failed";
            testContext.assertTrue(event.error);
            testContext.assertEquals(msg, event.errorMessage);

            ArgumentCaptor<Throwable> throwableArgument = ArgumentCaptor.forClass(Throwable.class);

            verify(exceptionFactory, times(1)).newException(eq(msg), throwableArgument.capture());
            testContext.assertTrue(throwableArgument.getValue().getMessage().contains("Booooom"));
            async.complete();
        });
    }

    @Test
    public void testStorageExpandWithRedisErrorCallsHandler(TestContext testContext) {
        Async async = testContext.async();

        when(redisProvider.redis()).thenReturn(Future.failedFuture("Booooom"));

        storage.storageExpand("/some/path/resource", "", List.of("res1", "res2", "res3"), event -> {
            String msg = "redisProvider.redis() failed";
            testContext.assertTrue(event.error);
            testContext.assertEquals(msg, event.errorMessage);

            ArgumentCaptor<Throwable> throwableArgument = ArgumentCaptor.forClass(Throwable.class);

            verify(exceptionFactory, times(1)).newException(eq(msg), throwableArgument.capture());
            testContext.assertTrue(throwableArgument.getValue().getMessage().contains("Booooom"));
            async.complete();
        });
    }

    @Test
    public void testStorageListWithRedisErrorCallsHandler(TestContext testContext) {
        Async async = testContext.async();

        when(redisProvider.redis()).thenReturn(Future.failedFuture("Booooom"));

        storage.list("/some/path", 1000, null, 0, event -> {
            String msg = "redisProvider.redis() failed";
            testContext.assertTrue(event.error);
            testContext.assertEquals(msg, event.errorMessage);
            testContext.assertEquals(Collections.emptyList(), event.paths);

            ArgumentCaptor<Throwable> throwableArgument = ArgumentCaptor.forClass(Throwable.class);

            verify(exceptionFactory, times(1)).newException(eq(msg), throwableArgument.capture());
            testContext.assertTrue(throwableArgument.getValue().getMessage().contains("Booooom"));
            async.complete();
        });
    }

    @Test
    public void testStorageListReturnsPathsWithoutLoadingResourceBodies(TestContext testContext) {
        Async async = testContext.async();

        stubScan("0", "rest-storage:resources:some:path:*", "1000", scanResponse("0",
                "rest-storage:resources:some:path:b:c",
                "rest-storage:resources:some:path:a"));
        stubZmscoreAllActive();

        storage.list("/some/path", 1000, null, 0, event -> {
            testContext.assertFalse(event.error);
            testContext.assertTrue(event.exists);
            testContext.assertEquals(Arrays.asList("/some/path/a", "/some/path/b/c"), event.paths);
            verify(redisAPI, never()).hmget(anyList());
            async.complete();
        });
    }

    @Test
    public void plainListingTreatsCustomResourcePrefixAsLiteral(TestContext context) {
        Async async = context.async();
        ModuleConfiguration config = new ModuleConfiguration().resourcesPrefix("tenant[1]*?:resources");
        RedisStorage plain = new RedisStorage(mock(Vertx.class), config, redisProvider, exceptionFactory);
        stubScan("0", "tenant\\[1\\]\\*\\?:resources:team:*", "10",
                scanResponse("0", "tenant[1]*?:resources:team:item"));
        stubZmscoreAllActive();

        plain.list("/team", 10, null, 0, result -> {
            context.assertFalse(result.error, result.errorMessage);
            context.assertEquals(List.of("/team/item"), result.paths);
            async.complete();
        });
    }

    @Test
    public void testStorageListReturnsNestedFileNamesAsDocumentPaths(TestContext testContext) {
        Async async = testContext.async();

        stubScan("0", "rest-storage:resources:data:myService:vehicles:*", "1000", scanResponse("0",
                "rest-storage:resources:data:myService:vehicles:vehicle-1:components:component-1:stuff",
                "rest-storage:resources:data:myService:vehicles:vehicle-1:components:component-1:more:more-1:a",
                "rest-storage:resources:data:myService:vehicles:vehicle-1:components:component-1:more:more-1:b",
                "rest-storage:resources:data:myService:vehicles:vehicle-2:components:component-2:more:more-2:a"));
        stubZmscoreAllActive();

        storage.list("/data/myService/vehicles", 1000, null, 0, event -> {
            testContext.assertFalse(event.error);
            testContext.assertEquals(Arrays.asList(
                    "/data/myService/vehicles/vehicle-1/components/component-1/more/more-1/a",
                    "/data/myService/vehicles/vehicle-1/components/component-1/more/more-1/b",
                    "/data/myService/vehicles/vehicle-1/components/component-1/stuff",
                    "/data/myService/vehicles/vehicle-2/components/component-2/more/more-2/a"), event.paths);
            verify(redisAPI, never()).hmget(anyList());
            async.complete();
        });
    }

    @Test
    public void testStorageListPassesClientCursorToScanAndReturnsNextCursor(TestContext testContext) {
        Async async = testContext.async();

        stubScan("42", "rest-storage:resources:some:path:*", "1000",
                scanResponse("99", "rest-storage:resources:some:path:a"));
        stubZmscoreAllActive();

        storage.list("/some/path", 1000, null, 42, event -> {
            testContext.assertFalse(event.error);
            testContext.assertEquals(Arrays.asList("/some/path/a"), event.paths);
            testContext.assertEquals(99L, event.nextCursor);
            async.complete();
        });
    }

    @Test
    public void testStorageListHandlesScanCursorLargerThanIntegerMaxValueWithoutGoingNegative(TestContext testContext) {
        // Regression test: Redis's SCAN cursor is an unsigned value that can exceed Integer.MAX_VALUE
        // (2147483647) for large/dense keyspaces. Parsing it as a signed int would wrap it into a
        // negative value, which RestStorageHandler would then reject as an invalid cursor on the next
        // page request, permanently stalling pagination. nextCursor must stay long and positive.
        Async async = testContext.async();
        String largeUnsignedCursor = "3000000000"; // exceeds Integer.MAX_VALUE but fits comfortably in a long

        stubScan("0", "rest-storage:resources:some:path:*", "1000",
                scanResponse(largeUnsignedCursor, "rest-storage:resources:some:path:a"));
        stubZmscoreAllActive();

        storage.list("/some/path", 1000, null, 0, event -> {
            testContext.assertFalse(event.error);
            testContext.assertEquals(Arrays.asList("/some/path/a"), event.paths);
            testContext.assertEquals(3000000000L, event.nextCursor);
            testContext.assertTrue(event.nextCursor >= 0, "cursor must never be negative, or callers rejecting negative cursors would reject it");
            async.complete();
        });
    }

    @Test
    public void testStorageListWithoutCursorScansFromZeroAndReportsCompletionCursor(TestContext testContext) {
        Async async = testContext.async();

        stubScan("0", "rest-storage:resources:some:path:*", "1000",
                scanResponse("0", "rest-storage:resources:some:path:a"));
        stubZmscoreAllActive();

        storage.list("/some/path", 1000, null, 0, event -> {
            testContext.assertFalse(event.error);
            testContext.assertEquals(Arrays.asList("/some/path/a"), event.paths);
            testContext.assertEquals(0L, event.nextCursor);
            async.complete();
        });
    }

    @Test
    public void testStorageListFilterIsIncludedInScanMatchPattern(TestContext testContext) {
        Async async = testContext.async();

        stubScan("0", "rest-storage:resources:some:path:*more*", "1000",
                scanResponse("0", "rest-storage:resources:some:path:more-1:a"));
        stubZmscoreAllActive();

        storage.list("/some/path", 1000, "more", 0, event -> {
            testContext.assertFalse(event.error);
            testContext.assertEquals(Arrays.asList("/some/path/more-1/a"), event.paths);
            async.complete();
        });
    }

    @Test
    public void testStorageListDoesNotDropMatchesExceedingLimitWithinASingleScanRound(TestContext testContext) {
        // Regression test: SCAN's COUNT is only a hint to Redis - a single round can legitimately
        // return more matches than the requested limit. Since the underlying SCAN cursor has already
        // moved past those keys, truncating them here would silently and permanently drop paths -
        // including the case below where the scan reports completion (cursor "0") in the very same
        // round that exceeded the limit.
        Async async = testContext.async();

        stubScan("0", "rest-storage:resources:some:path:*", "2", scanResponse("0",
                "rest-storage:resources:some:path:a",
                "rest-storage:resources:some:path:b",
                "rest-storage:resources:some:path:c"));
        stubZmscoreAllActive();

        storage.list("/some/path", 2, null, 0, event -> {
            testContext.assertFalse(event.error);
            testContext.assertEquals(Arrays.asList("/some/path/a", "/some/path/b", "/some/path/c"), event.paths,
                    "all matches of this SCAN round must be reported, even though there are more than the requested limit");
            testContext.assertEquals(0L, event.nextCursor);
            async.complete();
        });
    }

    @Test
    public void testStorageListPreservesScanDuplicatesWithinAndAcrossPages(TestContext context) {
        stubZmscoreAllActive();
        stubScan("0", "rest-storage:resources:some:path:*", "2",
                scanResponse("17", "rest-storage:resources:some:path:a", "rest-storage:resources:some:path:a"));
        stubScan("17", "rest-storage:resources:some:path:*", "2",
                scanResponse("0", "rest-storage:resources:some:path:a", "rest-storage:resources:some:path:b"));
        Async async = context.async();
        storage.list("/some/path", 2, null, 0, first -> {
            context.assertFalse(first.error);
            context.assertEquals(Arrays.asList("/some/path/a", "/some/path/a"), first.paths);
            context.assertEquals(17L, first.nextCursor);
            storage.list("/some/path", 2, null, first.nextCursor, second -> {
                context.assertFalse(second.error);
                context.assertEquals(Arrays.asList("/some/path/a", "/some/path/b"), second.paths);
                context.assertEquals(0L, second.nextCursor);
                Set<String> uniquePaths = new HashSet<>(first.paths);
                uniquePaths.addAll(second.paths);
                context.assertEquals(new HashSet<>(Arrays.asList("/some/path/a", "/some/path/b")), uniquePaths);
                async.complete();
            });
        });
    }

    @Test
    public void testStorageListChecksExpiryWithASingleLuaCallOnRedis4(TestContext testContext) {
        Async async = testContext.async();

        stubScan("0", "rest-storage:resources:some:path:*", "1000", scanResponse("0",
                "rest-storage:resources:some:path:a",
                "rest-storage:resources:some:path:b"));
        long past = System.currentTimeMillis() - 10_000;
        when(redisAPI.eval(eq(Arrays.asList(RedisStorage.ZMSCORE_FALLBACK_SCRIPT, "1", "rest-storage:expirable",
                "rest-storage:resources:some:path:a", "rest-storage:resources:some:path:b"))))
                .thenAnswer(invocation -> {
                    MultiType scores = MultiType.create(2, false);
                    scores.add(null);
                    scores.add(BulkType.create(Buffer.buffer(String.valueOf(past)), false));
                    return Future.succeededFuture(scores);
                });

        storage.list("/some/path", 1000, null, 0, event -> {
            testContext.assertFalse(event.error);
            testContext.assertEquals(Arrays.asList("/some/path/a"), event.paths,
                    "path b expired in the past and must be filtered out, path a has no expiry and must be kept");
            verify(redisAPI, never()).zscore(anyString(), anyString());
            verify(redisAPI, never()).zmscore(anyList());
            verify(redisAPI, times(1)).eval(anyList());
            async.complete();
        });
    }

    @Test
    public void testRedisVersionIsReusableAndCached(TestContext context) {
        reset(redisAPI);
        stubRedisVersion("6.2.14");
        storage = new RedisStorage(mock(Vertx.class), new ModuleConfiguration(), redisProvider, exceptionFactory);
        reset(redisProvider);
        for (int i = 0; i < 2; i++) {
            Async async = context.async();
            storage.getRedisVersion().onComplete(event -> {
                context.assertTrue(event.succeeded());
                RedisVersion version = event.result();
                context.assertEquals("6.2.14", version.toString());
                context.assertTrue(version.isAtLeast(6, 2, 0));
                context.assertTrue(version.isAtLeast(6, 2, 14));
                context.assertTrue(version.isAtLeast(6, 1, 99));
                context.assertTrue(version.isAtLeast(4, 9, 99));
                context.assertFalse(version.isAtLeast(6, 2, 15));
                context.assertFalse(version.isAtLeast(6, 3, 0));
                context.assertFalse(version.isAtLeast(7, 0, 0));
                async.complete();
            });
        }
        verifyZeroInteractions(redisProvider);
        verify(redisAPI, times(1)).info(eq(Collections.singletonList("server")));
    }

    @Test
    public void testStorageListSelectsExpiryCommandByRedisVersion(TestContext context) {
        for (String version : Arrays.asList("4.0.14", "6.0.20", "6.1.9", "6.2.0", "6.2.14", "7.0.0", "10.0.0")) {
            reset(redisAPI);
            stubRedisVersion(version);
            storage = new RedisStorage(mock(Vertx.class), new ModuleConfiguration(), redisProvider, exceptionFactory);
            stubExpiryPage();
            assertExpiryPage(context);
            assertExpiryPage(context);

            boolean supported = Arrays.asList("6.2.0", "6.2.14", "7.0.0", "10.0.0").contains(version);
            verify(redisAPI, times(supported ? 2 : 0)).zmscore(eq(Arrays.asList("rest-storage:expirable",
                    "rest-storage:resources:some:path:c", "rest-storage:resources:some:path:b",
                    "rest-storage:resources:some:path:a")));
            verify(redisAPI, times(supported ? 0 : 2)).eval(anyList());
            verify(redisAPI, times(1)).info(eq(Collections.singletonList("server")));
        }
    }

    @Test
    public void testStorageListWaitsForStartupVersionCheck(TestContext context) {
        reset(redisAPI);
        Promise<Response> infoPromise = Promise.promise();
        when(redisAPI.info(eq(Collections.singletonList("server")))).thenReturn(infoPromise.future());
        storage = new RedisStorage(mock(Vertx.class), new ModuleConfiguration(), redisProvider, exceptionFactory);
        verify(redisAPI).info(eq(Collections.singletonList("server")));
        stubExpiryPage();
        Async async = context.async();
        storage.list("/some/path", 1000, null, 0, event -> {
            context.assertFalse(event.error);
            context.assertEquals(Arrays.asList("/some/path/a", "/some/path/c"), event.paths);
            async.complete();
        });
        verify(redisAPI, never()).zmscore(anyList());
        verify(redisAPI, never()).eval(anyList());
        infoPromise.complete(SimpleStringType.create("redis_version:6.2.0\r\n"));
        verify(redisAPI, times(1)).zmscore(anyList());
        verify(redisAPI, times(1)).info(eq(Collections.singletonList("server")));
    }

    @Test
    public void testStorageListKeepsStartupVersionForNewRedisConnection(TestContext context) {
        redisAPI = mock(RedisAPI.class);
        when(redisProvider.redis()).thenReturn(Future.succeededFuture(redisAPI));
        stubRedisVersion("7.0.0");
        stubExpiryPage();
        assertExpiryPage(context);
        verify(redisAPI, never()).zmscore(anyList());
        verify(redisAPI, times(1)).eval(anyList());
        verify(redisAPI, never()).info(eq(Collections.singletonList("server")));
    }

    @Test
    public void testStorageListRetainsVersionDetectionErrorsWithoutRetrying(TestContext context) {
        for (String info : Arrays.asList("# Server\r\n", "redis_version:invalid\r\n",
                "redis_version:999999999999.2.0\r\n")) {
            reset(redisAPI);
            when(redisAPI.info(eq(Collections.singletonList("server"))))
                    .thenReturn(Future.succeededFuture(SimpleStringType.create(info)));
            storage = new RedisStorage(mock(Vertx.class), new ModuleConfiguration(), redisProvider, exceptionFactory);
            stubExpiryPage();
            Async async = context.async();
            storage.list("/some/path", 1000, null, 0, event -> {
                context.assertTrue(event.error);
                context.assertTrue(event.errorMessage.contains("redis_version"));
                async.complete();
            });
            verify(redisAPI, never()).zmscore(anyList());
            verify(redisAPI, never()).eval(anyList());
            stubRedisVersion("7.0.0");
            assertExpiryError(context, "redis_version");
            verify(redisAPI, times(1)).info(eq(Collections.singletonList("server")));
        }
    }

    @Test
    public void testStorageListReportsInfoAndExpiryCommandFailures(TestContext context) {
        reset(redisAPI);
        when(redisAPI.info(eq(Collections.singletonList("server")))).thenReturn(Future.failedFuture("INFO denied"));
        storage = new RedisStorage(mock(Vertx.class), new ModuleConfiguration(), redisProvider, exceptionFactory);
        stubExpiryPage();
        assertExpiryError(context, "redisAPI.info([\"server\"]) failed");
        for (String version : Arrays.asList("4.0.14", "7.0.0")) {
            stubRedisVersion(version);
            storage = new RedisStorage(mock(Vertx.class), new ModuleConfiguration(), redisProvider, exceptionFactory);
            when(redisAPI.eval(anyList())).thenReturn(Future.failedFuture("lookup failed"));
            when(redisAPI.zmscore(anyList())).thenReturn(Future.failedFuture("lookup failed"));
            assertExpiryError(context, "lookup failed");
        }
    }

    private void assertExpiryError(TestContext context, String message) {
        Async async = context.async();
        storage.list("/some/path", 1000, null, 0, event -> {
            context.assertTrue(event.error);
            context.assertTrue(event.errorMessage.contains(message));
            async.complete();
        });
    }

    private void stubRedisVersion(String version) {
        when(redisAPI.info(eq(Collections.singletonList("server")))).thenReturn(Future.succeededFuture(
                SimpleStringType.create("# Server\r\nredis_version:" + version + "\r\n")));
    }

    private void stubScan(String cursor, String match, String count, Response response) {
        when(redisAPI.scan(eq(Arrays.asList(cursor, "MATCH", match, "COUNT", count))))
                .thenReturn(Future.succeededFuture(response));
    }

    private void stubMemoryInfo(Response response) {
        when(redisAPI.info(eq(Collections.singletonList("memory")))).thenReturn(Future.succeededFuture(response));
    }

    private void stubMemoryInfo(String... lines) {
        Buffer buffer = new BufferImpl();
        for (int i = 0; i < lines.length; i++) {
            if (i > 0) {
                buffer.appendString(System.lineSeparator());
            }
            buffer.appendString(lines[i]);
        }
        stubMemoryInfo(BulkType.create(buffer, false));
    }

    private void stubExpiryPage() {
        when(redisAPI.scan(anyList())).thenReturn(Future.succeededFuture(
                scanResponse("42", "rest-storage:resources:some:path:c",
                        "rest-storage:resources:some:path:b", "rest-storage:resources:some:path:a")));
        MultiType scores = MultiType.create(3, false);
        scores.add(BulkType.create(Buffer.buffer(String.valueOf(System.currentTimeMillis() + 60_000)), false));
        scores.add(BulkType.create(Buffer.buffer(String.valueOf(System.currentTimeMillis() - 60_000)), false));
        scores.add(null);
        when(redisAPI.eval(anyList())).thenReturn(Future.succeededFuture(scores));
        when(redisAPI.zmscore(anyList())).thenReturn(Future.succeededFuture(scores));
    }

    private void assertExpiryPage(TestContext context) {
        Async async = context.async();
        storage.list("/some/path", 1000, null, 0, event -> {
            context.assertFalse(event.error);
            context.assertEquals(Arrays.asList("/some/path/a", "/some/path/c"), event.paths);
            context.assertEquals(42L, event.nextCursor);
            async.complete();
        });
    }

    private void assertMemoryUsageAbsent(TestContext testContext) {
        Async async = testContext.async();
        storage.calculateCurrentMemoryUsage().onComplete(optionalAsyncResult -> {
            testContext.assertTrue(optionalAsyncResult.succeeded());
            testContext.assertFalse(optionalAsyncResult.result().isPresent());
            async.complete();
        });
    }

    private void assertMemoryUsage(TestContext testContext, float expected) {
        Async async = testContext.async();
        storage.calculateCurrentMemoryUsage().onComplete(optionalAsyncResult -> {
            testContext.assertTrue(optionalAsyncResult.succeeded());
            testContext.assertTrue(optionalAsyncResult.result().isPresent());
            testContext.assertEquals(expected, optionalAsyncResult.result().get());
            async.complete();
        });
    }

    @Test
    public void testCalculateCurrentMemoryUsageRedisClientFail(TestContext testContext) {
        when(redisAPI.info(eq(Collections.singletonList("memory"))))
                .thenReturn(Future.failedFuture(new RuntimeException("Booom")));
        assertMemoryUsageAbsent(testContext);
    }

    @Test
    public void testCalculateCurrentMemoryUsageMissingMemorySection(TestContext testContext) {
        MultiType response = MultiType.create(1, true);
        response.add(SimpleStringType.create("data"));

        MultiType data1 = MultiType.create(1, true);
        data1.add(SimpleStringType.create("some_property"));
        data1.add(SimpleStringType.create("some_value"));
        response.add(data1);
        stubMemoryInfo(response);

        assertMemoryUsageAbsent(testContext);
    }

    @Test
    public void testCalculateCurrentMemoryUsageMissingTotalSystemMemory(TestContext testContext) {
        MultiType response = MultiType.create(1, true);
        response.add(SimpleStringType.create("memory"));

        MultiType data1 = MultiType.create(1, true);
        data1.add(SimpleStringType.create("some_property"));
        data1.add(SimpleStringType.create("some_value"));
        response.add(data1);
        stubMemoryInfo(response);

        assertMemoryUsageAbsent(testContext);
    }

    @Test
    public void testCalculateCurrentMemoryUsageTotalSystemMemoryZero(TestContext testContext) {
        MultiType response = MultiType.create(1, true);
        response.add(SimpleStringType.create("memory"));

        MultiType data1 = MultiType.create(1, true);
        data1.add(SimpleStringType.create("total_system_memory"));
        data1.add(SimpleStringType.create("0"));
        response.add(data1);
        stubMemoryInfo(response);

        assertMemoryUsageAbsent(testContext);
    }

    @Test
    public void testCalculateCurrentMemoryUsageTotalSystemMemoryWrongType(TestContext testContext) {
        MultiType response = MultiType.create(1, true);
        response.add(SimpleStringType.create("memory"));

        MultiType data1 = MultiType.create(1, true);
        data1.add(SimpleStringType.create("total_system_memory"));
        data1.add(NumberType.create(12345));
        response.add(data1);
        stubMemoryInfo(response);

        assertMemoryUsageAbsent(testContext);
    }

    @Test
    public void testCalculateCurrentMemoryUsageMissingUsedMemory(TestContext testContext) {
        MultiType response = MultiType.create(1, true);
        response.add(SimpleStringType.create("memory"));

        MultiType data1 = MultiType.create(2, true);
        data1.add(SimpleStringType.create("total_system_memory"));
        data1.add(SimpleStringType.create("1000"));

        data1.add(SimpleStringType.create("total_system_memory"));
        data1.add(SimpleStringType.create("a_value"));
        response.add(data1);
        stubMemoryInfo(response);

        assertMemoryUsageAbsent(testContext);
    }

    @Test
    public void testCalculateCurrentMemoryUsageUsedMemoryWrongType(TestContext testContext) {
        MultiType response = MultiType.create(1, true);
        response.add(SimpleStringType.create("memory"));

        MultiType data1 = MultiType.create(2, true);
        data1.add(SimpleStringType.create("total_system_memory"));
        data1.add(SimpleStringType.create("12345"));
        data1.add(SimpleStringType.create("total_system_memory"));
        data1.add(NumberType.create(123));
        response.add(data1);
        stubMemoryInfo(response);

        assertMemoryUsageAbsent(testContext);
    }

    @Test
    public void testCalculateCurrentMemoryUsageMaxmemoryFallbackWhenTotalSystemMemoryMissing(TestContext testContext) {
        stubMemoryInfo("used_memory:75", "maxmemory:100");
        assertMemoryUsage(testContext, 75.0f);
    }

    @Test
    public void testCalculateCurrentMemoryUsageMaxmemoryFallbackWhenTotalSystemMemoryZero(TestContext testContext) {
        stubMemoryInfo("used_memory:50", "total_system_memory:0", "maxmemory:200");
        assertMemoryUsage(testContext, 25.0f);
    }

    @Test
    public void testCalculateCurrentMemoryUsageBothTotalSystemMemoryAndMaxmemoryMissing(TestContext testContext) {
        stubMemoryInfo("used_memory:75");
        assertMemoryUsageAbsent(testContext);
    }

    @Test
    public void testCalculateCurrentMemoryUsageBothTotalSystemMemoryAndMaxmemoryZero(TestContext testContext) {
        stubMemoryInfo("used_memory:75", "total_system_memory:0", "maxmemory:0");
        assertMemoryUsageAbsent(testContext);
    }

    @Test
    public void testCalculateCurrentMemoryUsageTotalSystemMemoryPreferredOverMaxmemory(TestContext testContext) {
        stubMemoryInfo("used_memory:50", "total_system_memory:100", "maxmemory:200");
        assertMemoryUsage(testContext, 50.0f);
    }

    @Test
    public void testCalculateCurrentMemoryUsageMaxmemoryEmptyValue(TestContext testContext) {
        stubMemoryInfo("used_memory:75", "maxmemory:");
        assertMemoryUsageAbsent(testContext);
    }

    @Test
    public void testCalculateCurrentMemoryUsageMaxmemoryNonNumeric(TestContext testContext) {
        stubMemoryInfo("used_memory:75", "maxmemory:abc");
        assertMemoryUsageAbsent(testContext);
    }

    @Test
    public void testCalculateCurrentMemoryUsage(TestContext testContext) {
        stubMemoryInfo("used_memory:75", "total_system_memory:100");
        assertMemoryUsage(testContext, 75.0f);

        stubMemoryInfo("used_memory:0", "total_system_memory:100");
        assertMemoryUsage(testContext, 0.0f);

        stubMemoryInfo("used_memory:100", "total_system_memory:100");
        assertMemoryUsage(testContext, 100.0f);

        stubMemoryInfo("used_memory:-20", "total_system_memory:100");
        assertMemoryUsage(testContext, 0.0f);
    }

    private static Response scanResponse(String cursor, String... keys) {
        MultiType keyResponse = MultiType.create(keys.length, false);
        for (String key : keys) {
            keyResponse.add(SimpleStringType.create(key));
        }
        MultiType response = MultiType.create(2, false);
        response.add(SimpleStringType.create(cursor));
        response.add(keyResponse);
        return response;
    }

    /**
     * Stubs {@code redisAPI.eval(...)} (the batched {@code ZSCORE} fallback, see
     * {@code RedisStorage#ZMSCORE_FALLBACK_SCRIPT}) to report every requested key as not expired
     * (null score), matching the default fixture behaviour previously provided by per-key
     * {@code zscore} stubs.
     */
    private void stubZmscoreAllActive() {
        when(redisAPI.eval(anyList())).thenAnswer(invocation -> {
            List<String> args = (List<String>) invocation.getArguments()[0];
            int keyCount = args.size() - 3;
            MultiType scores = MultiType.create(keyCount, false);
            for (int i = 0; i < keyCount; i++) {
                scores.add(null);
            }
            return Future.succeededFuture(scores);
        });
    }
}
