package org.swisspush.reststorage.migration.tasks;

import io.restassured.specification.RequestSpecification;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.Vertx;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.redis.client.RedisClientType;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.swisspush.reststorage.RestStorageMod;
import org.swisspush.reststorage.redis.cluster.RedisClusterTestBase;
import org.swisspush.reststorage.redis.cluster.RedisClusterTopology;
import org.swisspush.reststorage.util.ModuleConfiguration;
import org.testcontainers.containers.GenericContainer;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisCluster;

import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static io.restassured.RestAssured.given;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.*;
import static org.swisspush.reststorage.migration.tasks.ClusterPartitionMigrationTaskTest.DONE_KEY;
import static org.swisspush.reststorage.migration.tasks.ClusterPartitionMigrationTaskTest.snapshot;

/** Exercises the production startup migration from standalone Redis to three Redis Cluster primaries. */
public class ClusterDataMigrationTest extends RedisClusterTestBase {

    private static final GenericContainer<?> STANDALONE = new GenericContainer<>(REDIS_IMAGE).withExposedPorts(6379);

    private Vertx vertx;
    private int httpPort;
    private Jedis source;
    private JedisCluster target;

    @BeforeClass
    public static void startSource() {
        STANDALONE.start();
    }

    @AfterClass
    public static void stopSource() {
        STANDALONE.stop();
    }

    @Before
    public void setUp() throws Exception {
        source = new Jedis(STANDALONE.getHost(), STANDALONE.getMappedPort(6379));
        source.flushAll();
        target = new JedisCluster(new HostAndPort("127.0.0.1", ports[0]));
        startStandalone();
    }

    @After
    public void tearDown() throws Exception {
        try {
            stopApplication();
        } finally {
            if (source != null) {
                source.close();
            }
            if (target != null) {
                target.close();
            }
        }
    }

    private void stopApplication() throws Exception {
        if (vertx != null) {
            vertx.close().toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS);
        }
    }

    private void startStandalone() throws Exception {
        start(standaloneConfig());
    }

    private ModuleConfiguration standaloneConfig() {
        return new ModuleConfiguration().storageType(ModuleConfiguration.StorageType.redis)
                .redisHost(STANDALONE.getHost()).redisPort(STANDALONE.getMappedPort(6379));
    }

    private ModuleConfiguration clusterConfig() {
        return new ModuleConfiguration().storageType(ModuleConfiguration.StorageType.rediscluster)
                .clusterMigrationSourceStopped(true)
                .redisClientType(RedisClientType.CLUSTER).redisHost("127.0.0.1").redisPort(ports[0])
                .clusterMigrationSource(Map.of("redisHost", STANDALONE.getHost(), "redisPort", STANDALONE.getMappedPort(6379),
                        "resourcesPrefix", "rest-storage:resources"));
    }

    private void startClusterStorage() throws Exception {
        start(clusterConfig());
    }

    private void start(ModuleConfiguration config) throws Exception {
        stopApplication();
        vertx = Vertx.vertx();
        try (ServerSocket socket = new ServerSocket(0)) {
            httpPort = socket.getLocalPort();
        }
        DeploymentOptions options = new DeploymentOptions().setConfig(config.port(httpPort).asJsonObject());
        vertx.deployVerticle(new RestStorageMod(), options).toCompletionStage().toCompletableFuture()
                .get(60, TimeUnit.SECONDS);
    }

    private RequestSpecification api() {
        return given().baseUri("http://127.0.0.1").port(httpPort);
    }

    private static Map<String, byte[]> generateDocuments() {
        Map<String, byte[]> documents = new LinkedHashMap<>();
        Random random = new Random(23368);
        for (String partition : PARTITIONS) {
            String root = "/" + partition + "/items/";
            JsonArray values = new JsonArray().add(partition).add(random.nextInt()).add(true).addNull();
            JsonObject profile = new JsonObject().put("name", partition).put("values", values);
            documents.put(root + "profile.json", profile.encode().getBytes(UTF_8));
            documents.put(root + "values.json", values.encode().getBytes(UTF_8));
            documents.put(root + "message.txt", ("Grüezi, 世界!\n" + partition).getBytes(UTF_8));
            documents.put(root + "packed.json", profile.put("data", partition.repeat(500)).encode().getBytes(UTF_8));
            byte[] bytes = new byte[1024 + random.nextInt(1024)];
            random.nextBytes(bytes);
            bytes[0] = 0;
            bytes[1] = (byte) 0xff;
            documents.put(root + "payload.bin", bytes);
        }
        return documents;
    }

    private void writeDocuments(Map<String, byte[]> documents) {
        documents.forEach((path, data) -> api().header("if-none-match", "v1" + path)
                .header("x-stored-compressed", path.endsWith("packed.json"))
                .body(data).put(path).then().statusCode(200));
    }

    private void assertDocuments(Map<String, byte[]> documents) {
        documents.forEach((path, expected) -> {
            byte[] actual = api().get(path).then().statusCode(200).header("ETag", "v1" + path)
                    .extract().asByteArray();
            assertArrayEquals(path, expected, actual);
        });
    }

    @Test
    public void previewLeavesEveryPrimaryEmptyAndAllowsTheRealMigration() throws Exception {
        Map<String, byte[]> documents = generateDocuments();
        writeDocuments(documents);
        start(clusterConfig().clusterMigrationDryRun(true));
        for (int port : ports) {
            try (Jedis primary = new Jedis("127.0.0.1", port)) {
                assertEquals("Unexpected dry-run keys on " + port, 0L, primary.dbSize().longValue());
            }
        }
        startClusterStorage();
        assertDocuments(documents);
    }

    // Preserve every slash on the wire, including on requests that would otherwise resolve to root.
    private HttpResponse<String> rawRequest(String method, String path, String body) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + httpPort + path))
                .version(HttpClient.Version.HTTP_1_1).method(method, HttpRequest.BodyPublishers.ofString(body)).build();
        return HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
    }

    @Test
    public void clusterRejectsRepeatedLeadingSlashesBeforeRoutingOrCleaningThePath() throws Exception {
        start(clusterConfig().clusterMigrationSource(null));
        api().body("original").put("/team/item").then().statusCode(200);
        assertEquals(400, rawRequest("PUT", "///team/item", "replacement").statusCode());
        assertEquals(400, rawRequest("GET", "//team/item", "").statusCode());
        assertEquals(400, rawRequest("POST", "///team?storageExpand=true", "[]").statusCode());
        assertEquals(400, rawRequest("DELETE", "///?recursive=true", "").statusCode());
        assertEquals("original", api().get("/team/item").then().statusCode(200).extract().asString());
        assertFalse(target.exists("rest-storage:cluster:resources::{team}:item"));
    }

    @Test
    public void clusterUrlPrefixMustEndAtAPathBoundary() throws Exception {
        start(clusterConfig().clusterMigrationSource(null).prefix("/api"));
        api().body("visible").put("/api/team/item").then().statusCode(200);
        api().body("hidden").put("/apiother/item").then().statusCode(400);
        assertFalse(target.exists("rest-storage:cluster:resources{other}:item"));
        assertEquals(Set.of("team"), target.smembers("rest-storage:cluster:locks-partitions"));
        assertTrue(api().get("/api/").then().statusCode(200).extract().asString().contains("team"));
        api().queryParam("recursive", true).delete("/api/").then().statusCode(200);
        api().get("/api/team/item").then().statusCode(404);
    }

    @Test
    public void trailingSourceUrlSlashCannotTurnARealDocumentIntoAnEmptyMigration() throws Exception {
        start(standaloneConfig().prefix("/api/"));
        api().body("original").put("/api/team/item").then().statusCode(200);
        assertTrue(source.exists("rest-storage:resourcesteam:item"));
        Map<String, String> before = snapshot(source);
        ModuleConfiguration config = clusterConfig().prefix("/api");
        Map<String, Object> settings = new LinkedHashMap<>(config.getClusterMigrationSource());
        settings.put("prefix", "/api/");
        config.clusterMigrationSource(settings);
        for (boolean preview : List.of(true, false)) {
            ExecutionException failure = assertThrows(ExecutionException.class, () ->
                    start(config.clusterMigrationDryRun(preview)));
            assertTrue(failure.toString(), failure.getCause().getMessage().contains("URL prefix"));
            assertEquals(before, snapshot(source));
            assertTargetEmpty();
        }
    }

    @Test
    public void inPlaceCopyCannotOverwriteALegacyRelativePathEvenAfterChangingTheUrlPrefix() throws Exception {
        ModuleConfiguration original = standaloneConfig().prefix("/api/").resourcesPrefix("tenant");
        start(original);
        // The original HTTP handler accepts both paths. The second key is also the proposed
        // destination of the first. Use Vert.x to send literal braces without URL encoding.
        String plain = "/api//team/item";
        String braced = "/api/Cluster/{team}/item";
        assertEquals(200, rawRequest("PUT", plain, "first").statusCode());
        assertEquals(200, vertx.createHttpClient().request(HttpMethod.PUT, httpPort, "127.0.0.1", braced)
                .compose(request -> request.send("second")).toCompletionStage().toCompletableFuture()
                .get(10, TimeUnit.SECONDS).statusCode());
        assertEquals("first", source.hget("tenant:team:item", "resource"));
        assertEquals("second", source.hget("tenantCluster:{team}:item", "resource"));
        ModuleConfiguration copy = standaloneConfig().storageType(ModuleConfiguration.StorageType.rediscluster)
                .clusterMigrationSourceStopped(true).resourcesPrefix("tenantCluster")
                .clusterMigrationSource(Map.of("resourcesPrefix", "tenant"));
        for (String url : List.of("/api/", "/api")) {
            for (boolean preview : List.of(true, false)) {
                // A real copy would fail at SADD after overwriting the second document.
                if (!preview) {
                    source.set("rest-storage:cluster:locks-partitions", "wrong type");
                }
                Map<String, String> before = snapshot(source);
                ExecutionException failure = assertThrows(ExecutionException.class, () ->
                        start(copy.prefix(url).clusterMigrationDryRun(preview)));
                assertTrue(failure.toString(), failure.getCause().getMessage().contains("prefix"));
                assertEquals(before, snapshot(source));
                if (!preview) {
                    source.del("rest-storage:cluster:locks-partitions");
                }
            }
        }
        start(original);
        assertEquals("first", rawRequest("GET", plain, "").body());
        assertEquals("second", vertx.createHttpClient().request(HttpMethod.GET, httpPort, "127.0.0.1", braced)
                .compose(request -> request.send()).compose(response -> response.body())
                .toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS).toString());
    }

    @Test
    public void sharedTextInKeyPrefixesIsSafeOnSeparateServers() throws Exception {
        start(standaloneConfig().prefix("/api").resourcesPrefix("tenant"));
        api().body("original").put("/api/team/item").then().statusCode(200);
        Map<String, String> before = snapshot(source);
        ModuleConfiguration config = clusterConfig().prefix("/api").resourcesPrefix("tenantCluster");
        Map<String, Object> settings = new LinkedHashMap<>(config.getClusterMigrationSource());
        settings.put("resourcesPrefix", "tenant");
        config.clusterMigrationSource(settings);
        start(config.clusterMigrationDryRun(true));
        assertTargetEmpty();
        start(config.clusterMigrationDryRun(false));
        assertEquals("original", api().get("/api/team/item").then().statusCode(200).extract().asString());
        assertEquals(before, snapshot(source));
    }

    private void assertTargetEmpty() {
        for (int port : ports) {
            try (Jedis primary = new Jedis("127.0.0.1", port)) {
                assertEquals("No target keys expected on " + port, 0L, primary.dbSize().longValue());
            }
        }
    }

    @Test
    public void migrationRejectsAmbiguousKeysAndNormalModeCanStillReadBothDocuments() throws Exception {
        api().body("canonical").put("/team/item").then().statusCode(200);
        assertEquals(200, rawRequest("PUT", "///team/item", "distinct").statusCode());
        assertTrue(source.exists("rest-storage:resources::team:item"));
        assertAmbiguousMigrationBlocked();
        startStandalone();
        assertEquals("canonical", api().get("/team/item").then().statusCode(200).extract().asString());
        assertEquals("distinct", rawRequest("GET", "///team/item", "").body());
    }

    @Test
    public void migrationRejectsAnAmbiguousExpiryEvenWhenItsDocumentIsGone() throws Exception {
        source.zadd("rest-storage:expirable", 1, "rest-storage:resources::team:item");
        assertAmbiguousMigrationBlocked();
    }

    private void assertAmbiguousMigrationBlocked() throws Exception {
        Map<String, String> before = snapshot(source);
        for (boolean preview : List.of(true, false)) {
            ExecutionException failure = assertThrows(ExecutionException.class, () ->
                    start(clusterConfig().clusterMigrationDryRun(preview)));
            assertTrue(failure.toString(), failure.getCause().getMessage().contains("Repeated leading separators"));
            assertEquals(before, snapshot(source));
            assertTargetEmpty();
        }
    }

    @Test
    public void closingBraceInTargetLockPrefixFailsBeforePreviewOrCopyWritesAnything() throws Exception {
        source.hset("rest-storage:resources:team:item", "resource", "original");
        for (boolean preview : List.of(true, false)) {
            ExecutionException failure = assertThrows(ExecutionException.class, () ->
                    start(clusterConfig().lockPrefix("tenant}x:locks").clusterMigrationDryRun(preview)));
            assertTrue(failure.toString(), failure.getCause().getMessage().contains("lockPrefix cannot contain '}'"));
            assertTargetEmpty();
            assertEquals("original", source.hget("rest-storage:resources:team:item", "resource"));
        }
    }

    @Test
    public void directConnectionToAShardedSourceFailsBeforeLockingOrCopying() throws Exception {
        // Reverse the fixtures. The source's root keys all route to the first primary, so those
        // lookups alone cannot reveal that SCAN on that primary would miss the second document.
        JedisCluster sharded = target;
        String resources = "dept:doc2";
        String collections = "{dept:doc2}:collections";
        String expirable = "{dept:doc2}:expirable";
        sharded.hset(resources + ":item1", "resource", "first");   // slot 2252
        sharded.hset(resources + ":item0", "resource", "second");  // slot 6381
        sharded.zadd(collections, Map.of("item1", 1d, "item0", 1d));
        try (Jedis first = new Jedis("127.0.0.1", ports[0])) {
            assertEquals("first", first.hget(resources + ":item1", "resource"));
            assertEquals(2L, first.zcard(collections).longValue());
            assertEquals(Set.of(resources + ":item1"), first.keys(resources + ":*"));
        }
        ModuleConfiguration destination = new ModuleConfiguration()
                .storageType(ModuleConfiguration.StorageType.rediscluster)
                .clusterMigrationSourceStopped(true)
                .redisHost(STANDALONE.getHost()).redisPort(STANDALONE.getMappedPort(6379))
                .clusterMigrationMemoryBudgetBytes(512L * 1024 * 1024)
                .clusterMigrationSource(Map.of("redisHost", "127.0.0.1", "redisPort", ports[0],
                        "redisClientType", "STANDALONE", "resourcesPrefix", resources,
                        "collectionsPrefix", collections, "expirablePrefix", expirable));
        for (boolean preview : List.of(true, false)) {
            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> start(destination.clusterMigrationDryRun(preview)));
            assertTrue(failure.toString(), failure.getCause().getMessage().contains("owning all 16384 slots"));
            assertEquals(0L, source.dbSize().longValue());
            assertEquals("first", sharded.hget(resources + ":item1", "resource"));
            assertEquals("second", sharded.hget(resources + ":item0", "resource"));
        }
    }

    @Test
    public void configuredCopyChecksOlderCompletionsOnANonSeedPrimaryBeforeWriting() throws Exception {
        ModuleConfiguration previous = clusterConfig().resourcesPrefix("legacy:resources");
        String marker = DONE_KEY.replace("rest-storage:cluster:resources", previous.getResourcesPrefix());
        String completion = ClusterPartitionMigrationTask.KeyPrefixes.of(previous).completion();
        target.set(marker, completion);
        try (Jedis second = new Jedis("127.0.0.1", ports[1])) {
            assertEquals(completion, second.get(marker)); // slot 9339
        }
        String lock = "rest-storage:cluster:locks:{team}:item";
        target.hset(lock, Map.of("owner", "alice", "mode", "reject"));
        target.pexpire(lock, 600_000);
        api().header("x-lock", "bob").header("x-lock-mode", "reject").header("x-lock-expire-after", 600)
                .body("second document").put("/team/item").then().statusCode(200);
        Map<String, String> before = snapshot(source);
        for (boolean preview : List.of(true, false)) {
            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> start(clusterConfig().clusterMigrationDryRun(preview)));
            assertTrue(failure.toString(), failure.getCause().getMessage().contains("registered Redis layout"));
            assertEquals(before, snapshot(source));
            assertEquals(completion, target.get(marker));
            assertEquals("alice", target.hget(lock, "owner"));
            assertTrue(target.pttl(lock) > 0);
            assertFalse(target.exists(ClusterPartitionMigrationTask.lockKey(clusterConfig())));
            assertFalse(target.exists(ClusterLayoutRegistry.KEY));
            assertFalse(target.exists("rest-storage:cluster:resources:{team}:item"));
            assertFalse(target.exists(DONE_KEY));
        }
    }

    @Test
    public void sourceLessStartupFindsALoneLockOnANonSeedPrimary() throws Exception {
        String lock = "rest-storage:locks:gamma:item"; // Redis slot 14368
        target.hset(lock, Map.of("owner", "alice", "mode", "reject"));
        target.pexpire(lock, 600_000);
        try (Jedis last = new Jedis("127.0.0.1", ports[2])) {
            assertEquals("alice", last.hget(lock, "owner"));
        }
        ExecutionException failure = assertThrows(ExecutionException.class,
                () -> start(clusterConfig().clusterMigrationSource(null)));
        assertTrue(failure.toString(), failure.getCause().getMessage().contains("unmigrated data"));
        assertTrue(target.pttl(lock) > 0);
        assertFalse(target.exists(DONE_KEY));
    }

    @Test
    public void existingCustomClusterRestartsWithoutAMigrationRecord() throws Exception {
        ModuleConfiguration config = clusterConfig().clusterMigrationSource(null)
                .resourcesPrefix("tenant[1]*?:documents").collectionsPrefix("tenant:collections")
                .lockPrefix("tenant:locks").expirablePrefix("tenant:expiry");
        start(config);
        api().header("x-expire-after", 3600).header("x-lock", "alice").header("x-lock-mode", "reject")
                .body("original").put("/gamma/item").then().statusCode(200);
        start(config);
        assertEquals("original", api().get("/gamma/item").then().statusCode(200).extract().asString());
        api().body("another writer").put("/gamma/item").then().statusCode(409);
        assertFalse(target.exists(ClusterPartitionMigrationTask.lockKey(config)));
    }

    @Test
    public void customClusterRestartsAfterTheLastDeleteLeavesAnActiveLock() throws Exception {
        ModuleConfiguration config = clusterConfig().clusterMigrationSource(null).lockPrefix("custom:lock");
        start(config);
        api().body("first").put("/team").then().statusCode(200);
        api().header("x-lock", "alice").header("x-lock-mode", "reject").header("x-lock-expire-after", 600)
                .delete("/team").then().statusCode(200);
        assertTrue(target.pttl("custom:lock:{team}") > 0);
        start(config);
        assertTrue(target.sismember("custom:lock-partitions", "team"));
        api().body("another writer").put("/team").then().statusCode(409);
        assertEquals("alice", target.hget("custom:lock:{team}", "owner"));
    }

    @Test
    public void emptyPartitionsStayRegisteredButInvisibleUntilTheNextWrite() throws Exception {
        ModuleConfiguration config = clusterConfig().clusterMigrationSource(null);
        start(config);
        String registry = "rest-storage:cluster:locks-partitions";
        for (String path : List.of("/team", "/")) {
            api().body("first").put("/team/item").then().statusCode(200);
            api().queryParam("recursive", true).delete(path).then().statusCode(200);
            start(config);
            assertTrue(target.sismember(registry, "team"));
            api().get("/").then().statusCode(404);
            api().queryParam("recursive", true).delete("/").then().statusCode(404);
            api().body("second").put("/team/new").then().statusCode(200);
            assertTrue(api().get("/").then().statusCode(200).extract().asString().contains("team"));
            assertEquals("second", api().get("/team/new").then().statusCode(200).extract().asString());
        }
    }

    @Test
    public void customClusterRestartsWithAChildLockAfterRecursiveParentDelete() throws Exception {
        ModuleConfiguration config = clusterConfig().clusterMigrationSource(null).lockPrefix("custom:locks");
        start(config);
        api().body("first").put("/team/a").then().statusCode(200);
        api().body("second").put("/team/b").then().statusCode(200);
        api().header("x-lock", "alice").header("x-lock-mode", "reject").header("x-lock-expire-after", 600)
                .delete("/team/a").then().statusCode(200);
        api().queryParam("recursive", true).delete("/team").then().statusCode(200);
        assertTrue(target.sismember("custom:locks-partitions", "team"));
        // Simulate a registry entry removed by an older deployment while the child lock was active.
        target.srem("custom:locks-partitions", "team");
        String lock = "custom:locks:{team}:a";
        long before = target.pttl(lock);
        assertTrue(before > 0);
        start(config);
        api().body("another writer").put("/team/a").then().statusCode(409);
        assertEquals("alice", target.hget(lock, "owner"));
        long remaining = target.pttl(lock);
        assertTrue(remaining > 0 && remaining <= before);
        assertFalse(target.exists(DONE_KEY));
    }

    @Test
    public void recursiveDeleteKeepsExpiredChildrenDiscoverableAcrossRestartAndCleanup() throws Exception {
        ModuleConfiguration config = clusterConfig().clusterMigrationSource(null)
                .resourcesPrefix("custom:docs").expirablePrefix("custom:expiry").lockPrefix("custom:locks");
        start(config);
        api().header("x-expire-after", 3600).header("x-lock", "alice").header("x-lock-mode", "reject")
                .header("x-lock-expire-after", 600).body("first").put("/team/a").then().statusCode(200);
        api().body("second").put("/team/b").then().statusCode(200);
        // Move both indexes to the past while keeping the child's independent lock live.
        String expired = "custom:docs:{team}:a";
        String index = "custom:expiry:{team}";
        target.zadd(index, 1, expired);
        target.zadd(config.getCollectionsPrefix() + ":{team}", 1, "a");
        api().get("/team/a").then().statusCode(404);
        api().queryParam("recursive", true).delete("/team").then().statusCode(200);
        assertTrue(target.exists(expired));
        assertFalse(target.exists(config.getCollectionsPrefix() + ":{team}"));
        start(config);
        assertTrue(target.sismember("custom:locks-partitions", "team"));
        api().queryParam("cleanupResourcesAmount", 1).post("/_cleanup").then().statusCode(200);
        assertFalse(target.exists(expired));
        assertFalse(target.exists(index));
        assertEquals("alice", target.hget("custom:locks:{team}:a", "owner"));
        api().body("another writer").put("/team/a").then().statusCode(409);
    }

    @Test
    public void missingTagExceptionRequiresAnEstablishedLayoutAndAValidExpiringChildLock() throws Exception {
        ModuleConfiguration config = clusterConfig().clusterMigrationSource(null).lockPrefix("custom:locks");
        String lock = "custom:locks:{team}:a";
        target.hset(lock, Map.of("owner", "alice", "mode", "reject"));
        target.pexpire(lock, 600_000);
        assertThrows(ExecutionException.class, () -> start(config));
        assertFalse(target.exists(ClusterLayoutRegistry.KEY));

        target.del(lock);
        start(config);
        stopApplication();
        target.hset(lock, Map.of("owner", "alice", "mode", "reject"));
        assertThrows(ExecutionException.class, () -> start(config)); // no TTL
        target.hset(lock, "mode", "unknown");
        target.pexpire(lock, 600_000);
        assertThrows(ExecutionException.class, () -> start(config));
        target.hset(lock, "mode", "silent");
        start(config);
        assertEquals("alice", target.hget(lock, "owner"));
        assertTrue(target.pttl(lock) > 0);
    }

    @Test
    public void clusterCreatedWithoutMigrationRejectsPrefixChangesAndLateCopies() throws Exception {
        start(clusterConfig().clusterMigrationSource(null));
        api().header("x-lock", "alice").header("x-lock-mode", "reject")
                .body("original").put("/team/item").then().statusCode(200);
        assertFalse(target.exists(DONE_KEY));
        for (ModuleConfiguration changed : List.of(
                clusterConfig().clusterMigrationSource(null).lockPrefix("tenant:locks"),
                clusterConfig().clusterMigrationSource(null).resourcesPrefix("tenant:resources"),
                clusterConfig().clusterMigrationSource(null).expirablePrefix("tenant:expiry"))) {
            ExecutionException failure = assertThrows(ExecutionException.class, () -> start(changed));
            assertTrue(failure.toString(), failure.getCause().getMessage().contains("Target prefixes"));
        }
        source.hset("rest-storage:resources:team:item", "resource", "late copy");
        assertThrows(ExecutionException.class, this::startClusterStorage);
        assertFalse(target.exists(ClusterPartitionMigrationTask.lockKey(clusterConfig())));
        assertFalse(target.exists(DONE_KEY));
        start(clusterConfig().clusterMigrationSource(null));
        api().get("/").then().statusCode(200);
        api().body("another writer").put("/team/item").then().statusCode(409);
        assertEquals("original", api().get("/team/item").then().statusCode(200).extract().asString());
    }

    @Test
    public void cleanupRejectsForeignResourcePrefixesAndWrongPartitionTags() throws Exception {
        start(clusterConfig().clusterMigrationSource(null).resourcesPrefix("new:docs"));
        api().body("permanent").put("/alpha/live").then().statusCode(200);
        String index = "rest-storage:cluster:expirable:{alpha}";
        for (String foreign : List.of("old:docs:{alpha}:live", "new:docs:{beta}:live", "new:docs:{alpha}other")) {
            target.zadd(index, 1, foreign);
            api().queryParam("cleanupResourcesAmount", 1).post("/_cleanup").then().statusCode(500);
            assertEquals("permanent", api().get("/alpha/live").then().statusCode(200).extract().asString());
            assertEquals(1d, target.zscore(index, foreign), 0d);
            target.zrem(index, foreign);
        }
    }

    @Test
    public void unsafeNonSeedPrimaryBlocksMigrationBeforeAnyWrites() throws Exception {
        source.hset("rest-storage:resources:alpha:item", "resource", "unchanged");
        try (Jedis last = new Jedis("127.0.0.1", ports[2])) {
            last.configSet("maxmemory-policy", "allkeys-lru");
            try {
                ExecutionException failure = assertThrows(ExecutionException.class, this::startClusterStorage);
                assertTrue(failure.toString(), failure.getCause().getMessage().contains("noeviction"));
                for (int port : ports) {
                    try (Jedis primary = new Jedis("127.0.0.1", port)) {
                        assertEquals(0L, primary.dbSize().longValue());
                    }
                }
                assertEquals("unchanged", source.hget("rest-storage:resources:alpha:item", "resource"));
            } finally {
                last.configSet("maxmemory-policy", "noeviction");
            }
        }
    }

    @Test
    public void putChecksOnlyTheDestinationPrimaryAndRefreshesItsUsage() throws Exception {
        start(clusterConfig().clusterMigrationSource(null)
                .rejectStorageWriteOnLowMemory(true).freeMemoryCheckIntervalMs(200));
        // redis-cli assigns slot 865 (alpha) to the first primary and 15419 (beta) to the last.
        try (Jedis last = new Jedis("127.0.0.1", ports[2])) {
            long used = Long.parseLong(last.info("memory").lines().filter(line -> line.startsWith("used_memory:"))
                    .findFirst().orElseThrow().split(":")[1]);
            last.configSet("maxmemory", Long.toString(used * 3));
            try {
                await().atMost(10, TimeUnit.SECONDS).until(() -> api().header("x-importance-level", 15)
                        .body("probe").put("/beta/check").statusCode() == 507);
                api().header("x-importance-level", 15).body("allowed").put("/alpha/item").then().statusCode(200);
                api().header("x-importance-level", 15).body("blocked").put("/beta/item").then().statusCode(507);
                assertFalse(target.exists("rest-storage:cluster:resources:{beta}:item"));
                api().body("important").put("/beta/item").then().statusCode(200);
            } finally {
                last.configSet("maxmemory", "512mb");
            }
            await().atMost(10, TimeUnit.SECONDS).until(() -> api().header("x-importance-level", 15)
                    .body("allowed").put("/beta/check").statusCode() == 200);
        }
    }

    @Test
    public void projectedBytesFollowTheRedisSlotOfEachPartition() throws Exception {
        try (Jedis seed = new Jedis("127.0.0.1", ports[0])) {
            for (String tag : List.of("team", "a:b", "東京", "a0", "{}", "x}")) {
                String key = "rest-storage:cluster:resources:{" + tag + "}:item";
                assertEquals(seed.clusterKeySlot(key).intValue(), RedisClusterTopology.slot(key));
            }
        }
    }

    @Test
    public void generatedDocumentsSurviveMigrationRestartAndFallback() throws Exception {
        Map<String, byte[]> documents = generateDocuments();
        writeDocuments(documents);

        startClusterStorage();
        assertDocuments(documents);
        assertEquals(Set.copyOf(PARTITIONS), target.smembers("rest-storage:cluster:locks-partitions"));
        int total = 0;
        for (int port : ports) {
            try (Jedis primary = new Jedis("127.0.0.1", port)) {
                Set<String> resources = primary.keys("rest-storage:cluster:resources:*");
                assertFalse("No resources on primary " + port, resources.isEmpty());
                total += resources.size();
            }
        }
        assertEquals(documents.size(), total);
        for (String partition : PARTITIONS) {
            assertEquals("1", target.hget("rest-storage:cluster:resources:{" + partition + "}:items:packed.json", "compressed"));
            assertEquals(source.zrangeWithScores("rest-storage:collections:" + partition + ":items", 0, -1),
                    target.zrangeWithScores("rest-storage:cluster:collections:{" + partition + "}:items", 0, -1));
        }

        // A second startup must respect cluster-side changes. Rolling back must still expose the originals.
        String updated = "/alpha/items/message.txt";
        String deleted = "/beta/items/payload.bin";
        api().body("new cluster value").put(updated).then().statusCode(200);
        api().delete(deleted).then().statusCode(200);
        startClusterStorage();
        assertEquals("new cluster value", api().get(updated).then().statusCode(200).extract().asString());
        api().get(deleted).then().statusCode(404);
        startStandalone();
        assertDocuments(documents);
    }

    @Test
    public void paginatedListingsFindEveryMigratedDocumentAcrossPrimaries() throws Exception {
        Map<String, byte[]> documents = generateDocuments();
        writeDocuments(documents);
        // The prefix is a literal part of the stored keys, even when it contains Redis glob characters.
        start(clusterConfig().resourcesPrefix("tenant[1]*?:resources"));
        assertDocuments(documents);

        Set<String> listed = new HashSet<>();
        for (String partition : PARTITIONS) {
            long cursor = 0;
            int pages = 0;
            do {
                String result = api().queryParam("storageExpand", true).queryParam("listOnly", true)
                        .queryParam("limit", 5).queryParam("cursor", cursor).post("/" + partition + "/items")
                        .then().statusCode(200).extract().asString();
                JsonObject page = new JsonObject(result);
                page.getJsonArray("paths").forEach(path -> listed.add((String) path));
                cursor = page.getLong("nextCursor");
                assertTrue("Cursor did not finish for " + partition, ++pages < 100);
            } while (cursor != 0);
        }
        assertEquals(documents.keySet(), listed);
    }

    @Test
    public void failedRegistryWriteLeavesStandaloneDataAndLocksUsable() throws Exception {
        Map<String, byte[]> documents = generateDocuments();
        writeDocuments(documents);
        api().header("x-expire-after", 3600).header("x-lock", "owner").header("x-lock-mode", "reject")
                .header("x-lock-expire-after", 600).body("protected").put("/alpha/locked").then().statusCode(200);
        source.rpush("delta:resources:beta:history", "first", "next");
        source.sadd("delta:resources:beta:labels", "a", "b");
        source.set("delta:etags:beta:version", "v2");
        source.set("unrelated", "keep");
        Map<String, String> before = snapshot(source);
        String lock = "rest-storage:locks:alpha:locked";
        long ttl = source.pttl(lock);
        long started = System.nanoTime();

        // SADD runs after all partitions, including their expiry indexes, have been copied.
        String registry = "rest-storage:cluster:locks-partitions";
        target.set(registry, "wrong type");
        assertThrows(ExecutionException.class, this::startClusterStorage);
        assertEquals("wrong type", target.get(registry));
        for (String partition : PARTITIONS) {
            assertTrue(target.exists("rest-storage:cluster:resources:{" + partition + "}:items:payload.bin"));
        }
        assertEquals(1L, target.zcard("rest-storage:cluster:expirable:{alpha}").longValue());
        String migrationLock = ClusterPartitionMigrationTask.lockKey(clusterConfig());
        assertTrue(target.get(migrationLock).endsWith(":FAILED"));
        assertEquals(-1L, target.pttl(migrationLock).longValue());
        assertFalse(target.exists(DONE_KEY));
        assertEquals(before, snapshot(source));
        long remaining = source.pttl(lock);
        assertTrue(remaining > 0 && remaining <= ttl);
        assertTrue(remaining >= ttl - TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started) - 100);

        // No marker removal or target cleanup is needed for the original service.
        startStandalone();
        assertDocuments(documents);
        api().body("other writer").put("/alpha/locked").then().statusCode(409);
        assertEquals("protected", api().get("/alpha/locked").then().statusCode(200).extract().asString());
        api().body("resumed").put("/beta/new").then().statusCode(200);
        assertEquals("resumed", api().get("/beta/new").then().statusCode(200).extract().asString());
        assertFalse(target.exists("rest-storage:cluster:resources:{beta}:new"));
        assertTrue(target.get(migrationLock).endsWith(":FAILED"));
    }

    @Test
    public void staleExpiryAtACollectionCannotDeleteMigratedChildren() throws Exception {
        for (String folder : List.of("fromSource", "onTarget")) {
            for (String child : List.of("a", "b")) {
                api().body(child).put("/alpha/" + folder + "/" + child).then().statusCode(200);
            }
        }
        String index = "rest-storage:cluster:expirable:{alpha}";
        source.zadd("rest-storage:expirable", 1, "rest-storage:resources:alpha:fromSource");
        target.zadd(index, 2, "rest-storage:cluster:resources:{alpha}:onTarget");
        Map<String, String> before = snapshot(source);

        startClusterStorage();
        assertTrue(target.exists(DONE_KEY));
        for (int left = 1; left >= 0; left--) {
            String response = api().queryParam("cleanupResourcesAmount", 1).post("/_cleanup")
                    .then().statusCode(200).extract().asString();
            assertEquals(1, new JsonObject(response).getInteger("cleanedResources").intValue());
            assertEquals(left, target.zcard(index).longValue());
        }
        for (String folder : List.of("fromSource", "onTarget")) {
            api().get("/alpha/" + folder).then().statusCode(200);
            for (String child : List.of("a", "b")) {
                assertEquals(child, api().get("/alpha/" + folder + "/" + child).then().statusCode(200)
                        .extract().asString());
            }
        }
        assertEquals(before, snapshot(source));
    }

    @Test
    public void oldTargetExpiryCannotHideOrDeleteAPermanentDocumentAfterMigration() throws Exception {
        api().body("permanent").put("/alpha/item").then().statusCode(200);
        api().header("x-expire-after", 3600).body("temporary").put("/alpha/temporary").then().statusCode(200);
        Map<String, String> before = snapshot(source);
        String index = "rest-storage:cluster:expirable:{alpha}";
        String prefix = "rest-storage:cluster:resources:{alpha}:";
        target.hset(prefix + "item", "resource", "old");
        target.zadd(index, 1, prefix + "item");
        target.zadd(index, 2, prefix + "temporary");
        target.zadd(index, 4102444800000d, prefix + "unrelated");

        startClusterStorage();
        assertTrue(target.exists(DONE_KEY));
        assertNull(target.zscore(index, prefix + "item"));
        assertEquals(source.zscore("rest-storage:expirable", "rest-storage:resources:alpha:temporary"),
                target.zscore(index, prefix + "temporary"));
        assertEquals(4102444800000d, target.zscore(index, prefix + "unrelated"), 0d);
        assertEquals("permanent", api().get("/alpha/item").then().statusCode(200).extract().asString());
        api().post("/_cleanup").then().statusCode(200);
        assertEquals("permanent", api().get("/alpha/item").then().statusCode(200).extract().asString());
        assertEquals("temporary", api().get("/alpha/temporary").then().statusCode(200).extract().asString());
        assertEquals(before, snapshot(source));
    }

    @Test
    public void expiryScoresAndActiveLocksFollowEachPartition() throws Exception {
        Map<String, Double> deadlines = new LinkedHashMap<>();
        for (String partition : PARTITIONS) {
            api().header("x-expire-after", 3600 + partition.length())
                    .header("x-lock", "owner-" + partition).header("x-lock-mode", "reject")
                    .header("x-lock-expire-after", 600).body(partition)
                    .put("/" + partition + "/locked").then().statusCode(200);
            Double score = source.zscore("rest-storage:expirable", "rest-storage:resources:" + partition + ":locked");
            assertNotNull(partition, score);
            deadlines.put(partition, score);
        }

        startClusterStorage();
        assertEquals(PARTITIONS.size(), source.zcard("rest-storage:expirable").longValue());
        assertFalse(target.exists("rest-storage:expirable"));
        for (String partition : PARTITIONS) {
            String plain = ":" + partition + ":locked";
            String tagged = ":{" + partition + "}:locked";
            String expiry = "rest-storage:cluster:expirable:{" + partition + "}";
            Double deadline = deadlines.get(partition);
            assertEquals(deadline, source.zscore("rest-storage:expirable", "rest-storage:resources" + plain));
            assertEquals(1L, target.zcard(expiry).longValue());
            assertEquals(deadline, target.zscore(expiry, "rest-storage:cluster:resources" + tagged));

            String lock = "rest-storage:cluster:locks" + tagged;
            assertEquals(source.hgetAll("rest-storage:locks" + plain), target.hgetAll(lock));
            long ttl = target.pttl(lock);
            assertTrue(lock + " TTL " + ttl, ttl > 0 && ttl <= 600_000);
            api().body("other writer").put("/" + partition + "/locked").then().statusCode(409);
        }
    }

    @Test
    public void aBrokenPartitionFailsRootReadsAndCleanupInsteadOfReturningPartialSuccess() throws Exception {
        api().body("a").put("/healthy").then().statusCode(200);
        api().body("b").put("/broken").then().statusCode(200);
        startClusterStorage();
        target.set("rest-storage:cluster:expirable:{broken}", "wrong type");
        api().get("/").then().statusCode(500);
        api().post("/_cleanup").then().statusCode(500);
        api().post("/_cleanup?cleanupResourcesAmount=0").then().statusCode(500);
        api().get("/healthy").then().statusCode(200);
    }

    @Test
    public void cleanupSharesTheExactBudgetAcrossBatchesAndPartitions() throws Exception {
        // Each partition is larger than a batch. The order returned by SMEMBERS is immaterial.
        for (String partition : List.of("alpha", "beta")) {
            for (int i = 0; i < 205; i++) {
                String key = "rest-storage:resources:" + partition + ":item" + i;
                source.hset(key, "resource", "expired");
                source.zadd("rest-storage:expirable", 1, key);
            }
        }
        startClusterStorage();
        assertCleanup(0, 0, 410);
        assertCleanup(1, 1, 409);
        assertCleanup(201, 201, 208);
        assertCleanup(207, 207, 1);
        assertCleanup(100, 1, 0);
        assertEquals(410L, source.zcard("rest-storage:expirable").longValue());
    }

    private void assertCleanup(int limit, int cleaned, int left) {
        String result = api().post("/_cleanup?cleanupResourcesAmount=" + limit)
                .then().statusCode(200).extract().asString();
        JsonObject counts = new JsonObject(result);
        assertEquals(cleaned, counts.getInteger("cleanedResources").intValue());
        assertEquals(left, counts.getInteger("expiredResourcesLeft").intValue());
        assertEquals(left, target.zcard("rest-storage:cluster:expirable:{alpha}")
                + target.zcard("rest-storage:cluster:expirable:{beta}"));
    }

    @Test
    public void deltaValuesKeepTheirRedisTypesAndUnrelatedKeysStayOnSource() throws Exception {
        for (String partition : PARTITIONS) {
            String prefix = "delta:resources:" + partition + ":";
            source.set(prefix + "version", Integer.toString(partition.length()));
            source.rpush(prefix + "history", partition, "next", partition);
            source.sadd(prefix + "labels", partition, "shared");
            source.set("delta:etags:" + partition + ":version", "etag-" + partition);
        }
        source.set("unrelated:alpha", "keep me");

        startClusterStorage();
        for (String partition : PARTITIONS) {
            String prefix = "delta:cluster:resources:{" + partition + "}:";
            assertEquals(Integer.toString(partition.length()), target.get(prefix + "version"));
            assertEquals(List.of(partition, "next", partition), target.lrange(prefix + "history", 0, -1));
            assertEquals(Set.of(partition, "shared"), target.smembers(prefix + "labels"));
            assertEquals("etag-" + partition, target.get("delta:cluster:etags:{" + partition + "}:version"));
            assertEquals(List.of(partition, "next", partition), source.lrange("delta:resources:" + partition + ":history", 0, -1));
        }
        assertEquals("keep me", source.get("unrelated:alpha"));
        assertFalse(target.exists("unrelated:alpha"));
    }
}
