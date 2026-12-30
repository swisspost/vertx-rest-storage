package org.swisspush.reststorage.util;

import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.unit.TestContext;
import io.vertx.ext.unit.junit.VertxUnitRunner;
import io.vertx.redis.client.RedisClientType;
import org.junit.Test;
import org.junit.runner.RunWith;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.swisspush.reststorage.util.ModuleConfiguration.StorageType;
import static org.swisspush.reststorage.util.ModuleConfiguration.fromJsonObject;

/**
 * Tests for {@link ModuleConfiguration} class.
 *
 * @author https://github.com/mcweba [Marc-Andre Weber]
 */
@RunWith(VertxUnitRunner.class)
public class ModuleConfigurationTest {

    @Test
    public void testDefaultConfiguration(TestContext testContext) {
        ModuleConfiguration config = new ModuleConfiguration();

        // go through JSON encode/decode
        String json = config.asJsonObject().encodePrettily();
        config = ModuleConfiguration.fromJsonObject(new JsonObject(json));

        testContext.assertEquals(config.getRoot(), ".");
        testContext.assertEquals(config.getStorageType(), StorageType.filesystem);
        testContext.assertEquals(config.getPort(), 8989);
        testContext.assertTrue(config.isHttpRequestHandlerEnabled());
        testContext.assertFalse(config.isHttpRequestHandlerAuthenticationEnabled());
        testContext.assertNull(config.getHttpRequestHandlerUsername());
        testContext.assertNull(config.getHttpRequestHandlerPassword());
        testContext.assertEquals(config.getPrefix(), "");
        testContext.assertEquals(config.getStorageAddress(), "resource-storage");
        testContext.assertNull(config.getEditorConfig());
        testContext.assertEquals(config.getRedisHost(), "localhost");
        testContext.assertEquals(config.getRedisPort(), 6379);
        testContext.assertFalse(config.isRedisEnableTls());
        testContext.assertFalse(config.isSsl());
        testContext.assertFalse(config.isTrustAll());
        testContext.assertEquals("", config.getHostnameVerificationAlgorithm());
        testContext.assertNull(config.getRedisAuth());
        testContext.assertNull(config.getRedisUser());
        testContext.assertNull(config.getRedisPassword());
        testContext.assertNull(config.getRedisPublishMetrcisAddress());
        testContext.assertEquals(config.getRedisPublishMetrcisPrefix(), "storage");
        testContext.assertEquals(config.getRedisPublishMetrcisRefreshPeriodSec(), 10);
        testContext.assertEquals(config.getExpirablePrefix(), "rest-storage:expirable");
        testContext.assertEquals(config.getResourcesPrefix(), "rest-storage:resources");
        testContext.assertEquals(config.getCollectionsPrefix(), "rest-storage:collections");
        testContext.assertEquals(config.getDeltaResourcesPrefix(), "delta:resources");
        testContext.assertEquals(config.getDeltaEtagsPrefix(), "delta:etags");
        testContext.assertEquals(config.getResourceCleanupAmount(), 100000L);
        testContext.assertNull(config.getResourceCleanupIntervalSec());
        testContext.assertEquals(config.getLockPrefix(), "rest-storage:locks");
        testContext.assertFalse(config.isConfirmCollectionDelete());
        testContext.assertFalse(config.isRejectStorageWriteOnLowMemory());
        testContext.assertEquals(config.getFreeMemoryCheckIntervalMs(), 60000L);
        testContext.assertFalse(config.isReturn200onDeleteNonExisting());
        testContext.assertEquals(config.getMaxRedisWaitingHandlers(), 2048);
        testContext.assertEquals(config.getMaxStorageExpandSubresources(), 1000);
    }

    @Test
    public void testRedisClusterStorageTypeOverride(TestContext testContext) {
        ModuleConfiguration config = new ModuleConfiguration()
                .storageType(StorageType.rediscluster);

        // go through JSON encode/decode
        String json = config.asJsonObject().encodePrettily();
        testContext.assertEquals(new JsonObject(json).getString("storageType"), "rediscluster");

        config = ModuleConfiguration.fromJsonObject(new JsonObject(json));
        testContext.assertEquals(config.getStorageType(), StorageType.rediscluster);
    }

    @Test
    public void supportedRedisClientTypesRemainValid() {
        for (RedisClientType client : Arrays.asList(RedisClientType.STANDALONE, RedisClientType.SENTINEL)) {
            new ModuleConfiguration().storageType(StorageType.redis).redisClientType(client).validateRedisClientType();
            new ModuleConfiguration().storageType(StorageType.rediscluster).redisClientType(client).validateRedisClientType();
        }
        new ModuleConfiguration().redisClientType(RedisClientType.CLUSTER)
                .storageType(StorageType.rediscluster).validateRedisClientType();
    }

    @Test
    public void testNumericStorageTypeKeepsItsMeaning(TestContext testContext) {
        testContext.assertEquals(fromJsonObject(new JsonObject().put("storageType", 1)).getStorageType(), StorageType.redis);
        testContext.assertEquals(fromJsonObject(new JsonObject().put("storageType", 2)).getStorageType(), StorageType.s3);
    }

    @Test
    public void testClusterMigrationSourceIsNullIfNotConfigured(TestContext testContext) {
        testContext.assertNull(new ModuleConfiguration().toClusterMigrationSourceConfiguration());
    }

    @Test
    public void fullStopConfirmationIsExplicitAndOnlyAppliesToTheTarget(TestContext context) {
        ModuleConfiguration config = new ModuleConfiguration().clusterMigrationSource(Map.of());
        context.assertFalse(config.isClusterMigrationSourceStopped());
        context.assertFalse(config.asJsonObject().containsKey("clusterMigrationSourceStopped"));
        config = fromJsonObject(config.clusterMigrationSourceStopped(true).asJsonObject());
        context.assertTrue(config.isClusterMigrationSourceStopped());
        context.assertFalse(config.toNonClusterKeyLayoutConfiguration().isClusterMigrationSourceStopped());
        context.assertFalse(config.toClusterMigrationSourceConfiguration().isClusterMigrationSourceStopped());
        for (Object ambiguous : Arrays.asList(1, "true")) {
            org.junit.Assert.assertThrows(IllegalArgumentException.class, () ->
                    fromJsonObject(new JsonObject().put("clusterMigrationSourceStopped", ambiguous)));
        }
    }

    @Test
    public void clusterMigrationDryRunIsOptInAndOnlyAppliesToTheTarget(TestContext context) {
        ModuleConfiguration defaults = new ModuleConfiguration();
        context.assertFalse(defaults.isClusterMigrationDryRun());
        context.assertFalse(defaults.asJsonObject().containsKey("clusterMigrationDryRun"));

        ModuleConfiguration config = fromJsonObject(new JsonObject().put("storageType", "rediscluster")
                .put("clusterMigrationSource", new JsonObject().put("redisHost", "source"))
                .put("clusterMigrationDryRun", true));
        context.assertTrue(config.isClusterMigrationDryRun());
        context.assertTrue(fromJsonObject(config.asJsonObject()).isClusterMigrationDryRun());
        context.assertFalse(config.toClusterMigrationSourceConfiguration().isClusterMigrationDryRun());
        context.assertFalse(config.toNonClusterKeyLayoutConfiguration().isClusterMigrationDryRun());
        context.assertFalse(config.clusterMigrationDryRun(false).isClusterMigrationDryRun());
    }

    @Test
    public void migrationMemorySettingsRoundTripOnlyOnTheTarget(TestContext context) {
        JsonObject settings = new JsonObject().put("clusterMigrationMaxMemoryUsagePercent", 75)
                .put("clusterMigrationMemorySafetyMarginPercent", 35).put("clusterMigrationMaxBatchBytes", 8192L)
                .put("clusterMigrationMemoryBudgetBytes", 8_589_934_592L);
        ModuleConfiguration target = fromJsonObject(settings.copy().put("clusterMigrationSource", new JsonObject()));
        ModuleConfiguration roundTrip = fromJsonObject(target.asJsonObject());
        context.assertEquals(75, roundTrip.getClusterMigrationMaxMemoryUsagePercent());
        context.assertEquals(35, roundTrip.getClusterMigrationMemorySafetyMarginPercent());
        context.assertEquals(8192L, roundTrip.getClusterMigrationMaxBatchBytes());
        context.assertEquals(8_589_934_592L, roundTrip.getClusterMigrationMemoryBudgetBytes());
        for (String name : settings.fieldNames()) {
            context.assertFalse(new ModuleConfiguration().asJsonObject().containsKey(name));
            context.assertFalse(target.toClusterMigrationSourceConfiguration().asJsonObject().containsKey(name));
            context.assertFalse(target.toNonClusterKeyLayoutConfiguration().asJsonObject().containsKey(name));
        }
    }

    @Test
    public void testClusterMigrationSourceOverridesConnectionAndInheritsTheRest(TestContext testContext) {
        JsonObject json = new JsonObject()
                .put("storageType", "rediscluster")
                .put("redisClientType", "CLUSTER")
                .put("redisHosts", new JsonArray().add("cluster-node"))
                .put("redisPorts", new JsonArray().add(7000))
                .put("redisPassword", "secret")
                .put("redisReadyCheckIntervalMs", 1000)
                .put("resourcesPrefix", "my-resources")
                .put("clusterMigrationSource", new JsonObject().put("redisHost", "old-redis").put("redisPort", 6380));

        // go through JSON decode, as RestStorageMod does
        ModuleConfiguration target = fromJsonObject(json);
        ModuleConfiguration source = target.toClusterMigrationSourceConfiguration();

        testContext.assertEquals(Collections.singletonList("old-redis"), source.getRedisHosts());
        testContext.assertEquals(Collections.singletonList(6380), source.getRedisPorts());
        testContext.assertEquals(RedisClientType.STANDALONE, source.getRedisClientType());
        testContext.assertEquals(0, source.getRedisReconnectAttempts(), "the source must not be reconnected forever");
        testContext.assertEquals(-1, source.getRedisReadyCheckIntervalMs(), "no periodic ready check for the source");
        testContext.assertEquals("secret", source.getRedisPassword());
        testContext.assertEquals("my-resources", source.getResourcesPrefix());
        testContext.assertEquals("rest-storage:collections", source.getCollectionsPrefix(),
                "the source uses the non-cluster default prefixes");
        testContext.assertEquals("delta:etags", source.getDeltaEtagsPrefix());
        testContext.assertNull(source.getClusterMigrationSource());
        // the target itself is left unchanged
        testContext.assertEquals(Collections.singletonList("cluster-node"), target.getRedisHosts());
        testContext.assertEquals(RedisClientType.CLUSTER, target.getRedisClientType());
        testContext.assertEquals("rest-storage:cluster:collections", target.getCollectionsPrefix());
    }

    @Test
    public void testToStringMasksCredentialsWithoutChangingDeploymentConfiguration(TestContext testContext) {
        ModuleConfiguration config = fromJsonObject(new JsonObject()
                .put("redisPassword", "target-pwd").put("redisAuth", "target-auth")
                .put("httpRequestHandlerPassword", "http-pwd").put("s3SecretAccessKey", "s3-secret")
                .put("clusterMigrationSource", new JsonObject().put("redisHost", "old-redis")
                        .put("redisPassword", "s3cr3t").put("redisAuth", "legacy-secret")));

        JsonObject before = config.asJsonObject().copy();
        String logged = config.toString();

        testContext.assertFalse(logged.contains("target-pwd"));
        testContext.assertFalse(logged.contains("target-auth"));
        testContext.assertFalse(logged.contains("http-pwd"));
        testContext.assertFalse(logged.contains("s3-secret"));
        testContext.assertFalse(logged.contains("s3cr3t"), logged);
        testContext.assertFalse(logged.contains("legacy-secret"), logged);
        testContext.assertTrue(logged.contains("old-redis"), logged);
        testContext.assertEquals(before, config.asJsonObject());
        testContext.assertEquals("target-pwd", config.getRedisPassword());
        testContext.assertEquals("s3cr3t", config.toClusterMigrationSourceConfiguration().getRedisPassword());
    }

    @Test
    public void testRedisClusterUsesOwnDefaultKeyPrefixes(TestContext testContext) {
        ModuleConfiguration config = new ModuleConfiguration().storageType(StorageType.rediscluster);
        testContext.assertEquals("rest-storage:cluster:expirable", config.getExpirablePrefix());
        testContext.assertEquals("rest-storage:cluster:resources", config.getResourcesPrefix());
        testContext.assertEquals("rest-storage:cluster:collections", config.getCollectionsPrefix());
        testContext.assertEquals("rest-storage:cluster:locks", config.getLockPrefix());
        testContext.assertEquals("delta:cluster:resources", config.getDeltaResourcesPrefix());
        testContext.assertEquals("delta:cluster:etags", config.getDeltaEtagsPrefix());

        // explicitly configured prefixes are kept
        testContext.assertEquals("my-locks", config.lockPrefix("my-locks").getLockPrefix());

        // the non-cluster key layout falls back to the non-cluster defaults, also after a JSON round trip
        ModuleConfiguration nonCluster = fromJsonObject(config.asJsonObject()).toNonClusterKeyLayoutConfiguration();
        testContext.assertEquals("rest-storage:expirable", nonCluster.getExpirablePrefix());
        testContext.assertEquals("rest-storage:resources", nonCluster.getResourcesPrefix());
        testContext.assertEquals("rest-storage:collections", nonCluster.getCollectionsPrefix());
        testContext.assertEquals("delta:resources", nonCluster.getDeltaResourcesPrefix());
        testContext.assertEquals("delta:etags", nonCluster.getDeltaEtagsPrefix());
        testContext.assertEquals("my-locks", nonCluster.getLockPrefix());
    }

    @Test
    public void testClusterMigrationSourceTakesRedisHostsAndExplicitClientType(TestContext testContext) {
        Map<String, Object> sourceSettings = new HashMap<>();
        sourceSettings.put("redisHosts", Arrays.asList("sentinel-1", "sentinel-2"));
        sourceSettings.put("redisPorts", Arrays.asList(26379, 26380));
        sourceSettings.put("redisClientType", "SENTINEL");

        ModuleConfiguration source = new ModuleConfiguration()
                .storageType(StorageType.rediscluster)
                .clusterMigrationSource(sourceSettings)
                .toClusterMigrationSourceConfiguration();

        testContext.assertEquals(Arrays.asList("sentinel-1", "sentinel-2"), source.getRedisHosts());
        testContext.assertEquals(Arrays.asList(26379, 26380), source.getRedisPorts());
        testContext.assertEquals(RedisClientType.SENTINEL, source.getRedisClientType());
    }

    @Test
    public void testOverrideConfiguration(TestContext testContext) {
        ModuleConfiguration config = new ModuleConfiguration()
                .redisHost("anotherhost")
                .redisPort(1234)
                .redisEnableTls(true)
                .setSsl(true)
                .setTrustAll(true)
                .setHostnameVerificationAlgorithm("HTTPS")
                .redisUser("myUser")
                .redisPassword("secretPassword")
                .editorConfig(new HashMap<>() {{
                    put("myKey", "myValue");
                }})
                .confirmCollectionDelete(true)
                .httpRequestHandlerEnabled(false)
                .httpRequestHandlerAuthenticationEnabled(true)
                .httpRequestHandlerUsername("foo")
                .httpRequestHandlerPassword("bar")
                .rejectStorageWriteOnLowMemory(true)
                .freeMemoryCheckIntervalMs(10000)
                .resourceCleanupIntervalSec(15)
                .maxRedisWaitingHandlers(4096)
                .redisPublishMetrcisAddress("metrics-eb-address")
                .redisPublishMetrcisPrefix("my-storage")
                .redisPublishMetrcisRefreshPeriodSec(20)
                .maxStorageExpandSubresources(500)
                .return200onDeleteNonExisting(true);

        // go through JSON encode/decode
        String json = config.asJsonObject().encodePrettily();
        config = ModuleConfiguration.fromJsonObject(new JsonObject(json));

        // default values
        testContext.assertEquals(config.getRoot(), ".");
        testContext.assertEquals(config.getStorageType(), StorageType.filesystem);
        testContext.assertEquals(config.getPort(), 8989);
        testContext.assertEquals(config.getPrefix(), "");
        testContext.assertEquals(config.getStorageAddress(), "resource-storage");
        testContext.assertEquals(config.getExpirablePrefix(), "rest-storage:expirable");
        testContext.assertEquals(config.getResourcesPrefix(), "rest-storage:resources");
        testContext.assertEquals(config.getCollectionsPrefix(), "rest-storage:collections");
        testContext.assertEquals(config.getDeltaResourcesPrefix(), "delta:resources");
        testContext.assertEquals(config.getDeltaEtagsPrefix(), "delta:etags");
        testContext.assertEquals(config.getResourceCleanupAmount(), 100000L);
        testContext.assertEquals(config.getLockPrefix(), "rest-storage:locks");

        // overridden values
        testContext.assertEquals(config.getRedisHost(), "anotherhost");
        testContext.assertEquals(config.getRedisPort(), 1234);
        testContext.assertTrue(config.isRedisEnableTls());
        testContext.assertTrue(config.isSsl());
        testContext.assertTrue(config.isTrustAll());
        testContext.assertEquals(config.getHostnameVerificationAlgorithm(), "HTTPS");
        testContext.assertEquals(config.getRedisUser(), "myUser");
        testContext.assertEquals(config.getRedisPassword(), "secretPassword");
        testContext.assertFalse(config.isHttpRequestHandlerEnabled());
        testContext.assertNotNull(config.getEditorConfig());
        testContext.assertTrue(config.getEditorConfig().containsKey("myKey"));
        testContext.assertEquals(config.getEditorConfig().get("myKey"), "myValue");
        testContext.assertTrue(config.isConfirmCollectionDelete());
        testContext.assertTrue(config.isRejectStorageWriteOnLowMemory());
        testContext.assertEquals(config.getFreeMemoryCheckIntervalMs(), 10000L);
        testContext.assertEquals(config.getResourceCleanupIntervalSec(), 15);
        testContext.assertTrue(config.isReturn200onDeleteNonExisting());
        testContext.assertEquals(config.getMaxRedisWaitingHandlers(), 4096);
        testContext.assertTrue(config.isHttpRequestHandlerAuthenticationEnabled());
        testContext.assertEquals(config.getHttpRequestHandlerUsername(), "foo");
        testContext.assertEquals(config.getHttpRequestHandlerPassword(), "bar");
        testContext.assertEquals(config.getRedisPublishMetrcisAddress(), "metrics-eb-address");
        testContext.assertEquals(config.getRedisPublishMetrcisPrefix(), "my-storage");
        testContext.assertEquals(config.getRedisPublishMetrcisRefreshPeriodSec(), 20);
        testContext.assertEquals(config.getMaxStorageExpandSubresources(), 500);
    }

    @Test
    public void testGetDefaultAsJsonObject(TestContext testContext){
        ModuleConfiguration config = new ModuleConfiguration();
        JsonObject json = config.asJsonObject();

        testContext.assertEquals(json.getString("root"), ".");
        testContext.assertEquals(json.getString("storageType"), StorageType.filesystem.name());
        testContext.assertEquals(json.getInteger("port"), 8989);
        testContext.assertFalse(json.getBoolean("httpRequestHandlerAuthenticationEnabled"));
        testContext.assertTrue(json.getBoolean("httpRequestHandlerEnabled"));
        testContext.assertFalse(json.getBoolean("redisEnableTls"));
        testContext.assertFalse(json.getBoolean("ssl"));
        testContext.assertFalse(json.getBoolean("trustAll"));
        testContext.assertEquals(json.getString("hostnameVerificationAlgorithm"), "");
        testContext.assertNull(json.getJsonObject("httpRequestHandlerUsername"));
        testContext.assertNull(json.getJsonObject("httpRequestHandlerPassword"));
        testContext.assertEquals(json.getString("prefix"), "");
        testContext.assertEquals(json.getString("storageAddress"), "resource-storage");
        testContext.assertNull(json.getJsonObject("editorConfig"));
        testContext.assertEquals(json.getString("redisHost"), "localhost");
        testContext.assertEquals(json.getInteger("redisPort"), 6379);
        testContext.assertEquals(json.getInteger("redisReconnectAttempts"), 0);
        testContext.assertEquals(json.getInteger("redisReconnectDelaySec"), 30);
        testContext.assertEquals(json.getInteger("redisPoolRecycleTimeoutMs"), 180000);
        testContext.assertEquals(json.getInteger("maxRedisWaitingHandlers"), 2048);
        testContext.assertNull(json.getString("redisAuth"));
        testContext.assertNull(json.getString("redisPassword"));
        testContext.assertNull(json.getString("redisUser"));
        testContext.assertNull(json.getString("redisPublishMetrcisAddress"));
        testContext.assertEquals(json.getString("redisPublishMetrcisPrefix"), "storage");
        testContext.assertEquals(json.getInteger("redisPublishMetrcisRefreshPeriodSec"), 10);
        testContext.assertEquals(json.getString("expirablePrefix"), "rest-storage:expirable");
        testContext.assertEquals(json.getString("resourcesPrefix"), "rest-storage:resources");
        testContext.assertEquals(json.getString("collectionsPrefix"), "rest-storage:collections");
        testContext.assertEquals(json.getString("deltaResourcesPrefix"), "delta:resources");
        testContext.assertEquals(json.getString("deltaEtagsPrefix"), "delta:etags");
        testContext.assertEquals(json.getLong("resourceCleanupAmount"), 100000L);
        testContext.assertEquals(json.getString("lockPrefix"), "rest-storage:locks");
        testContext.assertFalse(json.getBoolean("confirmCollectionDelete"));
        testContext.assertFalse(json.getBoolean("rejectStorageWriteOnLowMemory"));
        testContext.assertEquals(json.getLong("freeMemoryCheckIntervalMs"), 60000L);
        testContext.assertEquals(json.getInteger("maxStorageExpandSubresources"), 1000);
    }

    @Test
    public void testGetOverriddenAsJsonObject(TestContext testContext){

        ModuleConfiguration config = new ModuleConfiguration()
                .redisHost("anotherhost")
                .redisPort(1234)
                .redisReconnectAttempts(-1)
                .redisReconnectDelaySec(0)
                .redisPoolRecycleTimeoutMs(-1)
                .redisEnableTls(true)
                .setSsl(true)
                .setTrustAll(true)
                .setHostnameVerificationAlgorithm("HTTPS")
                .editorConfig(new HashMap<>() {{
                    put("myKey", "myValue");
                }})
                .maxRedisWaitingHandlers(4096)
                .redisPublishMetrcisAddress("metrics-eb-address")
                .redisPublishMetrcisPrefix("my-storage")
                .redisPublishMetrcisRefreshPeriodSec(20)
                .httpRequestHandlerEnabled(false)
                .httpRequestHandlerAuthenticationEnabled(true)
                .httpRequestHandlerUsername("foo")
                .httpRequestHandlerPassword("bar")
                .confirmCollectionDelete(true)
                .rejectStorageWriteOnLowMemory(true)
                .resourceCleanupIntervalSec(15)
                .maxStorageExpandSubresources(500)
                .freeMemoryCheckIntervalMs(5000);

        JsonObject json = config.asJsonObject();

        // default values
        testContext.assertEquals(json.getString("root"), ".");
        testContext.assertEquals(json.getString("storageType"), StorageType.filesystem.name());
        testContext.assertEquals(json.getInteger("port"), 8989);
        testContext.assertFalse(json.getBoolean("httpRequestHandlerEnabled"));
        testContext.assertEquals(json.getString("prefix"), "");
        testContext.assertEquals(json.getString("storageAddress"), "resource-storage");
        testContext.assertEquals(json.getString("expirablePrefix"), "rest-storage:expirable");
        testContext.assertEquals(json.getString("resourcesPrefix"), "rest-storage:resources");
        testContext.assertEquals(json.getString("collectionsPrefix"), "rest-storage:collections");
        testContext.assertEquals(json.getString("deltaResourcesPrefix"), "delta:resources");
        testContext.assertEquals(json.getString("deltaEtagsPrefix"), "delta:etags");
        testContext.assertEquals(json.getLong("resourceCleanupAmount"), 100000L);
        testContext.assertEquals(json.getString("lockPrefix"), "rest-storage:locks");


        // overridden values
        testContext.assertEquals(json.getString("redisHost"), "anotherhost");
        testContext.assertEquals(json.getInteger("redisPort"), 1234);
        testContext.assertEquals(json.getInteger("redisReconnectAttempts"), -1);
        testContext.assertEquals(json.getInteger("redisReconnectDelaySec"), 1);
        testContext.assertEquals(json.getInteger("redisPoolRecycleTimeoutMs"), -1);
        testContext.assertTrue(json.getBoolean("redisEnableTls"));
        testContext.assertTrue(json.getBoolean("ssl"));
        testContext.assertTrue(json.getBoolean("trustAll"));
        testContext.assertEquals(json.getString("hostnameVerificationAlgorithm"), "HTTPS");
        testContext.assertTrue(json.getBoolean("confirmCollectionDelete"));
        testContext.assertTrue(json.getBoolean("rejectStorageWriteOnLowMemory"));
        testContext.assertEquals(json.getLong("freeMemoryCheckIntervalMs"), 5000L);
        testContext.assertEquals(json.getInteger("maxRedisWaitingHandlers"), 4096);
        testContext.assertEquals(json.getInteger("resourceCleanupIntervalSec"), 15);
        testContext.assertEquals(json.getInteger("maxStorageExpandSubresources"), 500);

        testContext.assertNotNull(json.getJsonObject("editorConfig"));
        testContext.assertTrue(json.getJsonObject("editorConfig").containsKey("myKey"));
        testContext.assertEquals(json.getJsonObject("editorConfig").getString("myKey"), "myValue");

        testContext.assertTrue(json.getBoolean("httpRequestHandlerAuthenticationEnabled"));
        testContext.assertEquals(json.getString("httpRequestHandlerUsername"), "foo");
        testContext.assertEquals(json.getString("httpRequestHandlerPassword"), "bar");

        testContext.assertEquals(config.getRedisPublishMetrcisAddress(), "metrics-eb-address");
        testContext.assertEquals(config.getRedisPublishMetrcisPrefix(), "my-storage");
        testContext.assertEquals(config.getRedisPublishMetrcisRefreshPeriodSec(), 20);
    }

    @Test
    public void testGetDefaultFromJsonObject(TestContext testContext){
        JsonObject json  = new ModuleConfiguration().asJsonObject();
        ModuleConfiguration config = fromJsonObject(json);

        testContext.assertEquals(config.getRoot(), ".");
        testContext.assertEquals(config.getStorageType(), StorageType.filesystem);
        testContext.assertEquals(config.getPort(), 8989);
        testContext.assertEquals(config.getRedisReconnectAttempts(), 0);
        testContext.assertEquals(config.getRedisReconnectDelaySec(), 30);
        testContext.assertEquals(config.getRedisPoolRecycleTimeoutMs(), 180000);
        testContext.assertEquals(config.getPrefix(), "");
        testContext.assertEquals(config.getStorageAddress(), "resource-storage");
        testContext.assertNull(config.getEditorConfig());
        testContext.assertEquals(config.getRedisHost(), "localhost");
        testContext.assertEquals(config.getRedisPort(), 6379);
        testContext.assertFalse(json.getBoolean("redisEnableTls"));
        testContext.assertFalse(json.getBoolean("ssl"));
        testContext.assertFalse(json.getBoolean("trustAll"));
        testContext.assertEquals(json.getString("hostnameVerificationAlgorithm"), "");
        testContext.assertEquals(config.getMaxRedisWaitingHandlers(), 2048);
        testContext.assertEquals(config.getExpirablePrefix(), "rest-storage:expirable");
        testContext.assertEquals(config.getResourcesPrefix(), "rest-storage:resources");
        testContext.assertEquals(config.getCollectionsPrefix(), "rest-storage:collections");
        testContext.assertEquals(config.getDeltaResourcesPrefix(), "delta:resources");
        testContext.assertEquals(config.getDeltaEtagsPrefix(), "delta:etags");
        testContext.assertNull(config.getResourceCleanupIntervalSec());
        testContext.assertEquals(config.getResourceCleanupAmount(), 100000L);
        testContext.assertEquals(config.getLockPrefix(), "rest-storage:locks");
        testContext.assertFalse(config.isConfirmCollectionDelete());
        testContext.assertFalse(config.isRejectStorageWriteOnLowMemory());
        testContext.assertEquals(config.getFreeMemoryCheckIntervalMs(), 60000L);
        testContext.assertTrue(config.isHttpRequestHandlerEnabled());
        testContext.assertFalse(config.isHttpRequestHandlerAuthenticationEnabled());
        testContext.assertNull(config.getHttpRequestHandlerUsername());
        testContext.assertNull(config.getHttpRequestHandlerPassword());
        testContext.assertNull(config.getRedisPublishMetrcisAddress(), "metrics-eb-address");
        testContext.assertEquals(config.getRedisPublishMetrcisPrefix(), "storage");
        testContext.assertEquals(config.getRedisPublishMetrcisRefreshPeriodSec(), 10);
        testContext.assertEquals(config.getMaxStorageExpandSubresources(), 1000);
    }

    @Test
    public void testGetOverriddenFromJsonObject(TestContext testContext){

        JsonObject json = new JsonObject();
        json.put("root", "newroot");
        json.put("storageType", "redis");
        json.put("port", 1234);
        json.put("redisReconnectAttempts", 15);
        json.put("redisReconnectDelaySec", -5);
        json.put("redisPoolRecycleTimeoutMs", -5);
        json.put("redisEnableTls", true);
        json.put("ssl", true);
        json.put("trustAll", true);
        json.put("hostnameVerificationAlgorithm", "HTTPS");
        json.put("httpRequestHandlerEnabled", false);
        json.put("httpRequestHandlerAuthenticationEnabled", true);
        json.put("httpRequestHandlerUsername", "foo");
        json.put("httpRequestHandlerPassword", "bar");
        json.put("prefix", "newprefix");
        json.put("storageAddress", "newStorageAddress");
        json.put("editorConfig", new JsonObject().put("myKey", "myValue"));
        json.put("redisHosts", Collections.singletonList("newredishost"));
        json.put("redisPorts", Collections.singletonList(4321));
        json.put("maxRedisWaitingHandlers", 4096);
        json.put("expirablePrefix", "newExpirablePrefix");
        json.put("resourcesPrefix", "newResourcesPrefix");
        json.put("collectionsPrefix", "newCollectionsPrefix");
        json.put("deltaResourcesPrefix", "newDeltaResourcesPrefix");
        json.put("deltaEtagsPrefix", "newDeltaEtagsPrefix");
        json.put("resourceCleanupIntervalSec", 30);
        json.put("resourceCleanupAmount", 999L);
        json.put("lockPrefix", "newLockPrefix");
        json.put("confirmCollectionDelete", true);
        json.put("rejectStorageWriteOnLowMemory", true);
        json.put("freeMemoryCheckIntervalMs", 30000);
        json.put("redisPublishMetrcisAddress", "metrics-eb-address");
        json.put("redisPublishMetrcisPrefix", "my-storage");
        json.put("redisPublishMetrcisRefreshPeriodSec", 30);
        json.put("maxStorageExpandSubresources", 250);

        ModuleConfiguration config = fromJsonObject(json);
        testContext.assertEquals(config.getRoot(), "newroot");
        testContext.assertEquals(config.getStorageType(), StorageType.redis);
        testContext.assertEquals(config.getPort(), 1234);
        testContext.assertEquals(config.getRedisReconnectAttempts(), 15);
        testContext.assertEquals(config.getRedisReconnectDelaySec(), 1);
        testContext.assertEquals(config.getRedisPoolRecycleTimeoutMs(), -5);
        testContext.assertTrue(config.isRedisEnableTls());
        testContext.assertTrue(config.isSsl());
        testContext.assertTrue(config.isTrustAll());
        testContext.assertEquals(config.getHostnameVerificationAlgorithm(), "HTTPS");
        testContext.assertFalse(config.isHttpRequestHandlerEnabled());
        testContext.assertTrue(config.isHttpRequestHandlerAuthenticationEnabled());
        testContext.assertEquals(config.getHttpRequestHandlerUsername(), "foo");
        testContext.assertEquals(config.getHttpRequestHandlerPassword(), "bar");
        testContext.assertEquals(config.getPrefix(), "newprefix");
        testContext.assertEquals(config.getStorageAddress(), "newStorageAddress");

        testContext.assertNotNull(config.getEditorConfig());
        testContext.assertTrue(config.getEditorConfig().containsKey("myKey"));
        testContext.assertEquals(config.getEditorConfig().get("myKey"), "myValue");

        testContext.assertEquals(config.getRedisHost(), "newredishost");
        testContext.assertEquals(config.getRedisPort(), 4321);
        testContext.assertEquals(config.getMaxRedisWaitingHandlers(), 4096);
        testContext.assertEquals(config.getExpirablePrefix(), "newExpirablePrefix");
        testContext.assertEquals(config.getResourcesPrefix(), "newResourcesPrefix");
        testContext.assertEquals(config.getCollectionsPrefix(), "newCollectionsPrefix");
        testContext.assertEquals(config.getDeltaResourcesPrefix(), "newDeltaResourcesPrefix");
        testContext.assertEquals(config.getDeltaEtagsPrefix(), "newDeltaEtagsPrefix");
        testContext.assertEquals(config.getResourceCleanupIntervalSec(), 30);
        testContext.assertEquals(config.getResourceCleanupAmount(), 999L);
        testContext.assertEquals(config.getLockPrefix(), "newLockPrefix");
        testContext.assertTrue(config.isConfirmCollectionDelete());
        testContext.assertTrue(config.isRejectStorageWriteOnLowMemory());
        testContext.assertEquals(config.getFreeMemoryCheckIntervalMs(), 30000L);
        testContext.assertEquals(config.getMaxStorageExpandSubresources(), 250);

        testContext.assertEquals(config.getRedisPublishMetrcisAddress(), "metrics-eb-address");
        testContext.assertEquals(config.getRedisPublishMetrcisPrefix(), "my-storage");
        testContext.assertEquals(config.getRedisPublishMetrcisRefreshPeriodSec(), 30);
    }

    @Test
    public void testResourceCleanupIntervalSec(TestContext testContext) {
        ModuleConfiguration config = new ModuleConfiguration()
                .resourceCleanupIntervalSec(0);

        String json = config.asJsonObject().encodePrettily();
        config = ModuleConfiguration.fromJsonObject(new JsonObject(json));
        testContext.assertNull(config.getResourceCleanupIntervalSec());

        config = new ModuleConfiguration()
                .resourceCleanupIntervalSec(20);
        json = config.asJsonObject().encodePrettily();
        config = ModuleConfiguration.fromJsonObject(new JsonObject(json));
        testContext.assertEquals(20, config.getResourceCleanupIntervalSec());

        config = new ModuleConfiguration()
                .resourceCleanupIntervalSec(0);
        json = config.asJsonObject().encodePrettily();
        config = ModuleConfiguration.fromJsonObject(new JsonObject(json));
        testContext.assertNull(config.getResourceCleanupIntervalSec());

        config = new ModuleConfiguration()
                .resourceCleanupIntervalSec(-50);
        json = config.asJsonObject().encodePrettily();
        config = ModuleConfiguration.fromJsonObject(new JsonObject(json));
        testContext.assertNull(config.getResourceCleanupIntervalSec());

        config = new ModuleConfiguration()
                .resourceCleanupIntervalSec(null);
        json = config.asJsonObject().encodePrettily();
        config = ModuleConfiguration.fromJsonObject(new JsonObject(json));
        testContext.assertNull(config.getResourceCleanupIntervalSec());
    }

    @Test
    public void testRedisPublishMetricsRefreshPeriodSec(TestContext testContext) {
        ModuleConfiguration config = new ModuleConfiguration()
                .redisPublishMetrcisRefreshPeriodSec(10);

        String json = config.asJsonObject().encodePrettily();
        config = ModuleConfiguration.fromJsonObject(new JsonObject(json));
        testContext.assertEquals(10, config.getRedisPublishMetrcisRefreshPeriodSec());

        config = new ModuleConfiguration()
                .redisPublishMetrcisRefreshPeriodSec(20);
        json = config.asJsonObject().encodePrettily();
        config = ModuleConfiguration.fromJsonObject(new JsonObject(json));
        testContext.assertEquals(20, config.getRedisPublishMetrcisRefreshPeriodSec());

        config = new ModuleConfiguration()
                .redisPublishMetrcisRefreshPeriodSec(0);
        json = config.asJsonObject().encodePrettily();
        config = ModuleConfiguration.fromJsonObject(new JsonObject(json));
        testContext.assertEquals(1, config.getRedisPublishMetrcisRefreshPeriodSec());

        config = new ModuleConfiguration()
                .redisPublishMetrcisRefreshPeriodSec(-50);
        json = config.asJsonObject().encodePrettily();
        config = ModuleConfiguration.fromJsonObject(new JsonObject(json));
        testContext.assertEquals(1, config.getRedisPublishMetrcisRefreshPeriodSec());
    }
}
