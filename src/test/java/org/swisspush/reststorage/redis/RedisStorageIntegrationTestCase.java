package org.swisspush.reststorage.redis;

import io.restassured.RestAssured;
import io.restassured.parsing.Parser;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.Vertx;
import io.vertx.ext.unit.TestContext;
import io.vertx.ext.unit.junit.VertxUnitRunner;
import org.junit.After;
import org.junit.Before;
import org.junit.runner.RunWith;
import org.swisspush.reststorage.ConfigurableTestCase;
import org.swisspush.reststorage.JedisFactory;
import org.swisspush.reststorage.RestStorageMod;
import org.swisspush.reststorage.redis.cluster.PartitionContext;
import org.swisspush.reststorage.util.ModuleConfiguration;
import org.swisspush.reststorage.util.ResourceNameUtil;
import redis.clients.jedis.Jedis;

import java.util.Set;

@RunWith(VertxUnitRunner.class)
public abstract class RedisStorageIntegrationTestCase extends ConfigurableTestCase {

    Jedis jedis = null;

    /**
     * Allows the whole integration test suite to be run twice - once against the original key layout
     * ({@code redis}, default) and once against the Redis Cluster key layout ({@code rediscluster}) - via
     * {@code -Dreststorage.test.storageType=rediscluster}. All key-name assumptions in these tests must
     * therefore go through {@link #resourceKey(String)} / {@link #assertExpirableSetCount} instead of
     * hardcoding raw Redis key names, since the exact key name depends on the storage type.
     */
    protected static final ModuleConfiguration.StorageType STORAGE_TYPE =
            ModuleConfiguration.StorageType.valueOf(System.getProperty("reststorage.test.storageType", "redis"));
    /** Provides the default key prefixes of {@link #STORAGE_TYPE}. */
    private static final ModuleConfiguration KEY_PREFIXES = new ModuleConfiguration().storageType(STORAGE_TYPE);

    @Before
    public void setUp(TestContext context) {
        vertx = Vertx.vertx();
        jedis = JedisFactory.createJedis();
        // Data left behind by tests in the plain key layout would make RestStorageMod refuse to start with
        // storageType rediscluster (see ClusterPartitionMigrationTask#verifyNoUnmigratedData).
        jedis.flushAll();

        // RestAssured Configuration
        RestAssured.port = REST_STORAGE_PORT;
        RestAssured.requestSpecification = REQUEST_SPECIFICATION;
        RestAssured.registerParser("application/json; charset=utf-8", Parser.JSON);
        RestAssured.defaultParser = Parser.JSON;

        ModuleConfiguration modConfig = new ModuleConfiguration()
                .storageType(STORAGE_TYPE)
                .confirmCollectionDelete(true)
                .maxStorageExpandSubresources(5)
                .storageAddress("rest-storage");

        updateModuleConfiguration(modConfig);

        RestStorageMod restStorageMod = new RestStorageMod();
        vertx.deployVerticle(restStorageMod, new DeploymentOptions().setConfig(modConfig.asJsonObject())).onComplete(context.asyncAssertSuccess(stringAsyncResult1 -> {
            // standard code: will called @Before every test
            RestAssured.basePath = "";
        }));
    }

    /**
     * chance for specific unit test classes to change config here
     */
    protected void updateModuleConfiguration(ModuleConfiguration modConfig) {
    }

    @After
    public void tearDown(TestContext context) {
        jedis.flushAll();
        jedis.close();
        vertx.close().onComplete(context.asyncAssertSuccess());
    }

    protected void assertExpirableSetCount(TestContext testContext, Long count){
        // With storageType rediscluster, the (single, global) expirable set is replaced by one
        // "<expirablePrefix>:{tag}" set per partition, so sum the count across every matching key.
        long total = 0L;
        Set<String> keys = jedis.keys(KEY_PREFIXES.getExpirablePrefix() + "*");
        for (String key : keys) {
            total += jedis.zcount(key, 0d, Double.MAX_VALUE);
        }
        testContext.assertEquals(count, total);
    }

    /**
     * Builds the exact Redis key ({@code <resourcesPrefix><encodedPath>}, tagged for storageType
     * {@code rediscluster}) that the storage uses to store the resource at {@code path}.
     * Use this instead of hardcoding raw Redis key names in tests, since the key layout depends on
     * {@link #STORAGE_TYPE}.
     */
    protected String resourceKey(String path) {
        String encodedPath = ResourceNameUtil.replaceColonsAndSemiColons(path).replace("/", ":");
        if (!encodedPath.startsWith(":")) {
            encodedPath = ":" + encodedPath;
        }
        if (STORAGE_TYPE == ModuleConfiguration.StorageType.rediscluster) {
            encodedPath = PartitionContext.forPath(encodedPath, KEY_PREFIXES.getExpirablePrefix()).getKey();
        }
        return KEY_PREFIXES.getResourcesPrefix() + encodedPath;
    }
}