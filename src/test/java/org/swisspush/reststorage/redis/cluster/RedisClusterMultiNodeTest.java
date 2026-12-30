package org.swisspush.reststorage.redis.cluster;

import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.ext.unit.Async;
import io.vertx.ext.unit.TestContext;
import io.vertx.ext.unit.junit.VertxUnitRunner;
import io.vertx.redis.client.RedisClientType;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.swisspush.reststorage.CollectionResource;
import org.swisspush.reststorage.DocumentResource;
import org.swisspush.reststorage.Resource;
import org.swisspush.reststorage.exception.RestStorageExceptionFactory;
import org.swisspush.reststorage.redis.DefaultRedisProvider;
import org.swisspush.reststorage.redis.RedisProvider;
import org.swisspush.reststorage.util.LockMode;
import org.swisspush.reststorage.util.ModuleConfiguration;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Runs {@link RedisClusterStorage} against a Redis Cluster with three masters, so the hash slots of different
 * partitions live on different nodes (a single-node cluster owns every slot and would hide routing problems).
 */
@RunWith(VertxUnitRunner.class)
public class RedisClusterMultiNodeTest extends RedisClusterTestBase {

    private Vertx vertx;
    private RedisProvider redisProvider;
    private RedisClusterStorage storage;

    @Before
    public void setUp(TestContext context) throws Exception {
        flushScriptCaches();
        vertx = Vertx.vertx();
        ModuleConfiguration config = new ModuleConfiguration()
                .storageType(ModuleConfiguration.StorageType.rediscluster)
                .redisClientType(RedisClientType.CLUSTER)
                .redisHost("127.0.0.1")
                .redisPort(ports[0]);
        RestStorageExceptionFactory exceptionFactory = RestStorageExceptionFactory.newRestStorageThriftyExceptionFactory();
        redisProvider = new DefaultRedisProvider(vertx, config, exceptionFactory);
        storage = new RedisClusterStorage(vertx, config, redisProvider, exceptionFactory);
        pause(context, 1_000);
    }

    @After
    public void tearDown(TestContext context) {
        vertx.close().onComplete(context.asyncAssertSuccess());
    }

    private void pause(TestContext context, long millis) {
        Async async = context.async();
        vertx.setTimer(millis, id -> async.complete());
        async.awaitSuccess(millis + 10_000);
    }

    private void putDocument(TestContext context, String path, String content) {
        Async async = context.async();
        storage.put(path, null, false, -1, resource -> {
            context.assertFalse(resource.error, "put of " + path + " failed: " + resource.errorMessage);
            DocumentResource d = (DocumentResource) resource;
            d.endHandler = event -> async.complete();
            d.addErrorHandler(context::fail);
            d.writeStream.write(Buffer.buffer(content));
            d.closeHandler.handle(null);
        });
        async.awaitSuccess(30_000);
    }

    private Resource get(TestContext context, String path) {
        Async async = context.async();
        Resource[] ref = new Resource[1];
        storage.get(path, null, 0, -1, resource -> {
            ref[0] = resource;
            async.complete();
        });
        async.awaitSuccess(30_000);
        return ref[0];
    }

    private Resource delete(TestContext context, String path) {
        Async async = context.async();
        Resource[] ref = new Resource[1];
        storage.delete(path, "", LockMode.SILENT, 0, false, true, resource -> {
            ref[0] = resource;
            async.complete();
        });
        async.awaitSuccess(30_000);
        return ref[0];
    }

    private static List<String> names(Resource resource) {
        return ((CollectionResource) resource).items.stream().map(r -> r.name).sorted().collect(Collectors.toList());
    }

    @Test
    public void partitionsAreSpreadOverSeveralNodes(TestContext context) throws Exception {
        List<String> slotsPerNode = new ArrayList<>();
        for (String partition : PARTITIONS) {
            slotsPerNode.add(redisCli(ports[0], "cluster", "keyslot", "{" + partition + "}").trim());
        }
        context.assertTrue(slotsPerNode.stream().distinct().count() > 1, "partitions must hash to different slots");
    }

    @Test
    public void everyPartitionCanBeWrittenListedAndDeleted(TestContext context) throws Exception {
        for (String partition : PARTITIONS) {
            putDocument(context, "/" + partition + "/item", "{\"p\":\"" + partition + "\"}");
        }
        // e.g. after a failover: every script has to be found or loaded again on the node owning the partition
        flushScriptCaches();
        for (String partition : PARTITIONS) {
            Resource listing = get(context, "/" + partition);
            context.assertTrue(listing instanceof CollectionResource, partition + ": " + listing.errorMessage);
            context.assertEquals(List.of("item"), names(listing), "listing of /" + partition);
            context.assertTrue(get(context, "/" + partition + "/item").exists, partition + " document");
        }
        Resource root = get(context, "/");
        context.assertEquals(PARTITIONS.stream().sorted().collect(Collectors.toList()), names(root));

        flushScriptCaches();
        for (String partition : PARTITIONS) {
            Resource deleted = delete(context, "/" + partition + "/item");
            context.assertFalse(deleted.error, partition + ": " + deleted.errorMessage);
            context.assertFalse(get(context, "/" + partition + "/item").exists, partition + " must be deleted");
        }
    }
}
