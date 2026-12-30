package org.swisspush.reststorage;

import io.vertx.core.AbstractVerticle;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.http.HttpServerOptions;
import io.vertx.core.http.HttpServerRequest;
import io.vertx.redis.client.RedisClientType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.swisspush.reststorage.exception.RestStorageExceptionFactory;
import org.swisspush.reststorage.migration.MigrateTool;
import org.swisspush.reststorage.migration.tasks.ClusterPartitionMigrationTask;
import org.swisspush.reststorage.redis.DefaultRedisProvider;
import org.swisspush.reststorage.redis.RedisProvider;
import org.swisspush.reststorage.redis.RedisStorage;
import org.swisspush.reststorage.redis.cluster.RedisClusterStorage;
import org.swisspush.reststorage.s3.S3FileSystemStorage;
import org.swisspush.reststorage.util.ModuleConfiguration;

import static org.swisspush.reststorage.exception.RestStorageExceptionFactory.newRestStorageThriftyExceptionFactory;

public class RestStorageMod extends AbstractVerticle {

    private final Logger log = LoggerFactory.getLogger(RestStorageMod.class);

    private RedisProvider redisProvider;
    private final RestStorageExceptionFactory exceptionFactory;

    public RestStorageMod() {
        this.exceptionFactory = newRestStorageThriftyExceptionFactory();
    }

    public RestStorageMod(
        RedisProvider redisProvider,
        RestStorageExceptionFactory exceptionFactory
    ) {
        assert exceptionFactory != null;
        this.redisProvider = redisProvider;
        this.exceptionFactory = exceptionFactory;
    }

    @Override
    public void start(Promise<Void> promise) {
        ModuleConfiguration modConfig = ModuleConfiguration.fromJsonObject(config());
        modConfig.validateRedisClientType();
        log.info("Starting RestStorageMod with configuration: {}", modConfig);

        if (modConfig.getStorageType() == ModuleConfiguration.StorageType.rediscluster
                && modConfig.isClusterMigrationDryRun()) {
            // A preview is a one-shot deployment. Never create storage, cleanup jobs or request handlers.
            if (modConfig.getClusterMigrationSource() == null) {
                promise.fail("clusterMigrationDryRun requires clusterMigrationSource");
                return;
            }
            DefaultRedisProvider ownTarget = redisProvider == null ? new DefaultRedisProvider(vertx,
                    modConfig.redisReadyCheckIntervalMs(-1).redisReconnectAttempts(0), exceptionFactory) : null;
            RedisProvider target = ownTarget == null ? redisProvider : ownTarget;
            Future.succeededFuture().compose(v -> migrateToClusterLayout(vertx, modConfig, target))
                    .eventually(() -> ownTarget == null ? Future.succeededFuture() : ownTarget.close())
                    .onComplete(promise);
            return;
        }

        createStorage(modConfig).onComplete(event -> {
            if (event.failed()) {
                promise.fail(event.cause());
            } else {
                Handler<HttpServerRequest> handler = new RestStorageHandler(
                    vertx, log, event.result(), exceptionFactory, modConfig);

                if(modConfig.isHttpRequestHandlerEnabled()) {
                    // in Vert.x 2x 100-continues was activated per default, in vert.x 3x it is off per default.
                    HttpServerOptions options = new HttpServerOptions().setHandle100ContinueAutomatically(true);

                    vertx.createHttpServer(options).requestHandler(handler).listen(modConfig.getPort()).onComplete(result -> {
                        if (result.succeeded()) {
                            new EventBusAdapter(exceptionFactory).init(vertx, modConfig.getStorageAddress(), handler);
                            promise.complete();
                        } else {
                            promise.fail(exceptionFactory.newException(
                                "vertx.HttpServer.listen(" + modConfig.getPort() + ") failed", result.cause()));
                        }
                    });
                } else {
                    new EventBusAdapter(exceptionFactory).init(vertx, modConfig.getStorageAddress(), handler);
                    promise.complete();
                }
            }
        });
    }

    private Future<Storage> createStorage(ModuleConfiguration moduleConfiguration) {
        Promise<Storage> promise = Promise.promise();

        switch (moduleConfiguration.getStorageType()) {
            case filesystem:
                promise.complete(new FileSystemStorage(vertx, exceptionFactory, moduleConfiguration.getRoot()));
                break;
            case s3:
                promise.complete(new S3FileSystemStorage(vertx, exceptionFactory, moduleConfiguration.getRoot(),
                        moduleConfiguration.getAwsS3Region(), moduleConfiguration.getS3BucketName(),
                        moduleConfiguration.isUseWebIdentityTokenFile(),
                        moduleConfiguration.getS3AccessKeyId(), moduleConfiguration.getS3SecretAccessKey(),
                        moduleConfiguration.getS3UseTlsConnection(), moduleConfiguration.isLocalS3(),
                        moduleConfiguration.getLocalS3Endpoint(), moduleConfiguration.getLocalS3Port(),
                        moduleConfiguration.getCreateBucketIfNotPresentYet()));
                break;
            case redis:
                createRedisStorage(vertx, moduleConfiguration).onComplete(event -> {
                    if(event.succeeded()){
                        promise.complete(event.result());
                    } else {
                        promise.fail(exceptionFactory.newException("createRedisStorage() failed", event.cause()));
                    }
                });
                break;
            case rediscluster:
                createRedisClusterStorage(vertx, moduleConfiguration).onComplete(event -> {
                    if(event.succeeded()){
                        promise.complete(event.result());
                    } else {
                        promise.fail(exceptionFactory.newException("createRedisClusterStorage() failed", event.cause()));
                    }
                });
                break;
            default:
                promise.fail(exceptionFactory.newException("Storage not supported: " + moduleConfiguration.getStorageType()));
        }

        return promise.future();
    }

    private Future<RedisStorage> createRedisStorage(Vertx vertx, ModuleConfiguration moduleConfiguration) {
        Promise<RedisStorage> initPromise = Promise.promise();

        if(redisProvider == null) {
            redisProvider = new DefaultRedisProvider(vertx, moduleConfiguration, exceptionFactory);
        }

        redisProvider.redis().onComplete(event -> {
            if(event.succeeded()) {
                initPromise.complete(new RedisStorage(vertx, moduleConfiguration, redisProvider, exceptionFactory));
            } else {
                initPromise.fail(exceptionFactory.newException("redisProvider.redis() failed", event.cause()));
            }
        });

        return initPromise.future();
    }

    private Future<RedisClusterStorage> createRedisClusterStorage(Vertx vertx, ModuleConfiguration moduleConfiguration) {
        if(redisProvider == null) {
            redisProvider = new DefaultRedisProvider(vertx, moduleConfiguration, exceptionFactory);
        }

        // Source configuration parsing can throw synchronously. Keep it in the deployment future
        // so every failure reaches the caller before HTTP, event bus or cleanup can start.
        return redisProvider.redis()
                .compose(ignored -> migrateToClusterLayout(vertx, moduleConfiguration, redisProvider)
                                .compose(v -> ClusterPartitionMigrationTask.registerLayout(redisProvider, moduleConfiguration))
                                .recover(cause -> Future.failedFuture(exceptionFactory.newException(
                                        "Cluster partitioning migration failed", cause))),
                        cause -> Future.failedFuture(exceptionFactory.newException("redisProvider.redis() failed", cause)))
                .onFailure(cause -> log.error("Cannot initialize cluster storage. Refusing to start RestStorageMod", cause))
                .map(ignored -> {
                    log.info("Migration done, will continue to start the RestStorageMod");
                    return new RedisClusterStorage(vertx, moduleConfiguration, redisProvider, exceptionFactory);
                });
    }

    /**
     * Previews or copies data from the configured {@code clusterMigrationSource} into the cluster key layout,
     * or - if none is configured - makes sure the target Redis holds no data in the non-cluster key layout.
     */
    private Future<Void> migrateToClusterLayout(Vertx vertx, ModuleConfiguration moduleConfiguration,
                                                RedisProvider targetProvider) {
        ModuleConfiguration sourceConfiguration = moduleConfiguration.toClusterMigrationSourceConfiguration();
        if (sourceConfiguration == null) {
            return ClusterPartitionMigrationTask.verifyNoUnmigratedData(vertx, targetProvider, moduleConfiguration);
        }
        if (sourceConfiguration.getRedisClientType() == RedisClientType.CLUSTER) {
            return Future.failedFuture("clusterMigrationSource must be a non-cluster (STANDALONE/SENTINEL) Redis, " +
                    "since it holds data in the non-cluster key layout");
        }
        boolean sameRedis = isSameRedis(sourceConfiguration, moduleConfiguration);
        DefaultRedisProvider ownSourceProvider = sameRedis
                ? null
                : new DefaultRedisProvider(vertx, sourceConfiguration, exceptionFactory);
        RedisProvider sourceProvider = sameRedis ? targetProvider : ownSourceProvider;
        ClusterPartitionMigrationTask task;
        try {
            task = new ClusterPartitionMigrationTask(sourceProvider, targetProvider, sourceConfiguration,
                    moduleConfiguration);
        } catch (IllegalArgumentException e) {
            return Future.failedFuture(e);
        }
        Future<Void> result;
        if (moduleConfiguration.isClusterMigrationDryRun()) {
            result = task.dryRun().map(report -> {
                log.info("Cluster migration dry run complete. No data written. Storage disabled. {}", report);
                if (!report.getBoolean("alreadyDone") && !report.getJsonObject("memory").getBoolean("safeToMigrate")) {
                    log.warn("Cluster migration blocked by memory checks: {}", report.getJsonObject("memory").getJsonArray("reasons"));
                }
                if (!report.getBoolean("alreadyDone") && report.getLong("keys") == 0) {
                    log.warn("No keys to copy. Verify clusterMigrationSource and the configured key prefixes.");
                }
                return null;
            });
        } else {
            MigrateTool migrateTool = new MigrateTool(vertx, targetProvider, this.hashCode() + "",
                    ClusterPartitionMigrationTask.lockKey(moduleConfiguration));
            migrateTool.addTask(task);
            result = migrateTool.start();
        }
        return ownSourceProvider == null ? result : result.eventually(() -> ownSourceProvider.close()
                .onFailure(err -> log.warn("Closing the clusterMigrationSource connection failed", err)));
    }

    private static boolean isSameRedis(ModuleConfiguration a, ModuleConfiguration b) {
        return a.getRedisHosts().equals(b.getRedisHosts())
                && a.getRedisPorts().equals(b.getRedisPorts())
                && a.getRedisClientType() == b.getRedisClientType();
    }
}
