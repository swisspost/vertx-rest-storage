package org.swisspush.reststorage.redis;

import com.google.common.base.Strings;
import io.vertx.core.AsyncResult;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.json.DecodeException;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.core.streams.ReadStream;
import io.vertx.core.streams.WriteStream;
import io.vertx.redis.client.RedisAPI;
import io.vertx.redis.client.Response;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.commons.lang.StringUtils;
import org.apache.commons.lang.text.StrSubstitutor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.swisspush.reststorage.CollectionResource;
import org.swisspush.reststorage.DocumentResource;
import org.swisspush.reststorage.PathListResource;
import org.swisspush.reststorage.Resource;
import org.swisspush.reststorage.Storage;
import org.swisspush.reststorage.exception.RestStorageExceptionFactory;
import org.swisspush.reststorage.lock.Lock;
import org.swisspush.reststorage.lock.impl.RedisBasedLock;
import org.swisspush.reststorage.util.GZIPUtil;
import org.swisspush.reststorage.util.LockMode;
import org.swisspush.reststorage.util.ModuleConfiguration;
import org.swisspush.reststorage.util.RedisVersion;
import org.swisspush.reststorage.util.ResourceNameUtil;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.text.DecimalFormat;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.BiConsumer;

import static org.swisspush.reststorage.redis.RedisUtils.toPayload;

public class RedisStorage implements Storage {

    private final Logger log = LoggerFactory.getLogger(RedisStorage.class);

    // set to very high value = Wed Nov 16 5138 09:46:39
    private static final String MAX_EXPIRE_IN_MILLIS = "99999999999999";
    private final String EMPTY = "";
    private static final float MAX_PERCENTAGE = 100.0f;
    private static final float MIN_PERCENTAGE = 0.0f;
    private static final int CLEANUP_BULK_SIZE = 200;

    public static final String STORAGE_CLEANUP_TASK_LOCK = "storageCleanupTask";

    private final String redisResourcesPrefix;
    private final String redisCollectionsPrefix;
    private final String redisDeltaResourcesPrefix;
    private final String redisDeltaEtagsPrefix;
    private final String expirableSet;
    private final Integer resourceCleanupIntervalSec;
    private final long cleanupResourcesAmount;
    private final String redisLockPrefix;
    private final Vertx vertx;

    private final Lock lock;

    private final RedisProvider redisProvider;
    private final RestStorageExceptionFactory exceptionFactory;

    private RedisMonitor redisMonitor;
    private final Map<LuaScript, LuaScriptState> luaScripts = new HashMap<>();
    private final DecimalFormat decimalFormat;

    private Optional<Float> currentMemoryUsageOptional = Optional.empty();

    private final String ID;
    private final String storageIdentifier;
    private final String hostAndPort;

    private static final String redisProviderFailMsg = "redisProvider.redis() failed";

    private final Future<RedisVersion> redisVersion;

    /**
     * Batched equivalent of {@code ZSCORE expirableSet member} for an arbitrary number of members in a
     * single round trip on servers older than Redis 6.2, which do not support {@code ZMSCORE}.
     * KEYS[1] is the expirable zset, ARGV[1..n] are the members to look up.
     */
    static final String ZMSCORE_FALLBACK_SCRIPT =
            "local scores = {}\n" +
            "for i = 1, #ARGV do\n" +
            "    scores[i] = redis.call('zscore', KEYS[1], ARGV[i])\n" +
            "end\n" +
            "return scores";

    public RedisStorage(
        Vertx vertx,
        ModuleConfiguration config,
        RedisProvider redisProvider,
        RestStorageExceptionFactory exceptionFactory
    ) {
        this(vertx, config, redisProvider, exceptionFactory, RedisBasedLock.STORAGE_PREFIX);
    }

    /**
     * @param lockKeyPrefix key prefix of the storage's own locks (e.g. the one of the periodic cleanup)
     */
    protected RedisStorage(
        Vertx vertx,
        ModuleConfiguration config,
        RedisProvider redisProvider,
        RestStorageExceptionFactory exceptionFactory,
        String lockKeyPrefix
    ) {
        config.validateRedisClientType();
        this.expirableSet = config.getExpirablePrefix();
        this.redisResourcesPrefix = config.getResourcesPrefix();
        this.redisCollectionsPrefix = config.getCollectionsPrefix();
        this.redisDeltaResourcesPrefix = config.getDeltaResourcesPrefix();
        this.redisDeltaEtagsPrefix = config.getDeltaEtagsPrefix();
        this.resourceCleanupIntervalSec = config.getResourceCleanupIntervalSec();
        this.cleanupResourcesAmount = config.getResourceCleanupAmount();
        this.redisLockPrefix = config.getLockPrefix();

        this.vertx = vertx;
        this.redisProvider = redisProvider;
        this.exceptionFactory = exceptionFactory;
        this.decimalFormat = new DecimalFormat();
        this.decimalFormat.setMaximumFractionDigits(1);

        this.storageIdentifier = config.getIdentifier();
        this.ID = UUID.randomUUID().toString();
        this.hostAndPort = config.getRedisHost() + ":" + config.getPort();
        this.lock = new RedisBasedLock(redisProvider, exceptionFactory, lockKeyPrefix);

        this.redisVersion = redisProvider.redis().compose(redisAPI ->
                RedisVersion.readRedisVersion(redisAPI, exceptionFactory));
        redisVersion.onFailure(cause ->
                log.error("Unable to determine Redis version for storage {}; LIST expiry lookup is unavailable",
                        storageIdentifier, cause));

        // load all the lua scripts
        LuaScriptState luaGetScriptState = new LuaScriptState(LuaScript.GET, false);
        luaGetScriptState.loadLuaScript(new RedisCommandDoNothing(), 0);
        luaScripts.put(LuaScript.GET, luaGetScriptState);

        LuaScriptState luaStorageExpandScriptState = new LuaScriptState(LuaScript.STORAGE_EXPAND, false);
        luaStorageExpandScriptState.loadLuaScript(new RedisCommandDoNothing(), 0);
        luaScripts.put(LuaScript.STORAGE_EXPAND, luaStorageExpandScriptState);

        LuaScriptState luaPutScriptState = new LuaScriptState(LuaScript.PUT, false);
        luaPutScriptState.loadLuaScript(new RedisCommandDoNothing(), 0);
        luaScripts.put(LuaScript.PUT, luaPutScriptState);

        LuaScriptState luaDeleteScriptState = new LuaScriptState(LuaScript.DELETE, false);
        luaDeleteScriptState.loadLuaScript(new RedisCommandDoNothing(), 0);
        luaScripts.put(LuaScript.DELETE, luaDeleteScriptState);

        LuaScriptState luaCleanupScriptState = new LuaScriptState(LuaScript.CLEANUP, false);
        luaCleanupScriptState.loadLuaScript(new RedisCommandDoNothing(), 0);
        luaScripts.put(LuaScript.CLEANUP, luaCleanupScriptState);

        if (config.isRejectStorageWriteOnLowMemory()) {
            calculateCurrentMemoryUsage().onComplete(optionalAsyncResult -> currentMemoryUsageOptional = optionalAsyncResult.result());
            startPeriodicMemoryUsageUpdate(config.getFreeMemoryCheckIntervalMs());
        }

        if (resourceCleanupIntervalSec != null) {
            startPeriodicStorageCleanup(resourceCleanupIntervalSec * 1000L);
        }

        registerMetricsGathering(config);
    }

    /**
     * Returns the server version fetched once at startup and kept in memory for this storage instance.
     * Commands can await this future and use {@link RedisVersion#isAtLeast(int, int, int)} to check
     * their minimum supported version. Startup lookup failures are retained without retrying.
     */
    public Future<RedisVersion> getRedisVersion() {
        return redisVersion;
    }

    private void registerMetricsGathering(ModuleConfiguration configuration){
        String metricsAddress = configuration.getRedisPublishMetrcisAddress();
        if(Strings.isNullOrEmpty(metricsAddress)) {
            return;
        }
        String metricsPrefix = configuration.getRedisPublishMetrcisPrefix();
        int metricRefreshPeriodSec = configuration.getRedisPublishMetrcisRefreshPeriodSec();

        redisMonitor = new RedisMonitor(vertx, redisProvider, metricsAddress, metricsPrefix,
                configuration.getExpirablePrefix(), metricRefreshPeriodSec);
        redisMonitor.start();
    }

    private void startPeriodicStorageCleanup(long intervalMs) {
        vertx.setPeriodic(intervalMs, event -> lock.acquireLock(STORAGE_CLEANUP_TASK_LOCK,
                        token(STORAGE_CLEANUP_TASK_LOCK), lockExpiry(resourceCleanupIntervalSec))
                .onComplete(lockEvent -> {
                    if( lockEvent.failed() ){
                        log.error("Could not acquire lock '{}' for storage {}.", STORAGE_CLEANUP_TASK_LOCK, storageIdentifier, lockEvent.cause());
                        return;
                    }
                    if( !lockEvent.result() ){
                        log.debug("Lock already taken '{}' for storage {}", STORAGE_CLEANUP_TASK_LOCK, storageIdentifier);
                        return;
                    }
                    cleanup(cleanupEvent -> {
                            if (cleanupEvent.error) {
                                log.warn("cleanup(): {}", cleanupEvent.errorMessage);
                                return;
                            }
                            cleanupEvent.readStream
                                    .handler(this::logCleanupResult)
                                    .endHandler(nothing -> cleanupEvent.closeHandler.handle(null));
                        },
                        String.valueOf(cleanupResourcesAmount)
                    );
                }));
    }

    private long lockExpiry(long taskInterval) {
        taskInterval = taskInterval * 1000;
        if (taskInterval <= 1) {
            return 1;
        }
        return taskInterval / 2;
    }

    private String token(String appendix) {
        return ID + "_" + System.currentTimeMillis() + "_" + appendix;
    }

    private void startPeriodicMemoryUsageUpdate(long intervalMs) {
        vertx.setPeriodic(intervalMs, updateMemoryUsage -> calculateCurrentMemoryUsage().onComplete(calcMemUsageEv -> {
            if( calcMemUsageEv.failed() ) log.warn("calculateCurrentMemoryUsage()", calcMemUsageEv.cause());
            currentMemoryUsageOptional = calcMemUsageEv.result();
        }));
    }

    public Future<Optional<Float>> calculateCurrentMemoryUsage() {
        Promise<Optional<Float>> promise = Promise.promise();

        redisProvider.redis().onComplete( ev -> {
            if( ev.failed() ){
                log.error("Unable to get memory information from redis storage {}", storageIdentifier,
                        exceptionFactory.newException("redisProvider.redis() failed", ev.cause()));
                promise.complete(Optional.empty());
                return;
            }
            var redisAPI = ev.result();
            redisAPI.info(Collections.singletonList("memory")).onComplete(memoryInfo -> {
                if (memoryInfo.failed()) {
                    log.error("Unable to get memory information from redis storage {}", storageIdentifier,
                            exceptionFactory.newException("redisAPI.info([\"memory\"]) failed", memoryInfo.cause()));
                    promise.complete(Optional.empty());
                    return;
                }

                long referenceMemory;
                String infoResponse = memoryInfo.result().toString();

                Optional<Long> totalSystemMemoryOpt = parseMemoryProperty(infoResponse, "total_system_memory");
                Optional<Long> maxmemoryOpt = parseMemoryProperty(infoResponse, "maxmemory");

                if (totalSystemMemoryOpt.isPresent() && totalSystemMemoryOpt.get() > 0) {
                    referenceMemory = totalSystemMemoryOpt.get();
                } else if (maxmemoryOpt.isPresent() && maxmemoryOpt.get() > 0) {
                    referenceMemory = maxmemoryOpt.get();
                } else {
                    log.warn("Neither 'total_system_memory' nor 'maxmemory' available from redis storage {} (or both are zero). " +
                            "Unable to calculate the current memory usage", storageIdentifier);
                    promise.complete(Optional.empty());
                    return;
                }

                Optional<Long> usedMemoryOpt = parseMemoryProperty(infoResponse, "used_memory");
                if (usedMemoryOpt.isEmpty()) {
                    log.warn("No 'used_memory' section received from redis storage {}. Unable to calculate the current memory usage", storageIdentifier);
                    promise.complete(Optional.empty());
                    return;
                }
                long usedMemory = usedMemoryOpt.get();

                float currentMemoryUsagePercentage = ((float) usedMemory / referenceMemory) * 100;
                if (currentMemoryUsagePercentage > MAX_PERCENTAGE) {
                    currentMemoryUsagePercentage = MAX_PERCENTAGE;
                } else if (currentMemoryUsagePercentage < MIN_PERCENTAGE) {
                    currentMemoryUsagePercentage = MIN_PERCENTAGE;
                }
                log.info("Current memory usage of storage {} is {}%", storageIdentifier, decimalFormat.format(currentMemoryUsagePercentage));
                promise.complete(Optional.of(currentMemoryUsagePercentage));
            });
        });
        return promise.future();
    }

    private Optional<Long> parseMemoryProperty(String infoResponse, String propertyName) {
        String prefix = propertyName + ":";
        return infoResponse.lines()
                .filter(line -> line.startsWith(prefix))
                .findFirst()
                .flatMap(line -> {
                    try {
                        String[] parts = line.split(":", 2);
                        if (parts.length < 2 || parts[1].isEmpty()) {
                            return Optional.empty();
                        }
                        return Optional.of(Long.parseLong(parts[1].trim()));
                    } catch (NumberFormatException ex) {
                        log.debug("Failed to parse '{}' value from redis storage {} INFO response", propertyName, storageIdentifier, ex);
                        return Optional.empty();
                    }
                });
    }

    private void logCleanupResult(Object resultEvent) {
        if( log.isDebugEnabled() ){
            log.debug("instance {} -> {}" , hostAndPort, resultEvent.toString());
        }
    }

    protected enum LuaScript {
        GET("get.lua"), STORAGE_EXPAND("storageExpand.lua"), PUT("put.lua"), DELETE("del.lua"), CLEANUP("cleanup.lua");

        private final String file;

        LuaScript(String file) {
            this.file = file;
        }

        public String getFile() {
            return file;
        }
    }

    /**
     * The classpath resource of the given Lua script. Overridden by the Redis Cluster storage to use the
     * cluster variants of the scripts. Note: invoked from the constructor.
     */
    protected String luaScriptFile(LuaScript luaScript) {
        return luaScript.getFile();
    }

    /**
     * Holds the state of a lua script.
     */
    private class LuaScriptState {

        private final LuaScript luaScriptType;
        /**
         * the script itself
         */
        private String script;
        /**
         * if the script logs to the redis log
         */
        private boolean logoutput = false;
        /**
         * the sha, over which the script can be accessed in redis
         */
        private String sha;

        private LuaScriptState(LuaScript luaScriptType, boolean logoutput) {
            this.luaScriptType = luaScriptType;
            this.logoutput = logoutput;
            this.composeLuaScript(luaScriptType);
            this.loadLuaScript(new RedisCommandDoNothing(), 0);
        }

        /**
         * Reads the script from the classpath and removes logging output if logoutput is false.
         * The script is stored in the class member script.
         *
         * @param luaScriptType
         */
        private void composeLuaScript(LuaScript luaScriptType) {
            log.info("read the lua script for script type: {} in storage {} with logoutput: {}", luaScriptType, storageIdentifier, logoutput);

            // It is not possible to evalsha or eval inside lua scripts,
            // so we wrap the cleanupscript around the deletescript manually to avoid code duplication.
            // we have to comment the return, so that the cleanup script doesn't terminate
            if (LuaScript.CLEANUP.equals(luaScriptType)) {
                Map<String, String> values = new HashMap<>();
                values.put("delscript", readLuaScriptFromClasspath(LuaScript.DELETE).replaceAll("return", "--return"));
                StrSubstitutor sub = new StrSubstitutor(values, "--%(", ")");
                this.script = sub.replace(readLuaScriptFromClasspath(LuaScript.CLEANUP));
            } else {
                this.script = readLuaScriptFromClasspath(luaScriptType);
            }
            this.sha = DigestUtils.sha1Hex(this.script);
        }

        private String readLuaScriptFromClasspath(LuaScript luaScriptType) {
            BufferedReader in = new BufferedReader(new InputStreamReader(this.getClass().getClassLoader().getResourceAsStream(luaScriptFile(luaScriptType))));
            StringBuilder sb;
            try {
                sb = new StringBuilder();
                String line;
                while ((line = in.readLine()) != null) {
                    if (!logoutput && line.contains("redis.log(redis.LOG_NOTICE,")) {
                        continue;
                    }
                    sb.append(line).append("\n");
                }

            } catch (IOException e) {
                throw new RuntimeException(e);
            } finally {
                try {
                    in.close();
                } catch (IOException ex) {
                    log.warn("close()", ex);
                }
            }
            return sb.toString();
        }

        /**
         * Rereads the lua script, eg. if the loglevel changed.
         */
        public void recomposeLuaScript() {
            this.composeLuaScript(luaScriptType);
        }

        /**
         * Load the get script into redis and store the sha in the class member sha.
         *
         * @param redisCommand     the redis command that should be executed, after the script is loaded.
         * @param executionCounter a counter to control recursion depth
         */
        public void loadLuaScript(final RedisCommand redisCommand, int executionCounter) {
            final int executionCounterIncr = ++executionCounter;

            redisProvider.redis().onComplete(ev -> {
                if (ev.failed()) {
                    throw exceptionFactory.newRuntimeException("RedisProvider.redis()", ev.cause());
                }
                var redisAPI = ev.result();
                // check first if the lua script already exists in the store
                redisAPI.script(Arrays.asList("exists", sha)).onComplete(existsEv -> {
                    if (existsEv.failed()) {
                        throw exceptionFactory.newRuntimeException(
                            "redisAPI.script(['exists', '" + sha + "') failed", existsEv.cause());
                    }
                    Long exists = existsEv.result().get(0).toLong();
                    // if script already
                    if (Long.valueOf(1).equals(exists)) {
                        log.debug("RedisStorage script already exists in redis cache: {}", luaScriptType);
                        redisCommand.exec(executionCounterIncr);
                    } else {
                        log.info("load lua script for script type: {} in storage {} logoutput: {}", luaScriptType, storageIdentifier, logoutput);
                        redisAPI.script(Arrays.asList("load", script)).onComplete(loadEv -> {
                            if (loadEv.failed()) {
                                log.error("Loading of lua script {} failed", luaScriptType,
                                    exceptionFactory.newException("redisAPI.script(['load', ...)", loadEv.cause()));
                                return;
                            }
                            String newSha = loadEv.result().toString();
                            log.info("got sha from redis storage {} for lua script: {}: {}", storageIdentifier, luaScriptType, newSha);
                            if (!newSha.equals(sha)) {
                                log.warn("the sha calculated by myself: {} doesn't match with the sha from redis: {}. " +
                                        "We use the sha from redis", sha, newSha);
                            }
                            sha = newSha;
                            log.info("execute redis command in storage {} for script type: {} with new sha: {}", storageIdentifier, luaScriptType, sha);
                            redisCommand.exec(executionCounterIncr);
                        });
                    }
                });
            });
        }

        public String getScript() {
            return script;
        }

        public void setScript(String script) {
            this.script = script;
        }

        public boolean getLogoutput() {
            return logoutput;
        }

        public void setLogoutput(boolean logoutput) {
            this.logoutput = logoutput;
        }

        public String getSha() {
            return sha;
        }

        public void setSha(String sha) {
            this.sha = sha;
        }
    }

    /**
     * The interface for a redis command.
     */
    private interface RedisCommand {
        void exec(int executionCounter);
    }

    /**
     * A dummy that can be passed if no RedisCommand should be executed.
     */
    private static class RedisCommandDoNothing implements RedisCommand {

        @Override
        public void exec(int executionCounter) {
            // do nothing here
        }
    }

    /**
     * If the loglevel is trace and the logoutput in luaScriptState is false, then reload the script with logoutput and execute the RedisCommand.
     * If the loglevel is not trace and the logoutput in luaScriptState is true, then reload the script without logoutput and execute the RedisCommand.
     * If the loglevel is matching the luaScriptState, just execute the RedisCommand.
     *
     * @param luaScript    the type of lua script
     * @param redisCommand the redis command to execute
     */
    private void reloadScriptIfLoglevelChangedAndExecuteRedisCommand(LuaScript luaScript, RedisCommand redisCommand, int executionCounter) {
        boolean logoutput = log.isTraceEnabled();
        LuaScriptState luaScriptState = luaScripts.get(luaScript);
        // if the loglevel didn't change, execute the command and return
        if (logoutput == luaScriptState.getLogoutput()) {
            redisCommand.exec(executionCounter);
            return;
            // if the loglevel changed, set the new loglevel into the luaScriptState, recompose the script and provide the redisCommand as parameter to execute
        } else if (logoutput && !luaScriptState.getLogoutput()) {
            luaScriptState.setLogoutput(true);
            luaScriptState.recomposeLuaScript();

        } else if (!logoutput && luaScriptState.getLogoutput()) {
            luaScriptState.setLogoutput(false);
            luaScriptState.recomposeLuaScript();
        }
        luaScriptState.loadLuaScript(redisCommand, executionCounter);
    }

    public class ByteArrayReadStream implements ReadStream<Buffer> {

        final ByteArrayInputStream content;
        int size;
        boolean paused;
        int position;
        Handler<Void> endHandler;
        Handler<Buffer> handler;

        public ByteArrayReadStream(byte[] byteArray) {
            size = byteArray.length;
            content = new ByteArrayInputStream(byteArray);
        }

        private void doRead() {
            vertx.runOnContext(v -> {
                if (!paused) {
                    if (position < size) {
                        int toRead = 8192;
                        if (position + toRead > size) {
                            toRead = size - position;
                        }
                        byte[] bytes = new byte[toRead];
                        content.read(bytes, 0, toRead);
                        handler.handle(Buffer.buffer(bytes));
                        position += toRead;
                        doRead();
                    } else if (endHandler != null) {
                        endHandler.handle(null);
                    } else {
                        log.warn("ByteArrayReadStream: reached end of content but no endHandler is set " +
                                "(handler() must be called after endHandler()); end signal will be lost");
                    }
                }
            });
        }

        public ByteArrayReadStream resume() {
            paused = false;
            doRead();
            return this;
        }

        @Override
        public ReadStream<Buffer> fetch(long amount) {
            return null;
        }

        @Override
        public ByteArrayReadStream pause() {
            paused = true;
            return this;
        }

        @Override
        public ByteArrayReadStream exceptionHandler(Handler<Throwable> handler) {
            return this;
        }

        @Override
        public ReadStream<Buffer> handler(Handler<Buffer> handler) {
            this.handler = handler;
            doRead();
            return this;
        }

        @Override
        public ByteArrayReadStream endHandler(Handler<Void> endHandler) {
            this.endHandler = endHandler;
            return this;
        }
    }

    @Override
    public Optional<Float> getCurrentMemoryUsage() {
        return currentMemoryUsageOptional;
    }

    @Override
    public void get(String path, String etag, int offset, int limit, final Handler<Resource> handler) {
        final String key = encodePath(path);
        List<String> keys = Collections.singletonList(key);
        List<String> arguments = Arrays.asList(
                redisResourcesPrefix,
                redisCollectionsPrefix,
                expirableSetFor(key),
                String.valueOf(System.currentTimeMillis()),
                MAX_EXPIRE_IN_MILLIS,
                String.valueOf(offset),
                String.valueOf(limit),
                etag
        );
        reloadScriptIfLoglevelChangedAndExecuteRedisCommand(LuaScript.GET, new Get(keys, arguments, handler), 0);
    }

    /**
     * The Get Command Execution.
     * If the get script cannot be found under the sha in luaScriptState, reload the script.
     * To avoid infinite recursion, we limit the recursion.
     */
    private class Get implements RedisCommand {

        private final List<String> keys;
        private final List<String> arguments;
        private final Handler<Resource> handler;

        public Get(List<String> keys, List<String> arguments, final Handler<Resource> handler) {
            this.keys = keys;
            this.arguments = arguments;
            this.handler = handler;
        }

        public void exec(final int executionCounter) {
            List<String> args = toPayload(luaScripts.get(LuaScript.GET).getSha(), keys.size(), keys, arguments);
            redisProvider.redis().onComplete( ev -> {
                if (ev.failed()) {
                    log.error("GET request failed with message",
                            exceptionFactory.newException(redisProviderFailMsg, ev.cause()));
                    error(handler, redisProviderFailMsg);
                    return;
                }
                var redisAPI = ev.result();
                redisAPI.evalsha(args).onComplete(evalShaEv -> {
                    if (evalShaEv.succeeded()) {
                        Response values = evalShaEv.result();
                        log.trace("RedisStorage get result: {}", values);
                        var valuesAsStr = values.toString();
                        if ("notModified".equals(valuesAsStr)) {
                            notModified(handler);
                        } else if ("notFound".equals(valuesAsStr)) {
                            notFound(handler);
                        } else {
                            handleJsonArrayValues(values, handler,
                                    "0".equals(arguments.get(5)) && "-1".equals(arguments.get(6)));
                        }
                    } else {
                        Throwable ex = evalShaEv.cause();
                        String message = ex.getMessage();
                        if (message != null && message.startsWith("NOSCRIPT")) {
                            log.warn("get script couldn't be found in storage {}, reload it", storageIdentifier, ex);
                            log.warn("amount the script in storage {} got loaded: {}", storageIdentifier, executionCounter);
                            if (executionCounter > 10) {
                                log.error("amount the script in storage {} got loaded is higher than 10, we abort", storageIdentifier);
                            } else {
                                luaScripts.get(LuaScript.GET).loadLuaScript(new Get(keys, arguments, handler), executionCounter);
                            }
                        } else {
                            log.error("GET request failed", exceptionFactory.newException("redisAPI.evalsha() failed", ex));
                        }
                    }
                });
            });
        }
    }

    @Override
    public void storageExpand(String path, String etag, List<String> subResources, Handler<Resource> handler) {
        final String key = encodePath(path);
        List<String> keys = Collections.singletonList(key);
        List<String> arguments = Arrays.asList(
                redisResourcesPrefix,
                redisCollectionsPrefix,
                expirableSetFor(key),
                String.valueOf(System.currentTimeMillis()),
                MAX_EXPIRE_IN_MILLIS,
                StringUtils.join(subResources, ";"),
                String.valueOf(subResources.size())
        );
        reloadScriptIfLoglevelChangedAndExecuteRedisCommand(LuaScript.STORAGE_EXPAND, new StorageExpand(keys, arguments, handler, etag), 0);
    }

    @Override
    public void list(String path, int limit, String filter, long cursor, Handler<PathListResource> handler) {
        final String key = encodePath(path);
        final String matchPattern = buildListMatchPattern(key, filter);
        redisProvider.redis().onComplete(redisEv -> {
            if (redisEv.failed()) {
                log.error("LIST request in storage {} failed with message", storageIdentifier,
                        exceptionFactory.newException(redisProviderFailMsg, redisEv.cause()));
                pathListError(handler, redisProviderFailMsg);
                return;
            }
            scanResourcePage(redisEv.result(), key, cursor, matchPattern, limit, page -> {
                if (page.error) {
                    pathListError(handler, page.errorMessage);
                } else {
                    filterExpiredPaths(redisEv.result(), key, page.keys, page.nextCursor, handler);
                }
            });
        });
    }

    /**
     * Builds the Redis {@code SCAN MATCH} glob pattern used by {@link #list(String, int, String, long, Handler)}.
     * <p>
     * The optional filter is encoded the same way resource paths are encoded as Redis keys (colons/semicolons
     * escaped, slashes turned into colons) and embedded as a literal glob fragment surrounded by wildcards, so
     * that only keys already containing the filter substring are returned by Redis itself. This avoids fetching
     * the full descendant key set and filtering it again in a loop.
     *
     * @param key the already Redis-encoded base path
     * @param filter the optional literal substring filter, may be null or empty
     * @return the glob pattern to use with Redis {@code SCAN ... MATCH}
     */
    private String buildListMatchPattern(String key, String filter) {
        StringBuilder pattern = new StringBuilder(RedisUtils.escapeRedisGlob(redisResourcesPrefix))
                .append(RedisUtils.escapeRedisGlob(key));
        if (!key.isEmpty()) {
            pattern.append(':');
        }
        pattern.append('*');
        if (filter != null && !filter.isEmpty()) {
            pattern.append(RedisUtils.escapeRedisGlob(encodeFilter(filter))).append('*');
        }
        return pattern.toString();
    }

    private String encodeFilter(String filter) {
        return ResourceNameUtil.replaceColonsAndSemiColons(filter).replaceAll("/", ":");
    }

    /**
     * Result of a single Redis {@code SCAN} round: the matched keys of this page plus the cursor to resume
     * scanning ({@code 0} when the scan is complete), or an error.
     */
    private static class ScanPage {
        List<String> keys = Collections.emptyList();
        long nextCursor = 0;
        boolean error;
        String errorMessage;
    }

    /** Cluster storage uses the encoded path to route every page to the same partition. */
    protected Future<Response> scanResourceKeys(RedisAPI redisAPI, String key, long cursor, String matchPattern, int limit) {
        return redisAPI.scan(Arrays.asList(String.valueOf(cursor), "MATCH", matchPattern, "COUNT", String.valueOf(limit)));
    }

    /**
     * Performs exactly one Redis {@code SCAN} round starting at the given cursor, letting the caller
     * paginate across multiple {@code list} invocations instead of eagerly collecting the whole key space.
     * Redis may repeat keys within or across rounds; callers must deduplicate across the iteration.
     */
    private void scanResourcePage(RedisAPI redisAPI, String key, long cursor, String matchPattern, int limit,
                                  Handler<ScanPage> handler) {
        scanResourceKeys(redisAPI, key, cursor, matchPattern, limit).onComplete(scanEv -> {
            if (scanEv.failed()) {
                log.error("LIST scan request in storage {} failed with message", storageIdentifier,
                        exceptionFactory.newException("redisAPI.scan() failed", scanEv.cause()));
                ScanPage page = new ScanPage();
                page.error = true;
                page.errorMessage = "redisAPI.scan() failed: " + scanEv.cause().getMessage();
                handler.handle(page);
                return;
            }
            Response response = scanEv.result();
            ScanPage page = new ScanPage();
            try {
                // SCAN's cursor is an unsigned 32-bit value in Redis and parsed as an unsigned long here
                // (rather than Integer.parseUnsignedInt) so it never wraps into a negative Java value,
                // which would otherwise be rejected as invalid by callers that reject negative cursors.
                page.nextCursor = Long.parseUnsignedLong(response.get(0).toString());
            } catch (NumberFormatException ex) {
                page.error = true;
                page.errorMessage = "redisAPI.scan() returned a non-numeric cursor: " + response.get(0);
                handler.handle(page);
                return;
            }
            List<String> keys = new ArrayList<>();
            for (Response keyResponse : response.get(1)) {
                keys.add(keyResponse.toString());
            }
            page.keys = keys;
            handler.handle(page);
        });
    }

    /**
     * Filters out expired keys from a single {@code SCAN} page and reports the surviving paths.
     * <p>
     * Note: {@code limit}/{@code COUNT} is only a hint to Redis' {@code SCAN} - a single round can
     * legitimately return more matches than requested. All matches of this page are therefore always
     * reported (never truncated): truncating here would silently drop paths, since the underlying
     * {@code SCAN} cursor has already moved past them and they could never be returned on a later page.
     * As a consequence a single page occasionally contains slightly more than {@code limit} paths; the
     * {@code nextCursor} returned alongside still reliably indicates whether more data remains.
     * <p>
     * Expiry is checked in one round trip using {@code ZMSCORE} on Redis 6.2+ or a batched Lua
     * {@code ZSCORE} lookup on older servers.
     */
    private void filterExpiredPaths(RedisAPI redisAPI, String key, List<String> keys, long nextCursor, Handler<PathListResource> handler) {
        if (keys.isEmpty()) {
            handleEmptyPathList(redisAPI, key, nextCursor, handler);
            return;
        }

        long now = System.currentTimeMillis();
        redisVersion.compose(version -> {
            boolean supported = version.isAtLeast(6, 2, 0);
            List<String> args = new ArrayList<>(keys.size() + 3);
            if (!supported) {
                args.add(ZMSCORE_FALLBACK_SCRIPT);
                args.add("1");
            }
            args.add(expirableSetFor(key));
            args.addAll(keys);
            return supported ? redisAPI.zmscore(args) : redisAPI.eval(args);
        }).onComplete(scoreEv -> {
            if (scoreEv.failed()) {
                log.error("LIST expiry lookup in storage {} failed", storageIdentifier,
                        exceptionFactory.newException("Redis expiry lookup failed", scoreEv.cause()));
                pathListError(handler, "Redis expiry lookup failed: " + scoreEv.cause().getMessage());
                return;
            }
            Response scores = scoreEv.result();
            List<String> paths = new ArrayList<>(keys.size());
            for (int i = 0; i < keys.size(); i++) {
                Response score = scores.get(i);
                if (score == null || Double.parseDouble(score.toString()) >= now) {
                    paths.add(decodeResourceKey(keys.get(i)));
                }
            }
            Collections.sort(paths);
            PathListResource result = new PathListResource();
            result.paths = paths;
            result.nextCursor = nextCursor;
            handler.handle(result);
        });
    }

    private void handleEmptyPathList(RedisAPI redisAPI, String key, long nextCursor, Handler<PathListResource> handler) {
        redisAPI.exists(Arrays.asList(redisResourcesPrefix + key, redisCollectionsPrefix + key)).onComplete(existsEv -> {
            PathListResource result = new PathListResource();
            result.paths = Collections.emptyList();
            result.nextCursor = nextCursor;
            if (existsEv.failed()) {
                log.error("LIST exists request in storage {} failed with message", storageIdentifier,
                        exceptionFactory.newException("redisAPI.exists() failed", existsEv.cause()));
                result.error = true;
                result.errorMessage = "redisAPI.exists() failed: " + existsEv.cause().getMessage();
            } else {
                result.exists = existsEv.result().toLong() > 0;
            }
            handler.handle(result);
        });
    }

    protected String decodeResourceKey(String resourceKey) {
        String encodedPath = resourceKey.substring(redisResourcesPrefix.length());
        return ResourceNameUtil.resetReplacedColonsAndSemiColons(encodedPath.replaceAll(":", "/"));
    }

    /**
     * The StorageExpand Command Execution.
     * If the get script cannot be found under the sha in luaScriptState, reload the script.
     * To avoid infinite recursion, we limit the recursion.
     */
    private class StorageExpand implements RedisCommand {

        private final List<String> keys;
        private final List<String> arguments;
        private final Handler<Resource> handler;
        private final String etag;

        public StorageExpand(List<String> keys, List<String> arguments, final Handler<Resource> handler, String etag) {
            this.keys = keys;
            this.arguments = arguments;
            this.handler = handler;
            this.etag = etag;
        }

        public void exec(final int executionCounter) {
            List<String> args = toPayload(luaScripts.get(LuaScript.STORAGE_EXPAND).getSha(), keys.size(), keys, arguments);

            redisProvider.redis().onComplete( redisEv -> {
                if (redisEv.failed()) {
                    log.error("StorageExpand request in storage {} failed with message", storageIdentifier,
                            exceptionFactory.newException(redisProviderFailMsg, redisEv.cause()));
                    error(handler, redisProviderFailMsg);
                    return;
                }
                var redisAPI = redisEv.result();
                redisAPI.evalsha(args).onComplete(evalShaEv -> {
                    if( evalShaEv.failed() ){
                        Throwable ex = evalShaEv.cause();
                        String message = ex.getMessage();
                        if (message != null && message.startsWith("NOSCRIPT")) {
                            log.warn("storageExpand script in storage {} couldn't be found, reload it", storageIdentifier,
                                exceptionFactory.newException("redisAPI.evalsha() failed", ex));
                            log.warn("amount the script got loaded: {}", executionCounter);
                            if (executionCounter > 10) {
                                log.error("amount the script got loaded in storage {} is higher than 10, we abort", storageIdentifier);
                            } else {
                                luaScripts.get(LuaScript.STORAGE_EXPAND).loadLuaScript(
                                        new StorageExpand(keys, arguments, handler, etag), executionCounter);
                            }
                        } else {
                            log.error("StorageExpand request in storage {} failed with message", storageIdentifier,
                                exceptionFactory.newException("redisAPI.evalsha() failed", ex));
                        }
                        return;
                    }
                    String value = evalShaEv.result().toString();
                    log.trace("RedisStorage get result: {}", value);
                    if ("compressionNotSupported".equalsIgnoreCase(value)) {
                        error(handler, "Collections having compressed resources are not supported in storage expand");
                        return;
                    }
                    if ("notFound".equalsIgnoreCase(value)) {
                        notFound(handler);
                        return;
                    }
                    JsonObject expandResult = new JsonObject();

                    JsonArray resultArr = new JsonArray(value);

                    for (Object resultEntry : resultArr) {
                        JsonArray entries = (JsonArray) resultEntry;
                        String subResourceName = ResourceNameUtil.resetReplacedColonsAndSemiColons(entries.getString(0));
                        String subResourceValue = entries.getString(1);
                        if (subResourceValue.startsWith("[") && subResourceValue.endsWith("]")) {
                            expandResult.put(subResourceName, extractSortedJsonArray(subResourceValue));
                        } else {
                            try {
                                expandResult.put(subResourceName, new JsonObject(subResourceValue));
                            } catch (DecodeException ex) {
                                log.warn("stacktrace", ex);
                                invalid(handler, "Error decoding invalid json resource '" + subResourceName + "'");
                                return;
                            }
                        }
                    }

                    byte[] finalExpandedContent = decodeBinary(expandResult.encode());
                    String calcDigest = DigestUtils.sha1Hex(finalExpandedContent);

                    if (calcDigest.equals(etag)) {
                        notModified(handler);
                    } else {
                        DocumentResource r = new DocumentResource();
                        r.readStream = new ByteArrayReadStream(finalExpandedContent);
                        r.length = finalExpandedContent.length;
                        r.etag = calcDigest;
                        r.closeHandler = event1 -> {
                            // nothing to close
                        };
                        handler.handle(r);
                    }
                });
            });
        }
    }

    private JsonArray extractSortedJsonArray(String arrayString) {
        String arrayContent = arrayString.replaceAll("\\[", EMPTY).replaceAll("\\]", EMPTY)
                .replaceAll("\"", EMPTY).replaceAll("\\\\", EMPTY);
        String[] splitted = StringUtils.split(arrayContent, ",");
        List<String> resources = new ArrayList<>();
        List<String> collections = new ArrayList<>();
        for (String split : splitted) {
            if (split.endsWith("/")) {
                collections.add(split);
            } else {
                resources.add(split);
            }
        }
        Collections.sort(collections);
        collections.addAll(resources);
        return new JsonArray(new ArrayList<Object>(collections));
    }

    private void handleJsonArrayValues(Response values, Handler<Resource> handler, boolean allowEmptyReturn) {
        String type = values.get(0).toString();
        if ("TYPE_RESOURCE".equals(type)) {
            String valueStr = values.get(1).toString();
            DocumentResource r = new DocumentResource();
            byte[] content = decodeBinary(valueStr);
            if (values.get(3) != null) {
                // data is compressed
                GZIPUtil.decompressResource(vertx, log, content, decompressedResult -> {
                    if (decompressedResult.succeeded()) {
                        r.readStream = new ByteArrayReadStream(decompressedResult.result());
                        r.length = decompressedResult.result().length;
                        r.etag = values.get(2).toString();
                        r.closeHandler = event -> {
                            // nothing to close
                        };
                        handler.handle(r);
                    } else {
                        if (log.isInfoEnabled()) {
                            log.info("stacktrace in storage {}, because handler cannot receive it", storageIdentifier, exceptionFactory.newException(
                                "GZIPUtil.decompressResource() failed", decompressedResult.cause()));
                        }
                        error(handler, "Error during decompression of resource: " + decompressedResult.cause().getMessage());
                    }
                });
            } else {
                r.readStream = new ByteArrayReadStream(content);
                r.length = content.length;
                Response etagRsp = values.get(2);
                r.etag = etagRsp == null ? null : etagRsp.toString();
                r.closeHandler = event -> {
                    // nothing to close
                };
                handler.handle(r);
            }
        } else if ("TYPE_COLLECTION".equals(type)) {
            CollectionResource r = new CollectionResource();
            Set<Resource> items = new HashSet<>();
            for (Response value : values) {
                String member = value.toString();
                if (!"TYPE_COLLECTION".equals(member)) {
                    if (member.endsWith(":")) {
                        member = member.replaceAll(":$", "");
                        CollectionResource c = new CollectionResource();
                        c.name = member;
                        items.add(c);
                    } else {
                        DocumentResource d = new DocumentResource();
                        d.name = member;
                        items.add(d);
                    }
                }
            }
            if (allowEmptyReturn && items.isEmpty()) {
                notFound(handler);
            } else {
                r.items = new ArrayList<>(items);
                Collections.sort(r.items);
                handler.handle(r);
            }
        } else {
            notFound(handler);
        }
    }

    static class ByteArrayWriteStream implements WriteStream<Buffer> {

        private ByteArrayOutputStream bos = new ByteArrayOutputStream();

        public byte[] getBytes() {
            return bos.toByteArray();
        }

        @Override
        public ByteArrayWriteStream setWriteQueueMaxSize(int maxSize) {
            return this;
        }

        @Override
        public boolean writeQueueFull() {
            return false;
        }

        @Override
        public ByteArrayWriteStream drainHandler(Handler<Void> handler) {
            return this;
        }

        @Override
        public ByteArrayWriteStream exceptionHandler(Handler<Throwable> handler) {
            return this;
        }

        @Override
        public Future<Void> write(Buffer data) {
            try {
                bos.write(data.getBytes());
                return Future.succeededFuture();
            } catch (IOException e) {
                return Future.failedFuture(e.getMessage());
            }

        }

        @Override
        public Future<Void> end() {
            try {
                bos.close();
                return Future.succeededFuture();
            } catch (IOException e) {
                return Future.failedFuture(e.getMessage());
            }
        }
    }

    private String initEtagValue(String providedEtag) {
        if (!isEmpty(providedEtag)) {
            return providedEtag;
        }
        return UUID.randomUUID().toString();
    }


    @Override
    public void put(String path, final String etag, final boolean merge, final long expire, final String lockOwner,
                    final LockMode lockMode, final long lockExpire, final Handler<Resource> handler) {
        put(path, etag, merge, expire, lockOwner, lockMode, lockExpire, false, handler);
    }

    @Override
    public void put(String path, final String etag, final boolean merge, final long expire, final Handler<Resource> handler) {
        put(path, etag, merge, expire, "", LockMode.SILENT, 0, handler);
    }

    @Override
    public void put(String path, String etag, boolean merge, long expire, String lockOwner, LockMode lockMode,
                    long lockExpire, boolean storeCompressed, Handler<Resource> handler) {
        final String key = encodePath(path);
        final DocumentResource d = new DocumentResource();
        final ByteArrayWriteStream stream = new ByteArrayWriteStream();

        final String etagValue = initEtagValue(etag);
        d.writeStream = stream;
        d.closeHandler = nothing -> {
            String expireInMillis = MAX_EXPIRE_IN_MILLIS;
            if (expire > -1) {
                expireInMillis = String.valueOf(System.currentTimeMillis() + (expire * 1000));
            }

            if (Long.parseLong(expireInMillis) > Long.parseLong(MAX_EXPIRE_IN_MILLIS)) {
                // #76 reset to the defined max value
                expireInMillis = MAX_EXPIRE_IN_MILLIS;
            }

            String lockExpireInMillis = String.valueOf(System.currentTimeMillis() + (lockExpire * 1000));

            List<String> keys = Collections.singletonList(key);

            if (storeCompressed) {
                String finalExpireInMillis = expireInMillis;
                GZIPUtil.compressResource(vertx, log, stream.getBytes(), compressResourceResult -> {
                    if (compressResourceResult.succeeded()) {
                        List<String> arg = Arrays.asList(
                                redisResourcesPrefix,
                                redisCollectionsPrefix,
                                expirableSetFor(key),
                                merge ? "true" : "false",
                                finalExpireInMillis,
                                MAX_EXPIRE_IN_MILLIS,
                                encodeBinary(compressResourceResult.result()),
                                etagValue,
                                redisLockPrefix,
                                lockOwner,
                                lockMode.text(),
                                lockExpireInMillis,
                                storeCompressed ? "1" : "0"
                        );
                        reloadScriptIfLoglevelChangedAndExecuteRedisCommand(LuaScript.PUT, new Put(d, keys, arg, handler), 0);
                    } else {
                        if (log.isInfoEnabled()) log.info("stacktrace", exceptionFactory.newException(
                            "GZIPUtil.compressResource(stream.getBytes()) failed", compressResourceResult.cause()));
                        error(handler, "Error during compression of resource: "+ compressResourceResult.cause().getMessage());
                    }
                });
            } else {
                List<String> arguments = Arrays.asList(
                        redisResourcesPrefix,
                        redisCollectionsPrefix,
                        expirableSetFor(key),
                        merge ? "true" : "false",
                        expireInMillis,
                        MAX_EXPIRE_IN_MILLIS,
                        encodeBinary(stream.getBytes()),
                        etagValue,
                        redisLockPrefix,
                        lockOwner,
                        lockMode.text(),
                        lockExpireInMillis,
                        storeCompressed ? "1" : "0"
                );
                reloadScriptIfLoglevelChangedAndExecuteRedisCommand(LuaScript.PUT, new Put(d, keys, arguments, handler), 0);
            }
        };
        handler.handle(d);
    }

    /**
     * Invoked once a resource was stored successfully under the given key, right before its endHandler is called.
     */
    protected void afterPut(RedisAPI redisAPI, String key) {
        // nothing to do
    }

    /**
     * The Put Command Execution.
     * If the get script cannot be found under the sha in luaScriptState, reload the script.
     * To avoid infinite recursion, we limit the recursion.
     */
    private class Put implements RedisCommand {

        private final DocumentResource d;
        private final List<String> keys;
        private final List<String> arguments;
        private final Handler<Resource> handler;

        public Put(DocumentResource d, List<String> keys, List<String> arguments, Handler<Resource> handler) {
            this.d = d;
            this.keys = keys;
            this.arguments = arguments;
            this.handler = handler;
        }

        public void exec(final int executionCounter) {
            List<String> args = toPayload(luaScripts.get(LuaScript.PUT).getSha(), keys.size(), keys, arguments);

            redisProvider.redis().onComplete(redisEv -> {
                if (redisEv.failed()) {
                    log.error("PUT request in storage {} failed with message", storageIdentifier,
                            exceptionFactory.newException(redisProviderFailMsg, redisEv.cause()));
                    error(handler, redisProviderFailMsg);
                    return;
                }
                var redisAPI = redisEv.result();
                redisAPI.evalsha(args).onComplete(evalShaEv -> {
                    if (evalShaEv.succeeded()) {
                        String result = evalShaEv.result().toString();
                        log.trace("RedisStorage successful put in storage {}. Result: {}", storageIdentifier, result);
                        if (result != null && result.startsWith("existingCollection")) {
                            CollectionResource c = new CollectionResource();
                            handler.handle(c);
                        } else if (result != null && result.startsWith("existingResource")) {
                            DocumentResource d = new DocumentResource();
                            d.exists = false;
                            handler.handle(d);
                        } else if ("notModified".equals(result)) {
                            notModified(handler);
                        } else if (LockMode.REJECT.text().equals(result)) {
                            rejected(handler);
                        } else {
                            afterPut(redisAPI, keys.get(0));
                            d.endHandler.handle(null);
                        }
                    } else {
                        Throwable ex = evalShaEv.cause();
                        String message = ex.getMessage();
                        if (message != null && message.startsWith("NOSCRIPT")) {
                            log.warn("put script couldn't be found in storage {}, reload it", storageIdentifier, ex);
                            log.warn("amount the script in storage {} got loaded: {}", storageIdentifier, executionCounter);
                            if (executionCounter > 10) {
                                log.error("amount the script in storage {} got loaded is higher than 10, we abort", storageIdentifier);
                            } else {
                                luaScripts.get(LuaScript.PUT).loadLuaScript(new Put(d, keys, arguments, handler), executionCounter);
                            }
                        } else if ( d.errorHandler != null ) {
                            if (log.isDebugEnabled()) log.debug("PUT request failed",
                                exceptionFactory.newException("redisAPI.evalsha() failed", ex));
                            d.errorHandler.handle(ex);
                        }else{
                            log.error("PUT request in storage {} failed", storageIdentifier, exceptionFactory.newException("redisAPI.evalsha() failed", ex));
                        }
                    }
                });
            });
        }
    }

    @Override
    public void delete(String path, String lockOwner, LockMode lockMode, long lockExpire, boolean confirmCollectionDelete,
                       boolean deleteRecursive, final Handler<Resource> handler) {
        final String key = encodePath(path);
        List<String> keys = Collections.singletonList(key);

        String lockExpireInMillis = String.valueOf(System.currentTimeMillis() + (lockExpire * 1000));

        List<String> arguments = Arrays.asList(
                redisResourcesPrefix,
                redisCollectionsPrefix,
                redisDeltaResourcesPrefix,
                redisDeltaEtagsPrefix,
                expirableSetFor(key),
                String.valueOf(System.currentTimeMillis()),
                MAX_EXPIRE_IN_MILLIS,
                confirmCollectionDelete ? "true" : "false",
                deleteRecursive ? "true" : "false",
                redisLockPrefix,
                lockOwner,
                lockMode.text(),
                lockExpireInMillis
        );
        reloadScriptIfLoglevelChangedAndExecuteRedisCommand(LuaScript.DELETE, new Delete(keys, arguments, handler), 0);
    }

    /**
     * Whether a failed DELETE script execution (other than NOSCRIPT) is reported as error. By default it is
     * reported as successful deletion, as it always was.
     */
    protected boolean failDeleteOnEvalshaError() {
        return false;
    }

    /**
     * The Delete Command Execution.
     * If the get script cannot be found under the sha in luaScriptState, reload the script.
     * To avoid infinite recursion, we limit the recursion.
     */
    private class Delete implements RedisCommand {

        private final List<String> keys;
        private final List<String> arguments;
        private final Handler<Resource> handler;

        public Delete(List<String> keys, List<String> arguments, final Handler<Resource> handler) {
            this.keys = keys;
            this.arguments = arguments;
            this.handler = handler;
        }

        public void exec(final int executionCounter) {
            List<String> args = toPayload(luaScripts.get(LuaScript.DELETE).getSha(), keys.size(), keys, arguments);

            redisProvider.redis().onComplete( ev -> {
                if (ev.failed()) {
                    log.error("DELETE request in storage {} failed with message", storageIdentifier,
                            exceptionFactory.newException(redisProviderFailMsg, ev.cause()));
                    error(handler, redisProviderFailMsg);
                    return;
                }
                RedisAPI redisAPI = ev.result();
                redisAPI.evalsha(args).onComplete(shaEv -> {
                    if( shaEv.failed() ){
                        Throwable ex = shaEv.cause();
                        String message = ex.getMessage();
                        if (message != null && message.startsWith("NOSCRIPT")) {
                            log.warn("delete script in storage {} couldn't be found, reload it", storageIdentifier, ex);
                            log.warn("amount the script in storage {} got loaded: {}", storageIdentifier, executionCounter);
                            if (executionCounter > 10) {
                                log.error("amount the script in storage {} got loaded is higher than 10, we abort", storageIdentifier);
                            } else {
                                luaScripts.get(LuaScript.DELETE).loadLuaScript(new Delete(keys, arguments, handler), executionCounter);
                            }
                            return;
                        }
                        if (failDeleteOnEvalshaError()) {
                            log.error("DELETE request in storage {} failed with message", storageIdentifier,
                                    exceptionFactory.newException("redisAPI.evalsha() failed", ex));
                            error(handler, "redisAPI.evalsha() failed");
                            return;
                        }
                    }

                    String result = null;
                    if (shaEv.result() != null) {
                        result = shaEv.result().toString();
                    }
                    log.trace("RedisStorage delete result: {}", result);
                    if ("notEmpty".equals(result)) {
                        notEmpty(handler);
                        return;
                    }
                    if ("notFound".equals(result)) {
                        notFound(handler);
                        return;
                    }
                    if (LockMode.REJECT.text().equals(result)) {
                        rejected(handler);
                        return;
                    }
                    if (LockMode.SILENT.text().equals(result)) {
                        handler.handle(silentlyLockedDeleteResult());
                        return;
                    }
                    handler.handle(new Resource());
                });
            });
        }
    }

    /**
     * The result of a DELETE which deleted nothing because of a {@link LockMode#SILENT} lock of a different owner.
     * Reported as successful deletion, as it always was.
     */
    protected Resource silentlyLockedDeleteResult() {
        return new Resource();
    }

    /**
     * Cleans up the outdated resources recursive.
     * If the script which is referred over the luaScriptState.sha, the execution is aborted and the script is reloaded.
     *
     * @param handler        the handler to execute
     * @param cleanedLastRun how many resources were cleaned in the last run
     * @param maxdel         max resources to clean
     * @param bulkSize       how many resources should be cleaned in one run
     */
    public void cleanupRecursive(final Handler<DocumentResource> handler, final long cleanedLastRun, final long maxdel,
                                 final int bulkSize) {
        cleanupRecursive(expirableSet, (failure, used) -> handler.handle(failure),
                (cleaned, resToCleanLeft) -> handler.handle(cleanupResult(cleaned, resToCleanLeft)),
                cleanedLastRun, maxdel, bulkSize);
    }

    /**
     * Same as {@link #cleanupRecursive(Handler, long, long, int)}, but cleans up the given expirable set and reports
     * a successful run to {@code onCleaned} (cleaned resources, expired resources left). On failure,
     * report the maximum number of keys already removed so other partitions can use the remaining budget.
     */
    protected void cleanupRecursive(final String expirableSetKey, final BiConsumer<DocumentResource, Long> onFailure,
                                    final BiConsumer<Long, Integer> onCleaned, final long cleanedLastRun,
                                    final long maxdel, final int bulkSize) {
        // LIMIT is applied inside Lua. Never pass a negative count, which means unlimited in Redis.
        long remaining = maxdel > cleanedLastRun ? maxdel - cleanedLastRun : 0;
        long batchSize = Math.min(Math.max(0, bulkSize), remaining);
        List<String> arguments = Arrays.asList(
                redisResourcesPrefix,
                redisCollectionsPrefix,
                redisDeltaResourcesPrefix,
                redisDeltaEtagsPrefix,
                expirableSetKey,
                "0",
                MAX_EXPIRE_IN_MILLIS,
                "false",
                "true",
                String.valueOf(System.currentTimeMillis()),
                String.valueOf(batchSize),
                redisLockPrefix
        );
        List<String> keys = cleanupScriptKeys(expirableSetKey);
        List<String> args = toPayload(luaScripts.get(LuaScript.CLEANUP).getSha(), keys.size(), keys, arguments);

        redisProvider.redis().onComplete(ev -> {
            if (ev.failed()) {
                log.error("Redis: cleanupRecursive failed in storage {}", storageIdentifier, exceptionFactory.newException(
                    "redisProvider.redis() failed", ev.cause()));
                DocumentResource r = new DocumentResource();
                r.invalid = r.rejected = r.error = true;
                r.errorMessage = redisProviderFailMsg;
                onFailure.accept(r, cleanedLastRun);
                return;
            }
            var redisAPI = ev.result();
            redisAPI.evalsha(args).onComplete(event -> {
                if( event.failed() ){
                    Throwable ex = event.cause();
                    if (ex.getMessage() != null && ex.getMessage().startsWith("NOSCRIPT")) {
                        log.warn("Cleanup script missing in storage {}, reloading for the next cleanup", storageIdentifier, ex);
                        luaScripts.get(LuaScript.CLEANUP).loadLuaScript(new RedisCommandDoNothing(), 0);
                    } else {
                        log.warn("Cleanup script failed in storage {}", storageIdentifier, ex);
                    }
                    DocumentResource r = new DocumentResource();
                    r.invalid = r.rejected = r.error = true;
                    r.errorMessage = ex.getMessage();
                    // If the reply was lost, the entire batch may already have run.
                    onFailure.accept(r, cleanedLastRun + batchSize);
                    return;
                }

                long cleanedThisRun = 0;
                if (event.result().toLong() != null) {
                    cleanedThisRun = event.result().toLong();
                }
                log.trace("RedisStorage cleanup resources cleanded this run: {}", cleanedThisRun);
                final long cleaned = cleanedLastRun + cleanedThisRun;
                if (cleanedThisRun != 0 && cleaned < maxdel) {
                    log.trace("RedisStorage cleanup resources call recursive next bulk");
                    cleanupRecursive(expirableSetKey, onFailure, onCleaned, cleaned, maxdel, bulkSize);
                } else {
                    redisAPI.zcount(expirableSetKey, "0", String.valueOf(System.currentTimeMillis())).onComplete(longAsyncResult -> {
                        if( longAsyncResult.failed() ){
                            Throwable ex = longAsyncResult.cause();
                            if( log.isInfoEnabled() ) log.info("stacktrace", ex);
                            DocumentResource r = new DocumentResource();
                            r.invalid = r.rejected = r.error = true;
                            r.errorMessage = ex.getMessage();
                            onFailure.accept(r, cleaned);
                            return;
                        }
                        Long result = longAsyncResult.result().toLong();
                        log.trace("RedisStorage cleanup resources zcount on expirable set: {}", result);
                        int resToCleanLeft = 0;
                        if (result != null && result.intValue() >= 0) {
                            resToCleanLeft = result.intValue();
                        }
                        onCleaned.accept(cleaned, resToCleanLeft);
                    });
                }
            });
        });
    }

    /**
     * The keys to declare when executing the cleanup script. {@code cleanup.lua} reads the expirable set from
     * ARGV and declares no keys.
     */
    protected List<String> cleanupScriptKeys(String expirableSetKey) {
        return Collections.emptyList();
    }

    /**
     * Builds the result of a successful cleanup run.
     */
    protected DocumentResource cleanupResult(long cleaned, int resToCleanLeft) {
        JsonObject retObj = new JsonObject();
        retObj.put("cleanedResources", cleaned);
        retObj.put("expiredResourcesLeft", resToCleanLeft);
        DocumentResource r = new DocumentResource();
        byte[] content = decodeBinary(retObj.toString());
        r.readStream = new ByteArrayReadStream(content);
        r.length = content.length;
        r.closeHandler = event1 -> {
            // nothing to close
        };
        return r;
    }

    protected String encodePath(String path) {
        if (path.equals("/")) {
            path = "";
        }
        return ResourceNameUtil.replaceColonsAndSemiColons(path).replaceAll("/", ":");
    }

    /**
     * The expirable set tracking the resources stored under the given key (as returned by {@link #encodePath(String)}).
     */
    protected String expirableSetFor(String key) {
        return expirableSet;
    }

    private String encodeBinary(byte[] bytes) {
        return new String(bytes, StandardCharsets.ISO_8859_1);
    }

    private byte[] decodeBinary(String s) {
        return s.getBytes(StandardCharsets.ISO_8859_1);
    }

    private void notFound(Handler<Resource> handler) {
        Resource r = new Resource();
        r.exists = false;
        handler.handle(r);
    }

    private void notEmpty(Handler<Resource> handler) {
        Resource r = new Resource();
        r.error = true;
        r.errorMessage = "directory not empty. Use recursive=true parameter to delete";
        handler.handle(r);
    }

    private void notModified(Handler<Resource> handler) {
        Resource r = new Resource();
        r.modified = false;
        handler.handle(r);
    }

    private void pathListError(Handler<PathListResource> handler, String message) {
        PathListResource r = new PathListResource();
        r.error = true;
        r.errorMessage = message;
        r.paths = Collections.emptyList();
        handler.handle(r);
    }

    private void rejected(Handler<Resource> handler) {
        Resource r = new Resource();
        r.rejected = true;
        handler.handle(r);
    }

    private void invalid(Handler<Resource> handler, String invalidMessage) {
        Resource r = new Resource();
        r.invalid = true;
        r.invalidMessage = invalidMessage;
        handler.handle(r);
    }

    private void error(Handler<Resource> handler, String errorMessage) {
        Resource r = new Resource();
        r.error = true;
        r.errorMessage = errorMessage;
        handler.handle(r);
    }

    @Override
    public void cleanup(Handler<DocumentResource> handler, String cleanupResourcesAmountStr) {
        long cleanupResourcesAmountUsed = cleanupResourcesAmount;
        log.trace("RedisStorage cleanup resources,  cleanupResourcesAmount: {}", cleanupResourcesAmountUsed);
        try {
            cleanupResourcesAmountUsed = Long.parseLong(cleanupResourcesAmountStr);
        } catch (Exception e) {
            log.error("Got invalid response in storage {}. Number expected but got {}", storageIdentifier, cleanupResourcesAmountStr, e);
        }
        cleanupRecursive(handler, 0, cleanupResourcesAmountUsed, CLEANUP_BULK_SIZE);
    }

    private boolean isEmpty(CharSequence cs) {
        return cs == null || cs.length() == 0;
    }
}
