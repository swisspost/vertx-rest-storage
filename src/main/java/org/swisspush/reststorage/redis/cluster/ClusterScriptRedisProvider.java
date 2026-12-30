package org.swisspush.reststorage.redis.cluster;

import io.vertx.core.Future;
import io.vertx.redis.client.Command;
import io.vertx.redis.client.RedisAPI;
import io.vertx.redis.client.Response;
import org.apache.commons.codec.digest.DigestUtils;
import org.swisspush.reststorage.redis.RedisProvider;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Makes {@code EVALSHA} work with Redis Cluster, where every master has its own script cache.
 *
 * <p>{@code SCRIPT LOAD} / {@code SCRIPT EXISTS} carry no key, so the cluster client sends them to a single, random
 * node; a script is therefore only loaded on some of the masters, and an {@code EVALSHA} routed to another master
 * fails with {@code NOSCRIPT}. This provider remembers the text of every script loaded through it and retries such an
 * {@code EVALSHA} as {@code EVAL} with the same keys and arguments, which is routed by key to the right master and
 * also caches the script there.</p>
 */
class ClusterScriptRedisProvider implements RedisProvider {

    /** A SHA-1 no script can have, used to get a genuine "does not exist" reply from Redis. */
    private static final String UNKNOWN_SHA = "0000000000000000000000000000000000000000";

    private final RedisProvider delegate;
    private final Map<String, String> scriptsBySha = new ConcurrentHashMap<>();

    ClusterScriptRedisProvider(RedisProvider delegate) {
        this.delegate = delegate;
    }

    @Override
    public Future<RedisAPI> redis() {
        return delegate.redis().map(ScriptFallbackRedisAPI::new);
    }

    private class ScriptFallbackRedisAPI implements RedisAPI {

        private final RedisAPI redisAPI;

        private ScriptFallbackRedisAPI(RedisAPI redisAPI) {
            this.redisAPI = redisAPI;
        }

        @Override
        public void close() {
            redisAPI.close();
        }

        @Override
        public Future<Response> send(Command cmd, String... args) {
            if (cmd == Command.SCRIPT && args.length == 2) {
                if ("load".equalsIgnoreCase(args[0])) {
                    scriptsBySha.put(DigestUtils.sha1Hex(args[1]), args[1]);
                } else if ("exists".equalsIgnoreCase(args[0]) && !scriptsBySha.containsKey(args[1])) {
                    // The text of a script is only known once it was loaded through this provider: report it as
                    // missing, so the caller loads it.
                    return redisAPI.send(cmd, args[0], UNKNOWN_SHA);
                }
            }
            Future<Response> result = redisAPI.send(cmd, args);
            if (cmd != Command.EVALSHA || args.length == 0) {
                return result;
            }
            return result.recover(failure -> {
                String script = scriptsBySha.get(args[0]);
                String message = failure.getMessage();
                if (script == null || message == null || !message.startsWith("NOSCRIPT")) {
                    return Future.failedFuture(failure);
                }
                String[] evalArgs = args.clone();
                evalArgs[0] = script;
                return redisAPI.send(Command.EVAL, evalArgs);
            });
        }
    }
}
