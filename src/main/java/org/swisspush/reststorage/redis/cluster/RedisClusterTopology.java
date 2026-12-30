package org.swisspush.reststorage.redis.cluster;

import io.vertx.core.Future;
import io.vertx.redis.client.RedisAPI;
import io.vertx.redis.client.Response;
import org.swisspush.reststorage.redis.DefaultRedisProvider;
import org.swisspush.reststorage.redis.RedisProvider;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Shared slot ownership and node-local connection handling for startup and runtime checks. */
public final class RedisClusterTopology {
    private static final int SLOT_COUNT = 16384;

    private RedisClusterTopology() { }

    /** A null slot map is valid only when Redis explicitly reports that clustering is disabled. */
    public static Future<Response> slots(RedisAPI redis) {
        return redis.info(List.of("cluster")).compose(info -> {
            String enabled = info == null ? "" : info.toString().lines().filter(line -> line.startsWith("cluster_enabled:"))
                    .findFirst().orElse("");
            if ("cluster_enabled:0".equals(enabled)) {
                return Future.succeededFuture();
            }
            if (!"cluster_enabled:1".equals(enabled)) {
                return Future.failedFuture("Cannot determine cluster_enabled from Redis INFO cluster");
            }
            return redis.cluster(List.of("SLOTS")).map(result -> {
                if (result == null || result.size() == 0) {
                    throw new IllegalStateException("Missing Redis CLUSTER SLOTS reply");
                }
                return result;
            });
        });
    }

    // Redis Cluster hashes the first {...} pair if non-empty, otherwise the whole key (CRC16/XMODEM).
    public static int slot(String key) {
        int start = key.indexOf('{');
        int end = key.indexOf('}', start + 1);
        String tag = start >= 0 && end > start + 1 ? key.substring(start + 1, end) : key;
        int crc = 0;
        for (byte b : tag.getBytes(StandardCharsets.UTF_8)) {
            crc ^= (b & 255) << 8;
            for (int i = 0; i < 8; i++) {
                crc = ((crc << 1) ^ ((crc & 0x8000) == 0 ? 0 : 0x1021)) & 0xffff;
            }
        }
        return crc % SLOT_COUNT;
    }

    // INFO and SCAN are node-local. Only reuse the cluster connection when there is
    // exactly one possible server (null provider). Callers close any direct connections.
    public static Map<String, DefaultRedisProvider> primaryConnections(RedisProvider provider, Response slots) {
        Map<String, DefaultRedisProvider> primaries = new LinkedHashMap<>();
        for (Response range : slots) {
            Response node = range.get(2);
            String id = node.get(2).toString();
            if (primaries.containsKey(id)) {
                continue;
            }
            DefaultRedisProvider direct = null;
            if (slots.size() > 1 || range.size() > 3) {
                if (!(provider instanceof DefaultRedisProvider)) {
                    throw new IllegalStateException("Cannot inspect each Redis primary with this provider");
                }
                String host = node.get(0).toString();
                int port = node.get(1).toInteger();
                if (!host.matches("[a-zA-Z0-9.:-]+") || port < 1 || port > 65535) {
                    throw new IllegalStateException("Invalid Redis primary address in CLUSTER SLOTS");
                }
                direct = ((DefaultRedisProvider) provider).forPrimary(host.contains(":") ? "[" + host + "]" : host, port);
            }
            primaries.put(id, direct);
        }
        return primaries;
    }

    public static Future<RedisAPI> verifyPrimary(RedisAPI api, String id) {
        return api.cluster(List.of("MYID")).compose(actual -> id.equals(actual.toString())
                ? Future.succeededFuture(api) : Future.failedFuture("Redis primary address does not match " + id));
    }

    public static String[] owners(Response slots) {
        String[] result = new String[SLOT_COUNT];
        for (Response range : slots) {
            String id = range.get(2).get(2).toString();
            int start = range.get(0).toInteger();
            int end = range.get(1).toInteger();
            if (id.isBlank() || start < 0 || end >= SLOT_COUNT || end < start) {
                throw new IllegalStateException("Invalid Redis slot range");
            }
            for (int i = start; i <= end; i++) {
                if (result[i] != null) {
                    throw new IllegalStateException("Overlapping Redis slot ranges");
                }
                result[i] = id;
            }
        }
        if (Arrays.asList(result).contains(null)) {
            throw new IllegalStateException("Incomplete Redis slot map");
        }
        return result;
    }
}
