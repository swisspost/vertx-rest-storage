package org.swisspush.reststorage.migration.tasks;

import io.vertx.core.Future;
import io.vertx.redis.client.RedisAPI;
import io.vertx.redis.client.Response;
import org.swisspush.reststorage.redis.DefaultRedisProvider;
import org.swisspush.reststorage.redis.RedisProvider;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/** Discover actual Redis slot ownership regardless of the configured client type. */
final class MigrationTopology {
    static final int SLOT_COUNT = 16384;

    private MigrationTopology() { }

    /** A null slot map is valid only when Redis explicitly reports that clustering is disabled. */
    static Future<Response> slots(RedisAPI redis) {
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

    // SCAN on a direct connection sees only the local node. Checking the node ID also excludes
    // replicas and empty nodes that know about a primary owning all the slots.
    static Future<Void> verifySource(RedisAPI source) {
        return slots(source).compose(ranges -> {
            if (ranges == null) {
                return Future.succeededFuture();
            }
            String[] slotOwners = owners(ranges);
            return source.cluster(List.of("MYID")).map(id -> {
                String local = id == null ? "" : id.toString();
                for (String owner : slotOwners) {
                    if (!owner.equals(local)) {
                        throw new IllegalStateException("clusterMigrationSource must be standalone Redis or a "
                                + "single cluster primary owning all 16384 slots. SCAN would miss data on other nodes.");
                    }
                }
                return null;
            });
        });
    }

    /** Scan one primary at a time and reject an inspection spanning two different slot maps. */
    static Future<Void> scanPrimaries(RedisProvider provider, RedisAPI target, String pattern,
                                      Function<List<String>, Future<Void>> pageHandler) {
        return slots(target).compose(slots -> {
            if (slots == null) {
                return ClusterPartitionMigrationTask.scanAndProcess(target, pattern, pageHandler);
            }
            String[] original = owners(slots);
            Future<Void> checks = Future.succeededFuture();
            for (Map.Entry<String, DefaultRedisProvider> entry : primaryConnections(provider, slots).entrySet()) {
                checks = checks.compose(v -> {
                    DefaultRedisProvider direct = entry.getValue();
                    Future<RedisAPI> connection = direct == null ? Future.succeededFuture(target) : direct.redis();
                    Future<Void> check = connection.compose(api -> verifyPrimary(api, entry.getKey()))
                            .compose(api -> ClusterPartitionMigrationTask.scanAndProcess(api, pattern, pageHandler));
                    return direct == null ? check : check.eventually(direct::close);
                });
            }
            return checks.compose(v -> target.cluster(List.of("SLOTS"))).map(current -> {
                if (!Arrays.equals(original, owners(current))) {
                    throw new IllegalStateException("Redis slot ownership changed during startup inspection");
                }
                return null;
            });
        });
    }

    // INFO and SCAN are node-local. Only reuse the cluster connection when there is
    // exactly one possible server (null provider). Callers close any direct connections.
    static Map<String, DefaultRedisProvider> primaryConnections(RedisProvider provider, Response slots) {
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

    static Future<RedisAPI> verifyPrimary(RedisAPI api, String id) {
        return api.cluster(List.of("MYID")).compose(actual -> id.equals(actual.toString())
                ? Future.succeededFuture(api) : Future.failedFuture("Redis primary address does not match " + id));
    }

    static String[] owners(Response slots) {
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
