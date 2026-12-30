package org.swisspush.reststorage.migration.tasks;

import io.vertx.core.Future;
import io.vertx.redis.client.RedisAPI;
import io.vertx.redis.client.Response;
import org.swisspush.reststorage.redis.DefaultRedisProvider;
import org.swisspush.reststorage.redis.RedisProvider;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static org.swisspush.reststorage.redis.cluster.RedisClusterTopology.owners;
import static org.swisspush.reststorage.redis.cluster.RedisClusterTopology.primaryConnections;
import static org.swisspush.reststorage.redis.cluster.RedisClusterTopology.slots;
import static org.swisspush.reststorage.redis.cluster.RedisClusterTopology.verifyPrimary;

/** Source validation and scanning for migrations and cluster startup. */
final class MigrationTopology {
    private MigrationTopology() { }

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
}
