package org.swisspush.reststorage.migration.tasks;

import io.vertx.core.Future;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.redis.client.RedisAPI;
import io.vertx.redis.client.Response;
import org.swisspush.reststorage.migration.tasks.ClusterPartitionMigrationTask.KeyPrefixes;
import org.swisspush.reststorage.redis.cluster.RedisClusterStorage;

import java.util.ArrayList;
import java.util.List;

/**
 * One append-only set on the target, independent of any configurable prefix. A resources prefix
 * selects a migration lock, but changing it must not allow reuse of another layout's other keys.
 * Store one record per layout, never one per document or partition.
 */
final class ClusterLayoutRegistry {
    static final String KEY = "rest-storage:migration:layouts";
    // A concurrent registration may have claimed one of the same prefixes. The set is append-only,
    // so checking its size suffices after validating every member. Identical peers may share a claim.
    // ARGV[1] is reserved for the migration write permit when invoked by a copying owner.
    private static final String REGISTER =
            "if redis.call('SISMEMBER', KEYS[1], ARGV[3]) == 1 then return 1 end " +
            "if redis.call('SCARD', KEYS[1]) ~= tonumber(ARGV[2]) then " +
            "  return redis.error_reply('Concurrent Redis layout registration. Retry startup') end " +
            "return redis.call('SADD', KEYS[1], ARGV[3])";

    private final List<String> target;
    private final boolean migration;
    // null on restart after completion, when the original source may no longer be configured.
    private final List<String> originals;

    private ClusterLayoutRegistry(KeyPrefixes layout, boolean migration, List<String> originals) {
        target = names(layout);
        this.migration = migration;
        this.originals = originals;
    }

    private static List<String> names(KeyPrefixes layout) {
        List<String> keys = new ArrayList<>(layout.all());
        keys.add(RedisClusterStorage.partitionRegistryKey(layout.lock));
        return keys;
    }

    // Older migrations recorded the six prefixes only in their own completion key. The shared
    // registry may exist for unrelated deployments and still be missing those older layouts.
    Future<Void> verifyCompletions(RedisAPI redis, List<String> keys) {
        return ClusterPartitionMigrationTask.forEachBatched(keys, key -> redis.get(key).map(value -> {
            JsonArray other = new JsonArray(names(ClusterPartitionMigrationTask.completedLayout(key, value)));
            requireDisjoint(target, other);
            if (originals != null) {
                requireDisjoint(originals, other);
            }
            return null;
        }));
    }

    static ClusterLayoutRegistry startup(KeyPrefixes layout, boolean completed) {
        return new ClusterLayoutRegistry(layout, completed, null);
    }

    static ClusterLayoutRegistry copy(KeyPrefixes layout, KeyPrefixes source, boolean inPlace) {
        return new ClusterLayoutRegistry(layout, true, inPlace ? source.all() : List.of());
    }

    /** Returns -1 for an existing matching record, otherwise the observed number of layouts. */
    private Future<Integer> inspect(RedisAPI redis) {
        return redis.smembers(KEY).map(records -> {
            boolean registered = false;
            for (Response member : records) {
                JsonObject record = new JsonObject(member.toString());
                if (!Integer.valueOf(1).equals(record.getInteger("version"))) {
                    throw new IllegalStateException("Unknown Redis layout record in " + KEY);
                }
                JsonArray other = record.getJsonArray("target");
                JsonArray fallback = record.getJsonArray("originals");
                if (other == null || other.size() != target.size() || fallback == null ||
                        (!fallback.isEmpty() && fallback.size() != target.size() - 1) || record.getBoolean("migration") == null) {
                    throw new IllegalStateException("Incomplete Redis layout record in " + KEY);
                }
                if (other.getList().equals(target)) {
                    if (migration != record.getBoolean("migration") ||
                            (originals != null && !fallback.getList().equals(originals))) {
                        throw new IllegalStateException("Redis layout already in use. Check the original migration "
                                + "settings or choose a fresh, disjoint target for the copy.");
                    }
                    registered = true;
                } else {
                    requireDisjoint(target, other);
                    requireDisjoint(target, fallback);
                    if (originals != null) {
                        requireDisjoint(originals, other);
                    }
                }
            }
            return registered ? -1 : records.size();
        });
    }

    private static void requireDisjoint(List<String> names, JsonArray reserved) {
        for (String name : names) {
            for (Object prefix : reserved) {
                if (ClusterPartitionMigrationTask.overlaps(name, (String) prefix)) {
                    throw new IllegalStateException("Target prefixes conflict with a registered Redis layout or "
                            + "its fallback data at '" + prefix + "'. Restore the original six prefixes.");
                }
            }
        }
    }

    /** Also rejects conflicting registrations before any keys in the layout are trusted. */
    Future<Boolean> isRegistered(RedisAPI redis) {
        return inspect(redis).map(count -> count < 0);
    }

    Future<Void> register(RedisAPI redis, MigrationWriteGuard guard) {
        return inspect(redis).compose(count -> {
            if (count < 0) {
                return Future.succeededFuture();
            }
            String record = new JsonObject().put("version", 1).put("migration", migration)
                    .put("target", new JsonArray(target))
                    .put("originals", originals == null ? new JsonArray() : new JsonArray(originals)).encode();
            String size = count.toString();
            return guard == null ? redis.eval(List.of(REGISTER, "1", KEY, "", size, record)).mapEmpty()
                    : guard.write(KEY, REGISTER, List.of(size, record)).mapEmpty();
        });
    }
}
