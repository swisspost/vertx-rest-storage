package org.swisspush.reststorage.migration.tasks;

import io.vertx.core.Future;
import io.vertx.redis.client.RedisAPI;
import org.swisspush.reststorage.migration.tasks.ClusterPartitionMigrationTask.KeyPrefixes;
import org.swisspush.reststorage.redis.RedisProvider;
import org.swisspush.reststorage.redis.cluster.PartitionContext;
import org.swisspush.reststorage.redis.cluster.RedisClusterStorage;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/** Read-only startup check for a cluster layout with neither a source nor a migration record. */
final class UnmigratedDataCheck {
    private static final String UNMIGRATED = "Redis holds unmigrated data. Configure clusterMigrationSource "
            + "to copy it into the cluster key layout using disjoint prefixes";
    // A recursive parent delete can prune a partition after a child DELETE created a lock.
    // Check the hash and expiry together. The lock may have expired since the SCAN page.
    private static final String CHECK_NESTED_LOCK =
            "local ttl = redis.call('PTTL', KEYS[1]) " +
            "if ttl == -2 then return 1 end " +
            "if ttl < 0 then return 0 end " +
            "local lock = redis.call('HMGET', KEYS[1], 'owner', 'mode') " +
            "if lock[1] and lock[1] ~= '' and (lock[2] == 'reject' or lock[2] == 'silent') then return 1 end " +
            "return 0";
    private final RedisAPI target;
    private final String lockPath;
    private final String registry;
    private final ClusterLayoutRegistry layouts;
    private final Set<String> plain = new LinkedHashSet<>();
    private final List<String> plainPaths = new ArrayList<>();
    private final List<String> clusterPaths = new ArrayList<>();

    UnmigratedDataCheck(RedisAPI target, KeyPrefixes defaults, KeyPrefixes inferred, KeyPrefixes layout) {
        this.target = target;
        lockPath = layout.lock + ":";
        registry = RedisClusterStorage.partitionRegistryKey(layout.lock);
        layouts = ClusterLayoutRegistry.startup(layout, false);
        // Custom destination prefixes must not hide the original default key spaces.
        plain.addAll(defaults.all());
        plain.addAll(inferred.all());
        plain.forEach(prefix -> plainPaths.add(prefix + ":"));
        layout.all().forEach(prefix -> clusterPaths.add(prefix + ":"));
    }

    Future<Void> verify(RedisProvider provider) {
        return layouts.isRegistered(target).compose(registered ->
                MigrationTopology.scanPrimaries(provider, target, "*", keys -> checkPage(keys, registered)));
    }

    private Future<Void> checkPage(List<String> keys, boolean registered) {
        Set<String> tags = new LinkedHashSet<>();
        List<String> nestedLocks = new ArrayList<>();
        List<String> completions = new ArrayList<>();
        for (String key : keys) {
            if (ClusterPartitionMigrationTask.isCompletionKey(key)) {
                completions.add(key);
                continue;
            }
            if (plain.contains(key)) {
                return Future.failedFuture(UNMIGRATED);
            }
            if (matchingPrefix(key, plainPaths) == null) {
                continue;
            }
            // Explicit prefixes can also name a live cluster layout. Literal braces are legal
            // in plain paths, so require a matching partition registration as well as a tag.
            String prefix = matchingPrefix(key, clusterPaths);
            if (prefix == null) {
                return Future.failedFuture(UNMIGRATED);
            }
            try {
                String path = key.substring(prefix.length());
                String tag = PartitionContext.tagOfKey(path);
                if (tag == null) {
                    return Future.failedFuture(UNMIGRATED);
                }
                // Only an exact layout registration proves which custom lock namespace we own.
                // Without that proof even a valid lock could belong to a plain /{team}/item.
                if (registered && prefix.equals(lockPath) && path.startsWith("{" + tag + "}:")) {
                    nestedLocks.add(key);
                } else {
                    tags.add(tag);
                }
            } catch (IllegalArgumentException untagged) {
                return Future.failedFuture(UNMIGRATED);
            }
        }
        return layouts.verifyCompletions(target, completions)
                .compose(v -> ClusterPartitionMigrationTask.forEachBatched(new ArrayList<>(tags), tag ->
                        target.sismember(registry, tag).compose(present -> present.toInteger() == 1
                                ? Future.succeededFuture() : Future.failedFuture(UNMIGRATED))))
                .compose(v -> ClusterPartitionMigrationTask.forEachBatched(nestedLocks, key ->
                        target.eval(List.of(CHECK_NESTED_LOCK, "1", key)).compose(valid -> valid.toInteger() == 1
                                ? Future.succeededFuture() : Future.failedFuture(UNMIGRATED))));
    }

    private static String matchingPrefix(String key, List<String> paths) {
        for (String prefix : paths) {
            if (key.startsWith(prefix)) {
                return prefix;
            }
        }
        return null;
    }
}
