package org.swisspush.reststorage.migration.tasks;

import io.vertx.core.Future;
import io.vertx.redis.client.RedisAPI;
import io.vertx.redis.client.Response;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Fences migration writes across Redis Cluster slots. A Redis script cannot read the global lock and
 * restore a document in a different slot. Each run therefore opens a unique permit in each slot it
 * writes to. Opening precedes authorization, so a delayed SET cannot reopen an authorized permit.
 * Authorization checks the lock and records the permit in the same atomic operation. A new owner
 * revokes every recorded permit before copying anything. Already queued writes then fail on the
 * destination server, even if a client's view of the lease is stale.
 */
final class MigrationWriteGuard {
    private static final String CHECK_OWNER =
            "if redis.call('GET', KEYS[1]) ~= ARGV[1] then return redis.error_reply('Migration lock lost') end ";
    private static final String BEGIN = CHECK_OWNER +
            "redis.call('SADD', KEYS[2], '') " +
            "return redis.call('SMEMBERS', KEYS[2])";
    private static final String AUTHORIZE = CHECK_OWNER +
            "return redis.call('SADD', KEYS[2], ARGV[2])";
    private static final String CHECK_PERMIT =
            // Older Redis versions require effects replication before a script can use TIME and write.
            "if redis.replicate_commands then redis.replicate_commands() end " +
            "if redis.call('GET', KEYS[2]) ~= ARGV[1] then return redis.error_reply('Migration permit revoked') end " +
            "redis.call('PERSIST', KEYS[2]) ";
    private static final String COMMIT = CHECK_OWNER +
            "redis.call('SET', KEYS[2], ARGV[2]) " +
            "return redis.call('DEL', KEYS[3])";

    private final RedisAPI redis;
    private final MigrationLease lease;
    private final String pendingKey;
    private final String doneKey;
    private final String permitPrefix;
    private final String runId = UUID.randomUUID().toString();
    private final Map<String, Future<Void>> permits = new ConcurrentHashMap<>();

    MigrationWriteGuard(RedisAPI redis, MigrationLease lease, String pendingKey, String doneKey, String permitPrefix) {
        this.redis = redis;
        this.lease = lease;
        this.pendingKey = pendingKey;
        this.doneKey = doneKey;
        this.permitPrefix = permitPrefix;
    }

    Future<Void> begin() {
        return checkLease().compose(v -> redis.eval(List.of(BEGIN, "2", lease.lockKey(), pendingKey, lease.token())))
                .compose(previous -> {
                    List<String> stale = new ArrayList<>();
                    for (Response item : previous) {
                        // The empty member keeps the pending marker alive even before the first data write.
                        if (!item.toString().isEmpty()) {
                            stale.add(permitPrefix + item);
                        }
                    }
                    return revoke(stale);
                });
    }

    /** The script receives the destination in KEYS[1] and the data arguments starting at ARGV[2]. */
    Future<Response> write(String key, String script, List<String> arguments) {
        return write(key, null, script, arguments);
    }

    /** A resource and its optional expiry index share a slot and the same write permit. */
    Future<Response> write(String key, String expiryIndex, String script, List<String> arguments) {
        String suffix = runId + ":{" + slotTag(key) + "}";
        String permit = permitPrefix + suffix;
        return checkLease()
                .compose(v -> permits.computeIfAbsent(permit, this::open))
                .compose(v -> redis.eval(List.of(AUTHORIZE, "2", lease.lockKey(), pendingKey, lease.token(), suffix)))
                .compose(v -> {
                    List<String> args = new ArrayList<>(6 + arguments.size());
                    Collections.addAll(args, CHECK_PERMIT + script, expiryIndex == null ? "2" : "3", key, permit);
                    if (expiryIndex != null) {
                        args.add(expiryIndex);
                    }
                    args.add(lease.token());
                    args.addAll(arguments);
                    return checkLease().compose(ignored -> redis.eval(args));
                });
    }

    private Future<Void> open(String permit) {
        // Expire an orphaned SET if the worker dies before authorization. The first guarded write
        // makes it persistent, so a long migration does not need a separate refresh per slot.
        return redis.set(List.of(permit, lease.token(), "NX", "PX", "60000")).compose(result ->
                result == null ? Future.failedFuture("Migration permit already exists") : Future.succeededFuture());
    }

    private Future<Void> checkLease() {
        return lease.isHeld() ? Future.succeededFuture() : Future.failedFuture("Migration lock is no longer held");
    }

    private Future<Void> revoke(List<String> keys) {
        return ClusterPartitionMigrationTask.forEachBatched(keys, key -> redis.del(List.of(key)).mapEmpty());
    }

    Future<Void> revokePermits() {
        return revoke(new ArrayList<>(permits.keySet()));
    }

    Future<Void> commit(String completion) {
        return checkLease()
                .compose(v -> redis.eval(List.of(COMMIT, "3", lease.lockKey(), doneKey, pendingKey,
                        lease.token(), completion)))
                .mapEmpty();
    }

    private static String slotTag(String key) {
        int open = key.indexOf('{');
        int close = key.indexOf('}', open + 1);
        // Redis hashes the whole key for the untagged partition registry.
        return open >= 0 && close > open + 1 ? key.substring(open + 1, close) : key;
    }
}
