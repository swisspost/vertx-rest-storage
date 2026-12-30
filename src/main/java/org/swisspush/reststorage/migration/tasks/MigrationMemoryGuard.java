package org.swisspush.reststorage.migration.tasks;

import io.vertx.core.Future;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.redis.client.RedisAPI;
import io.vertx.redis.client.Response;
import org.swisspush.reststorage.redis.DefaultRedisProvider;
import org.swisspush.reststorage.redis.RedisProvider;
import org.swisspush.reststorage.util.ModuleConfiguration;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static java.lang.Math.addExact;
import static java.lang.Math.multiplyExact;
import static java.util.Objects.requireNonNullElse;

/**
 * One read-only capacity plan per migration attempt. Account for the full new layout, even for
 * replacements. Space above the usage ceiling stays available for the original service on fallback.
 * Never change server configuration, remove target data or count host RAM as available Redis memory.
 */
final class MigrationMemoryGuard {
    // Includes the lease, journal header, registry, completion record and small command buffers.
    private static final long FIXED_BYTES = 64 * 1024;

    static final class Settings {
        final int usagePercent;
        final int marginPercent;
        final long batchBytes;
        final long budgetBytes;

        Settings(ModuleConfiguration config) {
            usagePercent = requireNonNullElse(config.getClusterMigrationMaxMemoryUsagePercent(), 85);
            marginPercent = requireNonNullElse(config.getClusterMigrationMemorySafetyMarginPercent(), 25);
            batchBytes = requireNonNullElse(config.getClusterMigrationMaxBatchBytes(), 16L * 1024 * 1024);
            budgetBytes = requireNonNullElse(config.getClusterMigrationMemoryBudgetBytes(), 0L);
            if (usagePercent < 1 || usagePercent >= 100) {
                throw new IllegalArgumentException("clusterMigrationMaxMemoryUsagePercent must be 1 to 99");
            }
            if (marginPercent < 0 || marginPercent > 1000) {
                throw new IllegalArgumentException("clusterMigrationMemorySafetyMarginPercent must be 0 to 1000");
            }
            if (batchBytes <= 0 || budgetBytes < 0) {
                throw new IllegalArgumentException("clusterMigrationMaxBatchBytes must be positive and "
                        + "clusterMigrationMemoryBudgetBytes must be non-negative");
            }
        }
    }

    private final Settings settings;
    private final Map<String, Primary> primaries = new LinkedHashMap<>();
    private final String[] owners;
    private final RedisAPI target;
    private long largestKeyBytes;
    private long largestIndexEntryBytes;

    private MigrationMemoryGuard(Settings settings, RedisProvider provider, RedisAPI target, Response slots) {
        this.settings = settings;
        this.target = target;
        if (slots == null) {
            owners = null;
            primaries.put("standalone", new Primary("standalone", null));
            return;
        }
        owners = MigrationTopology.owners(slots);
        MigrationTopology.primaryConnections(provider, slots)
                .forEach((id, direct) -> primaries.put(id, new Primary(id, direct)));
    }

    static Future<MigrationMemoryGuard> discover(Settings settings, RedisProvider provider, RedisAPI target) {
        return MigrationTopology.slots(target).map(slots -> new MigrationMemoryGuard(settings, provider, target, slots));
    }

    // Redis Cluster hashes the first {...} pair if non-empty, otherwise the whole key (CRC16/XMODEM).
    static int slot(String key) {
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
        return crc % MigrationTopology.SLOT_COUNT;
    }

    private Primary owner(String key) {
        return primaries.get(owners == null ? "standalone" : owners[slot(key)]);
    }

    static long size(String value) {
        return value.getBytes(StandardCharsets.UTF_8).length;
    }

    void addBatch(List<ClusterPartitionMigrationTask.SourceKey> batch) {
        Map<Primary, Long> transfer = new HashMap<>();
        for (ClusterPartitionMigrationTask.SourceKey key : batch) {
            largestKeyBytes = Math.max(largestKeyBytes, key.bytes);
            // MEMORY USAGE includes the source name. Allow for a longer name, TTL and hash table growth.
            Primary node = owner(key.target);
            node.add(addExact(key.bytes, 256 + size(key.target)));
            transfer.merge(node, key.bytes, Math::addExact);
        }
        transfer.forEach((node, bytes) -> node.largestBatch = Math.max(node.largestBatch, bytes));
    }

    void addExpiry(String index, long bytes) {
        largestIndexEntryBytes = Math.max(largestIndexEntryBytes, bytes);
        owner(index).add(512 + bytes);
    }

    void addPartition(String tag, String registry, String journal) {
        long bytes = size(tag);
        largestIndexEntryBytes = Math.max(largestIndexEntryBytes, bytes);
        owner(registry).add(128 + bytes);
        owner(journal).add(256 + bytes);
        owner("{" + tag + "}").add(512 + bytes + size(journal));
    }

    private static long percentage(long bytes, int percent) {
        return addExact(multiplyExact(bytes / 100, percent), (bytes % 100) * percent / 100);
    }

    /** Reserve temporary space for the hex request and Lua's decoded DUMP as well as the stored value. */
    private long peakTransfer(Primary primary) {
        return multiplyExact(3L, Math.min(primary.largestBatch, settings.batchBytes));
    }

    JsonObject report() {
        JsonArray nodes = new JsonArray();
        JsonArray reasons = new JsonArray();
        if (largestKeyBytes > settings.batchBytes) {
            reasons.add("A source key exceeds clusterMigrationMaxBatchBytes");
        }
        if (largestIndexEntryBytes > settings.batchBytes) {
            reasons.add("An expiry or partition entry exceeds clusterMigrationMaxBatchBytes");
        }
        for (Primary node : primaries.values()) {
            long estimated = addExact(node.estimate, percentage(node.estimate, settings.marginPercent));
            long projected = addExact(node.used, addExact(estimated, peakTransfer(node)));
            node.evaluate(projected, reasons);
            nodes.add(new JsonObject().put("primary", node.id).put("usedMemoryBytes", node.used)
                    .put("maxMemoryBytes", node.max).put("policy", node.policy).put("evictedKeys", node.evicted)
                    .put("budgetBytes", node.budget).put("reserveBytes", node.budget - node.ceiling)
                    .put("estimatedAdditionalBytes", estimated).put("peakTransferBytes", peakTransfer(node))
                    .put("projectedPeakBytes", projected).put("ceilingBytes", node.ceiling));
        }
        return new JsonObject().put("safeToMigrate", reasons.isEmpty()).put("reasons", reasons)
                .put("maxMemoryUsagePercent", settings.usagePercent).put("safetyMarginPercent", settings.marginPercent)
                .put("maxBatchBytes", settings.batchBytes).put("largestKeyBytes", largestKeyBytes).put("primaries", nodes);
    }

    private static void requireSafe(JsonArray reasons) {
        if (!reasons.isEmpty()) {
            throw new IllegalStateException("Unsafe Redis migration: " + reasons.encode());
        }
    }

    /** Snapshot before discovery and re-read after planning and again after acquiring the lock. */
    Future<Void> checkPlan() {
        return refresh().map(v -> {
            requireSafe(report().getJsonArray("reasons"));
            return null;
        });
    }

    /** Re-sample every primary before submitting the next group of writes and before committing. */
    Future<Void> checkBatch(Map<String, Long> writes) {
        Map<Primary, Long> batch = new HashMap<>();
        writes.forEach((key, bytes) -> batch.merge(owner(key), bytes, Math::addExact));
        return refresh().map(v -> {
            JsonArray reasons = new JsonArray();
            for (Primary node : primaries.values()) {
                long bytes = batch.getOrDefault(node, 0L);
                long cost = addExact(FIXED_BYTES, addExact(multiplyExact(bytes, 4), percentage(bytes, settings.marginPercent)));
                node.evaluate(addExact(node.used, cost), reasons);
            }
            requireSafe(reasons);
            return null;
        });
    }

    Future<Void> refresh() {
        List<Future<?>> checks = new ArrayList<>();
        if (owners != null) {
            checks.add(target.cluster(List.of("SLOTS")).map(slots -> {
                if (!Arrays.equals(owners, MigrationTopology.owners(slots))) {
                    throw new IllegalStateException("Redis slot ownership changed during migration");
                }
                return null;
            }));
        }
        for (Primary primary : primaries.values()) {
            checks.add(primary.sample());
        }
        return Future.join(checks).mapEmpty();
    }

    Future<Void> close() {
        List<Future<?>> closing = new ArrayList<>();
        for (Primary node : primaries.values()) {
            if (node.direct != null) {
                closing.add(node.direct.close());
            }
        }
        return Future.join(closing).mapEmpty();
    }

    private static Map<String, String> fields(Response info) {
        Map<String, String> fields = new HashMap<>();
        info.toString().lines().forEach(line -> {
            int delimiter = line.indexOf(':');
            if (delimiter > 0) {
                fields.put(line.substring(0, delimiter), line.substring(delimiter + 1).trim());
            }
        });
        return fields;
    }

    private static long number(Map<String, String> fields, String name) {
        String value = fields.get(name);
        long number = value == null ? -1 : Long.parseLong(value);
        if (number < 0) {
            throw new IllegalStateException("Missing or invalid Redis INFO field " + name);
        }
        return number;
    }

    private final class Primary {
        final String id;
        final DefaultRedisProvider direct;
        long estimate = FIXED_BYTES;
        long largestBatch;
        String runId;
        String policy;
        long used;
        long max;
        long budget;
        long ceiling;
        long evicted;

        Primary(String id, DefaultRedisProvider direct) {
            this.id = id;
            this.direct = direct;
        }

        void add(long bytes) {
            estimate = addExact(estimate, bytes);
        }

        Future<Void> sample() {
            Future<RedisAPI> connection = direct == null ? Future.succeededFuture(target) : direct.redis();
            return connection.compose(api -> {
                if (owners == null || runId != null) {
                    return api.info(List.of());
                }
                return MigrationTopology.verifyPrimary(api, id).compose(primary -> primary.info(List.of()));
            }).map(response -> {
                Map<String, String> info = fields(response);
                String currentId = info.get("run_id");
                long currentEvictions = number(info, "evicted_keys");
                if (currentId == null || currentId.isBlank() || !"master".equals(info.get("role"))) {
                    throw new IllegalStateException("Cannot identify a writable Redis primary for " + id);
                }
                if (runId != null && (!runId.equals(currentId) || evicted != currentEvictions)) {
                    throw new IllegalStateException("Redis primary changed or evicted_keys changed during migration: " + id);
                }
                runId = currentId;
                evicted = currentEvictions;
                used = number(info, "used_memory");
                max = number(info, "maxmemory");
                policy = info.get("maxmemory_policy");
                budget = max == 0 ? settings.budgetBytes : max;
                if (settings.budgetBytes > 0) {
                    budget = Math.min(budget, settings.budgetBytes);
                }
                ceiling = percentage(budget, settings.usagePercent);
                return null;
            });
        }

        void evaluate(long projected, JsonArray reasons) {
            if (!"noeviction".equals(policy)) {
                reasons.add(id + " requires maxmemory-policy noeviction (found " + policy + ")");
            }
            if (budget == 0) {
                reasons.add(id + " has maxmemory=0. Set clusterMigrationMemoryBudgetBytes for each primary");
            } else if (projected > ceiling) {
                reasons.add(id + " would use " + projected + " bytes, exceeding the " + ceiling
                        + " byte migration ceiling including fallback reserve");
            }
        }
    }
}
