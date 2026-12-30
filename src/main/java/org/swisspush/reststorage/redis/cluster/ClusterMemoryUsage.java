package org.swisspush.reststorage.redis.cluster;

import io.vertx.core.Future;
import io.vertx.redis.client.RedisAPI;
import io.vertx.redis.client.Response;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.swisspush.reststorage.redis.RedisProvider;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

/** A single sampling interval's slot map and per-primary memory readings, published together. */
final class ClusterMemoryUsage {
    private static final Logger log = LoggerFactory.getLogger(ClusterMemoryUsage.class);
    static final ClusterMemoryUsage EMPTY = new ClusterMemoryUsage(null, Map.of());

    private final String[] owners;
    private final Map<String, Optional<Float>> readings;

    private ClusterMemoryUsage(String[] owners, Map<String, Optional<Float>> readings) {
        this.owners = owners;
        this.readings = readings;
    }

    Optional<Float> forKey(String key) {
        return owners == null ? maximum() : readings.get(owners[RedisClusterTopology.slot(key)]);
    }

    Optional<Float> maximum() {
        return readings.values().stream().flatMap(Optional::stream).max(Float::compare);
    }

    static Future<ClusterMemoryUsage> sample(RedisProvider provider,
                                             Function<RedisAPI, Future<Optional<Float>>> read) {
        return provider.redis().compose(api -> RedisClusterTopology.slots(api).compose(slots -> {
            if (slots == null) {
                // The cluster layout is also supported on a standalone Redis.
                return read.apply(api).map(value -> new ClusterMemoryUsage(null, Map.of("standalone", value)));
            }
            return samplePrimaries(provider, api, slots, read);
        }));
    }

    private static Future<ClusterMemoryUsage> samplePrimaries(RedisProvider provider, RedisAPI api, Response slots,
                                                             Function<RedisAPI, Future<Optional<Float>>> read) {
        String[] owners = RedisClusterTopology.owners(slots);
        Map<String, Future<Optional<Float>>> samples = new HashMap<>();
        RedisClusterTopology.primaryConnections(provider, slots).forEach((id, direct) -> {
            Future<RedisAPI> connection = direct == null ? Future.succeededFuture(api) : direct.redis();
            Future<Optional<Float>> sample = connection.compose(node -> RedisClusterTopology.verifyPrimary(node, id))
                    .compose(read);
            if (direct != null) {
                sample = sample.eventually(direct::close);
            }
            samples.put(id, sample.recover(error -> {
                log.warn("Unable to sample Redis primary {}", id, error);
                return Future.succeededFuture(Optional.empty());
            }));
        });
        return Future.join(new ArrayList<>(samples.values())).compose(v -> api.cluster(List.of("SLOTS"))).map(current -> {
            if (!Arrays.equals(owners, RedisClusterTopology.owners(current))) {
                throw new IllegalStateException("Redis slot ownership changed during memory sampling");
            }
            Map<String, Optional<Float>> readings = new HashMap<>();
            samples.forEach((id, sample) -> readings.put(id, sample.result()));
            return new ClusterMemoryUsage(owners, readings);
        });
    }
}
