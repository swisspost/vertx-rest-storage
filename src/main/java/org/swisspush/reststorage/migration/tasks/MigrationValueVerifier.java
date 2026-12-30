package org.swisspush.reststorage.migration.tasks;

import io.vertx.core.Future;
import io.vertx.core.buffer.Buffer;
import io.vertx.redis.client.RedisAPI;
import io.vertx.redis.client.Response;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

/** DUMP encodings can differ across Redis versions, and hash/set iteration order can change on RESTORE. */
final class MigrationValueVerifier {
    private MigrationValueVerifier() { }

    static Future<Boolean> sameValue(RedisAPI source, String from, RedisAPI target, String to) {
        return source.type(from).compose(type -> {
            String kind = type.toString();
            return Future.join(value(source, from, kind), value(target, to, kind))
                    .map(values -> values.resultAt(0).equals(values.resultAt(1)));
        });
    }

    private static Future<Object> value(RedisAPI api, String key, String kind) {
        switch (kind) {
            case "string":
                return api.get(key).map(Response::toBuffer);
            case "list":
                return api.lrange(key, "0", "-1").map(MigrationValueVerifier::elements);
            case "set":
                return api.smembers(key).map(items -> new HashSet<>(elements(items)));
            case "hash":
                return api.hgetall(key).map(MigrationValueVerifier::hash);
            case "zset":
                return api.zrange(List.of(key, "0", "-1", "WITHSCORES")).map(MigrationValueVerifier::sortedSet);
            default:
                return Future.failedFuture("Cannot verify differing Redis DUMPs for type " + kind);
        }
    }

    private static List<Buffer> elements(Response items) {
        List<Buffer> result = new ArrayList<>(items.size());
        for (Response item : items) {
            result.add(item.toBuffer());
        }
        return result;
    }

    private static Map<Buffer, Buffer> hash(Response items) {
        Map<Buffer, Buffer> fields = new HashMap<>();
        if (items.isMap()) {
            for (String name : items.getKeys()) {
                fields.put(Buffer.buffer(name), items.get(name).toBuffer());
            }
        } else {
            for (int i = 0; i < items.size(); i += 2) {
                fields.put(items.get(i).toBuffer(), items.get(i + 1).toBuffer());
            }
        }
        return fields;
    }

    private static Map<Buffer, Double> sortedSet(Response items) {
        Map<Buffer, Double> scores = new HashMap<>();
        for (int i = 0; i < items.size(); i++) {
            Response member = items.get(i);
            if (member.isArray()) {
                scores.put(member.get(0).toBuffer(), member.get(1).toDouble());
            } else {
                scores.put(member.toBuffer(), items.get(++i).toDouble());
            }
        }
        return scores;
    }
}
