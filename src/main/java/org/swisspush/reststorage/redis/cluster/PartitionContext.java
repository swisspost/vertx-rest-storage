package org.swisspush.reststorage.redis.cluster;

/**
 * Holds the (possibly Redis Cluster hash-tagged) key and expirable-set name to use for one
 * storage operation, plus the raw partition tag (for partition registry bookkeeping).
 *
 * <p>This is the core building block of the path-based Redis Cluster partitioning used by
 * {@link RedisClusterStorage} ({@code storageType: "rediscluster"}): wrapping the
 * first path segment of an encoded resource path in a Redis Cluster
 * <a href="https://redis.io/docs/latest/operations/cluster-tuning/#hash-tags">hash tag</a>
 * (e.g. {@code :project:server:test} becomes {@code :{project}:server:test}) makes all keys
 * derived from that path (resources, collections, locks, and its portion of the expirable set)
 * hash to the same Redis Cluster slot, so multi-key Lua scripts stay cluster-safe without any
 * change to the Lua scripts themselves.</p>
 *
 * <p>Instances are typically obtained via {@link #forPath(String, String)}. This class
 * is public so other modules (e.g. custom {@code Storage} implementations, tooling, or migration
 * scripts) can reuse the exact same partitioning/tagging logic used internally by
 * {@link RedisClusterStorage}.</p>
 */
public final class PartitionContext {

    /** The path segment separator used by {@code RedisStorage.encodePath(String)}. */
    public static final String PATH_SEP = ":";

    public static final String INVALID_PATH = "Cluster paths must be absolute without repeated leading slashes";

    /** The empty path and "/" both denote root. All other paths start with exactly one slash. */
    public static boolean invalidPath(String path) {
        return !path.isEmpty() && (!path.startsWith("/") || path.startsWith("//"));
    }

    // Redis Cluster hash tags use the *first* '{' and the first following '}' in the key to
    // determine the slot, so a raw path segment's own literal '{'/'}' characters cannot be embedded
    // verbatim inside our synthetic hash tag - and must not simply be discarded either (two distinct
    // segments differing only by such characters, e.g. "foo" and "fo{o}", would otherwise reduce to
    // the identical tag "foo" and collide onto the very same Redis key, silently overwriting data).
    // Instead they are escaped using a genuinely injective (JSON-Pointer-style) scheme: the escape
    // marker itself is escaped first, so no raw input - including input that happens to already
    // contain the escape marker character - can ever collide with another raw segment's escaped
    // output. A naive fixed one-for-one character substitution (e.g. always replacing '{' with some
    // placeholder character) would NOT have this guarantee, since a raw segment containing that
    // literal placeholder character would then collide with an unrelated segment whose brace got
    // replaced by it.
    private static final char ESCAPE_MARKER = '\u00A6'; // ¦

    private final String key;
    private final String expirableSetKey;
    private final String tag;
    private final boolean topLevel;

    public PartitionContext(String key, String expirableSetKey, String tag) {
        this(key, expirableSetKey, tag, false);
    }

    public PartitionContext(String key, String expirableSetKey, String tag, boolean topLevel) {
        this.key = key;
        this.expirableSetKey = expirableSetKey;
        this.tag = tag;
        this.topLevel = topLevel;
    }

    /**
     * The (possibly hash-tagged) key to send as {@code KEYS[1]} to the storage Lua scripts.
     */
    public String getKey() {
        return key;
    }

    /**
     * The (possibly hash-tagged) name of the {@code expirableSet} to use for this operation.
     */
    public String getExpirableSetKey() {
        return expirableSetKey;
    }

    /**
     * The raw partition tag (e.g. {@code project}), or {@code null} when no partitioning
     * applies to this operation (the path has no partition-able segment, i.e. root).
     */
    public String getTag() {
        return tag;
    }

    /**
     * True when this operation's key is targeting exactly a partition's top-level segment - i.e. the
     * tagged key is {@code :{tag}} with no further path suffix - as opposed to some
     * deeper resource nested under that partition. Only meaningful when {@link #getTag()} is non-null;
     * always {@code false} when the path has no partition-able segment.
     *
     * <p>This is a structural check (based on where the raw first path segment actually ends in the
     * original encoded path), not a string heuristic on the resulting key - unlike e.g. checking
     * whether {@link #getKey()} ends with {@code '}'}, which would wrongly also match ordinary nested
     * resources whose own last path segment happens to literally end in {@code '}'}
     * (e.g. {@code /project/name}}).</p>
     */
    public boolean isTopLevel() {
        return topLevel;
    }

    /**
     * Derives a tag from a plain encoded path. Braces in the first segment are always literal, including
     * when they wrap the entire name. Only keys produced by the cluster layout contain a Redis hash tag.
     */
    public static String derivePartitionTag(String encodedPath) {
        String segment = firstSegment(encodedPath);
        return segment.isEmpty() ? null : escapeBraces(segment);
    }

    /** Reads a tag from a cluster key that has already been encoded by {@link #forPath}. */
    public static String tagOfKey(String key) {
        String segment = firstSegment(key);
        if (segment.isEmpty()) {
            return null;
        }
        if (!isSingleWrappedInBraces(segment)) {
            throw new IllegalArgumentException("Expected a tagged cluster key");
        }
        return segment.substring(1, segment.length() - 1);
    }

    private static String firstSegment(String key) {
        if (key.startsWith(PATH_SEP + PATH_SEP)) {
            // An empty first segment creates an untagged ancestor. Collapsing it could overwrite a distinct key.
            throw new IllegalArgumentException("Repeated leading separators in cluster path " + key);
        }
        int start = key.startsWith(PATH_SEP) ? PATH_SEP.length() : 0;
        int end = key.indexOf(PATH_SEP, start);
        return key.substring(start, end < 0 ? key.length() : end);
    }

    /**
     * Escapes {@code '{'}, {@code '}'} and any literal occurrence of {@link #ESCAPE_MARKER} itself
     * using a JSON-Pointer-style scheme ({@code ~0}/{@code ~1}/{@code ~2}-equivalent, here using
     * {@link #ESCAPE_MARKER} as the marker instead of {@code '~'}). Escaping the marker character
     * first (before using it to encode braces) is what makes this scheme genuinely injective - no two
     * distinct raw segments can ever produce the same escaped output, regardless of what characters
     * the raw segment happens to already contain. A naive fixed one-for-one character substitution
     * (replacing '{'/'}' directly with fixed placeholder characters, without also escaping literal
     * occurrences of those placeholders) would NOT have this guarantee.
     */
    private static String escapeBraces(String segment) {
        StringBuilder sb = new StringBuilder(segment.length());
        for (int i = 0; i < segment.length(); i++) {
            char c = segment.charAt(i);
            if (c == ESCAPE_MARKER) {
                sb.append(ESCAPE_MARKER).append('0');
            } else if (c == '{') {
                sb.append(ESCAPE_MARKER).append('1');
            } else if (c == '}') {
                sb.append(ESCAPE_MARKER).append('2');
            } else {
                sb.append(c);
            }
        }
        return sb.toString();
    }

    /**
     * Inverse of {@link #escapeBraces(String)}: recovers the original raw path segment from an escaped
     * partition tag (e.g. as stored in the partition registry), so it can be displayed as the correct
     * resource name (e.g. in a root collection listing) instead of the internal escaped form.
     *
     * <p>Package-private (rather than private) so {@link RedisClusterStorage} can use it directly when turning
     * a registered partition tag back into the resource name to display, without duplicating the escape
     * scheme's decoding logic.</p>
     */
    static String unescapeBraces(String tag) {
        StringBuilder sb = new StringBuilder(tag.length());
        for (int i = 0; i < tag.length(); i++) {
            char c = tag.charAt(i);
            if (c == ESCAPE_MARKER && i + 1 < tag.length()) {
                char next = tag.charAt(i + 1);
                if (next == '0') {
                    sb.append(ESCAPE_MARKER);
                    i++;
                    continue;
                } else if (next == '1') {
                    sb.append('{');
                    i++;
                    continue;
                } else if (next == '2') {
                    sb.append('}');
                    i++;
                    continue;
                }
            }
            sb.append(c);
        }
        return sb.toString();
    }

    /**
     * Inverse of the key tagging done by {@link #forPath(String, String)}: turns a hash-tagged key (e.g.
     * {@code :{project}:server:test}) back into the encoded path it stands for ({@code :project:server:test}).
     * A key without hash tag is returned unchanged.
     */
    static String untagKey(String key) {
        int leadingSeps = 0;
        while (key.startsWith(PATH_SEP, leadingSeps)) {
            leadingSeps += PATH_SEP.length();
        }
        int segmentEnd = key.indexOf(PATH_SEP, leadingSeps);
        if (segmentEnd == -1) {
            segmentEnd = key.length();
        }
        String segment = key.substring(leadingSeps, segmentEnd);
        if (!isSingleWrappedInBraces(segment)) {
            return key;
        }
        return key.substring(0, leadingSeps) + unescapeBraces(segment.substring(1, segment.length() - 1))
                + key.substring(segmentEnd);
    }

    /** Checks the syntax of a stored cluster tag. */
    private static boolean isSingleWrappedInBraces(String segment) {
        if (segment.length() < 3 || segment.charAt(0) != '{' || segment.charAt(segment.length() - 1) != '}') {
            return false;
        }
        String inner = segment.substring(1, segment.length() - 1);
        return inner.indexOf('{') == -1 && inner.indexOf('}') == -1;
    }

    /**
     * Builds the {@link PartitionContext} to use for one storage operation on the given encoded path.
     *
     * The root has no partition tag. Cluster storage handles root listings and deletes via the registry.
     * An empty first segment before another separator is ambiguous and fails migration preflight.
     *
     * @param encodedPath  the plain resource path with encoded separators (e.g. {@code :project:server:test})
     * @param expirableSet the (untagged, global) expirable-set key configured for this storage
     */
    public static PartitionContext forPath(String encodedPath, String expirableSet) {
        if (!encodedPath.isEmpty() && !encodedPath.startsWith(PATH_SEP)) {
            throw new IllegalArgumentException("Missing leading separator in cluster path " + encodedPath);
        }
        String tag = derivePartitionTag(encodedPath);
        if (tag == null) {
            return new PartitionContext(encodedPath, expirableSet, null);
        }
        // Escaping braces can change the length of the segment.
        int segmentEnd = encodedPath.indexOf(PATH_SEP, PATH_SEP.length());
        if (segmentEnd == -1) {
            segmentEnd = encodedPath.length();
        }
        String taggedKey = PATH_SEP + "{" + tag + "}" + encodedPath.substring(segmentEnd);
        String taggedExpirableSet = expirableSet + ":{" + tag + "}";
        boolean topLevel = segmentEnd == encodedPath.length();
        return new PartitionContext(taggedKey, taggedExpirableSet, tag, topLevel);
    }
}
