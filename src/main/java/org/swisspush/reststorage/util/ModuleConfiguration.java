package org.swisspush.reststorage.util;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.redis.client.RedisClientType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Utility class to configure the RestStorageModule.
 *
 * @author https://github.com/mcweba [Marc-Andre Weber]
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class ModuleConfiguration {

    private static final Logger log = LoggerFactory.getLogger(ModuleConfiguration.class);
    public enum StorageType {
        // new values go to the end: the ordinal is accepted as numeric configuration value
        filesystem, redis, s3, rediscluster
    }

    private static final String DEFAULT_HOSTNAME_VERIFICATION_ALGORITHM = "";

    /*
     * Default Redis key prefixes. storageType rediscluster uses its own key namespace, so its keys never mix with
     * the ones of storageType redis (e.g. when switching the key layout of a single Redis).
     */
    private static final String EXPIRABLE_PREFIX = "expirablePrefix";
    private static final String RESOURCES_PREFIX = "resourcesPrefix";
    private static final String COLLECTIONS_PREFIX = "collectionsPrefix";
    private static final String DELTA_RESOURCES_PREFIX = "deltaResourcesPrefix";
    private static final String DELTA_ETAGS_PREFIX = "deltaEtagsPrefix";
    private static final String LOCK_PREFIX = "lockPrefix";
    private static final Map<String, String> DEFAULT_PREFIXES = Map.of(
            EXPIRABLE_PREFIX, "rest-storage:expirable",
            RESOURCES_PREFIX, "rest-storage:resources",
            COLLECTIONS_PREFIX, "rest-storage:collections",
            DELTA_RESOURCES_PREFIX, "delta:resources",
            DELTA_ETAGS_PREFIX, "delta:etags",
            LOCK_PREFIX, "rest-storage:locks");
    private static final Map<String, String> CLUSTER_DEFAULT_PREFIXES = Map.of(
            EXPIRABLE_PREFIX, "rest-storage:cluster:expirable",
            RESOURCES_PREFIX, "rest-storage:cluster:resources",
            COLLECTIONS_PREFIX, "rest-storage:cluster:collections",
            DELTA_RESOURCES_PREFIX, "delta:cluster:resources",
            DELTA_ETAGS_PREFIX, "delta:cluster:etags",
            LOCK_PREFIX, "rest-storage:cluster:locks");

    private String identifier = "main";
    private String root = ".";
    private StorageType storageType = StorageType.filesystem;
    private int port = 8989;
    private boolean httpRequestHandlerEnabled = true;
    private boolean httpRequestHandlerAuthenticationEnabled = false;
    private String httpRequestHandlerUsername;
    private String httpRequestHandlerPassword;
    private String prefix = "";
    private String storageAddress = "resource-storage";
    private Map<String, String> editorConfig = null;
    private List<String> redisHosts = Collections.singletonList("localhost");
    private List<Integer> redisPorts = Collections.singletonList(6379);
    private boolean redisEnableTls;
    private boolean ssl = false;
    private boolean trustAll = false;
    private String hostnameVerificationAlgorithm = DEFAULT_HOSTNAME_VERIFICATION_ALGORITHM;
    private RedisClientType redisClientType = RedisClientType.STANDALONE;
    private Map<String, Object> clusterMigrationSource = null;
    private boolean clusterMigrationDryRun;
    private boolean clusterMigrationSourceStopped;
    private Integer clusterMigrationMaxMemoryUsagePercent;
    private Integer clusterMigrationMemorySafetyMarginPercent;
    private Long clusterMigrationMaxBatchBytes;
    private Long clusterMigrationMemoryBudgetBytes;

    /**
     * @deprecated Instance authentication is considered as legacy. With Redis from 6.x on the ACL authentication method should be used.
     */
    @Deprecated(since = "3.0.17")
    private String redisAuth = null;
    private String redisPublishMetrcisAddress = null;
    private String redisPublishMetrcisPrefix = "storage";
    private int redisPublishMetrcisRefreshPeriodSec = 10;
    private int redisReconnectAttempts = 0;
    private int redisReconnectDelaySec = 30;
    private int redisPoolRecycleTimeoutMs = 180_000;
    private int redisReadyCheckIntervalMs = -1;
    private String redisPassword = null;
    private String redisUser = null;
    private String expirablePrefix = null;
    private String resourcesPrefix = null;
    private String collectionsPrefix = null;
    private String deltaResourcesPrefix = null;
    private String deltaEtagsPrefix = null;
    private Integer resourceCleanupIntervalSec = null;
    private long resourceCleanupAmount = 100_000L;
    private String lockPrefix = null;
    private boolean confirmCollectionDelete = false;
    private boolean rejectStorageWriteOnLowMemory = false;
    private long freeMemoryCheckIntervalMs = 60_000L;
    private boolean return200onDeleteNonExisting = false;
    private int maxRedisConnectionPoolSize = 24;
    private int maxQueueWaiting = 24;
    private int maxRedisWaitingHandlers = 2048;
    private int maxStorageExpandSubresources = 1000;

    private String s3BucketName = null;
    private String awsS3Region = null;
    private String s3AccessKeyId = null;
    private String s3SecretAccessKey = null;
    private boolean s3UseTlsConnection = true;
    private boolean createBucketIfNotPresentYet = false;
    private boolean localS3 = false;
    private boolean useWebIdentityTokenFile = false;
    private String localS3Endpoint = null;
    private int localS3Port = 0;

    public ModuleConfiguration identifier(String identifier) {
        this.identifier = identifier;
        return this;
    }

    public ModuleConfiguration root(String root) {
        this.root = root;
        return this;
    }

    public ModuleConfiguration storageType(StorageType storageType) {
        this.storageType = storageType;
        return this;
    }

    public ModuleConfiguration storageTypeFromString(String storageType) throws IllegalArgumentException {
        this.storageType = StorageType.valueOf(storageType); // let it throw IAEx in case of unknown string value
        return this;
    }

    public ModuleConfiguration port(int port) {
        this.port = port;
        return this;
    }

    public ModuleConfiguration httpRequestHandlerEnabled(boolean httpRequestHandlerEnabled) {
        this.httpRequestHandlerEnabled = httpRequestHandlerEnabled;
        return this;
    }

    public ModuleConfiguration httpRequestHandlerAuthenticationEnabled(boolean httpRequestHandlerAuthenticationEnabled) {
        this.httpRequestHandlerAuthenticationEnabled = httpRequestHandlerAuthenticationEnabled;
        return this;
    }

    public ModuleConfiguration httpRequestHandlerUsername(String httpRequestHandlerUsername) {
        this.httpRequestHandlerUsername = httpRequestHandlerUsername;
        return this;
    }

    public ModuleConfiguration httpRequestHandlerPassword(String httpRequestHandlerPassword) {
        this.httpRequestHandlerPassword = httpRequestHandlerPassword;
        return this;
    }

    public ModuleConfiguration prefix(String prefix) {
        this.prefix = prefix;
        return this;
    }

    public ModuleConfiguration storageAddress(String storageAddress) {
        this.storageAddress = storageAddress;
        return this;
    }

    public ModuleConfiguration editorConfig(Map<String, String> editorConfig) {
        this.editorConfig = editorConfig;
        return this;
    }

    public ModuleConfiguration redisHost(String redisHost) {
        this.redisHosts = Collections.singletonList(redisHost);
        return this;
    }

    public ModuleConfiguration redisPort(int redisPort) {
        this.redisPorts = Collections.singletonList(redisPort);
        return this;
    }

    public ModuleConfiguration redisHosts(List<String> redisHosts) {
        this.redisHosts = redisHosts;
        return this;
    }

    public ModuleConfiguration redisPorts(List<Integer> redisPorts) {
        this.redisPorts = redisPorts;
        return this;
    }

    public ModuleConfiguration redisEnableTls(boolean redisEnableTls) {
        this.redisEnableTls = redisEnableTls;
        return this;
    }

    public ModuleConfiguration setSsl(boolean ssl) {
        this.ssl = ssl;
        return this;
    }

    public ModuleConfiguration setTrustAll(boolean trustAll) {
        this.trustAll = trustAll;
        return this;
    }

    public ModuleConfiguration setHostnameVerificationAlgorithm(String hostnameVerificationAlgorithm) {
        if(hostnameVerificationAlgorithm == null) {
            log.warn("hostnameVerificationAlgorithm can not be null!");
            this.hostnameVerificationAlgorithm = DEFAULT_HOSTNAME_VERIFICATION_ALGORITHM;
        } else {
            this.hostnameVerificationAlgorithm = hostnameVerificationAlgorithm;
        }
        return this;
    }

    public ModuleConfiguration redisClientType(RedisClientType redisClientType) {
        this.redisClientType = redisClientType;
        return this;
    }

    /**
     * The non-cluster Redis to copy pre-existing data from when starting with {@code storageType: "rediscluster"}
     * (see {@code ClusterPartitionMigrationTask}). Takes the same redis connection properties as this configuration
     * (e.g. {@code redisHosts}/{@code redisPorts} or {@code redisHost}/{@code redisPort}, {@code redisPassword},
     * {@code redisEnableTls}); everything not set is inherited from this configuration, except {@code redisClientType},
     * which defaults to {@code STANDALONE}. The key prefixes are the ones of this configuration for
     * {@code storageType: "redis"} (see {@link #toNonClusterKeyLayoutConfiguration()}), unless set here.
     */
    public ModuleConfiguration clusterMigrationSource(Map<String, Object> clusterMigrationSource) {
        this.clusterMigrationSource = clusterMigrationSource;
        return this;
    }

    /** Preview the cluster migration on startup without changing Redis or starting the storage service. */
    public ModuleConfiguration clusterMigrationDryRun(boolean dryRun) {
        this.clusterMigrationDryRun = dryRun;
        return this;
    }

    /** Operator confirmation for a live copy after a full stop of all plain-layout writers. */
    public ModuleConfiguration clusterMigrationSourceStopped(boolean stopped) {
        this.clusterMigrationSourceStopped = stopped;
        return this;
    }

    public ModuleConfiguration clusterMigrationMaxMemoryUsagePercent(int value) {
        this.clusterMigrationMaxMemoryUsagePercent = value;
        return this;
    }

    public ModuleConfiguration clusterMigrationMemorySafetyMarginPercent(int value) {
        this.clusterMigrationMemorySafetyMarginPercent = value;
        return this;
    }

    public ModuleConfiguration clusterMigrationMaxBatchBytes(long value) {
        this.clusterMigrationMaxBatchBytes = value;
        return this;
    }

    public ModuleConfiguration clusterMigrationMemoryBudgetBytes(long value) {
        this.clusterMigrationMemoryBudgetBytes = value;
        return this;
    }

    public ModuleConfiguration redisReconnectAttempts(int redisReconnectAttempts) {
        this.redisReconnectAttempts = redisReconnectAttempts;
        return this;
    }

    public ModuleConfiguration redisReconnectDelaySec(int redisReconnectDelaySec) {
        this.redisReconnectDelaySec = redisReconnectDelaySec;
        return this;
    }

    public ModuleConfiguration redisPoolRecycleTimeoutMs(int redisPoolRecycleTimeoutMs) {
        this.redisPoolRecycleTimeoutMs = redisPoolRecycleTimeoutMs;
        return this;
    }

    public ModuleConfiguration redisReadyCheckIntervalMs(int redisReadyCheckIntervalMs) {
        this.redisReadyCheckIntervalMs = redisReadyCheckIntervalMs;
        return this;
    }

    @Deprecated(since = "3.0.17")
    public ModuleConfiguration redisAuth(String redisAuth) {
        this.redisAuth = redisAuth;
        return this;
    }

    public ModuleConfiguration redisPublishMetrcisAddress(String redisPublishMetrcisAddress) {
        this.redisPublishMetrcisAddress = redisPublishMetrcisAddress;
        return this;
    }

    public ModuleConfiguration redisPublishMetrcisPrefix(String redisPublishMetrcisPrefix) {
        this.redisPublishMetrcisPrefix = redisPublishMetrcisPrefix;
        return this;
    }

    public ModuleConfiguration redisPublishMetrcisRefreshPeriodSec(int redisPublishMetrcisRefreshPeriodSec) {
        this.redisPublishMetrcisRefreshPeriodSec = redisPublishMetrcisRefreshPeriodSec;
        return this;
    }

    public ModuleConfiguration redisPassword(String redisPassword) {
        this.redisPassword = redisPassword;
        return this;
    }

    public ModuleConfiguration redisUser(String redisUser) {
        this.redisUser = redisUser;
        return this;
    }

    public ModuleConfiguration expirablePrefix(String expirablePrefix) {
        this.expirablePrefix = expirablePrefix;
        return this;
    }

    public ModuleConfiguration resourcesPrefix(String resourcesPrefix) {
        this.resourcesPrefix = resourcesPrefix;
        return this;
    }

    public ModuleConfiguration collectionsPrefix(String collectionsPrefix) {
        this.collectionsPrefix = collectionsPrefix;
        return this;
    }

    public ModuleConfiguration deltaResourcesPrefix(String deltaResourcesPrefix) {
        this.deltaResourcesPrefix = deltaResourcesPrefix;
        return this;
    }

    public ModuleConfiguration deltaEtagsPrefix(String deltaEtagsPrefix) {
        this.deltaEtagsPrefix = deltaEtagsPrefix;
        return this;
    }

    public ModuleConfiguration resourceCleanupAmount(long resourceCleanupAmount) {
        this.resourceCleanupAmount = resourceCleanupAmount;
        return this;
    }

    public ModuleConfiguration resourceCleanupIntervalSec(Integer resourceCleanupIntervalSec) {
        if(resourceCleanupIntervalSec == null || resourceCleanupIntervalSec < 1){
            log.warn("Resource cleanup interval value is either null or negative. Interval cleanup will not be activated");
            this.resourceCleanupIntervalSec = null;
        }else {
            this.resourceCleanupIntervalSec = resourceCleanupIntervalSec;
        }
        return this;
    }

    public ModuleConfiguration lockPrefix(String lockPrefix) {
        this.lockPrefix = lockPrefix;
        return this;
    }

    public ModuleConfiguration confirmCollectionDelete(boolean confirmCollectionDelete) {
        this.confirmCollectionDelete = confirmCollectionDelete;
        return this;
    }

    public ModuleConfiguration rejectStorageWriteOnLowMemory(boolean rejectStorageWriteOnLowMemory) {
        this.rejectStorageWriteOnLowMemory = rejectStorageWriteOnLowMemory;
        return this;
    }

    public ModuleConfiguration freeMemoryCheckIntervalMs(long freeMemoryCheckIntervalMs) {
        this.freeMemoryCheckIntervalMs = freeMemoryCheckIntervalMs;
        return this;
    }

    public ModuleConfiguration maxRedisConnectionPoolSize(int maxRedisConnectionPoolSize) {
        this.maxRedisConnectionPoolSize = maxRedisConnectionPoolSize;
        return this;
    }

    public ModuleConfiguration maxRedisWaitQueueSize(int maxRedisWaitQueueSize) {
        this.maxQueueWaiting = maxRedisWaitQueueSize;
        return this;
    }

    public ModuleConfiguration maxRedisWaitingHandlers(int maxRedisWaitingHandlers) {
        this.maxRedisWaitingHandlers = maxRedisWaitingHandlers;
        return this;
    }

    public ModuleConfiguration return200onDeleteNonExisting(boolean deleteNonExistingReturn200) {
        this.return200onDeleteNonExisting = deleteNonExistingReturn200;
        return this;
    }

    public ModuleConfiguration maxStorageExpandSubresources(int maxStorageExpandSubresources) {
        this.maxStorageExpandSubresources = maxStorageExpandSubresources;
        return this;
    }

    public ModuleConfiguration awsS3Region(String awsS3Region) {
        this.awsS3Region = awsS3Region;
        return this;
    }

    public ModuleConfiguration s3BucketName(String awsS3BucketName) {
        this.s3BucketName = awsS3BucketName;
        return this;
    }

    public ModuleConfiguration s3AccessKeyId(String awsS3AccessKeyId) {
        this.s3AccessKeyId = awsS3AccessKeyId;
        return this;
    }

    public ModuleConfiguration s3SecretAccessKey(String awsS3SecretAccessKey) {
        this.s3SecretAccessKey = awsS3SecretAccessKey;
        return this;
    }

    public ModuleConfiguration s3UseTlsConnection(boolean s3UseTlsConnection) {
        this.s3UseTlsConnection = s3UseTlsConnection;
        return this;
    }

    public ModuleConfiguration localS3Endpoint(String s3Endpoint) {
        this.localS3Endpoint = s3Endpoint;
        return this;
    }

    public ModuleConfiguration localS3Port(int s3Port) {
        this.localS3Port = s3Port;
        return this;
    }

    public ModuleConfiguration createBucketIfNotPresentYet(boolean createBucketIfNotExist) {
        this.createBucketIfNotPresentYet = createBucketIfNotExist;
        return this;
    }

    public ModuleConfiguration localS3(boolean localS3) {
        this.localS3 = localS3;
        return this;
    }

    public ModuleConfiguration useWebIdentityTokenFile(boolean useWebIdentityTokenFile) {
        this.useWebIdentityTokenFile = useWebIdentityTokenFile;
        return this;
    }

    public String getIdentifier() {
        return identifier;
    }

    public String getRoot() {
        return root;
    }

    public StorageType getStorageType() {
        return storageType;
    }

    public int getPort() {
        return port;
    }

    public boolean isHttpRequestHandlerEnabled() {
        return httpRequestHandlerEnabled;
    }

    public boolean isHttpRequestHandlerAuthenticationEnabled() {
        return httpRequestHandlerAuthenticationEnabled;
    }

    public String getHttpRequestHandlerUsername() {
        return httpRequestHandlerUsername;
    }

    public String getHttpRequestHandlerPassword() {
        return httpRequestHandlerPassword;
    }

    public String getPrefix() {
        return prefix;
    }

    public String getStorageAddress() {
        return storageAddress;
    }

    public Map<String, String> getEditorConfig() {
        return editorConfig;
    }

    public String getRedisHost() {
        return redisHosts.get(0);
    }

    public List<String> getRedisHosts() {
        return redisHosts;
    }

    public int getRedisPort() {
        return redisPorts.get(0);
    }
    public List<Integer> getRedisPorts() {
        return redisPorts;
    }

    public int getRedisReconnectAttempts() {
        return redisReconnectAttempts;
    }

    public int getRedisReconnectDelaySec() {
        if (redisReconnectDelaySec < 1) {
            log.debug("Ignoring value {}s for redisReconnectDelay (too small) and use 1 instead", redisReconnectDelaySec);
            return 1;
        }
        return redisReconnectDelaySec;
    }

    public int getRedisPoolRecycleTimeoutMs() {
        return redisPoolRecycleTimeoutMs;
    }

    public int getRedisReadyCheckIntervalMs() {
        return redisReadyCheckIntervalMs;
    }

    public boolean isRedisEnableTls() {
        return redisEnableTls;
    }

    public boolean isSsl() {
        return ssl;
    }

    public boolean isTrustAll() {
        return trustAll;
    }

    public String getHostnameVerificationAlgorithm() {
        return hostnameVerificationAlgorithm;
    }

    public String getRedisAuth() {
        return redisAuth;
    }

    public String getRedisPublishMetrcisAddress() {
        return redisPublishMetrcisAddress;
    }

    public String getRedisPublishMetrcisPrefix() {
        return redisPublishMetrcisPrefix;
    }

    public int getRedisPublishMetrcisRefreshPeriodSec() {
        if (redisPublishMetrcisRefreshPeriodSec < 1) {
            log.debug("Ignoring value {}s for redisPublishMetrcisRefreshPersiodSec (too small) and use 1 instead", redisPublishMetrcisRefreshPeriodSec);
            return 1;
        }
        return redisPublishMetrcisRefreshPeriodSec;
    }

    public String getRedisPassword() {
        return redisPassword;
    }

    public String getRedisUser() {
        return redisUser;
    }

    public RedisClientType getRedisClientType() {
        return redisClientType;
    }

    /**
     * Validate at storage startup. Migration also builds a plain layout solely to look up key
     * prefixes, and the cluster layout can be used on a standalone server.
     */
    public void validateRedisClientType() {
        if (storageType == StorageType.redis && redisClientType == RedisClientType.CLUSTER) {
            throw new IllegalArgumentException("storageType=redis does not support redisClientType=CLUSTER. " +
                    "Use storageType=rediscluster for Redis Cluster.");
        }
    }

    public Map<String, Object> getClusterMigrationSource() {
        return clusterMigrationSource;
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public Integer getClusterMigrationMaxMemoryUsagePercent() {
        return clusterMigrationMaxMemoryUsagePercent;
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public Integer getClusterMigrationMemorySafetyMarginPercent() {
        return clusterMigrationMemorySafetyMarginPercent;
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public Long getClusterMigrationMaxBatchBytes() {
        return clusterMigrationMaxBatchBytes;
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public Long getClusterMigrationMemoryBudgetBytes() {
        return clusterMigrationMemoryBudgetBytes;
    }

    @JsonInclude(JsonInclude.Include.NON_DEFAULT)
    public boolean isClusterMigrationDryRun() {
        return clusterMigrationDryRun;
    }

    @JsonInclude(JsonInclude.Include.NON_DEFAULT)
    public boolean isClusterMigrationSourceStopped() {
        return clusterMigrationSourceStopped;
    }

    /**
     * Builds the configuration to connect to the {@link #clusterMigrationSource(Map)} Redis: this configuration as
     * {@link #toNonClusterKeyLayoutConfiguration() non-cluster key layout}, overridden by the clusterMigrationSource
     * properties. Returns {@code null} if no clusterMigrationSource is configured. (Deliberately not named like a
     * getter, so it is not serialized.)
     */
    public ModuleConfiguration toClusterMigrationSourceConfiguration() {
        if (clusterMigrationSource == null) {
            return null;
        }
        JsonObject json = nonClusterKeyLayoutJson();
        // The source is only read once on startup; do not keep reconnecting to it after it got decommissioned.
        json.put("redisReconnectAttempts", 0);
        // The ready check would start a periodic timer that outlives the copy.
        json.put("redisReadyCheckIntervalMs", -1);
        // The source holds data in the non-cluster key layout, so it is no Redis Cluster unless configured otherwise.
        json.put("redisClientType", RedisClientType.STANDALONE.name());
        JsonObject source = new JsonObject(new HashMap<>(clusterMigrationSource));
        // redisHost/redisPort are no fields of their own, so they would be ignored when read from JSON.
        Object host = source.remove("redisHost");
        if (host != null) {
            source.put("redisHosts", new JsonArray().add(host));
        }
        Object port = source.remove("redisPort");
        if (port != null) {
            source.put("redisPorts", new JsonArray().add(port));
        }
        json.mergeIn(source);
        return fromJsonObject(json);
    }

    /**
     * This configuration as {@code storageType: "redis"}, i.e. with the key prefixes the non-cluster key layout
     * uses: explicitly configured prefixes are kept, the others are the non-cluster defaults (instead of the
     * {@code rediscluster} ones).
     */
    public ModuleConfiguration toNonClusterKeyLayoutConfiguration() {
        return fromJsonObject(nonClusterKeyLayoutJson());
    }

    private JsonObject nonClusterKeyLayoutJson() {
        JsonObject json = asJsonObject();
        json.remove("clusterMigrationSource");
        json.remove("clusterMigrationDryRun");
        json.remove("clusterMigrationSourceStopped");
        json.remove("clusterMigrationMaxMemoryUsagePercent");
        json.remove("clusterMigrationMemorySafetyMarginPercent");
        json.remove("clusterMigrationMaxBatchBytes");
        json.remove("clusterMigrationMemoryBudgetBytes");
        json.put("storageType", StorageType.redis.name());
        // Getters return the effective prefixes; drop the cluster defaults (also when they got serialized into an
        // explicit value by a JSON round trip) so the non-cluster defaults apply.
        CLUSTER_DEFAULT_PREFIXES.forEach((name, clusterDefault) -> {
            if (clusterDefault.equals(json.getString(name))) {
                json.remove(name);
            }
        });
        return json;
    }

    private String prefixOrDefault(String prefix, String name) {
        if (prefix != null) {
            return prefix;
        }
        return (storageType == StorageType.rediscluster ? CLUSTER_DEFAULT_PREFIXES : DEFAULT_PREFIXES).get(name);
    }

    public String getExpirablePrefix() {
        return prefixOrDefault(expirablePrefix, EXPIRABLE_PREFIX);
    }

    public String getResourcesPrefix() {
        return prefixOrDefault(resourcesPrefix, RESOURCES_PREFIX);
    }

    public String getCollectionsPrefix() {
        return prefixOrDefault(collectionsPrefix, COLLECTIONS_PREFIX);
    }

    public String getDeltaResourcesPrefix() {
        return prefixOrDefault(deltaResourcesPrefix, DELTA_RESOURCES_PREFIX);
    }

    public String getDeltaEtagsPrefix() {
        return prefixOrDefault(deltaEtagsPrefix, DELTA_ETAGS_PREFIX);
    }

    public Integer getResourceCleanupIntervalSec() {
        return resourceCleanupIntervalSec;
    }

    public long getResourceCleanupAmount() {
        return resourceCleanupAmount;
    }

    public String getLockPrefix() {
        return prefixOrDefault(lockPrefix, LOCK_PREFIX);
    }

    public boolean isConfirmCollectionDelete() {
        return confirmCollectionDelete;
    }

    public boolean isRejectStorageWriteOnLowMemory() {
        return rejectStorageWriteOnLowMemory;
    }

    public long getFreeMemoryCheckIntervalMs() {
        return freeMemoryCheckIntervalMs;
    }

    public boolean isReturn200onDeleteNonExisting() {
        return return200onDeleteNonExisting;
    }

    public int getMaxRedisConnectionPoolSize() {
        return maxRedisConnectionPoolSize;
    }

    public int getMaxQueueWaiting() {
        return maxQueueWaiting;
    }

    public int getMaxRedisWaitingHandlers() {
        return maxRedisWaitingHandlers;
    }

    public int getMaxStorageExpandSubresources() {
        return maxStorageExpandSubresources;
    }

    public String getAwsS3Region() {
        return awsS3Region;
    }

    public String getS3BucketName() {
        return s3BucketName;
    }

    public String getS3AccessKeyId() {
        return s3AccessKeyId;
    }

    public String getS3SecretAccessKey() {
        return s3SecretAccessKey;
    }

    public boolean getS3UseTlsConnection() {
        return s3UseTlsConnection;
    }

    public String getLocalS3Endpoint() {
        return localS3Endpoint;
    }

    public int getLocalS3Port() {
        return localS3Port;
    }

    public boolean getCreateBucketIfNotPresentYet() {
        return createBucketIfNotPresentYet;
    }

    public boolean isLocalS3() {
        return localS3;
    }

    public boolean isUseWebIdentityTokenFile() { return useWebIdentityTokenFile; }

    public JsonObject asJsonObject() {
        return JsonObject.mapFrom(this);
    }

    public static ModuleConfiguration fromJsonObject(JsonObject json) {
        // Do not let Jackson coerce a number or a string into permission to copy production data.
        Object stopped = json.getValue("clusterMigrationSourceStopped");
        if (stopped != null && !(stopped instanceof Boolean)) {
            throw new IllegalArgumentException("clusterMigrationSourceStopped must be a JSON boolean");
        }
        return json.mapTo(ModuleConfiguration.class);
    }

    @Override
    public String toString() {
        JsonObject json = asJsonObject();
        maskCredentials(json);
        JsonObject source = json.getJsonObject("clusterMigrationSource");
        if (source != null) {
            JsonObject masked = source.copy();
            maskCredentials(masked);
            json.put("clusterMigrationSource", masked);
        }
        return json.toString();
    }

    private static void maskCredentials(JsonObject json) {
        json.getMap().replaceAll((name, value) -> value != null && (name.equalsIgnoreCase("redisAuth")
                || name.toLowerCase(Locale.ROOT).contains("password") || name.equalsIgnoreCase("s3SecretAccessKey"))
                ? "******" : value);
    }

}
