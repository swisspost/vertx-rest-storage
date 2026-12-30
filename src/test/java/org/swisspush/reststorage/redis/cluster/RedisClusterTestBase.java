package org.swisspush.reststorage.redis.cluster;

import org.junit.AfterClass;
import org.junit.Assume;
import org.junit.Before;
import org.junit.BeforeClass;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.FixedHostPortGenericContainer;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

import java.io.IOException;
import java.net.ServerSocket;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

/** A disposable three-primary cluster with the same advertised ports inside Docker and on the host. */
public abstract class RedisClusterTestBase {

    protected static final String REDIS_IMAGE = "redis:7.2-alpine";
    // Two partitions per primary with the slot ranges assigned by redis-cli --cluster create.
    protected static final List<String> PARTITIONS = List.of("alpha", "beta", "gamma", "delta", "epsilon", "zeta");
    private static GenericContainer<?> clusterContainer;
    protected static final int[] ports = new int[3];
    private static final Random RANDOM = new Random();

    @BeforeClass
    public static void startCluster() throws Exception {
        if (!Boolean.getBoolean("reststorage.test.requireDocker")) {
            Assume.assumeTrue("Docker is required", DockerClientFactory.instance().isDockerAvailable());
        }
        FixedHostPortGenericContainer<?> container = new FixedHostPortGenericContainer<>(REDIS_IMAGE);
        StringBuilder script = new StringBuilder();
        for (int i = 0; i < ports.length; i++) {
            ports[i] = freePort();
            // Every node announces 127.0.0.1:<port>, which is mapped to the same port on the host.
            container.withFixedExposedPort(ports[i], ports[i]);
            script.append("redis-server --port ").append(ports[i])
                    .append(" --cluster-enabled yes --cluster-config-file nodes-").append(ports[i]).append(".conf")
                    .append(" --maxmemory 512mb --maxmemory-policy noeviction")
                    .append(" --cluster-announce-ip 127.0.0.1 --save '' --appendonly no --daemonize yes && ");
        }
        script.append("sleep 1 && redis-cli --cluster create");
        for (int port : ports) {
            script.append(" 127.0.0.1:").append(port);
        }
        script.append(" --cluster-replicas 0 --cluster-yes && echo CLUSTER_CREATED && tail -f /dev/null");
        clusterContainer = container
                .withCommand("sh", "-c", script.toString())
                .waitingFor(Wait.forLogMessage(".*CLUSTER_CREATED.*\\n", 1));
        clusterContainer.start();
        long deadline = System.currentTimeMillis() + 30_000;
        for (int port : ports) {
            while (!redisCli(port, "cluster", "info").contains("cluster_state:ok")) {
                if (System.currentTimeMillis() > deadline) {
                    throw new IllegalStateException("Redis Cluster node " + port + " did not become ready");
                }
                Thread.sleep(100);
            }
        }
    }

    @AfterClass
    public static void stopCluster() {
        if (clusterContainer != null) {
            clusterContainer.stop();
        }
    }

    @Before
    public void clearCluster() throws Exception {
        for (int port : ports) {
            redisCli(port, "flushall");
        }
    }

    /**
     * Keep client ports in a separate range from the bus ports (client port + 10000).
     */
    private static int freePort() throws IOException {
        for (int attempt = 0; attempt < 200; attempt++) {
            int candidate = 20_000 + RANDOM.nextInt(10_000);
            if (Arrays.stream(ports).anyMatch(p -> p == candidate)) {
                continue;
            }
            try (ServerSocket socket = new ServerSocket(candidate)) {
                return socket.getLocalPort();
            } catch (IOException portInUse) {
                // try another one
            }
        }
        throw new IOException("No free port found");
    }

    protected static String redisCli(int port, String... args) throws Exception {
        String[] command = new String[args.length + 3];
        command[0] = "redis-cli";
        command[1] = "-p";
        command[2] = String.valueOf(port);
        System.arraycopy(args, 0, command, 3, args.length);
        Container.ExecResult result = clusterContainer.execInContainer(command);
        if (result.getExitCode() != 0 || result.getStdout().startsWith("ERR")) {
            throw new IllegalStateException("redis-cli " + String.join(" ", args) + " failed: "
                    + result.getStdout() + result.getStderr());
        }
        return result.getStdout();
    }

    protected static void flushScriptCaches() throws Exception {
        for (int port : ports) {
            redisCli(port, "script", "flush");
        }
    }
}
