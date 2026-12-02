package org.swisspush.reststorage.mocks;

import io.vertx.core.*;
import io.vertx.core.datagram.DatagramSocket;
import io.vertx.core.datagram.DatagramSocketOptions;
import io.vertx.core.dns.DnsClient;
import io.vertx.core.dns.DnsClientOptions;
import io.vertx.core.eventbus.EventBus;
import io.vertx.core.file.FileSystem;
import io.vertx.core.http.*;
import io.vertx.core.net.*;
import io.vertx.core.shareddata.SharedData;
import io.vertx.core.spi.VerticleFactory;

import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;


public class FailFastVertx implements Vertx {

    protected final String msg;

    public FailFastVertx() {
        this("Override this to provide your behaviour.");
    }

    public FailFastVertx(String msg) {
        this.msg = msg;
    }

    @Override
    public Context getOrCreateContext() {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public NetServer createNetServer(TcpServerConfig config, ServerSSLOptions sslOptions) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public NetServer createNetServer(NetServerOptions netServerOptions) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public NetClient createNetClient(TcpClientConfig config, ClientSSLOptions sslOptions) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public NetClient createNetClient(NetClientOptions netClientOptions) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public HttpServerBuilder httpServerBuilder() {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public WebSocketClient createWebSocketClient(WebSocketClientOptions options) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public HttpClientBuilder httpClientBuilder() {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public DatagramSocket createDatagramSocket(DatagramSocketOptions datagramSocketOptions) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public FileSystem fileSystem() {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public EventBus eventBus() {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public DnsClient createDnsClient(int i, String s) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public DnsClient createDnsClient() {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public DnsClient createDnsClient(DnsClientOptions dnsClientOptions) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public SharedData sharedData() {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public long setTimer(long l, Handler<Long> handler) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public long setPeriodic(long initialDelay, long delay, Handler<Long> handler) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public boolean cancelTimer(long l) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public void runOnContext(Handler<Void> handler) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<Void> close() {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<String> deployVerticle(Supplier<? extends Deployable> verticleSupplier, DeploymentOptions options) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<String> deployVerticle(Class<? extends Deployable> verticleClass, DeploymentOptions options) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<String> deployVerticle(String name, DeploymentOptions options) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<Void> undeploy(String deploymentID) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Set<String> deploymentIDs() {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public void registerVerticleFactory(VerticleFactory verticleFactory) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public void unregisterVerticleFactory(VerticleFactory verticleFactory) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Set<VerticleFactory> verticleFactories() {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public boolean isClustered() {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public WorkerExecutor createSharedWorkerExecutor(String s) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public WorkerExecutor createSharedWorkerExecutor(String s, int i) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public WorkerExecutor createSharedWorkerExecutor(String s, int i, long l) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public WorkerExecutor createSharedWorkerExecutor(String name, int poolSize, long maxExecuteTime, TimeUnit maxExecuteTimeUnit) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public boolean isNativeTransportEnabled() {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Throwable unavailableNativeTransportCause() {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Vertx exceptionHandler(Handler<Throwable> handler) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Handler<Throwable> exceptionHandler() {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public boolean isMetricsEnabled() {
        throw new UnsupportedOperationException(msg);
    }
}
