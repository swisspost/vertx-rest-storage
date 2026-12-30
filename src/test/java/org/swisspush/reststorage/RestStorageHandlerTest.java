package org.swisspush.reststorage;

import io.vertx.core.*;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.buffer.impl.BufferImpl;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.HttpServerRequest;
import io.vertx.core.http.HttpServerResponse;
import io.vertx.core.http.HttpVersion;
import io.vertx.core.internal.http.HttpServerRequestInternal;
import io.vertx.core.net.HostAndPort;
import io.vertx.ext.unit.Async;
import io.vertx.ext.unit.TestContext;
import io.vertx.ext.unit.junit.VertxUnitRunner;
import io.vertx.ext.web.RoutingContext;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Matchers;
import org.mockito.Mockito;
import org.slf4j.Logger;
import org.swisspush.reststorage.mocks.*;
import org.swisspush.reststorage.util.HttpRequestHeader;
import org.swisspush.reststorage.util.LockMode;
import org.swisspush.reststorage.util.ModuleConfiguration;
import org.swisspush.reststorage.util.StatusCode;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.List;
import java.util.Optional;

import static org.mockito.Matchers.eq;
import static org.mockito.Mockito.*;
import static org.swisspush.reststorage.exception.RestStorageExceptionFactory.newRestStorageWastefulExceptionFactory;

/**
 * Tests for the {@link RestStorageHandler} class
 *
 * @author https://github.com/mcweba [Marc-Andre Weber]
 */
@RunWith(VertxUnitRunner.class)
public class RestStorageHandlerTest {

    private Vertx vertx;
    private Storage storage;
    private RestStorageHandler restStorageHandler;
    private Logger log;

    private HttpServerRequest request;
    private HttpServerResponse response;


    @Before
    public void setUp(TestContext context) {
        vertx = Vertx.vertx();
        storage = mock(Storage.class);
        log = mock(Logger.class);

        request = Mockito.mock(HttpServerRequestInternal.class);
        response = Mockito.mock(HttpServerResponse.class);

        when(request.version()).thenReturn(HttpVersion.HTTP_1_0);
        when(request.method()).thenReturn(HttpMethod.PUT);
        when(request.uri()).thenReturn("/some/resource");
        when(request.path()).thenReturn("/some/resource");
        when(request.query()).thenReturn("");
        when(request.pause()).thenReturn(request);
        when(request.resume()).thenReturn(request);
        when(request.response()).thenReturn(response);
        when(request.headers()).thenReturn(MultiMap.caseInsensitiveMultiMap());
        when(response.headers()).thenReturn(MultiMap.caseInsensitiveMultiMap());
    }

    @Test
    public void testInvalidAuthenticationConfiguration(TestContext testContext) {

        // test with missing password
        ModuleConfiguration config = new ModuleConfiguration().prefix("/")
                .httpRequestHandlerAuthenticationEnabled(true)
                .httpRequestHandlerUsername("foo");

        restStorageHandler = new RestStorageHandler(vertx, log, storage, newRestStorageWastefulExceptionFactory(), config);

        // ARRANGE
        when(request.headers()).thenReturn(MultiMap.caseInsensitiveMultiMap());

        // ACT
        restStorageHandler.handle(request);

        // ASSERT
        verify(response, times(1)).setStatusCode(eq(StatusCode.INTERNAL_SERVER_ERROR.getStatusCode()));
        verify(response, times(1)).setStatusMessage(eq(StatusCode.INTERNAL_SERVER_ERROR.getStatusMessage()));
        verify(response, times(1)).end(eq("HTTP API authentication is enabled but credentials are missing"));

        Mockito.reset(response);

        // test with missing username
        config = new ModuleConfiguration().prefix("/")
                .httpRequestHandlerAuthenticationEnabled(true)
                .httpRequestHandlerPassword("bar");

        restStorageHandler = new RestStorageHandler(vertx, log, storage, newRestStorageWastefulExceptionFactory(), config);

        // ARRANGE
        when(request.headers()).thenReturn(MultiMap.caseInsensitiveMultiMap());

        // ACT
        restStorageHandler.handle(request);

        // ASSERT
        verify(response, times(1)).setStatusCode(eq(StatusCode.INTERNAL_SERVER_ERROR.getStatusCode()));
        verify(response, times(1)).setStatusMessage(eq(StatusCode.INTERNAL_SERVER_ERROR.getStatusMessage()));
        verify(response, times(1)).end(eq("HTTP API authentication is enabled but credentials are missing"));
    }

    @Test
    public void testMissingAuthenticationHeader(TestContext testContext) {

        // test with missing password
        ModuleConfiguration config = new ModuleConfiguration().prefix("/")
                .httpRequestHandlerAuthenticationEnabled(true)
                .httpRequestHandlerUsername("foo")
                .httpRequestHandlerPassword("bar");

        restStorageHandler = new RestStorageHandler(vertx, log, storage, newRestStorageWastefulExceptionFactory(), config);

        // ARRANGE
        when(request.headers()).thenReturn(MultiMap.caseInsensitiveMultiMap());

        // ACT
        restStorageHandler.handle(request);

        // ASSERT
        verify(response, times(1)).setStatusCode(eq(StatusCode.UNAUTHORIZED.getStatusCode()));
    }

    @Test
    public void testCorrectAuthenticationHeader(TestContext testContext) {

        // test with missing password
        ModuleConfiguration config = new ModuleConfiguration().prefix("/")
                .httpRequestHandlerAuthenticationEnabled(true)
                .httpRequestHandlerUsername("foo")
                .httpRequestHandlerPassword("bar");

        restStorageHandler = new RestStorageHandler(vertx, log, storage, newRestStorageWastefulExceptionFactory(), config);

        // ARRANGE
        when(request.method()).thenReturn(HttpMethod.GET);
        when(request.headers()).thenReturn(MultiMap.caseInsensitiveMultiMap().add("Authorization", "Basic Zm9vOmJhcg==")); // base64 of foo:bar

        doAnswer(invocation -> {
            Handler<Resource> handler = (Handler<Resource>) invocation.getArguments()[4];
            Resource resource = new Resource();
            resource.error = false;
            resource.modified = false; // mock the storage to return a NOT_MODIFIED
            handler.handle(resource);
            return null;
        }).when(storage).get(anyString(), anyString(), anyInt(), anyInt(), Matchers.any());

        // ACT
        restStorageHandler.handle(request);

        // ASSERT
        verify(response, times(1)).setStatusCode(eq(StatusCode.NOT_MODIFIED.getStatusCode()));
        verify(response, times(1)).setStatusMessage(eq(StatusCode.NOT_MODIFIED.getStatusMessage()));
    }

    @Test
    public void testWrongAuthenticationHeader(TestContext testContext) {

        // test with missing password
        ModuleConfiguration config = new ModuleConfiguration().prefix("/")
                .httpRequestHandlerAuthenticationEnabled(true)
                .httpRequestHandlerUsername("foo")
                .httpRequestHandlerPassword("bar");

        restStorageHandler = new RestStorageHandler(vertx, log, storage, newRestStorageWastefulExceptionFactory(), config);

        // ARRANGE
        when(request.method()).thenReturn(HttpMethod.GET);
        when(request.headers()).thenReturn(MultiMap.caseInsensitiveMultiMap().add("Authorization", "Basic Zm9vOndyb25n")); // base64 of foo:wrong

        doAnswer(invocation -> {
            Handler<Resource> handler = (Handler<Resource>) invocation.getArguments()[4];
            Resource resource = new Resource();
            resource.error = false;
            resource.modified = false; // mock the storage to return a NOT_MODIFIED
            handler.handle(resource);
            return null;
        }).when(storage).get(anyString(), anyString(), anyInt(), anyInt(), Matchers.any());

        // ACT
        restStorageHandler.handle(request);

        // ASSERT
        verify(response, times(1)).setStatusCode(eq(StatusCode.UNAUTHORIZED.getStatusCode()));
        verifyZeroInteractions(storage); // storage should not be used because failed authentication should answer before accessing storage
    }

    @Test
    public void listFilterIsPassedToStorageWithoutDecodingAgain(TestContext testContext) throws Exception {
        restStorageHandler = new RestStorageHandler(
                vertx, log, storage, newRestStorageWastefulExceptionFactory(), new ModuleConfiguration().prefix("/"));

        HttpServerRequest filterRequest = mock(HttpServerRequest.class);
        HttpServerResponse filterResponse = mock(HttpServerResponse.class);
        RoutingContext routingContext = mock(RoutingContext.class);
        when(filterRequest.params()).thenReturn(MultiMap.caseInsensitiveMultiMap()
                .add("storageExpand", "true")
                .add("listOnly", "true")
                .add("filter", "+"));
        when(filterRequest.path()).thenReturn("/data");
        when(filterRequest.response()).thenReturn(filterResponse);
        when(filterResponse.headers()).thenReturn(MultiMap.caseInsensitiveMultiMap());
        when(filterResponse.end(anyString())).thenReturn(Future.succeededFuture());
        when(routingContext.request()).thenReturn(filterRequest);
        when(routingContext.response()).thenReturn(filterResponse);

        // storage is expected to already apply the filter natively (e.g. as part of a key scan pattern);
        // the mock simulates that behaviour so this test can verify the handler no longer re-filters or
        // double-decodes the raw filter value on its own.
        doAnswer(invocation -> {
            Handler<PathListResource> handler = invocation.getArgumentAt(4, Handler.class);
            PathListResource resource = new PathListResource();
            resource.paths = List.of("/data/a+b");
            handler.handle(resource);
            return null;
        }).when(storage).list(eq("/data"), Matchers.anyInt(), eq("+"), Matchers.anyLong(), Matchers.any());

        Method storageExpand = RestStorageHandler.class.getDeclaredMethod("storageExpand", RoutingContext.class);
        storageExpand.setAccessible(true);
        storageExpand.invoke(restStorageHandler, routingContext);

        verify(storage, times(1)).list(eq("/data"), Matchers.anyInt(), eq("+"), Matchers.anyLong(), Matchers.any());

        ArgumentCaptor<String> body = ArgumentCaptor.forClass(String.class);
        verify(filterResponse).end(body.capture());
        testContext.assertEquals("{\"paths\":[\"/data/a+b\"],\"nextCursor\":0}", body.getValue());
    }

    @Test
    public void listOnlyLimitExceedingMaximumRespondsWithBadRequest(TestContext testContext) throws Exception {
        restStorageHandler = new RestStorageHandler(
                vertx, log, storage, newRestStorageWastefulExceptionFactory(), new ModuleConfiguration().prefix("/"));

        HttpServerRequest listRequest = mock(HttpServerRequest.class);
        HttpServerResponse listResponse = mock(HttpServerResponse.class);
        RoutingContext routingContext = mock(RoutingContext.class);
        when(listRequest.params()).thenReturn(MultiMap.caseInsensitiveMultiMap()
                .add("storageExpand", "true")
                .add("listOnly", "true")
                .add("limit", "501"));
        when(listRequest.path()).thenReturn("/data");
        when(listRequest.response()).thenReturn(listResponse);
        when(routingContext.request()).thenReturn(listRequest);
        when(routingContext.response()).thenReturn(listResponse);

        Method storageExpand = RestStorageHandler.class.getDeclaredMethod("storageExpand", RoutingContext.class);
        storageExpand.setAccessible(true);
        storageExpand.invoke(restStorageHandler, routingContext);

        verify(listResponse, times(1)).setStatusCode(eq(StatusCode.BAD_REQUEST.getStatusCode()));
        verifyZeroInteractions(storage);
    }

    @Test
    public void listOnlyLimitNotANumberRespondsWithBadRequest(TestContext testContext) throws Exception {
        restStorageHandler = new RestStorageHandler(
                vertx, log, storage, newRestStorageWastefulExceptionFactory(), new ModuleConfiguration().prefix("/"));

        HttpServerRequest listRequest = mock(HttpServerRequest.class);
        HttpServerResponse listResponse = mock(HttpServerResponse.class);
        RoutingContext routingContext = mock(RoutingContext.class);
        when(listRequest.params()).thenReturn(MultiMap.caseInsensitiveMultiMap()
                .add("storageExpand", "true")
                .add("listOnly", "true")
                .add("limit", "notANumber"));
        when(listRequest.path()).thenReturn("/data");
        when(listRequest.response()).thenReturn(listResponse);
        when(routingContext.request()).thenReturn(listRequest);
        when(routingContext.response()).thenReturn(listResponse);

        Method storageExpand = RestStorageHandler.class.getDeclaredMethod("storageExpand", RoutingContext.class);
        storageExpand.setAccessible(true);
        storageExpand.invoke(restStorageHandler, routingContext);

        verify(listResponse, times(1)).setStatusCode(eq(StatusCode.BAD_REQUEST.getStatusCode()));
        verifyZeroInteractions(storage);
    }

    @Test
    public void listOnlyLimitNotPositiveRespondsWithBadRequest(TestContext testContext) throws Exception {
        restStorageHandler = new RestStorageHandler(
                vertx, log, storage, newRestStorageWastefulExceptionFactory(), new ModuleConfiguration().prefix("/"));

        HttpServerRequest listRequest = mock(HttpServerRequest.class);
        HttpServerResponse listResponse = mock(HttpServerResponse.class);
        RoutingContext routingContext = mock(RoutingContext.class);
        when(listRequest.params()).thenReturn(MultiMap.caseInsensitiveMultiMap()
                .add("storageExpand", "true")
                .add("listOnly", "true")
                .add("limit", "0"));
        when(listRequest.path()).thenReturn("/data");
        when(listRequest.response()).thenReturn(listResponse);
        when(routingContext.request()).thenReturn(listRequest);
        when(routingContext.response()).thenReturn(listResponse);

        Method storageExpand = RestStorageHandler.class.getDeclaredMethod("storageExpand", RoutingContext.class);
        storageExpand.setAccessible(true);
        storageExpand.invoke(restStorageHandler, routingContext);

        verify(listResponse, times(1)).setStatusCode(eq(StatusCode.BAD_REQUEST.getStatusCode()));
        verifyZeroInteractions(storage);
    }

    @Test
    public void listOnlyLimitWithinBoundsIsPassedToStorage(TestContext testContext) throws Exception {
        restStorageHandler = new RestStorageHandler(
                vertx, log, storage, newRestStorageWastefulExceptionFactory(), new ModuleConfiguration().prefix("/"));

        HttpServerRequest listRequest = mock(HttpServerRequest.class);
        HttpServerResponse listResponse = mock(HttpServerResponse.class);
        RoutingContext routingContext = mock(RoutingContext.class);
        when(listRequest.params()).thenReturn(MultiMap.caseInsensitiveMultiMap()
                .add("storageExpand", "true")
                .add("listOnly", "true")
                .add("limit", "50"));
        when(listRequest.path()).thenReturn("/data");
        when(listRequest.response()).thenReturn(listResponse);
                when(listResponse.headers()).thenReturn(MultiMap.caseInsensitiveMultiMap());
        when(listResponse.end(anyString())).thenReturn(Future.succeededFuture());
        when(routingContext.request()).thenReturn(listRequest);
        when(routingContext.response()).thenReturn(listResponse);

        doAnswer(invocation -> {
            Handler<PathListResource> handler = invocation.getArgumentAt(4, Handler.class);
            PathListResource resource = new PathListResource();
            resource.paths = List.of("/data/a");
            handler.handle(resource);
            return null;
        }).when(storage).list(eq("/data"), eq(50), Matchers.any(), Matchers.anyLong(), Matchers.any());

        Method storageExpand = RestStorageHandler.class.getDeclaredMethod("storageExpand", RoutingContext.class);
        storageExpand.setAccessible(true);
        storageExpand.invoke(restStorageHandler, routingContext);

        verify(storage, times(1)).list(eq("/data"), eq(50), Matchers.any(), Matchers.anyLong(), Matchers.any());
    }

    @Test
    public void listOnlyWithoutLimitDefaultsToMaximum(TestContext testContext) throws Exception {
        restStorageHandler = new RestStorageHandler(
                vertx, log, storage, newRestStorageWastefulExceptionFactory(), new ModuleConfiguration().prefix("/"));

        HttpServerRequest listRequest = mock(HttpServerRequest.class);
        HttpServerResponse listResponse = mock(HttpServerResponse.class);
        RoutingContext routingContext = mock(RoutingContext.class);
        when(listRequest.params()).thenReturn(MultiMap.caseInsensitiveMultiMap()
                .add("storageExpand", "true")
                .add("listOnly", "true"));
        when(listRequest.path()).thenReturn("/data");
        when(listRequest.response()).thenReturn(listResponse);
                when(listResponse.headers()).thenReturn(MultiMap.caseInsensitiveMultiMap());
        when(listResponse.end(anyString())).thenReturn(Future.succeededFuture());
        when(routingContext.request()).thenReturn(listRequest);
        when(routingContext.response()).thenReturn(listResponse);

        doAnswer(invocation -> {
            Handler<PathListResource> handler = invocation.getArgumentAt(4, Handler.class);
            PathListResource resource = new PathListResource();
            resource.paths = List.of("/data/a");
            handler.handle(resource);
            return null;
        }).when(storage).list(eq("/data"), eq(500), Matchers.any(), Matchers.anyLong(), Matchers.any());

        Method storageExpand = RestStorageHandler.class.getDeclaredMethod("storageExpand", RoutingContext.class);
        storageExpand.setAccessible(true);
        storageExpand.invoke(restStorageHandler, routingContext);

        verify(storage, times(1)).list(eq("/data"), eq(500), Matchers.any(), Matchers.anyLong(), Matchers.any());
    }

    @Test
    public void listOnlyCursorNotANumberRespondsWithBadRequest(TestContext testContext) throws Exception {
        restStorageHandler = new RestStorageHandler(
                vertx, log, storage, newRestStorageWastefulExceptionFactory(), new ModuleConfiguration().prefix("/"));

        HttpServerRequest listRequest = mock(HttpServerRequest.class);
        HttpServerResponse listResponse = mock(HttpServerResponse.class);
        RoutingContext routingContext = mock(RoutingContext.class);
        when(listRequest.params()).thenReturn(MultiMap.caseInsensitiveMultiMap()
                .add("storageExpand", "true")
                .add("listOnly", "true")
                .add("cursor", "abc"));
        when(listRequest.path()).thenReturn("/data");
        when(listRequest.response()).thenReturn(listResponse);
        when(routingContext.request()).thenReturn(listRequest);
        when(routingContext.response()).thenReturn(listResponse);

        Method storageExpand = RestStorageHandler.class.getDeclaredMethod("storageExpand", RoutingContext.class);
        storageExpand.setAccessible(true);
        storageExpand.invoke(restStorageHandler, routingContext);

        verify(listResponse, times(1)).setStatusCode(eq(StatusCode.BAD_REQUEST.getStatusCode()));
        verifyZeroInteractions(storage);
    }

    @Test
    public void listOnlyCursorNegativeRespondsWithBadRequest(TestContext testContext) throws Exception {
        restStorageHandler = new RestStorageHandler(
                vertx, log, storage, newRestStorageWastefulExceptionFactory(), new ModuleConfiguration().prefix("/"));

        HttpServerRequest listRequest = mock(HttpServerRequest.class);
        HttpServerResponse listResponse = mock(HttpServerResponse.class);
        RoutingContext routingContext = mock(RoutingContext.class);
        when(listRequest.params()).thenReturn(MultiMap.caseInsensitiveMultiMap()
                .add("storageExpand", "true")
                .add("listOnly", "true")
                .add("cursor", "-1"));
        when(listRequest.path()).thenReturn("/data");
        when(listRequest.response()).thenReturn(listResponse);
        when(routingContext.request()).thenReturn(listRequest);
        when(routingContext.response()).thenReturn(listResponse);

        Method storageExpand = RestStorageHandler.class.getDeclaredMethod("storageExpand", RoutingContext.class);
        storageExpand.setAccessible(true);
        storageExpand.invoke(restStorageHandler, routingContext);

        verify(listResponse, times(1)).setStatusCode(eq(StatusCode.BAD_REQUEST.getStatusCode()));
        verifyZeroInteractions(storage);
    }

    @Test
    public void listOnlyCursorIsPassedToStorage(TestContext testContext) throws Exception {
        restStorageHandler = new RestStorageHandler(
                vertx, log, storage, newRestStorageWastefulExceptionFactory(), new ModuleConfiguration().prefix("/"));

        HttpServerRequest listRequest = mock(HttpServerRequest.class);
        HttpServerResponse listResponse = mock(HttpServerResponse.class);
        RoutingContext routingContext = mock(RoutingContext.class);
        when(listRequest.params()).thenReturn(MultiMap.caseInsensitiveMultiMap()
                .add("storageExpand", "true")
                .add("listOnly", "true")
                .add("cursor", "17"));
        when(listRequest.path()).thenReturn("/data");
        when(listRequest.response()).thenReturn(listResponse);
                when(listResponse.headers()).thenReturn(MultiMap.caseInsensitiveMultiMap());
        when(listResponse.end(anyString())).thenReturn(Future.succeededFuture());
        when(routingContext.request()).thenReturn(listRequest);
        when(routingContext.response()).thenReturn(listResponse);

        doAnswer(invocation -> {
            Handler<PathListResource> handler = invocation.getArgumentAt(4, Handler.class);
            PathListResource resource = new PathListResource();
            resource.paths = List.of("/data/a");
            handler.handle(resource);
            return null;
        }).when(storage).list(eq("/data"), eq(500), Matchers.any(), eq(17L), Matchers.any());

        Method storageExpand = RestStorageHandler.class.getDeclaredMethod("storageExpand", RoutingContext.class);
        storageExpand.setAccessible(true);
        storageExpand.invoke(restStorageHandler, routingContext);

        verify(storage, times(1)).list(eq("/data"), eq(500), Matchers.any(), eq(17L), Matchers.any());
    }

    @Test
    public void testCleanupFailureIsRespondedAsServerError(TestContext testContext) {
        ModuleConfiguration config = new ModuleConfiguration().prefix("/");
        restStorageHandler = new RestStorageHandler(vertx, log, storage, newRestStorageWastefulExceptionFactory(), config);
        when(request.method()).thenReturn(HttpMethod.POST);
        when(request.uri()).thenReturn("/_cleanup");
        when(request.path()).thenReturn("/_cleanup");
        doAnswer(invocation -> {
            DocumentResource failed = new DocumentResource();
            failed.error = true;
            failed.errorMessage = "redis down";
            ((Handler<DocumentResource>) invocation.getArguments()[0]).handle(failed);
            return null;
        }).when(storage).cleanup(Matchers.any(), Matchers.any());

        restStorageHandler.handle(request);

        verify(response, times(1)).setStatusCode(eq(StatusCode.INTERNAL_SERVER_ERROR.getStatusCode()));
        verify(response, times(1)).end(eq("redis down"));
    }

    @Test
    public void testPUTWithInvalidImportanceLevelHeader(TestContext testContext) {
        ModuleConfiguration config = new ModuleConfiguration().prefix("/").rejectStorageWriteOnLowMemory(true);
        restStorageHandler = new RestStorageHandler(vertx, log, storage, newRestStorageWastefulExceptionFactory(), config);

        // ARRANGE
        when(request.headers()).thenReturn(MultiMap.caseInsensitiveMultiMap().add(HttpRequestHeader.IMPORTANCE_LEVEL_HEADER.getName(), "not_a_number"));

        // ACT
        restStorageHandler.handle(request);

        // ASSERT
        verify(response, times(1)).setStatusCode(eq(StatusCode.BAD_REQUEST.getStatusCode()));
        verify(response, times(1)).setStatusMessage(eq(StatusCode.BAD_REQUEST.getStatusMessage()));
        verify(response, times(1)).end(eq("Invalid x-importance-level header: not_a_number"));
        verify(log, times(1)).error(
                eq("Rejecting PUT request to {} because {} header, has an invalid value: {}"),
                eq("/some/resource"),
                eq("x-importance-level"),
                eq("not_a_number"));
    }

    @Test
    public void testPUTWithEnabledRejectStorageWriteOnLowMemoryButNoHeaders(TestContext testContext) {
        ModuleConfiguration config = new ModuleConfiguration().prefix("/").rejectStorageWriteOnLowMemory(true);
        restStorageHandler = new RestStorageHandler(vertx, log, storage, newRestStorageWastefulExceptionFactory(), config);

        // ACT
        restStorageHandler.handle(request);

        // ASSERT
        verify(log, times(1)).debug(
                eq("Received PUT request to {} without {} header. Going to handle this request with highest importance"),
                eq("/some/resource"),
                eq("x-importance-level"));
    }

    @Test
    public void testPUTWithDisabledRejectStorageWriteOnLowMemoryButHeaders(TestContext testContext) {
        ModuleConfiguration config = new ModuleConfiguration().prefix("/").rejectStorageWriteOnLowMemory(false);
        restStorageHandler = new RestStorageHandler(vertx, log, storage, newRestStorageWastefulExceptionFactory(), config);

        // ARRANGE
        when(request.headers()).thenReturn(MultiMap.caseInsensitiveMultiMap().add(HttpRequestHeader.IMPORTANCE_LEVEL_HEADER.getName(), "50"));

        // ACT
        restStorageHandler.handle(request);

        // ASSERT
        verify(log, times(1)).warn(
                eq("Received request with {} header, but rejecting storage writes on " +
                        "low memory feature is disabled"),
                eq("x-importance-level"));
    }

    @Test
    public void testPUTWithNoMemoryUsageAvailable(TestContext testContext) {
        ModuleConfiguration config = new ModuleConfiguration().prefix("/").rejectStorageWriteOnLowMemory(true);
        restStorageHandler = new RestStorageHandler(vertx, log, storage, newRestStorageWastefulExceptionFactory(), config);

        // ARRANGE
        when(request.headers()).thenReturn(MultiMap.caseInsensitiveMultiMap().add(HttpRequestHeader.IMPORTANCE_LEVEL_HEADER.getName(), "50"));
        when(storage.getCurrentMemoryUsage("/some/resource")).thenReturn(Optional.empty());

        // ACT
        restStorageHandler.handle(request);

        // ASSERT
        verify(log, times(1)).warn(
                eq("Rejecting storage writes on low memory feature disabled, because current memory usage not available"));
    }

    @Test
    public void testRejectPUTRequestWhenMemoryUsageHigherThanImportanceLevel(TestContext testContext) {
        ModuleConfiguration config = new ModuleConfiguration().prefix("/").rejectStorageWriteOnLowMemory(true);
        restStorageHandler = new RestStorageHandler(vertx, log, storage, newRestStorageWastefulExceptionFactory(), config);

        // ARRANGE
        when(request.headers()).thenReturn(MultiMap.caseInsensitiveMultiMap().add(HttpRequestHeader.IMPORTANCE_LEVEL_HEADER.getName(), "50"));
        when(storage.getCurrentMemoryUsage("/some/resource")).thenReturn(Optional.of(75f));

        // ACT
        restStorageHandler.handle(request);

        // ASSERT
        verify(response, times(1)).setStatusCode(eq(StatusCode.INSUFFICIENT_STORAGE.getStatusCode()));
        verify(response, times(1)).setStatusMessage(eq(StatusCode.INSUFFICIENT_STORAGE.getStatusMessage()));
        verify(response, times(1)).end(eq(StatusCode.INSUFFICIENT_STORAGE.getStatusMessage()));
        verify(log, times(1)).info(
                eq("Rejecting PUT request to {} because current memory usage of {}% is higher than provided importance level of {}%"),
                eq("/some/resource"),
                eq("75"),
                eq(50));
    }

    @Test
    public void notifiesResourceAboutExceptionsOnRequest(TestContext testContext) throws NoSuchMethodException, InvocationTargetException, IllegalAccessException {

        // Force access to method because mocking Router.router(Vertx) would be much
        // harder...
        final Method putResourceMethod;
        {
            putResourceMethod = RestStorageHandler.class.getDeclaredMethod("putResource", RoutingContext.class);
            putResourceMethod.setAccessible(true);
        }

        // Keep track of state during test
        final boolean[] errorHandlerGotCalledPtr = new boolean[]{false};

        // Mock victim instance
        final RestStorageHandler victim;
        {
            final Vertx mockedVertx = new FailFastVertx();
            final Storage mockedStorage = new FailFastRestStorage() {
                @Override
                public void put(String path, String etag, boolean merge, long expire, String lockOwner, LockMode lockMode, long lockExpire, boolean storeCompressed, Handler<Resource> handler) {
                    final DocumentResource resource = new DocumentResource();
                    resource.writeStream = new FailFastVertxWriteStream<>() {
                        @Override
                        public Future<Void> write(Buffer t) {
                            log.debug("Somewhat irrelevant got written to the resource.");
                            return Future.succeededFuture();
                        }

                        @Override
                        public boolean writeQueueFull() {
                            return false;
                        }
                    };
                    resource.closeHandler = v -> log.debug("Resource closeHandler got called.");
                    resource.addErrorHandler(err -> {
                        synchronized (errorHandlerGotCalledPtr) {
                            log.debug("Resource errorHandler got called.");
                            errorHandlerGotCalledPtr[0] = true;
                        }
                    });
                    handler.handle(resource);
                }
            };
            final ModuleConfiguration config = new ModuleConfiguration();
            victim = new RestStorageHandler(mockedVertx, log, mockedStorage, newRestStorageWastefulExceptionFactory(), config);
        }

        // Mock request
        final RoutingContext routingContext;
        {
            final String requestPath = "/dadadel/gugusel";
            final MultiMap headers = MultiMap.caseInsensitiveMultiMap();
            headers.set("Content-Length", "1000");
            final HttpServerResponse response = new FailFastVertxHttpServerResponse() {
                @Override
                public HttpServerResponse setStatusCode(int statusCode) {
                    log.debug("Response status code got set to {}", statusCode);
                    return this;
                }

                @Override
                public HttpServerResponse setStatusMessage(String statusMessage) {
                    log.debug("Response status message got set to '{}'.", statusMessage);
                    return this;
                }

                @Override
                public Future<Void> end(String chunk) {
                    return Future.succeededFuture();
                }
            };
            final HttpServerRequest request = new FailFastVertxHttpServerRequest() {
                @Override
                public HttpServerRequest pause() {
                    log.debug("Request paused");
                    return this;
                }

                @Override
                public String path() {
                    return requestPath;
                }

                @Override
                public MultiMap headers() {
                    return headers;
                }

                @Override
                public String query() {
                    return "";
                }

                @Override
                public HttpServerRequest resume() {
                    log.debug("Request resumed.");
                    return this;
                }

                @Override
                public HttpServerRequest handler(Handler<Buffer> handler) {
                    final Buffer tooShortBuffer = new BufferImpl();
                    tooShortBuffer.setBytes(0, ("This messages intent is to be shorter than specified in header.").getBytes());
                    handler.handle(tooShortBuffer);
                    return this;
                }

                @Override
                public HttpServerRequest endHandler(Handler<Void> endHandler) {
                    // Ignore this because this request MUST NEVER END!
                    return this;
                }

                @Override
                public HttpServerRequest exceptionHandler(Handler<Throwable> handler) {
                    handler.handle(new Exception("TODO-what-to-do-here"));
                    return this;
                }
            };
            routingContext = new FailFastVertxWebRoutingContext() {
                @Override
                public HttpServerRequest request() {
                    return request;
                }

                @Override
                public HttpServerResponse response() {
                    return response;
                }
            };
        }

        // Trigger work
        putResourceMethod.invoke(victim, routingContext);

        synchronized (errorHandlerGotCalledPtr) {
            testContext.assertTrue(errorHandlerGotCalledPtr[0], "Victim failed to call error handler.");
        }
    }

    @Test
    public void rejectOverrideOfResourceByCollection(TestContext testContext) {
        final Async async = testContext.async();

        // Setup a storage where we can configure the resource to respond when a PUT occurs.
        final Storage storage;
        {
            storage = new FailFastRestStorage() {
                @Override
                public void put(String path, String etag, boolean merge, long expire, String lockOwner, LockMode lockMode, long lockExpire, boolean storeCompressed, Handler<Resource> handler) {
                    // Here we emulate behavior from "https://github.com/swisspush/vertx-rest-storage/blob/v2.5.7/src/main/java/org/swisspush/reststorage/RedisStorage.java#L837".
                    DocumentResource d = new DocumentResource();
                    d.exists = false;
                    try {
                        handler.handle(d);
                    } catch (RuntimeException e) {
                        testContext.fail(new Exception("Handler is not expected to throw anything for this scenario", e));
                    }
                }
            };
        }

        // Setup request we will trigger.
        final HttpServerRequestInternal request;
        {
            final HttpServerResponse response = new FailFastVertxHttpServerResponse() {
                private String statusMessage;
                private boolean ended = false;
                private final MultiMap headers = MultiMap.caseInsensitiveMultiMap();

                private Integer statusCode = null;

                @Override
                public boolean ended() {
                    return ended;
                }

                @Override
                public HttpServerResponse setStatusCode(int statusCode) {
                    this.statusCode = statusCode;
                    return this;
                }

                @Override
                public HttpServerResponse setStatusMessage(String statusMessage) {
                    this.statusMessage = statusMessage;
                    return this;
                }

                @Override
                public String getStatusMessage() {
                    return statusMessage;
                }

                @Override
                public MultiMap headers() {
                    return headers;
                }

                @Override
                public Future<Void> end() {
                    testContext.assertFalse(ended);
                    ended = true;
                    testContext.assertEquals(405, statusCode);
                    // Defer to ensure handler really is done (and doesn't do any crap after he called end).
                    vertx.setTimer(20, (delay) -> async.complete());
                    return Future.succeededFuture();
                }
            };
            request = new FailFastVertxHttpServerRequest() {
                private final MultiMap headers = MultiMap.caseInsensitiveMultiMap();

                @Override
                public HttpVersion version() {
                    return HttpVersion.HTTP_1_0;
                }

                @Override
                public HttpMethod method() {
                    return HttpMethod.PUT;
                }

                @Override
                public String path() {
                    return "/one/two";
                }

                @Override
                public String uri() {
                    return "http://127.0.0.1:1234" + path();
                }

                @Override
                public String getHeader(String headerName) {
                    return headers.get(headerName);
                }

                @Override
                public HttpServerRequest pause() {
                    return this;
                }

                @Override
                public HttpServerRequest resume() {
                    return this;
                }

                @Override
                public MultiMap headers() {
                    return headers;
                }

                @Override
                public HttpServerResponse response() {
                    return response;
                }

                @Override
                public String query() {
                    return "";
                }

                @Override
                public HostAndPort authority() {
                    return null;
                }
            };
        }

        // Setup victim
        final RestStorageHandler victim;
        {
            final ModuleConfiguration myConfig = new ModuleConfiguration().prefix("/").rejectStorageWriteOnLowMemory(true);
            victim = new RestStorageHandler(null, log, storage, newRestStorageWastefulExceptionFactory(), myConfig);
        }

        // Trigger our funny request.
        victim.handle(request);
    }

}
