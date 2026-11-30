package org.swisspush.reststorage;

import io.restassured.http.ContentType;
import io.vertx.ext.unit.Async;
import io.vertx.ext.unit.TestContext;
import io.vertx.ext.unit.junit.VertxUnitRunner;
import org.junit.Test;
import org.junit.runner.RunWith;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static io.restassured.RestAssured.*;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItems;

@RunWith(VertxUnitRunner.class)
public class FilesystemStorageIntegrationTest extends FilesystemStorageTestCase {

    @Test
    public void testGetCollection(TestContext testContext) {
        Async async = testContext.async();
        String path = TEST_FILES_PATH + "/collection/sub/resources/";
        with().body("<h1>nemo.html</h1>").put(path + "nemo.html");
        with().body("<h1>index.html</h1>").put(path + "index.html");
        get(path).then().assertThat().statusCode(200)
                .contentType("application/json")
                .body("resources", hasItems("index.html", "nemo.html"));
        async.complete();
    }

    @Test
    public void testGetCollectionWithOffsetAtOrBeyondEndReturnsEmptyPage(TestContext testContext) {
        Async async = testContext.async();
        String path = TEST_FILES_PATH + "/paging/offsetBeyondEnd/resources/";
        for (String name : new String[]{"a", "b", "c", "d", "e"}) {
            with().body(name).put(path + name);
        }
        get(path + "?offset=5&limit=2").then().assertThat().statusCode(200).body("resources", empty());
        get(path + "?offset=8&limit=2").then().assertThat().statusCode(200).body("resources", empty());
        get(path + "?offset=5").then().assertThat().statusCode(200).body("resources", empty());
        async.complete();
    }

    @Test
    public void testGetCollectionLastPageContainsOnlyRemainingItems(TestContext testContext) {
        Async async = testContext.async();
        String path = TEST_FILES_PATH + "/paging/lastPage/resources/";
        for (String name : new String[]{"a", "b", "c", "d", "e"}) {
            with().body(name).put(path + name);
        }
        get(path + "?offset=3&limit=2").then().assertThat().statusCode(200).body("resources", contains("d", "e"));
        get(path + "?offset=4&limit=2").then().assertThat().statusCode(200).body("resources", contains("e"));
        get(path + "?offset=2").then().assertThat().statusCode(200).body("resources", contains("c", "d", "e"));
        async.complete();
    }

    @Test
    public void testGetCollectionWithLimitZeroReturnsEmptyPage(TestContext testContext) {
        Async async = testContext.async();
        String path = TEST_FILES_PATH + "/paging/limitZero/resources/";
        with().body("a").put(path + "a");
        get(path + "?limit=0").then().assertThat().statusCode(200).body("resources", empty());
        get(path + "?offset=1&limit=0").then().assertThat().statusCode(200).body("resources", empty());
        get(path + "?limit=-1").then().assertThat().statusCode(200).body("resources", contains("a"));
        async.complete();
    }

    @Test
    public void testPagingUntilEmptyPageTerminates(TestContext testContext) {
        Async async = testContext.async();
        String path = TEST_FILES_PATH + "/paging/loop/resources/";
        List<String> expected = Arrays.asList("a", "b", "c", "d", "e");
        for (String name : expected) {
            with().body(name).put(path + name);
        }
        final int limit = 2;
        final int maxPages = 20;
        List<String> visited = new ArrayList<>();
        boolean terminated = false;
        for (int page = 0; page < maxPages; page++) {
            List<String> names = get(path + "?offset=" + (page * limit) + "&limit=" + limit)
                    .then().assertThat().statusCode(200).extract().jsonPath().getList("resources", String.class);
            if (names.isEmpty()) {
                terminated = true;
                break;
            }
            visited.addAll(names);
        }
        testContext.assertTrue(terminated, "No empty page within " + maxPages + " pages, visited " + visited);
        testContext.assertEquals(expected, visited);
        async.complete();
    }

    @Test
    public void testDeleteCollectionWithRecursiveParameter(TestContext testContext) {
        Async async = testContext.async();
        String path = TEST_FILES_PATH + "/collection/sub/resources/";
        with().body("<h1>nemo.html</h1>").put(path + "nemo.html");
        get(path +"nemo.html").then().assertThat().
                statusCode(200).
                assertThat().
                contentType(ContentType.HTML);

        //delete non-empty collection
        with().param("recursive", true).delete(path).then().assertThat().statusCode(200);

        get(path +"nemo.html").then().assertThat().
                statusCode(404);

        async.complete();
    }

    @Test
    public void testDeleteCollectionWithoutRecursiveParameter(TestContext testContext) {
        Async async = testContext.async();
        String path = TEST_FILES_PATH + "/collection/sub/resources/";
        with().body("<h1>nemo.html</h1>").put(path + "nemo.html");
        get(path +"nemo.html").then().assertThat().
                statusCode(200).
                assertThat().
                contentType(ContentType.HTML);

        //delete non-empty collection
        delete(path).then().assertThat().statusCode(400).body(equalTo("Bad Request: directory not empty. Use recursive=true parameter to delete"));

        get(path +"nemo.html").then().assertThat().
                statusCode(200);

        async.complete();
    }
}
