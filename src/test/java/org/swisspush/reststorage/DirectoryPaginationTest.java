package org.swisspush.reststorage;

import io.vertx.core.Handler;
import io.vertx.core.Vertx;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.swisspush.reststorage.s3.S3FileSystemDirLister;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.swisspush.reststorage.exception.RestStorageExceptionFactory.newRestStorageWastefulExceptionFactory;

/**
 * Reproduces endless offset/limit paging against filesystem and S3 directory listings (S3 is exercised
 * through {@link S3FileSystemDirLister} on a local directory). A client that pages until it receives an
 * empty page must terminate and must see every item exactly once.
 */
@RunWith(Parameterized.class)
public class DirectoryPaginationTest {
    private static final List<String> ALL = Arrays.asList("a", "b", "c", "d", "e");
    private static final int MAX_PAGES = 20;

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> backends() {
        return Arrays.asList(new Object[][]{
                {"FileSystemDirLister"},
                {"FileSystemStorage"},
                {"S3FileSystemDirLister"}
        });
    }

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    private final String backend;
    private Vertx vertx;
    private Listing listing;

    public DirectoryPaginationTest(String backend) {
        this.backend = backend;
    }

    @Before
    public void setUp() throws Exception {
        Path root = temporaryFolder.newFolder().toPath();
        Path directory = Files.createDirectory(root.resolve("data"));
        for (String name : ALL) {
            Files.createFile(directory.resolve(name));
        }
        vertx = Vertx.vertx();
        String rootPath = root.toString().replace('\\', '/');
        switch (backend) {
            case "FileSystemDirLister":
                FileSystemDirLister filesystem = new FileSystemDirLister(vertx, rootPath);
                listing = (offset, count, handler) -> filesystem.handleListingRequest("/data", offset, count, handler);
                break;
            case "FileSystemStorage":
                FileSystemStorage storage = new FileSystemStorage(vertx, newRestStorageWastefulExceptionFactory(), rootPath);
                listing = (offset, count, handler) -> storage.get("/data", null, offset, count, handler);
                break;
            default:
                S3FileSystemDirLister s3 = new S3FileSystemDirLister(vertx, rootPath);
                listing = (offset, count, handler) -> s3.handleListingRequest(directory, offset, count, handler);
        }
    }

    @After
    public void tearDown() throws Exception {
        vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    @Test
    public void firstAndMiddlePagesAreReturned() throws Exception {
        assertPage(0, 2, "a", "b");
        assertPage(2, 2, "c", "d");
    }

    @Test
    public void pageEndingExactlyAtEndOfCollectionReturnsOnlyThatPage() throws Exception {
        assertPage(3, 2, "d", "e");
    }

    @Test
    public void lastPartialPageReturnsOnlyRemainingItems() throws Exception {
        assertPage(4, 2, "e");
    }

    @Test
    public void offsetAtEndOfCollectionReturnsEmptyPage() throws Exception {
        assertPage(5, 2);
    }

    @Test
    public void offsetBeyondEndOfCollectionReturnsEmptyPage() throws Exception {
        assertPage(8, 2);
        assertPage(Integer.MAX_VALUE, 2);
    }

    @Test
    public void offsetAtEndWithUnlimitedCountReturnsEmptyPage() throws Exception {
        assertPage(5, -1);
    }

    @Test
    public void offsetWithUnlimitedCountReturnsRemainingItems() throws Exception {
        assertPage(2, -1, "c", "d", "e");
    }

    @Test
    public void countExceedingRemainingItemsReturnsRemainingItems() throws Exception {
        assertPage(2, 100, "c", "d", "e");
    }

    @Test
    public void hugeCountDoesNotOverflow() throws Exception {
        assertPage(2, Integer.MAX_VALUE, "c", "d", "e");
    }

    @Test
    public void zeroCountReturnsEmptyPage() throws Exception {
        assertPage(0, 0);
        assertPage(2, 0);
    }

    @Test
    public void withoutLimitAllItemsAreReturned() throws Exception {
        assertPage(0, -1, "a", "b", "c", "d", "e");
    }

    @Test
    public void pagingUntilEmptyPageTerminatesAndVisitsEveryItemOnce() throws Exception {
        List<String> problems = new ArrayList<>();
        for (int limit : new int[]{1, 2, 3, 4, 5, 6, 100}) {
            List<String> visited = new ArrayList<>();
            boolean terminated = false;
            for (int page = 0; page < MAX_PAGES; page++) {
                List<String> names = list(page * limit, limit);
                if (names.isEmpty()) {
                    terminated = true;
                    break;
                }
                visited.addAll(names);
            }
            if (!terminated) {
                problems.add("limit=" + limit + ": no empty page within " + MAX_PAGES + " pages");
            } else if (!ALL.equals(visited)) {
                problems.add("limit=" + limit + ": visited " + visited);
            }
        }
        assertTrue("Paging problems: " + problems, problems.isEmpty());
    }

    @Test
    public void pagingUntilShortPageTerminatesAndVisitsEveryItemOnce() throws Exception {
        int limit = 2;
        List<String> visited = new ArrayList<>();
        boolean terminated = false;
        for (int page = 0; page < MAX_PAGES; page++) {
            List<String> names = list(page * limit, limit);
            visited.addAll(names);
            if (names.size() < limit) {
                terminated = true;
                break;
            }
        }
        assertTrue("A short page was never returned, visited " + visited, terminated);
        assertEquals(ALL, visited);
    }

    private void assertPage(int offset, int count, String... expected) throws Exception {
        assertEquals("offset=" + offset + ", count=" + count, Arrays.asList(expected), list(offset, count));
    }

    private List<String> list(int offset, int count) throws Exception {
        CompletableFuture<Resource> result = new CompletableFuture<>();
        listing.list(offset, count, result::complete);
        Resource resource = result.get(5, TimeUnit.SECONDS);
        assertFalse("offset=" + offset + ", count=" + count + " failed: " + resource.errorMessage, resource.error);
        if (!(resource instanceof CollectionResource)) {
            return Collections.emptyList();
        }
        return ((CollectionResource) resource).items.stream().map(item -> item.name).collect(Collectors.toList());
    }

    private interface Listing {
        void list(int offset, int count, Handler<Resource> handler);
    }
}
