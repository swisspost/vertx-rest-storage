package org.swisspush.reststorage;

import io.vertx.core.Handler;
import io.vertx.core.Vertx;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.stream.Stream;


/**
 * This type handles listing of directories in filesystem.
 *
 * <p>Internally it makes use of worker-threads to keep eventloop-thread
 * responsive.</p>
 */
public class FileSystemDirLister {

    private static final Logger log = LoggerFactory.getLogger(FileSystemDirLister.class);
    private final Vertx vertx;
    private final String root;

    public FileSystemDirLister(Vertx vertx, String root) {
        this.vertx = vertx;
        this.root = root;
    }

    public void handleListingRequest(String path, final int offset, final int count, final Handler<Resource> handler) {
        // Delegate work to worker thread from thread pool.
        log.trace("Delegate to worker pool");
        final long startTimeMillis = System.currentTimeMillis();
        vertx.<CollectionResource>executeBlocking(() -> {
            log.trace("Welcome on worker-thread.");
            final CollectionResource result = listDirBlocking(path, offset, count);
            log.trace("worker-thread says bye.");
            return result;
        }).onComplete(event -> {
            log.trace("Welcome back on eventloop-thread.");
            if (log.isDebugEnabled()) {
                final long durationMillis = System.currentTimeMillis() - startTimeMillis;
                log.debug("List directory contents of '{}' took {}ms", path, durationMillis);
            }
            if (event.failed()) {
                log.error("Directory listing failed.", event.cause());
                final Resource erroneousResource = new Resource() {{
                    // Set fields according to documentation in Resource class.
                    name = Paths.get(path).getFileName().toString();
                    exists = false;
                    error = rejected = invalid = true;
                    errorMessage = invalidMessage = event.cause().getMessage();
                }};
                handler.handle(erroneousResource);
            } else {
                handler.handle((Resource) event.result());
            }
        });
        log.trace("Work delegated.");
    }

    private CollectionResource listDirBlocking(String path, int offset, int count) throws IOException {
        //
        // HINT: This method gets executed on a worker thread!
        //
        // Convert String to Path
        final Path searchPath = Paths.get(canonicalizeVirtualPath(path));
        // Prepare our result.
        final CollectionResource collection = new CollectionResource() {{
            items = new ArrayList<>(128);
        }};
        final String fullPath = canonicalizeVirtualPath(path);
        try (Stream<Path> source = Files.list(searchPath)) {
            source.forEach(entry -> {
                final String entryName = entry.getFileName().toString();
                log.trace("Processing entry '{}'", entryName);
                if (".tmp".equals(entryName) && fullPath.length() == root.length()) {
                    // Ignore hidden '/.tmp/' directory.
                    return;
                }
                // Create resource representing currently processed directory entry.
                final Resource resource;
                if (Files.isDirectory(entry)) {
                    resource = new CollectionResource();
                } else if (Files.isRegularFile(entry)) {
                    resource = new DocumentResource();
                } else {
                    resource = new Resource();
                    resource.exists = false;
                }
                resource.name = entryName;
                collection.items.add(resource);
            });
        }
        Collections.sort(collection.items);
        collection.paginate(offset, count);
        return collection;
    }

    private String canonicalizeVirtualPath(String path) {
        return canonicalizeRealPath(root + path);
    }

    private static String canonicalizeRealPath(String path) {
        try {
            return new File(path).getCanonicalPath();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

}
