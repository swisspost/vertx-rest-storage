package org.swisspush.reststorage;

import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Vertx;
import io.vertx.core.file.FileProps;
import io.vertx.core.file.FileSystem;
import io.vertx.core.file.FileSystemException;
import io.vertx.core.file.OpenOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.swisspush.reststorage.exception.RestStorageExceptionFactory;
import org.swisspush.reststorage.util.LockMode;

import java.io.File;
import java.io.IOException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.Stream;


public class FileSystemStorage implements Storage {

    private static final OpenOptions OPEN_OPTIONS_READ_ONLY = new OpenOptions().setWrite(false).setCreate(false);

    private final String root;
    private final Vertx vertx;
    private final RestStorageExceptionFactory exceptionFactory;
    private final int rootLen;
    private final FileSystemDirLister fileSystemDirLister;

    private final Logger log = LoggerFactory.getLogger(FileSystemStorage.class);

    public FileSystemStorage(Vertx vertx, RestStorageExceptionFactory exceptionFactory, String root) {
        this.vertx = vertx;
        this.exceptionFactory = exceptionFactory;
        this.fileSystemDirLister = new FileSystemDirLister(vertx, root);
        // Unify format for simpler work.
        String tmpRoot;
        try {
            tmpRoot = new File(root).getCanonicalPath();
        } catch (IOException e) {
            throw new IllegalArgumentException("Failed to canonicalize root: '"+root+"'.", e);
        }
        // Fix ugly operating systems.
        if( File.separatorChar == '\\' ){
            tmpRoot = tmpRoot.replaceAll("\\\\","/");
        }
        this.root = tmpRoot;

        // Cache string length of root without trailing slashes
        int rootLen;
        for( rootLen=tmpRoot.length()-1 ; tmpRoot.charAt(rootLen) == '/' ; --rootLen );
        this.rootLen = rootLen;
    }

    @Override
    public Optional<Float> getCurrentMemoryUsage() {
        throw new UnsupportedOperationException("Method 'getCurrentMemoryUsage' is not yet implemented for the FileSystemStorage");
    }

    @Override
    public void get(String path, String etag, final int offset, final int count, final Handler<Resource> handler) {
        final String fullPath = canonicalize(path);
        log.debug("GET {}", path);
        fileSystem().exists(fullPath).onComplete(booleanAsyncResult -> {
            if( booleanAsyncResult.failed() ){
                String msg = "vertx.fileSystem().exists()";
                if (log.isWarnEnabled()) {
                    log.warn(msg, exceptionFactory.newException("fileSystem().exists(" + fullPath + ") failed",
                        booleanAsyncResult.cause()));
                }
                Resource r = new Resource();
                r.error = true;
                r.errorMessage = msg +": "+ booleanAsyncResult.cause().getMessage();
                handler.handle(r);
                return;
            }
            var result = booleanAsyncResult.result();
            if( result == null || result == false ){
                log.debug("No such file '{}' ({})", path, fullPath);
                Resource r = new Resource();
                r.exists = false;
                handler.handle(r);
                return;
            }
            fileSystem().props(fullPath).onComplete(filePropsAsyncResult -> {
                if( filePropsAsyncResult.failed() ){
                    String msg = "vertx.fileSystem().props()";
                    if (log.isWarnEnabled()) {
                        log.warn(msg, exceptionFactory.newException("fileSystem().props(" + fullPath + ")",
                            filePropsAsyncResult.cause()));
                    }
                    Resource r = new Resource();
                    r.error = true;
                    r.errorMessage = msg +": "+ filePropsAsyncResult.cause().getMessage();
                    handler.handle(r);
                    return;
                }
                final FileProps props = filePropsAsyncResult.result();
                if (props.isDirectory()) {
                    log.debug("Delegate directory listing of '{}'", path);
                    fileSystemDirLister.handleListingRequest(path, offset, count, handler);
                } else if (props.isRegularFile()) {
                    log.debug("Open file '{}' ({})", path, fullPath);
                    fileSystem().open(fullPath, OPEN_OPTIONS_READ_ONLY).onComplete(event1 -> {
                        DocumentResource d = new DocumentResource();
                        if (event1.failed()) {
                            log.warn("Failed to open '{}' for read", path, event1.cause());
                            d.error = true;
                            d.errorMessage = event1.cause().getMessage();
                        } else {
                            log.debug("Successfully opened '{}' which is {} bytes in size.", path, props.size());
                            d.length = props.size();
                            d.readStream = new LoggingFileReadStream<>(d.length, path, event1.result());
                            d.closeHandler = v -> {
                                log.debug("Resource got closed. Close file now '{}'", path);
                                event1.result().close();
                            };
                        }
                        handler.handle(d);
                    });
                } else {
                    // Is it a link maybe? Block device? Char device?
                    log.warn("Unknown filetype. Report 'no such file' for '{}'", path);
                    Resource r = new Resource();
                    r.exists = false;
                    handler.handle(r);
                }
            });
        });
    }

    @Override
    public void put(String path, String etag, boolean merge, long expire, final Handler<Resource> handler) {
        put(path, etag, merge, expire, "", LockMode.SILENT, 0, handler);
    }

    @Override
    public void put(String path, String etag, boolean merge, long expire, String lockOwner, LockMode lockMode, long lockExpire, Handler<Resource> handler) {
        final String fullPath = canonicalize(path);
        fileSystem().exists(fullPath).onComplete(event -> {
            if (event.result()) {
                fileSystem().props(fullPath).onComplete(event1 -> {
                    final FileProps props = event1.result();
                    if (props.isDirectory()) {
                        CollectionResource c = new CollectionResource();
                        handler.handle(c);
                    } else if (props.isRegularFile()) {
                        putFile(handler, fullPath);
                    } else {
                        Resource r = new Resource();
                        r.exists = false;
                        handler.handle(r);
                    }
                });
            } else {
                final String dirName = dirName(fullPath);
                fileSystem().exists(dirName).onComplete(event1 -> {
                    if (event1.result()) {
                        putFile(handler, fullPath);
                    } else {
                        fileSystem().mkdirs(dirName).onComplete(event2 -> putFile(handler, fullPath));
                    }
                });
            }
        });
    }

    @Override
    public void put(String path, String etag, boolean merge, long expire, String lockOwner, LockMode lockMode, long lockExpire, boolean storeCompressed, Handler<Resource> handler) {
        if (storeCompressed) {
            log.warn("PUT with storeCompressed option is not yet implemented in file system storage. Ignoring storeCompressed option value");
        }
        put(path, etag, merge, expire, "", LockMode.SILENT, 0, handler);
    }

    private void putFile(final Handler<Resource> handler, final String fullPath) {
        // Delegate work to a dedicated file putter.
        final FilePutter filePutter;
        filePutter = new FilePutter(vertx, root, fullPath, handler);
        filePutter.execute();
    }

    @Override
    public void delete(String path, String lockOwner, LockMode lockMode, long lockExpire, boolean confirmCollectionDelete,
                       boolean deleteRecursive, final Handler<Resource> handler ) {
        final String fullPath = canonicalize(path);

        boolean deleteRecursiveInFileSystem = true;
        if(confirmCollectionDelete && !deleteRecursive){
            deleteRecursiveInFileSystem = false;
        }
        boolean finalDeleteRecursiveInFileSystem = deleteRecursiveInFileSystem;

        fileSystem().exists(fullPath).onComplete(event -> {
            if (event.result()) {
                final Future<Void> deleteFuture = finalDeleteRecursiveInFileSystem
                        ? fileSystem().deleteRecursive(fullPath)
                        : fileSystem().delete(fullPath);
                deleteFuture.onComplete(event1 -> {
                    Resource resource = new Resource();
                    if (event1.failed()) {
                        if(event1.cause().getCause() != null && event1.cause().getCause() instanceof DirectoryNotEmptyException){
                            resource.error = true;
                            resource.errorMessage = "directory not empty. Use recursive=true parameter to delete";
                        } else {
                            resource.exists = false;
                        }
                    }else{
                        deleteEmptyParentDirs(new File(path).getParent());
                    }
                    handler.handle(resource);
                });
            } else {
                Resource r = new Resource();
                r.exists = false;
                handler.handle(r);
            }
        });
    }

    /**
     * Deletes all empty parent directories starting at specified directory.
     *
     * @param path
     *      Most deep (virtual) directory to start bubbling up deletion of empty
     *      directories.
     */
    private void deleteEmptyParentDirs(String path) {
        final FileSystem fileSystem = fileSystem();
        final String pathAbs = canonicalize(path);

        // Analyze if we reached root.
        int pathLen;
        // Evaluate length of current path excluding trailing slashes by searching
        // last non-slash (backslash of course on windows).
        for( pathLen=pathAbs.length()-1 ; pathAbs.charAt(pathLen) == File.separatorChar ; --pathLen );
        if( rootLen == pathLen ){
            // We do NOT want to delete our virtual root even it is empty :)
            log.debug( "Stop deletion here to keep virtual root '{}'.", root );
            return;
        }

        log.debug( "Delete directory if empty '{}'.", pathAbs);
        fileSystem.delete(pathAbs).onComplete(result -> {
            if( result.succeeded() ){
                // Bubbling up to parent.
                final String parentPath = new File(path).getParent();
                // HINT 1: We go recursive here!
                // HINT 2: When debugging stack traces keep in mind this recursion occurs
                //         asynchronous and therefore is not really a recursion :)
                deleteEmptyParentDirs( parentPath );
            }else{
                final Throwable cause = result.cause();
                if(cause instanceof FileSystemException && cause.getCause() instanceof DirectoryNotEmptyException){
                    // Failed to delete directory because it's not empty. Therefore we must not
                    // delete it at all and we're done now.
                    log.debug( "Directory '{}' not empty. Stop bubbling deleting dirs.", pathAbs);
                }else if(cause instanceof FileSystemException && cause.getCause() instanceof NoSuchFileException){
                    // Somehow a caller requested to delete a directory which seems not to exist.
                    // This should never be the case theoretically. (except maybe some race
                    // conditions?)
                    log.warn( "Ignored to delete non-existing dir '{}'.", pathAbs );
                }else{
                    // This case should not happen. At least up to now i've no idea of a valid
                    // scenario for this one.
                    log.error("Unexpected error while deleting empty directories." , cause);
                }
            }
        });
    }

    public String canonicalize(String path) {
        try {
            return new File(root + path).getCanonicalPath();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    private String dirName(String path) {
        return new File(path).getParent();
    }

    private FileSystem fileSystem() {
        return vertx.fileSystem();
    }

    @Override
    public void cleanup(Handler<DocumentResource> handler, String cleanupResourcesAmount) {
        // nothing to do here
    }

    @Override
    public void storageExpand(String path, String etag, List<String> subResources, Handler<Resource> handler) {
        throw new UnsupportedOperationException("Method 'storageExpand' is not yet implemented for the FileSystemStorage");
    }

    @Override
    public void list(String path, int limit, String filter, long cursor, Handler<PathListResource> handler) {
        vertx.<PathListResource>executeBlocking(() -> {
            PathListResource result = new PathListResource();
            result.paths = new java.util.ArrayList<>();
            Path fullPath = Path.of(canonicalize(path));
            if (!Files.exists(fullPath)) {
                result.exists = false;
                return result;
            }
            if (Files.isRegularFile(fullPath)) {
                return result;
            }
            final long offset = Math.max(cursor, 0L);
            try (Stream<Path> pathStream = Files.walk(fullPath)) {
                List<String> matched = pathStream
                        .filter(Files::isRegularFile)
                        .map(this::toStoragePath)
                        .filter(p -> filter == null || filter.isEmpty() || p.contains(filter))
                        .sorted()
                        .collect(Collectors.toList());
                // offset is clamped to matched.size() before adding limit so "offset + limit" can never
                // overflow (both operands are then bounded by int-range values), even for an adversarial
                // cursor up to Long.MAX_VALUE; the result is safely narrowed to int only once bounded by
                // matched.size() (an int-indexed List).
                long clampedOffset = Math.min(offset, matched.size());
                int toIndex = (int) Math.min(clampedOffset + limit, matched.size());
                if (offset < matched.size()) {
                    result.paths.addAll(matched.subList((int) offset, toIndex));
                }
                result.nextCursor = toIndex < matched.size() ? toIndex : 0;
                return result;
            } catch (IOException e) {
                result.error = true;
                result.errorMessage = e.getMessage();
                return result;
            }
        }).onComplete(event -> handler.handle(event.result()));
    }

    private String toStoragePath(Path path) {
        String relativePath = Path.of(root).relativize(path).toString().replace(File.separatorChar, '/');
        return "/" + relativePath;
    }
}
