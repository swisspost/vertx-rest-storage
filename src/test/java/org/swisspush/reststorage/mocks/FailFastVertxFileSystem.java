package org.swisspush.reststorage.mocks;

import io.vertx.core.Future;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.file.*;

import java.util.List;


public class FailFastVertxFileSystem implements FileSystem {

    protected final String msg;

    public FailFastVertxFileSystem() {
        this("Override this to provide your behaviour.");
    }

    public FailFastVertxFileSystem(String msg) {
        this.msg = msg;
    }

    @Override
    public Future<Void> copy(String from, String to) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<Void> copy(String from, String to, CopyOptions options) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public FileSystem copyBlocking(String from, String to) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<Void> copyRecursive(String from, String to, boolean recursive) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public FileSystem copyRecursiveBlocking(String from, String to, boolean recursive) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<Void> move(String from, String to) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<Void> move(String from, String to, CopyOptions options) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public FileSystem moveBlocking(String from, String to) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<Void> truncate(String path, long len) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public FileSystem truncateBlocking(String path, long len) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<Void> chmod(String path, String perms) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public FileSystem chmodBlocking(String path, String perms) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<Void> chmodRecursive(String path, String perms, String dirPerms) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public FileSystem chmodRecursiveBlocking(String path, String perms, String dirPerms) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<Void> chown(String path, String user, String group) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public FileSystem chownBlocking(String path, String user, String group) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<FileProps> props(String path) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public FileProps propsBlocking(String path) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<FileProps> lprops(String path) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public FileProps lpropsBlocking(String path) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<Void> link(String link, String existing) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public FileSystem linkBlocking(String link, String existing) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<Void> symlink(String link, String existing) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public FileSystem symlinkBlocking(String link, String existing) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<Void> unlink(String link) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public FileSystem unlinkBlocking(String link) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<String> readSymlink(String link) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public String readSymlinkBlocking(String link) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<Void> delete(String path) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public FileSystem deleteBlocking(String path) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<Void> deleteRecursive(String path) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public FileSystem deleteRecursiveBlocking(String path) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<Void> mkdir(String path) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public FileSystem mkdirBlocking(String path) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<Void> mkdir(String path, String perms) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public FileSystem mkdirBlocking(String path, String perms) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<Void> mkdirs(String path) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public FileSystem mkdirsBlocking(String path) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<Void> mkdirs(String path, String perms) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public FileSystem mkdirsBlocking(String path, String perms) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<List<String>> readDir(String path) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public List<String> readDirBlocking(String path) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<List<String>> readDir(String path, String filter) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public List<String> readDirBlocking(String path, String filter) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<Buffer> readFile(String path) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Buffer readFileBlocking(String path) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<Void> writeFile(String path, Buffer data) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public FileSystem writeFileBlocking(String path, Buffer data) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<AsyncFile> open(String path, OpenOptions options) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public AsyncFile openBlocking(String path, OpenOptions options) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<Void> createFile(String path) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public FileSystem createFileBlocking(String path) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<Void> createFile(String path, String perms) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public FileSystem createFileBlocking(String path, String perms) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<Boolean> exists(String path) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public boolean existsBlocking(String path) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<FileSystemProps> fsProps(String path) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public FileSystemProps fsPropsBlocking(String path) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<String> createTempDirectory(String prefix) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public String createTempDirectoryBlocking(String prefix) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<String> createTempDirectory(String prefix, String perms) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public String createTempDirectoryBlocking(String prefix, String perms) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<String> createTempDirectory(String dir, String prefix, String perms) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public String createTempDirectoryBlocking(String dir, String prefix, String perms) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<String> createTempFile(String prefix, String suffix) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public String createTempFileBlocking(String prefix, String suffix) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<String> createTempFile(String prefix, String suffix, String perms) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public String createTempFileBlocking(String prefix, String suffix, String perms) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public Future<String> createTempFile(String dir, String prefix, String suffix, String perms) {
        throw new UnsupportedOperationException(msg);
    }

    @Override
    public String createTempFileBlocking(String dir, String prefix, String suffix, String perms) {
        throw new UnsupportedOperationException(msg);
    }
}
