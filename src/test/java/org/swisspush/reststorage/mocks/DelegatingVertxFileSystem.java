package org.swisspush.reststorage.mocks;

import io.vertx.core.Future;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.file.*;

import java.util.List;


public class DelegatingVertxFileSystem implements FileSystem {

    private final FileSystem delegate;

    public DelegatingVertxFileSystem(FileSystem delegate) {
        this.delegate = delegate;
    }

    @Override
    public Future<Void> copy(String from, String to) {
        return delegate.copy(from, to);
    }

    @Override
    public Future<Void> copy(String from, String to, CopyOptions options) {
        return delegate.copy(from, to, options);
    }

    @Override
    public FileSystem copyBlocking(String from, String to) {
        return delegate.copyBlocking(from, to);
    }

    @Override
    public Future<Void> copyRecursive(String from, String to, boolean recursive) {
        return delegate.copyRecursive(from, to, recursive);
    }

    @Override
    public FileSystem copyRecursiveBlocking(String from, String to, boolean recursive) {
        return delegate.copyRecursiveBlocking(from, to, recursive);
    }

    @Override
    public Future<Void> move(String from, String to) {
        return delegate.move(from, to);
    }

    @Override
    public Future<Void> move(String from, String to, CopyOptions options) {
        return delegate.move(from, to, options);
    }

    @Override
    public FileSystem moveBlocking(String from, String to) {
        return delegate.moveBlocking(from, to);
    }

    @Override
    public Future<Void> truncate(String path, long len) {
        return delegate.truncate(path, len);
    }

    @Override
    public FileSystem truncateBlocking(String path, long len) {
        return delegate.truncateBlocking(path, len);
    }

    @Override
    public Future<Void> chmod(String path, String perms) {
        return delegate.chmod(path, perms);
    }

    @Override
    public FileSystem chmodBlocking(String path, String perms) {
        return delegate.chmodBlocking(path, perms);
    }

    @Override
    public Future<Void> chmodRecursive(String path, String perms, String dirPerms) {
        return delegate.chmodRecursive(path, perms, dirPerms);
    }

    @Override
    public FileSystem chmodRecursiveBlocking(String path, String perms, String dirPerms) {
        return delegate.chmodRecursiveBlocking(path, perms, dirPerms);
    }

    @Override
    public Future<Void> chown(String path, String user, String group) {
        return delegate.chown(path, user, group);
    }

    @Override
    public FileSystem chownBlocking(String path, String user, String group) {
        return delegate.chownBlocking(path, user, group);
    }

    @Override
    public Future<FileProps> props(String path) {
        return delegate.props(path);
    }

    @Override
    public FileProps propsBlocking(String path) {
        return delegate.propsBlocking(path);
    }

    @Override
    public Future<FileProps> lprops(String path) {
        return delegate.lprops(path);
    }

    @Override
    public FileProps lpropsBlocking(String path) {
        return delegate.lpropsBlocking(path);
    }

    @Override
    public Future<Void> link(String link, String existing) {
        return delegate.link(link, existing);
    }

    @Override
    public FileSystem linkBlocking(String link, String existing) {
        return delegate.linkBlocking(link, existing);
    }

    @Override
    public Future<Void> symlink(String link, String existing) {
        return delegate.symlink(link, existing);
    }

    @Override
    public FileSystem symlinkBlocking(String link, String existing) {
        return delegate.symlinkBlocking(link, existing);
    }

    @Override
    public Future<Void> unlink(String link) {
        return delegate.unlink(link);
    }

    @Override
    public FileSystem unlinkBlocking(String link) {
        return delegate.unlinkBlocking(link);
    }

    @Override
    public Future<String> readSymlink(String link) {
        return delegate.readSymlink(link);
    }

    @Override
    public String readSymlinkBlocking(String link) {
        return delegate.readSymlinkBlocking(link);
    }

    @Override
    public Future<Void> delete(String path) {
        return delegate.delete(path);
    }

    @Override
    public FileSystem deleteBlocking(String path) {
        return delegate.deleteBlocking(path);
    }

    @Override
    public Future<Void> deleteRecursive(String path) {
        return delegate.deleteRecursive(path);
    }

    @Override
    public FileSystem deleteRecursiveBlocking(String path) {
        return delegate.deleteRecursiveBlocking(path);
    }

    @Override
    public Future<Void> mkdir(String path) {
        return delegate.mkdir(path);
    }

    @Override
    public FileSystem mkdirBlocking(String path) {
        return delegate.mkdirBlocking(path);
    }

    @Override
    public Future<Void> mkdir(String path, String perms) {
        return delegate.mkdir(path, perms);
    }

    @Override
    public FileSystem mkdirBlocking(String path, String perms) {
        return delegate.mkdirBlocking(path, perms);
    }

    @Override
    public Future<Void> mkdirs(String path) {
        return delegate.mkdirs(path);
    }

    @Override
    public FileSystem mkdirsBlocking(String path) {
        return delegate.mkdirsBlocking(path);
    }

    @Override
    public Future<Void> mkdirs(String path, String perms) {
        return delegate.mkdirs(path, perms);
    }

    @Override
    public FileSystem mkdirsBlocking(String path, String perms) {
        return delegate.mkdirsBlocking(path, perms);
    }

    @Override
    public Future<List<String>> readDir(String path) {
        return delegate.readDir(path);
    }

    @Override
    public List<String> readDirBlocking(String path) {
        return delegate.readDirBlocking(path);
    }

    @Override
    public Future<List<String>> readDir(String path, String filter) {
        return delegate.readDir(path, filter);
    }

    @Override
    public List<String> readDirBlocking(String path, String filter) {
        return delegate.readDirBlocking(path, filter);
    }

    @Override
    public Future<Buffer> readFile(String path) {
        return delegate.readFile(path);
    }

    @Override
    public Buffer readFileBlocking(String path) {
        return delegate.readFileBlocking(path);
    }

    @Override
    public Future<Void> writeFile(String path, Buffer data) {
        return delegate.writeFile(path, data);
    }

    @Override
    public FileSystem writeFileBlocking(String path, Buffer data) {
        return delegate.writeFileBlocking(path, data);
    }

    @Override
    public Future<AsyncFile> open(String path, OpenOptions options) {
        return delegate.open(path, options);
    }

    @Override
    public AsyncFile openBlocking(String path, OpenOptions options) {
        return delegate.openBlocking(path, options);
    }

    @Override
    public Future<Void> createFile(String path) {
        return delegate.createFile(path);
    }

    @Override
    public FileSystem createFileBlocking(String path) {
        return delegate.createFileBlocking(path);
    }

    @Override
    public Future<Void> createFile(String path, String perms) {
        return delegate.createFile(path, perms);
    }

    @Override
    public FileSystem createFileBlocking(String path, String perms) {
        return delegate.createFileBlocking(path, perms);
    }

    @Override
    public Future<Boolean> exists(String path) {
        return delegate.exists(path);
    }

    @Override
    public boolean existsBlocking(String path) {
        return delegate.existsBlocking(path);
    }

    @Override
    public Future<FileSystemProps> fsProps(String path) {
        return delegate.fsProps(path);
    }

    @Override
    public FileSystemProps fsPropsBlocking(String path) {
        return delegate.fsPropsBlocking(path);
    }

    @Override
    public Future<String> createTempDirectory(String prefix) {
        return delegate.createTempDirectory(prefix);
    }

    @Override
    public String createTempDirectoryBlocking(String prefix) {
        return delegate.createTempDirectoryBlocking(prefix);
    }

    @Override
    public Future<String> createTempDirectory(String prefix, String perms) {
        return delegate.createTempDirectory(prefix, perms);
    }

    @Override
    public String createTempDirectoryBlocking(String prefix, String perms) {
        return delegate.createTempDirectoryBlocking(prefix, perms);
    }

    @Override
    public Future<String> createTempDirectory(String dir, String prefix, String perms) {
        return delegate.createTempDirectory(dir, prefix, perms);
    }

    @Override
    public String createTempDirectoryBlocking(String dir, String prefix, String perms) {
        return delegate.createTempDirectoryBlocking(dir, prefix, perms);
    }

    @Override
    public Future<String> createTempFile(String prefix, String suffix) {
        return delegate.createTempFile(prefix, suffix);
    }

    @Override
    public String createTempFileBlocking(String prefix, String suffix) {
        return delegate.createTempFileBlocking(prefix, suffix);
    }

    @Override
    public Future<String> createTempFile(String prefix, String suffix, String perms) {
        return delegate.createTempFile(prefix, suffix, perms);
    }

    @Override
    public String createTempFileBlocking(String prefix, String suffix, String perms) {
        return delegate.createTempFileBlocking(prefix, suffix, perms);
    }

    @Override
    public Future<String> createTempFile(String dir, String prefix, String suffix, String perms) {
        return delegate.createTempFile(dir, prefix, suffix, perms);
    }

    @Override
    public String createTempFileBlocking(String dir, String prefix, String suffix, String perms) {
        return delegate.createTempFileBlocking(dir, prefix, suffix, perms);
    }
}
