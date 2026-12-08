/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider.ListingPage;
import org.junit.Before;

import java.io.IOException;
import java.lang.reflect.Method;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.sameInstance;

/**
 * {@link AllowlistEnforcingStorageProvider} checks every path before the provider beneath it sees it, and hands that
 * provider the path it checked. Each test drives every path-taking method of {@link StorageProvider} through the
 * wrapper against a provider that only records what reached it.
 */
public class AllowlistEnforcingStorageProviderTests extends ESTestCase {

    /** One path-taking call, named so a failure says which method let a path through. */
    private record PathCall(String name, Call call) {}

    private interface Call {
        void call(StorageProvider provider, StoragePath path) throws IOException;
    }

    /** Every path-taking method of {@link StorageProvider}; {@link #testEveryPathTakingMethodIsChecked} keeps it complete. */
    private static final List<PathCall> EVERY_PATH_CALL = List.of(
        new PathCall("newObject(path)", (p, path) -> p.newObject(path)),
        new PathCall("newObject(path, length)", (p, path) -> p.newObject(path, 10L)),
        new PathCall("newObject(path, length, lastModified)", (p, path) -> p.newObject(path, 10L, Instant.EPOCH)),
        new PathCall("newObject(path, length, lastModified, version)", (p, path) -> p.newObject(path, 10L, Instant.EPOCH, "v1")),
        new PathCall("listObjects(prefix, recursive)", (p, path) -> p.listObjects(path, true)),
        new PathCall("listObjects(prefix, namePrefix, recursive)", (p, path) -> p.listObjects(path, "part-", false)),
        new PathCall("listObjectsPage", (p, path) -> p.listObjectsPage(path, "", true, null)),
        new PathCall("listChildren", (p, path) -> p.listChildren(path, 10)),
        new PathCall("exists", (p, path) -> p.exists(path)),
        new PathCall("objectMetadata", (p, path) -> p.objectMetadata(path))
    );

    private Path allowed;
    private Recording raw;
    private StorageProvider wrapped;

    @Before
    public void setUpWrapper() {
        allowed = createTempDir();
        raw = new Recording();
        Settings settings = Settings.builder().putList("esql.external.local_allowed_paths", allowed.toString()).build();
        wrapped = new AllowlistEnforcingStorageProvider(raw, LocalFileAccess.create(settings));
    }

    public void testAllowedPathReachesTheProviderUnchanged() throws IOException {
        StoragePath inside = StoragePath.ofLocalPath(allowed.resolve("dir").resolve("f.csv"));
        for (PathCall call : EVERY_PATH_CALL) {
            raw.reached.clear();
            call.call().call(wrapped, inside);
            assertThat(call.name(), raw.reached, equalTo(List.of(inside.toString())));
        }
    }

    public void testRefusedPathNeverReachesTheProvider() {
        StoragePath outside = StoragePath.ofLocalPath(createTempDir().resolve("f.csv"));
        for (PathCall call : EVERY_PATH_CALL) {
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> call.call().call(wrapped, outside));
            assertThat(call.name(), e.getMessage(), containsString("esql.external.local_allowed_paths"));
            assertThat(call.name(), e.getMessage(), containsString("f.csv"));
        }
        assertThat(raw.reached, empty());
    }

    public void testDotDotEscapeIsRefused() {
        StoragePath escape = StoragePath.of(StoragePath.fileUri(allowed) + "/../" + allowed.getFileName() + "-sibling/f.csv");
        for (PathCall call : EVERY_PATH_CALL) {
            expectThrows(IllegalArgumentException.class, () -> call.call().call(wrapped, escape));
        }
        assertThat(raw.reached, empty());
    }

    /**
     * A path that stays inside the root only after {@code ..} is resolved reaches the provider resolved, so the
     * provider cannot follow a symbolic link up through the {@code ..} that the check resolved away.
     */
    public void testProviderReceivesTheCheckedPath() throws IOException {
        StoragePath dotted = StoragePath.of(StoragePath.fileUri(allowed) + "/a/b/../c/./f.csv");
        String resolved = StoragePath.ofLocalPath(allowed.resolve("a").resolve("c").resolve("f.csv")).toString();
        for (PathCall call : EVERY_PATH_CALL) {
            raw.reached.clear();
            call.call().call(wrapped, dotted);
            assertThat(call.name(), raw.reached, equalTo(List.of(resolved)));
        }
    }

    /**
     * A listing asked for under a directory spelled with {@code ..} lists the checked directory, and each result comes
     * back under the directory as written, so a caller comparing results with its own prefix still finds them.
     */
    public void testListedPathsComeBackUnderTheDirectoryAsWritten() throws IOException {
        String root = StoragePath.fileUri(allowed);
        StorageProvider tree = new AllowlistEnforcingStorageProvider(new Tree(root + "/b/p/x.csv"), access());
        StoragePath written = StoragePath.of(root + "/a/../b/");
        String expected = root + "/a/../b/p/x.csv";

        try (StorageIterator listed = tree.listObjects(written, true)) {
            assertThat(listed.next().path().toString(), equalTo(expected));
        }
        try (StorageIterator listed = tree.listObjects(written, "", true)) {
            assertThat(listed.next().path().toString(), equalTo(expected));
        }
        StorageChildren children = tree.listChildren(written, 10);
        assertThat(children.directories().get(0).toString(), equalTo(root + "/a/../b/p"));
        StorageChildren grandchildren = tree.listChildren(children.directories().get(0), 10);
        assertThat(grandchildren.files().get(0).path().toString(), equalTo(expected));
    }

    /** Metadata asked for under a path spelled with {@code ..} names the object by that path, as a listing does. */
    public void testObjectMetadataNamesTheObjectAsAskedFor() throws IOException {
        String root = StoragePath.fileUri(allowed);
        StorageProvider tree = new AllowlistEnforcingStorageProvider(new Tree(root + "/b/x.csv"), access());
        StoragePath asked = StoragePath.of(root + "/a/../b/x.csv");
        assertThat(tree.objectMetadata(asked).path(), sameInstance(asked));
    }

    /** A directory spelled with a trailing backslash, as on Windows, gets no extra separator before a listed name. */
    public void testListedPathUnderATrailingBackslash() {
        StoragePath written = StoragePath.of("FILE:///r/a\\..\\b\\");
        StoragePath listed = StoragePath.of("file:///r/b/p/x.csv");
        assertThat(
            AllowlistEnforcingStorageProvider.asWritten(listed, written, StoragePath.of("file:///r/b")).toString(),
            equalTo("FILE:///r/a\\..\\b\\p/x.csv")
        );
    }

    /** A glob whose fixed part holds {@code ..} matches the files under the directory it resolves to. */
    public void testGlobWithDotDotInItsPrefixFindsItsFiles() throws IOException {
        String root = StoragePath.fileUri(allowed);
        StorageProvider tree = new AllowlistEnforcingStorageProvider(new Tree(root + "/b/p/x.csv", root + "/b/q/x.csv"), access());
        String pattern = root + "/a/../b/*/x.csv";
        Map<String, Object> noPartitions = Map.of(PartitionConfig.CONFIG_PARTITIONING_DETECTION, "none");
        FileList files = GlobExpander.expandAndCompact(pattern, tree, null, noPartitions, StoragePath.of(pattern));
        assertThat(files.fileCount(), equalTo(2));
    }

    private LocalFileAccess access() {
        return LocalFileAccess.create(Settings.builder().putList("esql.external.local_allowed_paths", allowed.toString()).build());
    }

    public void testDisabledAccessRefusesEveryPath() {
        StorageProvider disabled = new AllowlistEnforcingStorageProvider(raw, LocalFileAccess.create(Settings.EMPTY));
        StoragePath inside = StoragePath.ofLocalPath(allowed.resolve("f.csv"));
        for (PathCall call : EVERY_PATH_CALL) {
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> call.call().call(disabled, inside));
            assertThat(call.name(), e.getMessage(), equalTo(LocalFileAccess.LOCAL_DISK_DISABLED_MESSAGE));
        }
        assertThat(raw.reached, empty());
    }

    /**
     * Every method of {@link StorageProvider} that takes a {@link StoragePath} is declared by the wrapper itself, and is
     * in {@link #EVERY_PATH_CALL}. One it inherited from {@link DelegatingStorageProvider} would forward unchecked.
     */
    public void testEveryPathTakingMethodIsChecked() throws Exception {
        int pathTaking = 0;
        for (Method method : StorageProvider.class.getMethods()) {
            if (List.of(method.getParameterTypes()).contains(StoragePath.class) == false) {
                continue;
            }
            pathTaking++;
            Method declared = AllowlistEnforcingStorageProvider.class.getMethod(method.getName(), method.getParameterTypes());
            assertThat(method.toString(), declared.getDeclaringClass(), equalTo(AllowlistEnforcingStorageProvider.class));
        }
        assertThat("every path-taking method is driven by the tests above", EVERY_PATH_CALL.size(), equalTo(pathTaking));
    }

    public void testCloseClosesTheDelegate() throws IOException {
        wrapped.close();
        assertTrue(raw.closed);
    }

    /** A directory tree held as a list of file paths, listed the way a local provider lists a directory. */
    private static final class Tree implements StorageProvider {
        private final List<String> files;

        Tree(String... files) {
            this.files = List.of(files);
        }

        private static String asDirectory(StoragePath path) {
            String dir = path.toString();
            return dir.endsWith("/") ? dir : dir + "/";
        }

        private static StorageEntry entry(String file) {
            return new StorageEntry(StoragePath.of(file), 1, Instant.EPOCH);
        }

        @Override
        public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
            String dir = asDirectory(prefix);
            Iterator<StorageEntry> listed = files.stream()
                .filter(f -> f.startsWith(dir) && (recursive || f.indexOf('/', dir.length()) < 0))
                .map(Tree::entry)
                .iterator();
            return new StorageIterator() {
                @Override
                public boolean hasNext() {
                    return listed.hasNext();
                }

                @Override
                public StorageEntry next() {
                    return listed.next();
                }

                @Override
                public void close() {}
            };
        }

        @Override
        public StorageChildren listChildren(StoragePath prefix, int limit) {
            String dir = asDirectory(prefix);
            List<StorageEntry> childFiles = new ArrayList<>();
            List<StoragePath> childDirectories = new ArrayList<>();
            for (String file : files) {
                if (file.startsWith(dir) == false) {
                    continue;
                }
                int slash = file.indexOf('/', dir.length());
                if (slash < 0) {
                    childFiles.add(entry(file));
                } else if (childDirectories.contains(StoragePath.of(file.substring(0, slash))) == false) {
                    childDirectories.add(StoragePath.of(file.substring(0, slash)));
                }
            }
            return new StorageChildren(childFiles, childDirectories);
        }

        @Override
        public boolean exists(StoragePath path) {
            return files.contains(path.toString());
        }

        @Override
        public StorageEntry objectMetadata(StoragePath path) {
            return files.contains(path.toString()) ? entry(path.toString()) : null;
        }

        @Override
        public StorageObject newObject(StoragePath path) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StorageObject newObject(StoragePath path, long length) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
            throw new UnsupportedOperationException();
        }

        @Override
        public List<String> supportedSchemes() {
            return List.of("file");
        }

        @Override
        public void close() {}
    }

    /** Records the path each call reached it with; returns nothing useful, since only the path is under test. */
    private static final class Recording implements StorageProvider {
        final List<String> reached = new ArrayList<>();
        boolean closed;

        private <T> T record(StoragePath path) {
            reached.add(path.toString());
            return null;
        }

        @Override
        public StorageObject newObject(StoragePath path) {
            return record(path);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length) {
            return record(path);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
            return record(path);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length, Instant lastModified, String version) {
            return record(path);
        }

        @Override
        public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
            return record(prefix);
        }

        @Override
        public StorageIterator listObjects(StoragePath prefix, String namePrefix, boolean recursive) {
            return record(prefix);
        }

        @Override
        public ListingPage listObjectsPage(StoragePath dir, String namePrefix, boolean recursive, String token) {
            return record(dir);
        }

        @Override
        public StorageChildren listChildren(StoragePath prefix, int limit) {
            return record(prefix);
        }

        @Override
        public boolean exists(StoragePath path) {
            record(path);
            return true;
        }

        @Override
        public StorageEntry objectMetadata(StoragePath path) {
            return record(path);
        }

        @Override
        public List<String> supportedSchemes() {
            return List.of("file");
        }

        @Override
        public void close() {
            closed = true;
        }
    }
}
