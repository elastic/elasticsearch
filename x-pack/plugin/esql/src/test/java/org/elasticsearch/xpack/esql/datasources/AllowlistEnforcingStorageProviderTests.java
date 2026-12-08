/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.ESTestCase;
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
import java.util.List;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;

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
