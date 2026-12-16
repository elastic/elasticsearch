/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.blobstore;

import org.apache.lucene.tests.util.LuceneTestCase;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.cluster.metadata.RepositoryMetadata;
import org.elasticsearch.common.blobstore.BlobPath;
import org.elasticsearch.common.blobstore.BlobStore;
import org.elasticsearch.common.blobstore.OperationPurpose;
import org.elasticsearch.common.blobstore.fs.FsBlobStore;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.StorageEntry;
import org.elasticsearch.xpack.esql.datasources.StorageIterator;
import org.elasticsearch.xpack.esql.datasources.spi.CredentialPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.file.NoSuchFileException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * The generic provider and object over the server's file-system blob store, through a minimal test adapter. One
 * {@link FsBlobStore} per bucket stands in for the stores the registry would open. ExtrasFS is off because it plants
 * random extra directories that listing would rightly report.
 */
@LuceneTestCase.SuppressFileSystems("ExtrasFS")
public class BlobStoreStorageProviderTests extends ESTestCase {

    private static final OperationPurpose PURPOSE = OperationPurpose.REPOSITORY_ANALYSIS;

    private final Map<String, BlobStore> stores = new HashMap<>();
    private final List<String> opened = new ArrayList<>();
    private BlobStoreStorageProvider<TestStoreAdapter.NoSettings> provider;
    private volatile boolean nodeIdentityAllowed = true;

    @Before
    public void createProvider() {
        TestStoreAdapter adapter = new TestStoreAdapter();
        provider = new BlobStoreStorageProvider<>(
            adapter,
            adapter.defaultConfiguration(),
            this::open,
            Settings.EMPTY,
            () -> nodeIdentityAllowed
        );
    }

    @After
    public void closeStores() throws IOException {
        IOUtils.close(stores.values());
    }

    private BlobStore open(RepositoryMetadata metadata) {
        String bucket = metadata.settings().get("bucket");
        opened.add(bucket);
        return stores.computeIfAbsent(bucket, b -> {
            try {
                return new FsBlobStore(randomIntBetween(1, 8) * 1024, createTempDir().resolve(b), false);
            } catch (IOException e) {
                throw new AssertionError(e);
            }
        });
    }

    private void put(String bucket, String key, byte[] content) throws IOException {
        open(new RepositoryMetadata("t", "fs", Settings.builder().put("bucket", bucket).build()));
        int cut = key.lastIndexOf('/');
        BlobPath dir = cut < 0 ? BlobPath.EMPTY : BlobPath.EMPTY.add(key.substring(0, cut));
        stores.get(bucket).blobContainer(dir).writeBlob(PURPOSE, key.substring(cut + 1), new BytesArray(content), false);
    }

    public void testRangedReads() throws IOException {
        byte[] content = randomByteArrayOfLength(between(10, 10_000));
        put("b", "a/b/file.parquet", content);
        StorageObject object = provider.newObject(StoragePath.of("fsx://b/a/b/file.parquet"));

        assertThat(object.length(), equalTo((long) content.length));
        assertArrayEquals(content, read(object, 0, StorageObject.READ_TO_END));
        int start = between(0, content.length - 1);
        int len = between(0, content.length - start);
        assertArrayEquals(slice(content, start, len), read(object, start, len));
        int tail = between(1, content.length - 1);
        assertArrayEquals(slice(content, tail, content.length - tail), read(object, tail, StorageObject.READ_TO_END));
        assertArrayEquals(new byte[0], read(object, start, 0));

        // Reading to the end from an offset must not need the length first.
        StorageObject unstatted = provider.newObject(StoragePath.of("fsx://b/a/b/file.parquet"));
        assertThat(unstatted.knownLength(), equalTo(StorageObject.READ_TO_END));
        assertArrayEquals(slice(content, tail, content.length - tail), read(unstatted, tail, StorageObject.READ_TO_END));
        assertThat(unstatted.knownLength(), equalTo(StorageObject.READ_TO_END));
        // At the end, with the length known or not, is an empty stream rather than a failure.
        StorageObject atEnd = provider.newObject(StoragePath.of("fsx://b/a/b/file.parquet"));
        assertArrayEquals(new byte[0], read(atEnd, content.length, StorageObject.READ_TO_END));
        assertArrayEquals(new byte[0], read(object, content.length, StorageObject.READ_TO_END));
    }

    public void testEmptySegmentRefused() throws IOException {
        put("b", "a/c", new byte[1]);
        expectThrows(IllegalArgumentException.class, () -> provider.newObject(StoragePath.of("fsx://b/a//c")));
        expectThrows(IllegalArgumentException.class, () -> provider.newObject(StoragePath.of("fsx://b//a/c")));
        expectThrows(IllegalArgumentException.class, () -> provider.listChildren(StoragePath.of("fsx://b/a//"), 100));
    }

    public void testRootLevelKey() throws IOException {
        byte[] content = randomByteArrayOfLength(64);
        put("b", "root.csv", content);
        assertArrayEquals(content, read(provider.newObject(StoragePath.of("fsx://b/root.csv")), 0, StorageObject.READ_TO_END));
    }

    public void testMissingBlob() throws IOException {
        put("b", "a/present", new byte[1]);
        StorageObject object = provider.newObject(StoragePath.of("fsx://b/a/absent"));
        assertFalse(object.exists());
        assertFalse(provider.exists(StoragePath.of("fsx://b/a/absent")));
        assertTrue(provider.exists(StoragePath.of("fsx://b/a/present")));
        expectThrows(NoSuchFileException.class, object::length);
        // The store's own message names its relative key; the failure ES|QL sees names the URI instead.
        NoSuchFileException e = expectThrows(NoSuchFileException.class, () -> object.newStream(0, StorageObject.READ_TO_END));
        assertThat(e.getMessage(), equalTo("fsx://b/a/absent"));
    }

    public void testStatPicksExactNameNotPrefixSibling() throws IOException {
        put("b", "d/x.parquet", new byte[3]);
        put("b", "d/x.parquet.crc", new byte[7]);
        StorageEntry entry = provider.objectMetadata(StoragePath.of("fsx://b/d/x.parquet"));
        assertThat(entry.length(), equalTo(3L));
    }

    public void testSeededMetadataAndNoReadVersion() throws IOException {
        put("b", "d/x", new byte[3]);
        StorageObject object = provider.newObject(StoragePath.of("fsx://b/d/x"), 3, null, "v1");
        assertThat(object.knownLength(), equalTo(3L));
        // Reads cannot be conditioned on a version, so the object reports none and is never footer-cached; the
        // listing's version is still what a probe reports.
        assertNull(object.version());
        assertThat(object.probedVersion(), equalTo("v1"));
        assertTrue(object.supportsNativeAsync());
        assertFalse(object.readBytesAsyncReleasesExecutor());
    }

    public void testAsyncReadMatchesSyncRead() throws Exception {
        byte[] content = randomByteArrayOfLength(between(100, 5000));
        put("b", "f", content);
        StorageObject object = provider.newObject(StoragePath.of("fsx://b/f"));
        int start = between(0, content.length - 1);
        int len = between(1, content.length - start);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            CompletableFuture<Integer> done = new CompletableFuture<>();
            ByteBuffer target = ByteBuffer.allocate(len);
            object.readBytesAsync(start, target, executor, ActionListener.wrap(done::complete, done::completeExceptionally));
            assertThat(done.get(10, TimeUnit.SECONDS), equalTo(len));
            assertArrayEquals(slice(content, start, len), target.array());
        } finally {
            terminate(executor);
        }
    }

    public void testRecursiveAndFlatListing() throws IOException {
        put("b", "t/a.parquet", new byte[1]);
        put("b", "t/y=1/b.parquet", new byte[2]);
        put("b", "t/y=1/m=2/c.parquet", new byte[3]);
        put("b", "t/y=2/d.parquet", new byte[4]);
        put("b", "other/e.parquet", new byte[5]);

        assertThat(
            list(StoragePath.of("fsx://b/t/"), "", true),
            containsInAnyOrder("fsx://b/t/a.parquet", "fsx://b/t/y=1/b.parquet", "fsx://b/t/y=1/m=2/c.parquet", "fsx://b/t/y=2/d.parquet")
        );
        assertThat(list(StoragePath.of("fsx://b/t"), "", false), containsInAnyOrder("fsx://b/t/a.parquet"));
        assertThat(
            list(StoragePath.of("fsx://b/t/"), "y=1", true),
            containsInAnyOrder("fsx://b/t/y=1/b.parquet", "fsx://b/t/y=1/m=2/c.parquet")
        );

        StorageChildren children = provider.listChildren(StoragePath.of("fsx://b/t/"), 3);
        assertThat(children.files().stream().map(e -> e.path().toString()).toList(), containsInAnyOrder("fsx://b/t/a.parquet"));
        assertThat(
            children.directories().stream().map(StoragePath::toString).toList(),
            containsInAnyOrder("fsx://b/t/y=1", "fsx://b/t/y=2")
        );
        assertThat(children.directories().get(0).objectName(), equalTo("y=1"));
        // One file and two directories is wider than two: the caller must fall back to a full listing.
        assertNull(provider.listChildren(StoragePath.of("fsx://b/t/"), 2));
    }

    public void testListingEntriesCarryLengths() throws IOException {
        put("b", "t/a", new byte[11]);
        try (StorageIterator it = provider.listObjects(StoragePath.of("fsx://b/t/"), false)) {
            StorageEntry entry = it.next();
            assertThat(entry.length(), equalTo(11L));
            StorageObject object = provider.newObject(entry.path(), entry.length(), entry.lastModified(), entry.version());
            assertThat(object.knownLength(), equalTo(11L));
        }
    }

    public void testOneStorePerBucket() throws IOException {
        put("b1", "x", new byte[1]);
        put("b2", "x", new byte[2]);
        opened.clear();
        assertThat(provider.newObject(StoragePath.of("fsx://b1/x")).length(), equalTo(1L));
        assertThat(provider.newObject(StoragePath.of("fsx://b2/x")).length(), equalTo(2L));
        provider.newObject(StoragePath.of("fsx://b1/x"));
        assertThat(opened, equalTo(List.of("b1", "b2")));
    }

    public void testNodeIdentityGateIsCheckedOnEveryUse() throws IOException {
        put("b", "x", new byte[1]);
        StorageObject object = provider.newObject(StoragePath.of("fsx://b/x"));
        assertThat(object.length(), equalTo(1L));
        nodeIdentityAllowed = false;
        StorageObject later = provider.newObject(StoragePath.of("fsx://b/x"));
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, later::length);
        assertThat(e.getMessage(), containsString("esql.external.managed_identity.enabled"));
        // An object already in use is refused too, not only a new one.
        expectThrows(IllegalArgumentException.class, () -> object.newStream(0, StorageObject.READ_TO_END));
        expectThrows(IllegalArgumentException.class, () -> provider.listObjects(StoragePath.of("fsx://b/"), false));
    }

    public void testFactoryWiresTheLiveManagedIdentityPolicy() {
        BlobStoreDataSourceExtension extension = new BlobStoreDataSourceExtension(new BlobStoreDataSourcePlugin());
        StorageProvider refused = extension.factory(new TestStoreAdapter(), Settings.EMPTY, CredentialPolicy.of(() -> false, () -> true))
            .create(Settings.EMPTY);
        // Refused before the registry is reached; the plugin here was never given one.
        expectThrows(IllegalArgumentException.class, () -> refused.newObject(StoragePath.of("fsx://b/x")).length());
    }

    public void testWrongSchemeRejected() {
        expectThrows(IllegalArgumentException.class, () -> provider.newObject(StoragePath.of("s3x://b/x")));
    }

    private List<String> list(StoragePath dir, String namePrefix, boolean recursive) throws IOException {
        List<String> out = new ArrayList<>();
        try (StorageIterator it = provider.listObjects(dir, namePrefix, recursive)) {
            it.forEachRemaining(e -> out.add(e.path().toString()));
        }
        return out;
    }

    private static byte[] read(StorageObject object, long position, long length) throws IOException {
        try (InputStream in = object.newStream(position, length)) {
            return in.readAllBytes();
        }
    }

    private static byte[] slice(byte[] content, int start, int len) {
        byte[] out = new byte[len];
        System.arraycopy(content, start, out, 0, len);
        return out;
    }
}
