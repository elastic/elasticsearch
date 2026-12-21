/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.index.store;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.store.DataAccessHint;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FileDataHint;
import org.apache.lucene.store.FileTypeHint;
import org.apache.lucene.store.FilterDirectory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.store.MMapDirectory;
import org.apache.lucene.store.MergeInfo;
import org.apache.lucene.store.NIOFSDirectory;
import org.apache.lucene.store.NativeFSLockFactory;
import org.apache.lucene.store.NoLockFactory;
import org.apache.lucene.store.ReadAdvice;
import org.apache.lucene.store.ReadOnceHint;
import org.apache.lucene.store.SleepingLockWrapper;
import org.apache.lucene.tests.mockfile.FilterFileSystemProvider;
import org.apache.lucene.tests.mockfile.FilterPath;
import org.apache.lucene.util.Constants;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexModule;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.codec.vectors.DirectIOContext;
import org.elasticsearch.index.codec.vectors.es818.DirectIOHint;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.shard.ShardPath;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.IndexSettingsModule;
import org.hamcrest.Matcher;
import org.hamcrest.Matchers;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.AccessDeniedException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileSystemException;
import java.nio.file.Files;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.attribute.FileAttribute;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiPredicate;
import java.util.zip.CRC32;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasToString;
import static org.hamcrest.Matchers.not;

public class FsDirectoryFactoryTests extends ESTestCase {

    final PreLoadExposingFsDirectoryFactory fsDirectoryFactory = new PreLoadExposingFsDirectoryFactory();

    public void testPreload() throws IOException {
        doTestPreload();
        doTestPreload("nvd", "dvd", "tim");
        doTestPreload("*");
        Settings build = Settings.builder()
            .put(IndexModule.INDEX_STORE_TYPE_SETTING.getKey(), IndexModule.Type.HYBRIDFS.name().toLowerCase(Locale.ROOT))
            .putList(IndexModule.INDEX_STORE_PRE_LOAD_SETTING.getKey(), "dvd", "tmp")
            .build();
        try (Directory directory = newDirectory(build)) {
            assertTrue(FsDirectoryFactory.isHybridFs(directory));
            FsDirectoryFactory.HybridDirectory hybridDirectory = (FsDirectoryFactory.HybridDirectory) FilterDirectory.unwrap(directory);
            assertTrue(FsDirectoryFactory.HybridDirectory.useDelegate("foo.dvd", newIOContext(random())));
            assertTrue(FsDirectoryFactory.HybridDirectory.useDelegate("foo.dvs", newIOContext(random())));
            assertTrue(FsDirectoryFactory.HybridDirectory.useDelegate("foo.cns", newIOContext(random())));
            assertTrue(FsDirectoryFactory.HybridDirectory.useDelegate("foo.nvd", newIOContext(random())));
            assertTrue(FsDirectoryFactory.HybridDirectory.useDelegate("foo.tim", newIOContext(random())));
            assertTrue(FsDirectoryFactory.HybridDirectory.useDelegate("foo.tip", newIOContext(random())));
            assertTrue(FsDirectoryFactory.HybridDirectory.useDelegate("foo.cfs", newIOContext(random())));
            assertTrue(FsDirectoryFactory.HybridDirectory.useDelegate("foo.dim", newIOContext(random())));
            assertTrue(FsDirectoryFactory.HybridDirectory.useDelegate("foo.kdd", newIOContext(random())));
            assertTrue(FsDirectoryFactory.HybridDirectory.useDelegate("foo.kdi", newIOContext(random())));
            assertFalse(FsDirectoryFactory.HybridDirectory.useDelegate("foo.kdi", Store.READONCE_CHECKSUM));
            assertTrue(FsDirectoryFactory.HybridDirectory.useDelegate("foo.tmp", newIOContext(random())));
            // Stored field tmp files that shouldn't preload:
            assertFalse(FsDirectoryFactory.HybridDirectory.useDelegate("foo.fdt__0.tmp", newIOContext(random())));
            assertFalse(FsDirectoryFactory.HybridDirectory.useDelegate("_0.fdt__1.tmp", newIOContext(random())));
            // Stored field tmp files that should preload:
            assertTrue(FsDirectoryFactory.HybridDirectory.useDelegate("_0.fdm__0.tmp", newIOContext(random())));
            assertTrue(FsDirectoryFactory.HybridDirectory.useDelegate("_0.fdx__4.tmp", newIOContext(random())));
            // es819 tsdb doc values tmp files that shouldn't preload:
            assertFalse(FsDirectoryFactory.HybridDirectory.useDelegate("foo.disi__0.tmp", newIOContext(random())));
            assertFalse(FsDirectoryFactory.HybridDirectory.useDelegate("foo.address-data__0.tmp", newIOContext(random())));
            MMapDirectory delegate = hybridDirectory.getDelegate();
            assertThat(delegate, Matchers.instanceOf(MMapDirectory.class));
            var func = fsDirectoryFactory.preLoadFuncMap.get(delegate);
            assertTrue(func.test("foo.dvd", newIOContext(random())));
            assertTrue(func.test("foo.tmp", newIOContext(random())));
            fsDirectoryFactory.preLoadFuncMap.clear();
        }
    }

    /**
     * Sorted flushes read their temporary stored fields index on the flushing thread only, so it must be opened read-once to let
     * mmap confine it and avoid a shared arena close. This holds whether the hint comes from Lucene or from the directory.
     */
    public void testSortedFlushOpensTempStoredFieldsIndexReadOnce() throws IOException {
        List<IOContext> tempIndexOpens = new CopyOnWriteArrayList<>();
        FsDirectoryFactory recordingFactory = new FsDirectoryFactory() {
            @Override
            public MMapDirectory setMMapFunctions(MMapDirectory mMapDirectory, Set<String> preLoadExtensions) {
                super.setMMapFunctions(mMapDirectory, preLoadExtensions);
                var readAdvice = FsDirectoryFactory.getReadAdviceFunc();
                // the read advice function sees every mmap open with its context, which is all the test needs to record
                mMapDirectory.setReadAdvice((name, context) -> {
                    if (name.contains(".fdx") && name.endsWith(".tmp")) {
                        tempIndexOpens.add(context);
                    }
                    return readAdvice.apply(name, context);
                });
                return mMapDirectory;
            }
        };
        Settings settings = Settings.builder()
            .put(IndexModule.INDEX_STORE_TYPE_SETTING.getKey(), IndexModule.Type.HYBRIDFS.name().toLowerCase(Locale.ROOT))
            .build();
        IndexSettings idxSettings = IndexSettingsModule.newIndexSettings("foo", settings);
        Path tempDir = createTempDir().resolve(idxSettings.getUUID()).resolve("0");
        Files.createDirectories(tempDir);
        ShardPath path = new ShardPath(false, tempDir, tempDir, new ShardId(idxSettings.getIndex(), 0));
        try (Directory directory = recordingFactory.newDirectory(idxSettings, path)) {
            IndexWriterConfig config = new IndexWriterConfig().setIndexSort(new Sort(new SortField("sort", SortField.Type.LONG)));
            try (IndexWriter writer = new IndexWriter(directory, config)) {
                for (int i = 0; i < 10; i++) {
                    Document doc = new Document();
                    doc.add(new NumericDocValuesField("sort", 10 - i));
                    doc.add(new StoredField("stored", i));
                    writer.addDocument(doc);
                }
                writer.commit();
            }
        }
        assertFalse(tempIndexOpens.isEmpty());
        for (IOContext context : tempIndexOpens) {
            assertTrue(context.hints().contains(ReadOnceHint.INSTANCE));
        }
    }

    /**
     * Only the temporary stored fields index may be confined. Other temp files embed base-36 segment names and counters that can spell
     * {@code fdx}, and some of them are cloned on other threads, e.g. the raw vectors temp file read by concurrent k-means workers during
     * a DiskBBQ merge. A confined input fails such a clone with {@code IllegalStateException: confined}.
     */
    public void testOnlyTempStoredFieldsIndexIsConfined() throws Exception {
        Settings settings = Settings.builder()
            .put(IndexModule.INDEX_STORE_TYPE_SETTING.getKey(), IndexModule.Type.HYBRIDFS.name().toLowerCase(Locale.ROOT))
            .build();
        try (Directory directory = newDirectory(settings)) {
            // segment name spelling fdx, and a counter spelling fdx
            for (String name : List.of("_fdx_ivfvec__0.tmp", "_0_ivfvec__1fdx.tmp")) {
                writeTempFile(directory, name);
                try (IndexInput input = directory.openInput(name, IOContext.DEFAULT)) {
                    assertNull(name, cloneOnOtherThread(input));
                }
            }

            // the temp stored fields index is still confined
            String storedFieldsIndex = "_0.fdx__0.tmp";
            writeTempFile(directory, storedFieldsIndex);
            try (IndexInput input = directory.openInput(storedFieldsIndex, IOContext.DEFAULT)) {
                Exception e = cloneOnOtherThread(input);
                assertThat(e, Matchers.instanceOf(IllegalStateException.class));
                assertEquals("confined", e.getMessage());
            }
        }
    }

    private static void writeTempFile(Directory directory, String name) throws IOException {
        try (IndexOutput output = directory.createOutput(name, IOContext.DEFAULT)) {
            output.writeLong(42L);
        }
    }

    private static Exception cloneOnOtherThread(IndexInput input) throws InterruptedException {
        AtomicReference<Exception> failure = new AtomicReference<>();
        Thread thread = new Thread(() -> {
            try {
                input.clone().close();
            } catch (Exception e) {
                failure.set(e);
            }
        });
        thread.start();
        thread.join();
        return failure.get();
    }

    private Directory newDirectory(Settings settings) throws IOException {
        IndexSettings idxSettings = IndexSettingsModule.newIndexSettings("foo", settings);
        Path tempDir = createTempDir().resolve(idxSettings.getUUID()).resolve("0");
        Files.createDirectories(tempDir);
        ShardPath path = new ShardPath(false, tempDir, tempDir, new ShardId(idxSettings.getIndex(), 0));
        return fsDirectoryFactory.newDirectory(idxSettings, path);
    }

    static class PreLoadExposingFsDirectoryFactory extends FsDirectoryFactory {

        // expose for testing
        final Map<MMapDirectory, BiPredicate<String, IOContext>> preLoadFuncMap = new HashMap<>();

        @Override
        public MMapDirectory setMMapFunctions(MMapDirectory mMapDirectory, Set<String> preLoadExtensions) {
            var preLoadFunc = FsDirectoryFactory.getPreloadFunc(preLoadExtensions);
            mMapDirectory.setPreload(preLoadFunc);
            preLoadFuncMap.put(mMapDirectory, preLoadFunc);
            return mMapDirectory;
        }
    }

    private void doTestPreload(String... preload) throws IOException {
        Settings build = Settings.builder()
            .put(IndexModule.INDEX_STORE_TYPE_SETTING.getKey(), "mmapfs")
            .putList(IndexModule.INDEX_STORE_PRE_LOAD_SETTING.getKey(), preload)
            .build();
        Directory directory = newDirectory(build);
        try (Directory dir = directory) {
            assertSame(dir, directory); // prevent warnings
            assertFalse(directory instanceof SleepingLockWrapper);
            var mmapDirectory = FilterDirectory.unwrap(directory);
            assertTrue(directory.toString(), mmapDirectory instanceof MMapDirectory);
            if (preload.length == 0) {
                assertEquals(fsDirectoryFactory.preLoadFuncMap.get(mmapDirectory), MMapDirectory.NO_FILES);
            } else if (Arrays.asList(preload).contains("*")) {
                assertEquals(fsDirectoryFactory.preLoadFuncMap.get(mmapDirectory), MMapDirectory.ALL_FILES);
            } else {
                var func = fsDirectoryFactory.preLoadFuncMap.get(mmapDirectory);
                assertNotEquals(fsDirectoryFactory.preLoadFuncMap.get(mmapDirectory), MMapDirectory.ALL_FILES);
                assertNotEquals(fsDirectoryFactory.preLoadFuncMap.get(mmapDirectory), MMapDirectory.NO_FILES);
                for (String ext : preload) {
                    assertTrue("ext: " + ext, func.test("foo." + ext, newIOContext(random())));
                }
                assertFalse(func.test("XXX", newIOContext(random())));
                mmapDirectory.close();
                expectThrows(AlreadyClosedException.class, () -> mmapDirectory.openInput("foo.tmp", IOContext.DEFAULT));
            }
        }
        expectThrows(
            AlreadyClosedException.class,
            () -> directory.openInput(randomBoolean() && preload.length != 0 ? "foo." + preload[0] : "foo.tmp", IOContext.DEFAULT)
        );
    }

    public void testStoreDirectory() throws IOException {
        Index index = new Index("foo", "fooUUID");
        final Path tempDir = createTempDir().resolve(index.getUUID()).resolve("0");
        // default
        doTestStoreDirectory(tempDir, null, IndexModule.Type.FS);
        // explicit directory impls
        for (IndexModule.Type type : IndexModule.Type.values()) {
            doTestStoreDirectory(tempDir, type.name().toLowerCase(Locale.ROOT), type);
        }
    }

    private void doTestStoreDirectory(Path tempDir, String typeSettingValue, IndexModule.Type type) throws IOException {
        Settings.Builder settingsBuilder = Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current());
        if (typeSettingValue != null) {
            settingsBuilder.put(IndexModule.INDEX_STORE_TYPE_SETTING.getKey(), typeSettingValue);
        }
        Settings settings = settingsBuilder.build();
        IndexSettings indexSettings = IndexSettingsModule.newIndexSettings("foo", settings);
        FsDirectoryFactory service = new FsDirectoryFactory();
        try (Directory directory = service.newFSDirectory(tempDir, NoLockFactory.INSTANCE, indexSettings)) {
            switch (type) {
                case HYBRIDFS:
                    assertTrue(FsDirectoryFactory.isHybridFs(directory));
                    break;
                case SIMPLEFS:
                case NIOFS:
                    assertTrue(type + " " + directory.toString(), directory instanceof NIOFSDirectory);
                    break;
                case MMAPFS:
                    assertTrue(
                        type + " " + directory.getClass().getName() + " " + directory,
                        FilterDirectory.unwrap(directory) instanceof MMapDirectory
                    );
                    break;
                case FS:
                    if (Constants.JRE_IS_64BIT) {
                        assertTrue(FsDirectoryFactory.isHybridFs(directory));
                    } else {
                        assertTrue(directory.toString(), directory instanceof NIOFSDirectory);
                    }
                    break;
                default:
                    fail();
            }
        }
    }

    /** A merge-context write of raw vectors with the direct I/O hint, as the codec issues it. */
    private static IOContext directIOMergeContext() {
        return DirectIOContext.mergeWrite(
            IOContext.merge(new MergeInfo(randomIntBetween(1, 1000), randomLongBetween(1, 1 << 20), false, -1))
        );
    }

    /**
     * Whether merge-hinted creates through the given directory come out as direct I/O outputs: they
     * do exactly when the directory has its merge delegate and the filesystem accepts direct I/O
     * writes. The probe is a raw vector file: only those reach the merge delegate. Decides which of the two
     * paths through {@code HybridDirectory#createOutput} a test exercises: the direct one where
     * supported, the fallback to a buffered output where not.
     * Neither outcome is skipped: both paths have to work.
     */
    private static boolean mergeCreatesAreDirect(FsDirectoryFactory.HybridDirectory dir) throws IOException {
        boolean direct;
        try (IndexOutput probe = dir.createOutput("_sample.vec", directIOMergeContext())) {
            probe.writeInt(42);
            // DirectIOIndexOutput is package-private in Lucene, so the class name in toString() is the only handle.
            // If a Lucene upgrade renames it, this probe silently turns false and the direct-only assertions that
            // depend on it are skipped rather than failed: check here first when they stop running
            direct = probe.toString().contains("DirectIOIndexOutput");
        }
        dir.deleteFile("_sample.vec");
        return direct;
    }

    public void testReadAdviceInsideCompoundFiles() {
        var readAdvice = FsDirectoryFactory.getReadAdviceFunc();
        IOContext storedFields = IOContext.DEFAULT.withHints(FileTypeHint.DATA, DataAccessHint.RANDOM);
        IOContext vectors = IOContext.DEFAULT.withHints(FileTypeHint.DATA, FileDataHint.KNN_VECTORS, DataAccessHint.RANDOM);

        assertEquals(Optional.of(ReadAdvice.NORMAL), readAdvice.apply("_0.cfs", storedFields));
        assertEquals(Optional.of(ReadAdvice.NORMAL), readAdvice.apply("_0.cfs", vectors));
        assertEquals(Optional.of(ReadAdvice.RANDOM), readAdvice.apply("_0.fdt", storedFields));
        assertEquals(Optional.of(ReadAdvice.RANDOM), readAdvice.apply("_0.vec", vectors));
    }

    public void testOnlyRawVectorFilesGoToTheMergeDelegate() {
        for (String name : new String[] { "_0.vec", "_0_ES93HnswVectorsFormat_0.vec" }) {
            assertTrue(name, FsDirectoryFactory.HybridDirectory.isRawVectorFile(name));
        }
        // a .vec.tmp is a temp file, not raw vector data: HybridDirectory#getExtension reports "tmp"
        for (String name : new String[] { "_0.vemf", "_0.veq", "_0.veb", "_0.vex", "_0.mivf", "_0_x.vec.tmp", "_0" }) {
            assertFalse(name, FsDirectoryFactory.HybridDirectory.isRawVectorFile(name));
        }
    }

    public void testHybridDirectoryDirectIOWriteRoundTrip() throws IOException {
        Path path = createTempDir("directIOWriteRoundTrip");
        try (
            // a prefetch limit, so that the rescore delegate's inputs differ in class from the merge delegate's
            FsDirectoryFactory.HybridDirectory dir = new FsDirectoryFactory.HybridDirectory(
                NativeFSLockFactory.INSTANCE,
                new MMapDirectory(path),
                64
            )
        ) {
            boolean direct = mergeCreatesAreDirect(dir);

            // these assertions only mean something where the raw vector file itself does go direct
            if (direct) {
                try (IndexOutput meta = dir.createOutput("_0.vemf", directIOMergeContext())) {
                    assertThat(
                        "only raw vector files take the merge delegate",
                        meta,
                        hasToString(not(containsString("DirectIOIndexOutput")))
                    );
                    meta.writeInt(7);
                }
                try (IndexOutput ctrl = dir.createOutput("_0_ctrl.vec", directIOMergeContext())) {
                    ctrl.writeInt(7);
                }
                try (IndexInput meta = dir.openInput("_0.vemf", directIOMergeContext())) {
                    assertThat(
                        "only raw vector files take the merge delegate on open too",
                        meta,
                        hasToString(not(containsString("DirectIOIndexInput")))
                    );
                    assertEquals(7, meta.readInt());
                }
                try (IndexInput ctrl = dir.openInput("_0_ctrl.vec", directIOMergeContext())) {
                    assertEquals(
                        "a merge-hinted raw vector open takes the merge delegate, not the prefetching rescore one",
                        "DirectIOIndexInput",
                        ctrl.getClass().getSimpleName()
                    );
                    assertEquals(7, ctrl.readInt());
                }
            }
            try (IndexOutput plain = dir.createOutput("_0_plain.vec", IOContext.merge(new MergeInfo(10, 1024, false, -1)))) {
                assertThat(plain, hasToString(not(containsString("DirectIOIndexOutput"))));
            }
            try (IndexOutput plain = dir.createOutput("_0_flush.vec", IOContext.DEFAULT.withHints(DirectIOHint.INSTANCE))) {
                assertThat(plain, hasToString(not(containsString("DirectIOIndexOutput"))));
            }

            // deliberately not a multiple of any block or buffer size, to exercise the unaligned
            // final block (written as a full aligned buffer and then truncated on close)
            byte[] data = new byte[randomIntBetween(1, 4) * 256 * 1024 + (randomBoolean() ? 0 : randomIntBetween(1, 4095))];
            random().nextBytes(data);

            long checksum;
            Matcher<String> directOutput = containsString("DirectIOIndexOutput");
            try (IndexOutput out = dir.createOutput("_0_direct.vec", directIOMergeContext())) {
                assertThat(
                    "a merge-hinted create must take the same path as every other on this directory",
                    out,
                    hasToString(direct ? directOutput : not(directOutput))
                );
                out.writeBytes(data, data.length);
                assertEquals(data.length, out.getFilePointer());
                checksum = out.getChecksum();
            }

            // logical length must be the truncated length, not the last aligned write
            assertEquals(data.length, dir.fileLength("_0_direct.vec"));

            try (IndexInput in = dir.openInput("_0_direct.vec", IOContext.DEFAULT)) {
                assertEquals(data.length, in.length());
                byte[] read = new byte[data.length];
                in.readBytes(read, 0, read.length);
                assertArrayEquals(data, read);
            }

            CRC32 crc = new CRC32();
            crc.update(data);
            assertEquals("checksum must cover logical bytes only", crc.getValue(), checksum);
        }
    }

    public void testHybridDirectoryDirectIOWriteExistingFile() throws IOException {
        Path path = createTempDir("directIOWriteExisting");
        try (
            FsDirectoryFactory.HybridDirectory dir = new FsDirectoryFactory.HybridDirectory(
                NativeFSLockFactory.INSTANCE,
                new MMapDirectory(path),
                0
            )
        ) {
            byte[] existing = new byte[randomIntBetween(1, 512)];
            random().nextBytes(existing);
            try (IndexOutput out = dir.createOutput("_0.vec", IOContext.DEFAULT)) {
                out.writeBytes(existing, existing.length);
            }

            // the rejection may come from the direct create or, when the probe fails, from the buffered path
            expectThrows(FileAlreadyExistsException.class, () -> dir.createOutput("_0.vec", directIOMergeContext()));

            try (IndexInput in = dir.openInput("_0.vec", IOContext.DEFAULT)) {
                assertEquals(existing.length, in.length());
                byte[] read = new byte[existing.length];
                in.readBytes(read, 0, read.length);
                assertArrayEquals(existing, read);
            }
        }
    }

    /**
     * A failed direct open can leave the file behind: the JDK creates it and only then sets up direct I/O on the
     * descriptor, so the directory probes with a file of its own before it creates a merge file.
     */
    public void testHybridDirectoryDirectIOWriteFallsBackWhenTheProbeFails() throws IOException {
        assumeTrue("needs the direct open option to intercept", AsyncDirectIOIndexInput.ExtendedOpenOption_DIRECT != null);
        Path path = createTempDir("directIOWriteFallback");
        List<String> directAttempts = new CopyOnWriteArrayList<>();
        // the JDK reports a failed descriptor setup as UnsupportedOperationException; a file system that rejects
        // O_DIRECT fails the open with a FileSystemException: both leave the created file behind
        boolean rejectedByTheFileSystem = randomBoolean();
        FilterFileSystemProvider failing = new FilterFileSystemProvider("faildirect://", path.getFileSystem()) {
            @Override
            public FileChannel newFileChannel(Path p, Set<? extends OpenOption> options, FileAttribute<?>... attrs) throws IOException {
                if (options.contains(AsyncDirectIOIndexInput.ExtendedOpenOption_DIRECT)) {
                    directAttempts.add(p.getFileName().toString());
                    // what FileChannelImpl does: the open, and with it the create, succeed; the direct setup fails after
                    Set<OpenOption> plain = new HashSet<>(options);
                    plain.remove(AsyncDirectIOIndexInput.ExtendedOpenOption_DIRECT);
                    super.newFileChannel(p, plain, attrs).close();
                    if (rejectedByTheFileSystem) {
                        throw new FileSystemException(p.toString(), null, "Invalid argument");
                    }
                    throw new UnsupportedOperationException("Error setting up DirectIO");
                }
                return super.newFileChannel(p, options, attrs);
            }
        };
        Path root = failing.wrapPath(path);
        try (
            FsDirectoryFactory.HybridDirectory dir = new FsDirectoryFactory.HybridDirectory(
                NativeFSLockFactory.INSTANCE,
                new MMapDirectory(root),
                0
            )
        ) {
            try (IndexOutput out = dir.createOutput("_0.vec", directIOMergeContext())) {
                assertThat(
                    "the probe failed, so this must be the buffered path",
                    out,
                    hasToString(not(containsString("DirectIOIndexOutput")))
                );
                out.writeInt(3);
            }
            assertEquals("the probe is the one direct attempt", 1, directAttempts.size());
            assertTrue("the probe file is removed", Arrays.stream(dir.listAll()).noneMatch(f -> f.startsWith("_directio_probe_")));
            assertEquals(4, dir.fileLength("_0.vec"));
            try (IndexInput in = dir.openInput("_0.vec", IOContext.DEFAULT)) {
                assertEquals(3, in.readInt());
            }

            // a create over the existing name still fails, and the probe is repeated
            expectThrows(FileAlreadyExistsException.class, () -> dir.createOutput("_0.vec", directIOMergeContext()));
            assertEquals("the probe is repeated", 2, directAttempts.size());
            assertTrue(
                "the merge file is never opened directly: " + directAttempts,
                directAttempts.stream().allMatch(f -> f.startsWith("_directio_probe_"))
            );
        }
    }

    /** One successful probe settles direct I/O support for the directory. */
    public void testHybridDirectoryDirectIOWriteProbesOnce() throws IOException {
        assumeTrue("needs the direct open option to intercept", AsyncDirectIOIndexInput.ExtendedOpenOption_DIRECT != null);
        Path path = createTempDir("directIOWriteProbe");
        AtomicInteger directOpens = new AtomicInteger();
        // counts the direct opens and strips the option, so that a direct create "works" on any file system
        FilterFileSystemProvider counting = new FilterFileSystemProvider("countdirect://", path.getFileSystem()) {
            @Override
            public FileChannel newFileChannel(Path p, Set<? extends OpenOption> options, FileAttribute<?>... attrs) throws IOException {
                if (options.contains(AsyncDirectIOIndexInput.ExtendedOpenOption_DIRECT)) {
                    directOpens.incrementAndGet();
                    Set<OpenOption> plain = new HashSet<>(options);
                    plain.remove(AsyncDirectIOIndexInput.ExtendedOpenOption_DIRECT);
                    return super.newFileChannel(p, plain, attrs);
                }
                return super.newFileChannel(p, options, attrs);
            }
        };
        Path root = counting.wrapPath(path);
        try (
            FsDirectoryFactory.HybridDirectory dir = new FsDirectoryFactory.HybridDirectory(
                NativeFSLockFactory.INSTANCE,
                new MMapDirectory(root),
                0
            )
        ) {
            try (IndexOutput out = dir.createOutput("_0.vec", directIOMergeContext())) {
                out.writeInt(1);
            }
            assertEquals("the probe and then the file", 2, directOpens.get());
            assertTrue("the probe file is removed", Arrays.stream(dir.listAll()).noneMatch(f -> f.startsWith("_directio_probe_")));
            try (IndexOutput out = dir.createOutput("_1.vec", directIOMergeContext())) {
                out.writeInt(2);
            }
            assertEquals("the answer is settled: only the file", 3, directOpens.get());
        }
    }

    /**
     * A name whose delete keeps failing stays in FSDirectory's pending-delete set, even once its file is
     * gone. FSDirectory#createOutput takes the name off that set before creating, so a later retry of the
     * pending deletes cannot remove the live file; a direct create that skipped that bookkeeping would
     * leave the live merged file pending, and the next retry would delete it.
     */
    public void testHybridDirectoryDirectIOWritePendingDelete() throws IOException {
        Path path = createTempDir("directIOWritePendingDelete");
        // refuses to delete the file under test while the flag is set, whether or not it still exists:
        // the shape of a delete that keeps failing
        AtomicBoolean refuseDelete = new AtomicBoolean();
        FilterFileSystemProvider refusing = new FilterFileSystemProvider("refusedelete://", path.getFileSystem()) {
            @Override
            public void delete(Path p) throws IOException {
                if (refuseDelete.get() && p.getFileName().toString().equals("_0.vec")) {
                    throw new AccessDeniedException(p.toString());
                }
                super.delete(p);
            }
        };
        Path root = refusing.wrapPath(path);
        try (
            FsDirectoryFactory.HybridDirectory dir = new FsDirectoryFactory.HybridDirectory(
                NativeFSLockFactory.INSTANCE,
                new MMapDirectory(root),
                0
            )
        ) {
            try (IndexOutput out = dir.createOutput("_0.vec", directIOMergeContext())) {
                out.writeInt(1);
            }
            refuseDelete.set(true);
            dir.deleteFile("_0.vec");
            assertTrue("a refused delete must be pending", dir.getPendingDeletions().contains("_0.vec"));

            // the stale file goes away past every filesystem wrapper while its name stays pending
            Path real = path;
            while (real instanceof FilterPath filtered) {
                real = filtered.unwrap();
            }
            Files.delete(real.resolve("_0.vec"));
            try (IndexOutput out = dir.createOutput("_0.vec", directIOMergeContext())) {
                out.writeInt(2);
            }
            assertFalse("a live file must not stay pending delete", dir.getPendingDeletions().contains("_0.vec"));

            // once deletes work again, a retry of the pending deletes has nothing left to remove
            refuseDelete.set(false);
            assertTrue(dir.getPendingDeletions().isEmpty());
            assertEquals(4, dir.fileLength("_0.vec"));
            try (IndexInput in = dir.openInput("_0.vec", IOContext.DEFAULT)) {
                assertEquals(2, in.readInt());
            }
        }
    }
}
