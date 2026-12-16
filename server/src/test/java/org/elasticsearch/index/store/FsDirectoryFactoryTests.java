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
import org.apache.lucene.store.FilterDirectory;
import org.apache.lucene.store.FilterIndexInput;
import org.apache.lucene.store.FlushInfo;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.store.MMapDirectory;
import org.apache.lucene.store.MergeInfo;
import org.apache.lucene.store.NIOFSDirectory;
import org.apache.lucene.store.NativeFSLockFactory;
import org.apache.lucene.store.NoLockFactory;
import org.apache.lucene.store.NoReuseHint;
import org.apache.lucene.store.ReadAdvice;
import org.apache.lucene.store.ReadOnceHint;
import org.apache.lucene.store.SleepingLockWrapper;
import org.apache.lucene.tests.mockfile.FilterFileSystemProvider;
import org.apache.lucene.tests.mockfile.FilterPath;
import org.apache.lucene.util.Constants;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexModule;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.StandardIOBehaviorHint;
import org.elasticsearch.index.mapper.FieldMapper;
import org.elasticsearch.index.mapper.MapperBuilderContext;
import org.elasticsearch.index.mapper.Mapping;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.mapper.MappingParserContext;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.shard.ShardPath;
import org.elasticsearch.script.ScriptCompiler;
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
import java.util.function.Supplier;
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
            public MMapDirectory setMMapFunctions(
                MMapDirectory mMapDirectory,
                BiPredicate<String, IOContext> preload,
                Supplier<MappingLookup> mappingLookup
            ) {
                super.setMMapFunctions(mMapDirectory, preload, mappingLookup);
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
        public MMapDirectory setMMapFunctions(
            MMapDirectory mMapDirectory,
            BiPredicate<String, IOContext> preload,
            Supplier<MappingLookup> mappingLookup
        ) {
            mMapDirectory.setPreload(preload);
            preLoadFuncMap.put(mMapDirectory, preload);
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
        try (Directory directory = service.newFSDirectory(tempDir, NoLockFactory.INSTANCE, indexSettings, () -> MappingLookup.EMPTY)) {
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

    /** The JDK's direct open option, or null if it has none. */
    private static final OpenOption DIRECT = directOpenOption();

    private static OpenOption directOpenOption() {
        try {
            Class<? extends OpenOption> options = Class.forName("com.sun.nio.file.ExtendedOpenOption").asSubclass(OpenOption.class);
            return Arrays.stream(options.getEnumConstants()).filter(o -> o.toString().equals("DIRECT")).findFirst().orElse(null);
        } catch (ClassNotFoundException e) {
            return null;
        }
    }

    /** A field whose mapping asks to keep its raw vectors off the page cache. */
    private static final MappingLookup ON_DISK_VECTOR_FIELD = vectorField(true, true);

    /** A mapping holding the dense vector field {@code vector}, with the given {@code on_disk_rescore} and {@code on_disk_merge}. */
    static MappingLookup vectorField(boolean onDiskRescore, boolean onDiskMerge) {
        Map<String, Object> indexOptions = new HashMap<>(Map.of("on_disk_rescore", onDiskRescore, "on_disk_merge", onDiskMerge));
        FieldMapper mapper = new DenseVectorFieldMapper.Builder(
            "vector",
            IndexVersion.current(),
            IndexMode.STANDARD,
            false,
            false,
            List.of(),
            false
        ).dimensions(64)
            .indexOptions(
                DenseVectorFieldMapper.VectorIndexType.BBQ_HNSW.parseIndexOptions("vector", indexOptions, mappingParserContext(), false)
            )
            .build(MapperBuilderContext.root(false, false));
        return MappingLookup.fromMappers(Mapping.EMPTY, List.of(mapper), List.of(), IndexMode.STANDARD);
    }

    /** The parser context index options are parsed with: only the index version created is read. */
    private static MappingParserContext mappingParserContext() {
        return new MappingParserContext(
            null,
            null,
            null,
            IndexVersion.current(),
            TransportVersion::current,
            f -> true,
            null,
            ScriptCompiler.NONE,
            null,
            IndexSettingsModule.newIndexSettings("index", Settings.EMPTY),
            query -> {
                throw new UnsupportedOperationException();
            },
            null
        );
    }

    /** A merge-context write of raw vectors, as a writer issues it. */
    private static IOContext directIOMergeContext() {
        return IOContext.merge(new MergeInfo(randomIntBetween(1, 1000), randomLongBetween(1, 1 << 20), false, -1))
            .union(DataAccessHint.SEQUENTIAL, NoReuseHint.INSTANCE, new VectorFieldHint("vector"));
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

    /** Only files that are not reused get random or sequential advice, following the access hint; a merge or flush alone gets none. */
    public void testReadAdviceFollowsWhatTheFileSays() {
        var advice = FsDirectoryFactory.getReadAdviceFunc();
        Optional<ReadAdvice> unadvised = Optional.of(Constants.DEFAULT_READADVICE);

        assertEquals(unadvised, advice.apply("_0.vec", IOContext.DEFAULT));
        assertEquals("read again, so it keeps its recency", unadvised, advice.apply("_0.vec", randomAccess()));
        assertEquals("read again, so it keeps its recency", unadvised, advice.apply("_0.vec", sequentialAccess()));
        assertEquals("no access pattern to act on", unadvised, advice.apply("_0.vec", IOContext.DEFAULT.withHints(NoReuseHint.INSTANCE)));
        assertEquals(Optional.of(ReadAdvice.RANDOM), advice.apply("_0.vec", randomAccess().union(NoReuseHint.INSTANCE)));
        assertEquals(Optional.of(ReadAdvice.SEQUENTIAL), advice.apply("_0.vec", sequentialAccess().union(NoReuseHint.INSTANCE)));
        assertEquals("read once is not read again", Optional.of(ReadAdvice.SEQUENTIAL), advice.apply("_0.si", IOContext.READONCE));

        IOContext merge = IOContext.merge(new MergeInfo(1, 1L, false, 1));
        assertEquals("a merge alone is not a reason", unadvised, advice.apply("_0.vec", merge));
        assertEquals(
            "a merge building a graph reads at random and again",
            unadvised,
            advice.apply("_0.vec", merge.withHints(DataAccessHint.RANDOM))
        );
        assertEquals(
            "a merge that streams but does not say so",
            unadvised,
            advice.apply("_0.vec", merge.withHints(DataAccessHint.SEQUENTIAL))
        );
        assertEquals(
            "a merge that reads front to back and does not come back",
            Optional.of(ReadAdvice.SEQUENTIAL),
            advice.apply("_0.vec", merge.withHints(DataAccessHint.SEQUENTIAL, NoReuseHint.INSTANCE))
        );
        assertEquals("a flush alone is not a reason", unadvised, advice.apply("_0.vec", IOContext.flush(new FlushInfo(1, 1L))));

        assertEquals(
            "standard I/O behaviour overrides what the file says",
            Optional.of(ReadAdvice.NORMAL),
            advice.apply(
                "_0.vec",
                IOContext.DEFAULT.withHints(StandardIOBehaviorHint.INSTANCE, DataAccessHint.RANDOM, NoReuseHint.INSTANCE)
            )
        );
    }

    /** With {@code on_disk_rescore} off, raw vectors get the default advice, except in merges. */
    public void testReadAdviceFollowsOnDiskRescore() {
        Optional<ReadAdvice> unadvised = Optional.of(Constants.DEFAULT_READADVICE);
        VectorFieldHint field = new VectorFieldHint("vector");
        IOContext rescore = randomAccess().union(NoReuseHint.INSTANCE, field);
        IOContext bruteForce = sequentialAccess().union(NoReuseHint.INSTANCE, field);
        IOContext mergeStream = IOContext.merge(new MergeInfo(1, 1L, false, 1))
            .withHints(DataAccessHint.SEQUENTIAL, NoReuseHint.INSTANCE, field);

        AtomicReference<MappingLookup> mapping = new AtomicReference<>(vectorField(true, randomBoolean()));
        var advice = FsDirectoryFactory.getReadAdviceFunc(mapping::get);
        // the context says the field, whatever the file name
        String name = randomFrom("_0.vec", "_0.cfs");
        assertEquals(Optional.of(ReadAdvice.RANDOM), advice.apply(name, rescore));
        assertEquals(Optional.of(ReadAdvice.SEQUENTIAL), advice.apply(name, bruteForce));
        assertEquals(Optional.of(ReadAdvice.SEQUENTIAL), advice.apply(name, mergeStream));

        mapping.set(vectorField(false, randomBoolean()));
        assertEquals(unadvised, advice.apply(name, rescore));
        assertEquals(unadvised, advice.apply(name, bruteForce));
        assertEquals("merges don't follow it", Optional.of(ReadAdvice.SEQUENTIAL), advice.apply(name, mergeStream));
        assertEquals(
            "another field",
            Optional.of(ReadAdvice.RANDOM),
            advice.apply(name, randomAccess().union(NoReuseHint.INSTANCE, new VectorFieldHint("other")))
        );
        assertEquals(
            "no field to ask about",
            Optional.of(ReadAdvice.RANDOM),
            advice.apply(name, randomAccess().union(NoReuseHint.INSTANCE))
        );
    }

    /** With {@code on_disk_rescore} off, brute-force reads share the rescoring input but merges do not. */
    public void testMergesOpenTheirOwnInputWithoutOnDiskRescore() throws IOException {
        assertMergesOpenTheirOwnInput(false);
    }

    /** With {@code on_disk_rescore} on, neither brute-force reads nor merges share the rescoring input. */
    public void testMergesOpenTheirOwnInputWithOnDiskRescore() throws IOException {
        assertMergesOpenTheirOwnInput(true);
    }

    private void assertMergesOpenTheirOwnInput(boolean onDiskRescore) throws IOException {
        assumeTrue("an input is shared only for contexts its mapping is advised the same way", MMapDirectory.supportsMadvise());
        VectorFieldHint field = new VectorFieldHint("vector");
        // without on_disk_merge, so that only the advice keeps merges from sharing the input
        MappingLookup mapping = vectorField(onDiskRescore, false);
        MMapDirectory mmap = new MMapDirectory(createTempDir("ownMergeInput"));
        mmap.setReadAdvice(FsDirectoryFactory.getReadAdviceFunc(() -> mapping));
        try (var dir = new FsDirectoryFactory.HybridDirectory(NativeFSLockFactory.INSTANCE, mmap, MMapDirectory.NO_FILES, () -> mapping)) {
            // larger than a page, so its mapping is advised
            try (IndexOutput out = dir.createOutput("_0.vec", IOContext.DEFAULT)) {
                out.writeBytes(new byte[1 << 16], 1 << 16);
            }
            try (IndexInput in = dir.openInput("_0.vec", randomAccess().union(NoReuseHint.INSTANCE, field))) {
                assertEquals("only wrapped if needed", onDiskRescore == false, in instanceof ContextSpecificIndexInput);
                assertEquals(onDiskRescore == false, in.isEfficientFor(sequentialAccess().union(NoReuseHint.INSTANCE, field)));
                assertFalse(
                    in.isEfficientFor(
                        IOContext.merge(new MergeInfo(1, 1L, false, 1)).withHints(DataAccessHint.SEQUENTIAL, NoReuseHint.INSTANCE, field)
                    )
                );
            }
        }
    }

    /** Merges open their own input even if {@code on_disk_rescore} is turned on while the rescoring input is being opened. */
    public void testMergesOpenTheirOwnInputWhenMappingChangesDuringOpen() throws IOException {
        assumeTrue("an input is shared only for contexts its mapping is advised the same way", MMapDirectory.supportsMadvise());
        VectorFieldHint field = new VectorFieldHint("vector");
        AtomicReference<MappingLookup> mapping = new AtomicReference<>(vectorField(false, false));
        var readAdvice = FsDirectoryFactory.getReadAdviceFunc(mapping::get);
        MMapDirectory mmap = new MMapDirectory(createTempDir("mappingChange"));
        mmap.setReadAdvice((name, context) -> {
            var advice = readAdvice.apply(name, context);
            mapping.set(vectorField(true, false));
            return advice;
        });
        try (var dir = new FsDirectoryFactory.HybridDirectory(NativeFSLockFactory.INSTANCE, mmap, MMapDirectory.NO_FILES, mapping::get)) {
            try (IndexOutput out = dir.createOutput("_0.vec", IOContext.DEFAULT)) {
                out.writeBytes(new byte[1 << 16], 1 << 16);
            }
            mapping.set(vectorField(false, false));
            try (IndexInput in = dir.openInput("_0.vec", randomAccess().union(NoReuseHint.INSTANCE, field))) {
                assertTrue("changed while opening", dir.vectorIndexOptions("vector").isOnDiskRescore());
                assertFalse(
                    in.isEfficientFor(
                        IOContext.merge(new MergeInfo(1, 1L, false, 1)).withHints(DataAccessHint.SEQUENTIAL, NoReuseHint.INSTANCE, field)
                    )
                );
            }
        }
    }

    /** Merges share preloaded inputs rather than loading the file again. */
    public void testMergesShareAPreloadedInput() throws IOException {
        VectorFieldHint field = new VectorFieldHint("vector");
        MappingLookup mapping = vectorField(randomBoolean(), false);
        Settings settings = Settings.builder()
            .put(IndexModule.INDEX_STORE_TYPE_SETTING.getKey(), "hybridfs")
            .putList(IndexModule.INDEX_STORE_PRE_LOAD_SETTING.getKey(), randomFrom("vec", "*"))
            .build();
        IndexSettings indexSettings = IndexSettingsModule.newIndexSettings("foo", settings);
        Path path = createTempDir("preloaded");
        try (Directory dir = new FsDirectoryFactory().newFSDirectory(path, NativeFSLockFactory.INSTANCE, indexSettings, () -> mapping)) {
            assumeTrue("hybridfs", FsDirectoryFactory.isHybridFs(dir));
            try (IndexOutput out = dir.createOutput("_0.vec", IOContext.DEFAULT)) {
                out.writeBytes(new byte[1 << 16], 1 << 16);
            }
            try (IndexInput in = dir.openInput("_0.vec", randomAccess().union(NoReuseHint.INSTANCE, field))) {
                assertTrue(
                    in.isEfficientFor(
                        IOContext.merge(new MergeInfo(1, 1L, false, 1)).withHints(DataAccessHint.SEQUENTIAL, NoReuseHint.INSTANCE, field)
                    )
                );
            }
        }
    }

    /** {@code on_disk_merge} applies to inputs opened after it changes: open ones are shared with merges, or not, as before. */
    public void testOnDiskMergeAppliesToInputsOpenedAfterwards() throws IOException {
        VectorFieldHint field = new VectorFieldHint("vector");
        // vectors kept to rescore, preloaded
        assertOnDiskMergeAppliesToInputsOpenedAfterwards(
            true,
            randomAccess().union(NoReuseHint.INSTANCE, field),
            new IOContext.FileOpenHint[] { DataAccessHint.SEQUENTIAL, NoReuseHint.INSTANCE, field }
        );
        // vectors walked by a graph
        assertOnDiskMergeAppliesToInputsOpenedAfterwards(
            false,
            randomAccess().union(field),
            new IOContext.FileOpenHint[] { DataAccessHint.SEQUENTIAL, field }
        );
    }

    /** Whether a hybrid directory on {@code path} can use direct I/O, rather than fall back to the page cache. */
    private static boolean supportsDirectIO(Path path) throws IOException {
        try (MMapDirectory mmap = new MMapDirectory(path)) {
            new FsDirectoryFactory.AlwaysDirectIODirectory(mmap);
            return true;
        } catch (IOException | UnsupportedOperationException e) {
            return false;
        }
    }

    private void assertOnDiskMergeAppliesToInputsOpenedAfterwards(boolean preload, IOContext search, IOContext.FileOpenHint[] mergeHints)
        throws IOException {
        boolean onDiskRescore = randomBoolean();
        AtomicReference<MappingLookup> mapping = new AtomicReference<>(vectorField(onDiskRescore, false));
        IOContext merge = IOContext.merge(new MergeInfo(1, 1L, false, 1)).withHints(mergeHints);
        Settings settings = Settings.builder()
            .put(IndexModule.INDEX_STORE_TYPE_SETTING.getKey(), "hybridfs")
            .putList(IndexModule.INDEX_STORE_PRE_LOAD_SETTING.getKey(), preload ? List.of("vec") : List.of())
            .build();
        IndexSettings indexSettings = IndexSettingsModule.newIndexSettings("foo", settings);
        Path path = createTempDir("openInput");
        assumeTrue("direct I/O", supportsDirectIO(path));
        try (Directory dir = new FsDirectoryFactory().newFSDirectory(path, NativeFSLockFactory.INSTANCE, indexSettings, mapping::get)) {
            assumeTrue("hybridfs", FsDirectoryFactory.isHybridFs(dir));
            try (IndexOutput out = dir.createOutput("_0.vec", IOContext.DEFAULT)) {
                out.writeBytes(new byte[1 << 16], 1 << 16);
            }
            try (IndexInput in = dir.openInput("_0.vec", search)) {
                assertTrue("merges share the input", in.isEfficientFor(merge));
                mapping.set(vectorField(onDiskRescore, true));
                assertTrue("merges still share the open input", in.isEfficientFor(merge));
                try (IndexInput reopened = dir.openInput("_0.vec", search); IndexInput merged = dir.openInput("_0.vec", merge)) {
                    assertFalse("merges open their own input", reopened.isEfficientFor(merge));
                    assertTrue("searches share theirs", reopened.isEfficientFor(search));
                    assertTrue(merged.isEfficientFor(merge));
                    // opening falls back to mmap where the file system doesn't support direct I/O
                    if (FilterIndexInput.unwrap(merged).getClass().getSimpleName().contains("DirectIOIndexInput")) {
                        assertFalse("searches don't use direct I/O", merged.isEfficientFor(search));
                    }
                    mapping.set(vectorField(onDiskRescore, false));
                    assertFalse("merges still open their own input", reopened.isEfficientFor(merge));
                    try (IndexInput mergedAfter = dir.openInput("_0.vec", merge)) {
                        assertFalse("without direct I/O", mergedAfter instanceof ContextSpecificIndexInput);
                    }
                }
            }
        }
    }

    private static IOContext randomAccess() {
        return IOContext.DEFAULT.withHints(DataAccessHint.RANDOM);
    }

    private static IOContext sequentialAccess() {
        return IOContext.DEFAULT.withHints(DataAccessHint.SEQUENTIAL);
    }

    public void testOnlyRawVectorFilesGoToTheMergeDelegate() {
        for (String name : new String[] { "_0.vec", "_0_ES93HnswVectorsFormat_0.vec" }) {
            assertTrue(name, FsDirectoryFactory.HybridDirectory.isRawVectorFile(name));
        }
        // a .vec.tmp is a temp file, not raw vector data: HybridDirectory#getExtension reports "tmp"
        // recovery writes its copies under names whose extension is not Lucene's
        for (String name : new String[] {
            "_0.vemf",
            "_0.veq",
            "_0.veb",
            "_0.vex",
            "_0.mivf",
            "_0_x.vec.tmp",
            "_0",
            "recovery.uuid.segments_2" }) {
            assertFalse(name, FsDirectoryFactory.HybridDirectory.isRawVectorFile(name));
        }
    }

    /**
     * Only merges that stream the raw vectors of a field with {@code on_disk_merge} use direct I/O. Random reads, searches
     * and flushes never do.
     */
    public void testHybridDirectoryDirectIOReadsFollowTheMappingAndTheAccess() throws IOException {
        assumeTrue("needs the direct open option to intercept", DIRECT != null);
        VectorFieldHint field = new VectorFieldHint("vector");
        IOContext merge = IOContext.merge(new MergeInfo(1, 1L, false, -1));
        MappingLookup rescore = vectorField(true, false);
        MappingLookup merges = vectorField(false, true);
        MappingLookup both = vectorField(true, true);

        IOContext searchRead = IOContext.DEFAULT.withHints(DataAccessHint.RANDOM, NoReuseHint.INSTANCE, field);
        for (MappingLookup mapping : List.of(rescore, merges, both)) {
            assertFalse("a rescore read", opensDirect(mapping, "_0.vec", searchRead));
        }

        IOContext mergeStream = merge.withHints(DataAccessHint.SEQUENTIAL, NoReuseHint.INSTANCE, field);
        assertTrue("a merge stream", opensDirect(merges, "_0.vec", mergeStream));
        assertFalse("the field did not ask for it", opensDirect(rescore, "_0.vec", mergeStream));

        assertFalse(
            "a merge reading at random",
            opensDirect(both, "_0.vec", merge.withHints(DataAccessHint.RANDOM, NoReuseHint.INSTANCE, field))
        );
        assertFalse("reused", opensDirect(both, "_0.vec", IOContext.DEFAULT.withHints(DataAccessHint.RANDOM, field)));
        // a graph walks these raw vectors, so they are reused, but a merge streaming them bypasses the page cache
        IOContext graphMergeStream = merge.withHints(DataAccessHint.SEQUENTIAL, field);
        assertTrue("a merge streaming the raw vectors a graph walks", opensDirect(merges, "_0.vec", graphMergeStream));
        assertFalse("the field did not ask for it", opensDirect(rescore, "_0.vec", graphMergeStream));
        assertFalse(
            "a merge writing them without saying it streams them, as a graph that reads them back does",
            createsDirect(merges, "_0.vec", merge.withHints(field))
        );
        assertTrue("a merge streaming the raw vectors searches scan", createsDirect(merges, "_0.vec", graphMergeStream));
        assertFalse("the field did not ask for it", createsDirect(rescore, "_0.vec", graphMergeStream));
        assertTrue("a merge writing raw vectors kept only to rescore", createsDirect(merges, "_0.vec", mergeStream));
        assertFalse(
            "a merge streaming a temp file that is reused",
            opensDirect(merges, "_0_ivfdoc_1.tmp", merge.withHints(FileDataHint.KNN_VECTORS, DataAccessHint.SEQUENTIAL, field))
        );
        assertFalse(
            "no field to ask about",
            opensDirect(both, "_0.vec", IOContext.DEFAULT.withHints(DataAccessHint.RANDOM, NoReuseHint.INSTANCE))
        );
        assertFalse("not raw vectors", opensDirect(both, "_0.veq", searchRead));
        assertFalse(
            "a flush",
            opensDirect(both, "_0.vec", IOContext.flush(new FlushInfo(1, 1L)).withHints(DataAccessHint.RANDOM, NoReuseHint.INSTANCE, field))
        );

        IOContext tempVectors = merge.withHints(FileDataHint.KNN_VECTORS, DataAccessHint.SEQUENTIAL, NoReuseHint.INSTANCE, field);
        assertTrue("a merge streaming its copy of the raw vectors", opensDirect(merges, "_0_ivfvec_1.tmp", tempVectors));
        assertFalse(
            "a merge reading its copy at random",
            opensDirect(
                both,
                "_0_ivfvec_1.tmp",
                merge.withHints(FileDataHint.KNN_VECTORS, DataAccessHint.RANDOM, NoReuseHint.INSTANCE, field)
            )
        );
    }

    /**
     * The mapping is read when a file is opened: turning the options on or off reaches the next open of the field's raw
     * vectors, while an input already open keeps reading the way it was opened.
     */
    public void testHybridDirectoryDirectIOFollowsTheMappingAsFilesAreOpened() throws IOException {
        assumeTrue("needs the direct open option to intercept", DIRECT != null);
        Path path = createTempDir("directIOMappingUpdate");
        AtomicInteger directOpens = new AtomicInteger();
        FilterFileSystemProvider counting = new FilterFileSystemProvider("countdirect://", path.getFileSystem()) {
            @Override
            public FileChannel newFileChannel(Path p, Set<? extends OpenOption> openOptions, FileAttribute<?>... attrs) throws IOException {
                if (openOptions.contains(DIRECT)) {
                    directOpens.incrementAndGet();
                    Set<OpenOption> plain = new HashSet<>(openOptions);
                    plain.remove(DIRECT);
                    return super.newFileChannel(p, plain, attrs);
                }
                return super.newFileChannel(p, openOptions, attrs);
            }
        };
        AtomicReference<MappingLookup> mapping = new AtomicReference<>(vectorField(false, false));
        VectorFieldHint field = new VectorFieldHint("vector");
        IOContext searchRead = IOContext.DEFAULT.withHints(DataAccessHint.RANDOM, NoReuseHint.INSTANCE, field);
        IOContext mergeStream = IOContext.merge(new MergeInfo(1, 1L, false, -1))
            .withHints(DataAccessHint.SEQUENTIAL, NoReuseHint.INSTANCE, field);
        try (
            FsDirectoryFactory.HybridDirectory dir = new FsDirectoryFactory.HybridDirectory(
                NativeFSLockFactory.INSTANCE,
                new MMapDirectory(counting.wrapPath(path)),
                MMapDirectory.NO_FILES,
                mapping::get
            )
        ) {
            byte[] data = randomByteArrayOfLength(8192);
            try (IndexOutput out = dir.createOutput("_0.vec", IOContext.DEFAULT)) {
                out.writeBytes(data, data.length);
            }
            directOpens.set(0);
            try (IndexInput search = dir.openInput("_0.vec", searchRead)) {
                assertEquals("off: a search reads through the page cache", 0, directOpens.get());

                mapping.set(vectorField(true, true));
                try (IndexInput rescore = dir.openInput("_0.vec", searchRead); IndexInput merge = dir.openInput("_0.vec", mergeStream)) {
                    assertEquals("on: only the next merge reads with direct I/O", 1, directOpens.get());
                    // each input reads the file, whichever way it was opened
                    assertEquals(data[0], rescore.readByte());
                    assertEquals(data[0], merge.readByte());
                }
                assertEquals("the input opened before the update still reads", data[0], search.readByte());

                mapping.set(vectorField(false, false));
                try (IndexInput rescore = dir.openInput("_0.vec", searchRead); IndexInput merge = dir.openInput("_0.vec", mergeStream)) {
                    assertEquals("off again: no new direct open", 1, directOpens.get());
                    assertEquals(data[0], rescore.readByte());
                    assertEquals(data[0], merge.readByte());
                }
            }
        }
    }

    /** A merge's temp copy of the raw vectors is written with direct I/O like the field's own file, and reads back. */
    public void testHybridDirectoryDirectIOTempOutput() throws IOException {
        assumeTrue("needs the direct open option to intercept", DIRECT != null);
        VectorFieldHint field = new VectorFieldHint("vector");
        IOContext stream = IOContext.merge(new MergeInfo(1, 1L, false, -1))
            .withHints(FileDataHint.KNN_VECTORS, DataAccessHint.SEQUENTIAL, NoReuseHint.INSTANCE, field);
        assertTrue("on_disk_merge", createsTempDirect(vectorField(false, true), stream));
        assertFalse("on_disk_rescore only", createsTempDirect(vectorField(true, false), stream));
        assertFalse(
            "reused",
            createsTempDirect(
                vectorField(true, true),
                IOContext.merge(new MergeInfo(1, 1L, false, -1)).withHints(FileDataHint.KNN_VECTORS, DataAccessHint.SEQUENTIAL, field)
            )
        );
    }

    /** Whether creating a temp file with {@code context} goes to direct I/O, for a field mapped as {@code mapping}. */
    private boolean createsTempDirect(MappingLookup mapping, IOContext context) throws IOException {
        Path path = createTempDir("directIOTemp");
        AtomicInteger directOpens = new AtomicInteger();
        // counts the direct opens and strips the option, so that a direct create "works" on any file system
        FilterFileSystemProvider counting = new FilterFileSystemProvider("countdirect://", path.getFileSystem()) {
            @Override
            public FileChannel newFileChannel(Path p, Set<? extends OpenOption> openOptions, FileAttribute<?>... attrs) throws IOException {
                if (openOptions.contains(DIRECT)) {
                    directOpens.incrementAndGet();
                    Set<OpenOption> plain = new HashSet<>(openOptions);
                    plain.remove(DIRECT);
                    return super.newFileChannel(p, plain, attrs);
                }
                return super.newFileChannel(p, openOptions, attrs);
            }
        };
        try (
            FsDirectoryFactory.HybridDirectory dir = new FsDirectoryFactory.HybridDirectory(
                NativeFSLockFactory.INSTANCE,
                new MMapDirectory(counting.wrapPath(path)),
                MMapDirectory.NO_FILES,
                () -> mapping
            )
        ) {
            byte[] bytes = randomByteArrayOfLength(8192);
            String name;
            try (IndexOutput out = dir.createTempOutput("_0", "ivfvec_", context)) {
                name = out.getName();
                out.writeBytes(bytes, bytes.length);
            }
            assertTrue(name, name.startsWith("_0_ivfvec_") && name.endsWith(".tmp"));
            boolean direct = directOpens.get() > 0;
            try (IndexInput in = dir.openInput(name, IOContext.DEFAULT)) {
                byte[] read = new byte[bytes.length];
                in.readBytes(read, 0, read.length);
                assertArrayEquals(bytes, read);
            }
            return direct;
        }
    }

    /** Whether creating {@code name} with {@code context} goes to direct I/O, for a field mapped as {@code mapping}. */
    private boolean createsDirect(MappingLookup mapping, String name, IOContext context) throws IOException {
        Path path = createTempDir("directIOWrite");
        AtomicInteger directOpens = new AtomicInteger();
        FilterFileSystemProvider counting = new FilterFileSystemProvider("countdirect://", path.getFileSystem()) {
            @Override
            public FileChannel newFileChannel(Path p, Set<? extends OpenOption> openOptions, FileAttribute<?>... attrs) throws IOException {
                if (openOptions.contains(DIRECT)) {
                    directOpens.incrementAndGet();
                    Set<OpenOption> plain = new HashSet<>(openOptions);
                    plain.remove(DIRECT);
                    return super.newFileChannel(p, plain, attrs);
                }
                return super.newFileChannel(p, openOptions, attrs);
            }
        };
        try (
            FsDirectoryFactory.HybridDirectory dir = new FsDirectoryFactory.HybridDirectory(
                NativeFSLockFactory.INSTANCE,
                new MMapDirectory(counting.wrapPath(path)),
                MMapDirectory.NO_FILES,
                () -> mapping
            )
        ) {
            try (IndexOutput out = dir.createOutput(name, context)) {
                out.writeBytes(new byte[8192], 8192);
            }
            return directOpens.get() > 0;
        }
    }

    /** Whether opening {@code name} with {@code context} goes to direct I/O, for a field mapped as {@code mapping}. */
    private boolean opensDirect(MappingLookup mapping, String name, IOContext context) throws IOException {
        Path path = createTempDir("directIORead");
        AtomicInteger directOpens = new AtomicInteger();
        // counts the direct opens and strips the option, so that a direct open "works" on any file system
        FilterFileSystemProvider counting = new FilterFileSystemProvider("countdirect://", path.getFileSystem()) {
            @Override
            public FileChannel newFileChannel(Path p, Set<? extends OpenOption> openOptions, FileAttribute<?>... attrs) throws IOException {
                if (openOptions.contains(DIRECT)) {
                    directOpens.incrementAndGet();
                    Set<OpenOption> plain = new HashSet<>(openOptions);
                    plain.remove(DIRECT);
                    return super.newFileChannel(p, plain, attrs);
                }
                return super.newFileChannel(p, openOptions, attrs);
            }
        };
        try (
            FsDirectoryFactory.HybridDirectory dir = new FsDirectoryFactory.HybridDirectory(
                NativeFSLockFactory.INSTANCE,
                new MMapDirectory(counting.wrapPath(path)),
                MMapDirectory.NO_FILES,
                () -> mapping
            )
        ) {
            try (IndexOutput out = dir.createOutput(name, IOContext.DEFAULT)) {
                out.writeBytes(new byte[8192], 8192);
            }
            directOpens.set(0);
            try (IndexInput in = dir.openInput(name, context)) {
                in.readByte();
            }
            return directOpens.get() > 0;
        }
    }

    public void testHybridDirectoryDirectIOWriteRoundTrip() throws IOException {
        Path path = createTempDir("directIOWriteRoundTrip");
        try (
            FsDirectoryFactory.HybridDirectory dir = new FsDirectoryFactory.HybridDirectory(
                NativeFSLockFactory.INSTANCE,
                new MMapDirectory(path),
                MMapDirectory.NO_FILES,
                () -> ON_DISK_VECTOR_FIELD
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
                        "a merge-hinted raw vector open takes the merge delegate",
                        "DirectIOIndexInput",
                        FilterIndexInput.unwrap(ctrl).getClass().getSimpleName()
                    );
                    assertEquals(7, ctrl.readInt());
                }
            }
            try (IndexOutput plain = dir.createOutput("_0_plain.vec", IOContext.merge(new MergeInfo(10, 1024, false, -1)))) {
                assertThat(plain, hasToString(not(containsString("DirectIOIndexOutput"))));
            }
            try (
                IndexOutput plain = dir.createOutput(
                    "_0_flush.vec",
                    IOContext.DEFAULT.withHints(NoReuseHint.INSTANCE, new VectorFieldHint("vector"))
                )
            ) {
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
                MMapDirectory.NO_FILES,
                () -> ON_DISK_VECTOR_FIELD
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
        assumeTrue("needs the direct open option to intercept", DIRECT != null);
        Path path = createTempDir("directIOWriteFallback");
        List<String> directAttempts = new CopyOnWriteArrayList<>();
        // the JDK reports a failed descriptor setup as UnsupportedOperationException; a file system that rejects
        // O_DIRECT fails the open with a FileSystemException: both leave the created file behind
        boolean rejectedByTheFileSystem = randomBoolean();
        FilterFileSystemProvider failing = new FilterFileSystemProvider("faildirect://", path.getFileSystem()) {
            @Override
            public FileChannel newFileChannel(Path p, Set<? extends OpenOption> options, FileAttribute<?>... attrs) throws IOException {
                if (options.contains(DIRECT)) {
                    directAttempts.add(p.getFileName().toString());
                    // what FileChannelImpl does: the open, and with it the create, succeed; the direct setup fails after
                    Set<OpenOption> plain = new HashSet<>(options);
                    plain.remove(DIRECT);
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
                MMapDirectory.NO_FILES,
                () -> ON_DISK_VECTOR_FIELD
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

    /** A merge falls back to mmap when direct I/O fails. */
    public void testHybridDirectoryDirectIOReadFallsBackToMmap() throws IOException {
        assumeTrue("needs the direct open option to intercept", DIRECT != null);
        assumeTrue("an input is shared only for contexts its mapping is advised the same way", MMapDirectory.supportsMadvise());
        Path path = createTempDir("directIOReadFallback");
        AtomicInteger directOpens = new AtomicInteger();
        FilterFileSystemProvider failing = new FilterFileSystemProvider("faildirect://", path.getFileSystem()) {
            @Override
            public FileChannel newFileChannel(Path p, Set<? extends OpenOption> options, FileAttribute<?>... attrs) throws IOException {
                if (options.contains(DIRECT)) {
                    directOpens.incrementAndGet();
                    throw new FileSystemException(p.toString(), null, "Invalid argument");
                }
                return super.newFileChannel(p, options, attrs);
            }
        };
        VectorFieldHint field = new VectorFieldHint("vector");
        try (
            FsDirectoryFactory.HybridDirectory dir = new FsDirectoryFactory.HybridDirectory(
                NativeFSLockFactory.INSTANCE,
                new MMapDirectory(failing.wrapPath(path)),
                MMapDirectory.NO_FILES,
                () -> ON_DISK_VECTOR_FIELD
            )
        ) {
            // larger than a page, so its mapping is advised
            try (IndexOutput out = dir.createOutput("_0.vec", IOContext.DEFAULT)) {
                for (int i = 0; i < 1 << 14; i++) {
                    out.writeInt(i);
                }
            }
            IOContext mergeStream = IOContext.merge(new MergeInfo(1, 1L, false, -1))
                .withHints(DataAccessHint.SEQUENTIAL, NoReuseHint.INSTANCE, field);
            try (IndexInput in = dir.openInput("_0.vec", mergeStream)) {
                assertEquals("the merge tried direct I/O", 1, directOpens.get());
                in.seek(4L * 42);
                assertEquals(42, in.readInt());
                assertTrue("the merge keeps reading through it", in.isEfficientFor(mergeStream));
            }
        }
    }

    /** One successful probe settles direct I/O support for the directory. */
    public void testHybridDirectoryDirectIOWriteProbesOnce() throws IOException {
        assumeTrue("needs the direct open option to intercept", DIRECT != null);
        Path path = createTempDir("directIOWriteProbe");
        AtomicInteger directOpens = new AtomicInteger();
        // counts the direct opens and strips the option, so that a direct create "works" on any file system
        FilterFileSystemProvider counting = new FilterFileSystemProvider("countdirect://", path.getFileSystem()) {
            @Override
            public FileChannel newFileChannel(Path p, Set<? extends OpenOption> options, FileAttribute<?>... attrs) throws IOException {
                if (options.contains(DIRECT)) {
                    directOpens.incrementAndGet();
                    Set<OpenOption> plain = new HashSet<>(options);
                    plain.remove(DIRECT);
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
                MMapDirectory.NO_FILES,
                () -> ON_DISK_VECTOR_FIELD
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
                MMapDirectory.NO_FILES,
                () -> ON_DISK_VECTOR_FIELD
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
