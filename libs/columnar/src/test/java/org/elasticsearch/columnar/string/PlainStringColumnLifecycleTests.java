/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.string;

import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.LogDocMergePolicy;
import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.SegmentCommitInfo;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.index.Term;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.columnar.ColumNARDocValuesFormat;
import org.elasticsearch.columnar.ColumnarFieldType;
import org.elasticsearch.columnar.FormatVersion;
import org.elasticsearch.columnar.numeric.MultiLevelSkipIndexCodec;
import org.elasticsearch.columnar.numeric.NumericPipeline;
import org.elasticsearch.columnar.substrate.ChunkBounds;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;

import static org.elasticsearch.columnar.ColumnarTestUtils.columnarBinaryFieldType;
import static org.elasticsearch.columnar.ColumnarTestUtils.columnarCodec;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;

public class PlainStringColumnLifecycleTests extends ESTestCase {

    private static final String FIELD = "keyword";
    private static final String ID = "id";
    private static final int INTERVAL = MultiLevelSkipIndexCodec.INTERVAL_SIZE;
    private static final int VALUES_PER_BLOCK = 128;
    private static final DictionaryPolicy FORCED = new DictionaryPolicy(512 * 1024, 0.0, Double.MAX_VALUE);

    public void testResultsSurviveFlushReopenMergeAndForceMergeAcrossLayoutsAndBounds() throws IOException {
        final int segments = between(3, 5);
        final BytesRef[] pool = PlainSkipTestValues.sortedPool(between(8, 40));
        final BytesRef[][] docSlots = descendingColumn(segments * (INTERVAL + between(1, INTERVAL / 2)), pool);
        final List<StringColumnOptions> perSegment = List.of(plain(true), withBounds(), dictionary(), plain(false), withBounds());
        final boolean[] deleted = new boolean[docSlots.length];
        for (int doc = 0; doc < deleted.length; doc++) {
            deleted[doc] = randomInt(9) == 0;
        }
        for (StringColumnOptions mergeOptions : List.of(plain(true), plain(false), withBounds(), dictionary())) {
            try (Directory dir = newDirectory()) {
                final int[] starts = writeSegments(dir, docSlots, segments, perSegment, FormatVersion.CURRENT);
                try (DirectoryReader reader = DirectoryReader.open(dir)) {
                    assertEquals(segments, reader.leaves().size());
                    checkLeaves(reader, docSlots, starts, pool);
                }
                try (DirectoryReader reopened = DirectoryReader.open(dir)) {
                    checkLeaves(reopened, docSlots, starts, pool);
                }
                final BytesRef[][] kept = merge(dir, mergeOptions, docSlots, deleted, FormatVersion.CURRENT);
                try (DirectoryReader merged = DirectoryReader.open(dir)) {
                    assertEquals(1, merged.leaves().size());
                    checkLeaves(merged, kept, new int[] { 0 }, pool);
                }
            }
        }
    }

    public void testOnlyTheSegmentsWrittenWithBoundsHaveARegion() throws IOException {
        final int segments = 4;
        final BytesRef[] pool = PlainSkipTestValues.sortedPool(between(8, 40));
        final BytesRef[][] docSlots = descendingColumn(segments * (INTERVAL + between(1, INTERVAL / 2)), pool);
        final List<StringColumnOptions> perSegment = List.of(plain(true), plain(false), plain(true), plain(false));
        try (Directory dir = newDirectory()) {
            final int[] starts = writeSegments(dir, docSlots, segments, perSegment, FormatVersion.CURRENT);
            final List<Long> skipBytes = skipBytesPerSegment(dir);
            assertEquals(segments, skipBytes.size());
            final long withoutRegion = Collections.min(skipBytes);
            for (int segment = 0; segment < segments; segment++) {
                if (perSegment.get(segment).enablePlainSkipIndex()) {
                    assertThat("segment " + segment, skipBytes.get(segment), greaterThan(withoutRegion));
                } else {
                    assertEquals("segment " + segment, withoutRegion, (long) skipBytes.get(segment));
                }
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                checkLeaves(reader, docSlots, starts, pool);
            }
        }
    }

    public void testMergedBoundsComeFromTheValuesTheMergeWrites() throws IOException {
        final int count = 6 * INTERVAL;
        final BytesRef outlier = new BytesRef("zzzzzzzz");
        final BytesRef[][] docSlots = new BytesRef[count][];
        for (int doc = 0; doc < count; doc++) {
            final int band = 5 - doc / INTERVAL;
            docSlots[doc] = new BytesRef[] {
                new BytesRef("band-" + band + "-" + String.format(java.util.Locale.ROOT, "%08d", between(0, 99_999_999))) };
        }
        docSlots[10] = new BytesRef[] { outlier };
        final Counter seeks = new Counter();
        try (Directory dir = new SeekCountingDirectory(newDirectory(), seeks)) {
            writeSegments(dir, docSlots, 2, List.of(plain(true)), FormatVersion.CURRENT);
            long before = 0;
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                for (LeafReaderContext leaf : reader.leaves()) {
                    final StringColumnReader column = columnOf(leaf);
                    final long start = seeks.get();
                    final List<Integer> matches = StringMatchOracle.matched(column.matchTerm(outlier));
                    before += seeks.get() - start;
                    assertEquals(leaf.docBase == 0 ? List.of(10) : List.of(), matches);
                }
            }
            assertThat("the outlier forces its interval to be read", before, greaterThan(0L));
            final boolean[] deleted = new boolean[count];
            deleted[10] = true;
            merge(dir, plain(true), docSlots, deleted, FormatVersion.CURRENT);
            try (DirectoryReader merged = DirectoryReader.open(dir)) {
                final long start = seeks.get();
                assertEquals(List.of(), StringMatchOracle.matched(columnOf(merged.leaves().get(0)).matchTerm(outlier)));
                assertEquals("no interval holds the deleted outlier any more", 0L, seeks.get() - start);
            }
        }
    }

    public void testTheMergedSegmentFollowsThePolicyOfTheMergeNotTheLayoutOfItsInputs() throws IOException {
        final BytesRef[] pool = PlainSkipTestValues.sortedPool(12);
        final BytesRef[][] docSlots = descendingColumn(3 * INTERVAL, pool);
        final boolean[] deleted = new boolean[docSlots.length];
        final long[] bytes = new long[4];
        final List<StringColumnOptions> merges = List.of(plain(true), plain(false), dictionary(), dictionary());
        final List<StringColumnOptions> inputs = List.of(plain(true), plain(true), plain(true), plain(false));
        for (int i = 0; i < merges.size(); i++) {
            try (Directory dir = newDirectory()) {
                writeSegments(dir, docSlots, 3, List.of(inputs.get(i)), FormatVersion.CURRENT);
                merge(dir, merges.get(i), docSlots, deleted, FormatVersion.CURRENT);
                bytes[i] = skipFileBytes(dir);
            }
        }
        assertThat("a plain merge with bounds writes them", bytes[0], greaterThan(bytes[1]));
        assertThat("a merge into a dictionary writes the ordinal index, not plain bounds", bytes[2], greaterThan(0L));
        assertEquals("inputs with and without bounds merge into the same dictionary", bytes[2], bytes[3]);
    }

    public void testABaselineSegmentWritesNoBoundsAndMergesIntoTheCurrentFormat() throws IOException {
        final int segments = between(2, 4);
        final BytesRef[] pool = PlainSkipTestValues.sortedPool(between(8, 40));
        final BytesRef[][] docSlots = descendingColumn(segments * (INTERVAL + between(1, INTERVAL / 2)), pool);
        final boolean[] deleted = new boolean[docSlots.length];
        for (int doc = 0; doc < deleted.length; doc++) {
            deleted[doc] = randomInt(9) == 0;
        }
        try (Directory baseline = newDirectory(); Directory withoutBounds = newDirectory(); Directory current = newDirectory()) {
            final int[] starts = writeSegments(baseline, docSlots, segments, List.of(plain(true)), FormatVersion.BASELINE);
            writeSegments(withoutBounds, docSlots, segments, List.of(plain(false)), FormatVersion.BASELINE);
            writeSegments(current, docSlots, segments, List.of(plain(true)), FormatVersion.CURRENT);

            assertHeaderVersions(baseline, FormatVersion.BASELINE);
            assertHeaderVersions(current, FormatVersion.CURRENT);
            assertEquals(
                "a baseline segment has no room for the bounds it was asked for",
                skipFileBytes(withoutBounds),
                skipFileBytes(baseline)
            );
            assertThat("the current format writes them", skipFileBytes(current), greaterThan(skipFileBytes(baseline)));

            try (DirectoryReader reader = DirectoryReader.open(baseline)) {
                assertEquals(segments, reader.leaves().size());
                checkLeaves(reader, docSlots, starts, pool);
            }
            final BytesRef[][] kept = merge(baseline, plain(true), docSlots, deleted, FormatVersion.CURRENT);
            assertHeaderVersions(baseline, FormatVersion.CURRENT);
            assertThat("the merge writes the bounds the baseline segments lacked", skipFileBytes(baseline), greaterThan(0L));
            try (DirectoryReader merged = DirectoryReader.open(baseline)) {
                assertEquals(1, merged.leaves().size());
                checkLeaves(merged, kept, new int[] { 0 }, pool);
            }
        }
    }

    public void testOnlyALayoutThatHoldsThemGetsTheBoundsOfChunks() throws IOException {
        final int segments = 2;
        final BytesRef[][] docSlots = new BytesRef[segments * 2 * INTERVAL][];
        for (int doc = 0; doc < docSlots.length; doc++) {
            docSlots[doc] = new BytesRef[] { new BytesRef(String.format(java.util.Locale.ROOT, "%08d", docSlots.length - doc)) };
        }
        final BytesRef[] pool = new BytesRef[32];
        for (int i = 0; i < pool.length; i++) {
            pool[i] = docSlots[docSlots.length - 1 - i * (docSlots.length / pool.length)][0];
        }
        final FormatVersion older = randomFrom(FormatVersion.BASELINE, FormatVersion.VERSION_SKIP_INDEX_PLAIN);
        try (Directory dir = newDirectory()) {
            final int[] starts = writeSegments(dir, docSlots, segments, List.of(withBounds()), older);
            final long empty = skipBytesPerSegment(dir).get(0);
            assertEquals("no segment holds a region", segments * empty, skipFileBytes(dir));
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                checkLeaves(reader, docSlots, starts, pool);
            }
            final BytesRef[][] kept = merge(dir, withBounds(), docSlots, new boolean[docSlots.length], FormatVersion.CURRENT);
            assertThat("the merge writes one", skipFileBytes(dir), greaterThan(empty));
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                checkLeaves(reader, kept, new int[] { 0 }, pool);
            }
        }
    }

    private static StringColumnOptions withBounds() {
        return plain(false).withChunkRanges(true);
    }

    public void testSmallSegmentsKeepTheirBoundsThroughMerges() throws IOException {
        final int small = 2 * VALUES_PER_BLOCK;
        final int segments = 6;
        final BytesRef[][] docSlots = new BytesRef[(segments + 1) * small][];
        for (int doc = 0; doc < docSlots.length; doc++) {
            docSlots[doc] = new BytesRef[] { new BytesRef(String.format(java.util.Locale.ROOT, "value-%08d", docSlots.length - doc)) };
        }
        final BytesRef[] pool = sample(docSlots);
        try (Directory dir = newDirectory()) {
            final BytesRef[][] flushed = Arrays.copyOf(docSlots, segments * small);
            final int[] starts = writeSegments(dir, flushed, segments, List.of(oneChunkPerBlock()), FormatVersion.CURRENT);
            assertBounds(dir, flushed, starts, pool, true);

            merge(dir, oneChunkPerBlock(), flushed, new boolean[flushed.length], FormatVersion.CURRENT);
            assertBounds(dir, flushed, new int[] { 0 }, pool, true);

            appendSegment(dir, docSlots, flushed.length, docSlots.length, oneChunkPerBlock());
            merge(dir, oneChunkPerBlock(), docSlots, new boolean[docSlots.length], FormatVersion.CURRENT);
            assertBounds(dir, docSlots, new int[] { 0 }, pool, true);
        }
    }

    public void testAMergeKeepsTheBoundsOfSegmentsThatEachCoverTheirOwnRange() throws IOException {
        final int perSegment = 16 * VALUES_PER_BLOCK;
        final BytesRef[][] docSlots = new BytesRef[2 * perSegment][];
        for (int doc = 0; doc < docSlots.length; doc++) {
            final int segment = doc / perSegment;
            docSlots[doc] = new BytesRef[] {
                new BytesRef(String.format(java.util.Locale.ROOT, "%d-%08d", segment, between(0, 99_999_999))) };
        }
        final BytesRef[] pool = sample(docSlots);
        try (Directory dir = newDirectory()) {
            final int[] starts = writeSegments(dir, docSlots, 2, List.of(oneChunkPerBlock()), FormatVersion.CURRENT);
            assertBounds(dir, docSlots, starts, pool, true);
            merge(dir, oneChunkPerBlock(), docSlots, new boolean[docSlots.length], FormatVersion.CURRENT);
            assertBounds(dir, docSlots, new int[] { 0 }, pool, true);
        }
    }

    /**
     * Each flushed segment keeps the bounds of its chunks in memory, and the merged column holds more than the writer keeps
     * in memory, so the merge stages them in temporary files. Both answer queries, and no staged file is left.
     */
    public void testBoundsInMemoryAtFlushAndStagedAtMergeAnswerTheSameQueries() throws IOException {
        final int perSegment = 60_000;
        final BytesRef[][] docSlots = new BytesRef[2 * perSegment][];
        for (int doc = 0; doc < docSlots.length; doc++) {
            docSlots[doc] = new BytesRef[] { new BytesRef(scattered(doc)) };
        }
        final BytesRef[] pool = sample(docSlots);
        try (Directory dir = newDirectory()) {
            final int[] starts = writeSegments(dir, docSlots, 2, List.of(oneChunkPerBlock()), FormatVersion.CURRENT);
            for (long bytes : skipBytesPerSegment(dir)) {
                assertThat("a flushed region stays under the limit", bytes, lessThan(ChunkRangeWriter.MAX_BUFFERED_BYTES));
            }
            assertBounds(dir, docSlots, starts, pool, true);

            merge(dir, oneChunkPerBlock(), docSlots, new boolean[docSlots.length], FormatVersion.CURRENT);
            assertThat(
                "the merged region outgrows the limit",
                skipBytesPerSegment(dir).get(0),
                greaterThan(ChunkRangeWriter.MAX_BUFFERED_BYTES)
            );
            assertBounds(dir, docSlots, new int[] { 0 }, pool, true);
            for (String file : dir.listAll()) {
                assertFalse("no staged file is left: " + file, file.contains("columnar-plain-chunk-range"));
            }
        }
    }

    /** 64 characters with no order and no shared prefix between neighbours. */
    private static String scattered(int doc) {
        final StringBuilder value = new StringBuilder(64);
        long x = doc * 0x9E3779B97F4A7C15L + 1;
        for (int i = 0; i < 4; i++) {
            x ^= x >>> 30;
            x *= 0xBF58476D1CE4E5B9L;
            x ^= x >>> 27;
            x *= 0x94D049BB133111EBL;
            x ^= x >>> 31;
            value.append(String.format(java.util.Locale.ROOT, "%016x", x));
        }
        return value.toString();
    }

    private static StringColumnOptions oneChunkPerBlock() {
        return withBounds().withSizes(PlainStringColumnSkipperTests.sizes(VALUES_PER_BLOCK, 1024));
    }

    private static BytesRef[] sample(BytesRef[][] docSlots) {
        final BytesRef[] pool = new BytesRef[32];
        for (int i = 0; i < pool.length; i++) {
            pool[i] = docSlots[i * (docSlots.length / pool.length)][0];
        }
        Arrays.sort(pool);
        return pool;
    }

    private static void appendSegment(Directory dir, BytesRef[][] docSlots, int from, int to, StringColumnOptions options)
        throws IOException {
        try (IndexWriter writer = new IndexWriter(dir, config(NoMergePolicy.INSTANCE, options, FormatVersion.CURRENT))) {
            for (int doc = from; doc < to; doc++) {
                writer.addDocument(document(doc, docSlots[doc]));
            }
        }
    }

    /** Asserts that every segment holds a region of bounds, or none, and that its queries match its values. */
    private static void assertBounds(Directory dir, BytesRef[][] docSlots, int[] starts, BytesRef[] pool, boolean kept) throws IOException {
        final long empty = skipBytesWithoutBounds();
        final List<Long> bytes = skipBytesPerSegment(dir);
        assertEquals(starts.length, bytes.size());
        for (long segment : bytes) {
            assertEquals(kept, segment > empty);
        }
        try (DirectoryReader reader = DirectoryReader.open(dir)) {
            checkLeaves(reader, docSlots, starts, pool);
        }
    }

    private static long skipBytesWithoutBounds() throws IOException {
        final BytesRef[][] docSlots = new BytesRef[VALUES_PER_BLOCK][];
        for (int doc = 0; doc < docSlots.length; doc++) {
            docSlots[doc] = new BytesRef[] { new BytesRef(String.format(java.util.Locale.ROOT, "%08d", docSlots.length - doc)) };
        }
        try (Directory dir = newDirectory()) {
            writeSegments(dir, docSlots, 1, List.of(plain(false)), FormatVersion.CURRENT);
            return skipBytesPerSegment(dir).get(0);
        }
    }

    private static void checkLeaves(DirectoryReader reader, BytesRef[][] docSlots, int[] starts, BytesRef[] pool) throws IOException {
        for (int i = 0; i < reader.leaves().size(); i++) {
            final LeafReaderContext leaf = reader.leaves().get(i);
            final BytesRef[][] slice = Arrays.copyOfRange(docSlots, starts[i], starts[i] + leaf.reader().maxDoc());
            StringMatchOracle.checkRandomQueries(columnOf(leaf), slice, pool, 20);
        }
    }

    private static StringColumnReader columnOf(LeafReaderContext leaf) throws IOException {
        return ((ColumnarStringBinaryDocValues) leaf.reader().getBinaryDocValues(FIELD)).reader();
    }

    private static int[] writeSegments(
        Directory dir,
        BytesRef[][] docSlots,
        int segments,
        List<StringColumnOptions> options,
        FormatVersion formatVersion
    ) throws IOException {
        final int[] starts = new int[segments];
        final int size = docSlots.length / segments;
        for (int segment = 0; segment < segments; segment++) {
            starts[segment] = segment * size;
            final int end = segment == segments - 1 ? docSlots.length : (segment + 1) * size;
            try (
                IndexWriter writer = new IndexWriter(
                    dir,
                    config(NoMergePolicy.INSTANCE, options.get(segment % options.size()), formatVersion)
                )
            ) {
                for (int doc = starts[segment]; doc < end; doc++) {
                    writer.addDocument(document(doc, docSlots[doc]));
                }
            }
        }
        return starts;
    }

    private static BytesRef[][] merge(
        Directory dir,
        StringColumnOptions options,
        BytesRef[][] docSlots,
        boolean[] deleted,
        FormatVersion formatVersion
    ) throws IOException {
        final LogDocMergePolicy policy = new LogDocMergePolicy();
        try (IndexWriter writer = new IndexWriter(dir, config(policy, options, formatVersion))) {
            final List<BytesRef[]> kept = new ArrayList<>();
            for (int doc = 0; doc < docSlots.length; doc++) {
                if (deleted[doc]) {
                    writer.deleteDocuments(new Term(ID, Integer.toString(doc)));
                } else {
                    kept.add(docSlots[doc]);
                }
            }
            writer.forceMerge(1);
            return kept.toArray(new BytesRef[0][]);
        }
    }

    private static Document document(int doc, BytesRef[] slots) {
        final Document document = new Document();
        document.add(new StringField(ID, Integer.toString(doc), Field.Store.NO));
        if (slots != null) {
            document.add(
                new Field(
                    FIELD,
                    BytesRef.deepCopyOf(new StringBinaryPayload.Builder().encode(Arrays.asList(slots))),
                    columnarBinaryFieldType()
                )
            );
        }
        return document;
    }

    private static void assertHeaderVersions(Directory dir, FormatVersion expected) throws IOException {
        int checked = 0;
        for (String file : dir.listAll()) {
            final String extension = IndexFileNames.getExtension(file);
            if (extension != null && Set.of("cnd", "cna", "cnl", "cnn", "cnm", "cns").contains(extension)) {
                try (IndexInput in = dir.openInput(file, IOContext.READONCE)) {
                    CodecUtil.readBEInt(in);
                    in.readString();
                    assertEquals(file, expected.version(), CodecUtil.readBEInt(in));
                    checked++;
                }
            }
        }
        assertThat("the files of every segment were checked", checked, greaterThan(0));
    }

    private static List<Long> skipBytesPerSegment(Directory dir) throws IOException {
        final List<Long> bytes = new ArrayList<>();
        for (SegmentCommitInfo segment : SegmentInfos.readLatestCommit(dir)) {
            long total = 0;
            for (String file : segment.files()) {
                if ("cns".equals(IndexFileNames.getExtension(file))) {
                    total += dir.fileLength(file);
                }
            }
            bytes.add(total);
        }
        return bytes;
    }

    private static long skipFileBytes(Directory dir) throws IOException {
        long bytes = 0;
        for (String file : dir.listAll()) {
            if ("cns".equals(IndexFileNames.getExtension(file))) {
                bytes += dir.fileLength(file);
            }
        }
        return bytes;
    }

    private static BytesRef[][] descendingColumn(int count, BytesRef[] pool) {
        final BytesRef[][] docSlots = new BytesRef[count][];
        for (int doc = 0; doc < count; doc++) {
            if (randomInt(9) == 0) {
                continue;
            }
            final int index = pool.length - 1 - (int) ((long) doc * pool.length / count);
            docSlots[doc] = randomInt(7) == 0 ? new BytesRef[] { pool[index], pool[index] } : new BytesRef[] { pool[index] };
        }
        return docSlots;
    }

    private static IndexWriterConfig config(MergePolicy mergePolicy, StringColumnOptions options, FormatVersion formatVersion) {
        final ColumNARDocValuesFormat format = new ColumNARDocValuesFormat(
            (field, type) -> NumericPipeline::defaultPipeline,
            field -> ColumnarFieldType.STRING,
            ColumNARDocValuesFormat.DEFAULT_BLOCK_SIZE,
            StringColumnOptionsSelector.always(options),
            formatVersion
        );
        final IndexWriterConfig iwc = new IndexWriterConfig().setCodec(columnarCodec(format))
            .setUseCompoundFile(false)
            .setMergePolicy(mergePolicy)
            .setMaxBufferedDocs(Integer.MAX_VALUE)
            .setRAMBufferSizeMB(IndexWriterConfig.DISABLE_AUTO_FLUSH);
        iwc.getCodec().compoundFormat().setShouldUseCompoundFile(false);
        return iwc;
    }

    private static StringColumnOptions plain(boolean bounded) {
        return StringColumnOptions.DEFAULT.withPolicies(DictionaryPolicy.NONE, SummaryPolicy.NONE)
            .withSizes(smallChunks())
            .withPlainSkipIndex(bounded)
            .withChunkRanges(false);
    }

    private static StringColumnOptions dictionary() {
        return StringColumnOptions.DEFAULT.withPolicies(FORCED, StringColumnOptions.DEFAULT_SUMMARY)
            .withSizes(smallChunks())
            .withPlainSkipIndex(true);
    }

    private static StringColumnOptions.Sizes smallChunks() {
        final StringColumnOptions.Sizes defaults = StringColumnOptions.DEFAULT_SIZES;
        return new StringColumnOptions.Sizes(
            defaults.valuesPerBlock(),
            new ChunkBounds(4096, StringColumnOptions.DEFAULT_MAX_VALUES_PER_CHUNK),
            defaults.escapeChunks(),
            defaults.packedOrdinalBlockSize(),
            defaults.compressedOrdinalBlockSize(),
            defaults.escapeRankBlockSize(),
            defaults.slotCountsBlockSize(),
            defaults.lengthBlockSize()
        );
    }
}
