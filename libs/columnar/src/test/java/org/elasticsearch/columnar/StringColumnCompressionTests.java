/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.FieldType;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.LogDocMergePolicy;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.columnar.numeric.NumericPipeline;
import org.elasticsearch.columnar.string.DictionaryPolicy;
import org.elasticsearch.columnar.string.StringColumnOptions;
import org.elasticsearch.columnar.string.StringColumnOptionsSelector;
import org.elasticsearch.columnar.string.SummaryPolicy;
import org.elasticsearch.columnar.substrate.ChunkBounds;
import org.elasticsearch.columnar.substrate.ChunkCodec;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

import static org.elasticsearch.columnar.ColumnarTestUtils.columnarBinaryFieldType;
import static org.elasticsearch.columnar.ColumnarTestUtils.columnarCodec;
import static org.elasticsearch.columnar.ColumnarTestUtils.slotsPayload;
import static org.hamcrest.Matchers.greaterThan;

public class StringColumnCompressionTests extends ESTestCase {

    private static final int[] CHUNK_SIZES = { 4 * 1024, 32 * 1024, 512 * 1024, 4 * 1024 * 1024 };

    public void testFieldsOfOneIndexKeepTheirValuesUnderDifferentCompression() throws IOException {
        final Map<String, StringColumnOptions> fields = Map.of(
            "first",
            randomOptions(),
            "second",
            randomOptions(),
            "third",
            randomOptions()
        );
        final int numDocs = between(50, 400);
        final Map<String, BytesRef[]> payloads = Map.of(
            "first",
            randomPayloads(numDocs),
            "second",
            randomPayloads(numDocs),
            "third",
            randomPayloads(numDocs)
        );
        try (Directory dir = newDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, config(fields::get))) {
                final int perSegment = between(10, numDocs);
                for (int doc = 0; doc < numDocs; doc++) {
                    writer.addDocument(document(payloads, doc));
                    if ((doc + 1) % perSegment == 0) {
                        writer.commit();
                    }
                }
                writer.commit();
                assertPayloads(dir, payloads);
                writer.forceMerge(1);
            }
            assertPayloads(dir, payloads);
        }
    }

    public void testValuesAroundTheChunkBoundaryReadBack() throws IOException {
        final int chunkSize = 16 * 1024;
        final StringColumnOptions options = plain(chunkSize, randomLevel());
        final List<BytesRef> values = new ArrayList<>();
        for (int length : new int[] { 0, 1, chunkSize - 1, chunkSize, chunkSize + 1, 3 * chunkSize + 7 }) {
            values.add(new BytesRef(randomByteArrayOfLength(length)));
            values.add(new BytesRef("a".repeat(length)));
        }
        final BytesRef[] payloads = values.stream().map(value -> slotsPayload(value)).toArray(BytesRef[]::new);
        assertSurvivesAFlushAndAMerge(options, payloads);
    }

    public void testValuesSpanningFourMegabyteChunksReadBack() throws IOException {
        final BytesRef[] payloads = new BytesRef[8];
        for (int doc = 0; doc < payloads.length; doc++) {
            final byte[] value = doc % 2 == 0 ? randomByteArrayOfLength(1_500_000) : repeated(randomByteArrayOfLength(1024), 1_500_000);
            payloads[doc] = slotsPayload(new BytesRef(value));
        }
        assertSurvivesAFlushAndAMerge(plain(4 * 1024 * 1024, randomFrom(1, 3)), payloads);
    }

    public void testSegmentsWrittenDifferentlyMergeWithDeletionsIntoTheOptionsOfTheMerge() throws IOException {
        final BytesRef[] first = blockRepeatingPayloads(200);
        final BytesRef[] second = blockRepeatingPayloads(200);
        final BytesRef[] all = new BytesRef[first.length + second.length];
        System.arraycopy(first, 0, all, 0, first.length);
        System.arraycopy(second, 0, all, first.length, second.length);
        final Set<Integer> deleted = new HashSet<>();
        while (deleted.size() < 60) {
            deleted.add(between(0, all.length - 1));
        }
        final List<BytesRef> survivors = new ArrayList<>();
        for (int doc = 0; doc < all.length; doc++) {
            if (deleted.contains(doc) == false) {
                survivors.add(all[doc]);
            }
        }
        final StringColumnOptions mergeOptions = plain(512 * 1024, randomLevel());

        try (Directory dir = newDirectory()) {
            write(dir, plain(4 * 1024, 1), first, 0);
            write(dir, plain(32 * 1024, 9), second, first.length);
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                assertEquals("two generations of segments written under different options", 2, reader.leaves().size());
            }
            try (IndexWriter writer = new IndexWriter(dir, config(name -> mergeOptions))) {
                for (int doc : deleted) {
                    writer.deleteDocuments(new Term("id", Integer.toString(doc)));
                }
                writer.commit();
            }
            assertSurvivors(dir, survivors);

            try (IndexWriter writer = new IndexWriter(dir, config(name -> mergeOptions))) {
                writer.forceMerge(1);
            }
            assertSurvivors(dir, survivors);
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                assertEquals(1, reader.leaves().size());
                assertEquals("a merge drops the deleted documents", survivors.size(), reader.maxDoc());
            }

            try (Directory direct = newDirectory()) {
                write(direct, mergeOptions, survivors.toArray(BytesRef[]::new), 0);
                assertEquals(
                    "a merge writes the column as the merge options would have written it directly",
                    dataBytes(direct),
                    dataBytes(dir)
                );
            }
        }
    }

    public void testDefaultOptionsAreUnchanged() {
        assertEquals(1, StringColumnOptions.DEFAULT.compressionLevel());
        assertEquals(1, StringColumnOptions.PAYLOADS.compressionLevel());
        assertEquals(new ChunkBounds(512 * 1024, 16384), StringColumnOptions.DEFAULT.sizes().plainChunks());
        assertEquals(new ChunkBounds(32 * 1024, 16384), StringColumnOptions.DEFAULT.sizes().escapeChunks());
    }

    public void testUnsupportedCompressionLevelsAreRejected() {
        for (int level : new int[] { Integer.MIN_VALUE, -1, 0, ChunkCodec.MAX_COMPRESSION_LEVEL + 1, 22 }) {
            expectThrows(IllegalArgumentException.class, () -> StringColumnOptions.DEFAULT.withCompressionLevel(level));
            expectThrows(IllegalArgumentException.class, () -> ChunkCodec.ZSTD.newCompressor(level));
        }
    }

    private static int randomLevel() {
        return between(ChunkCodec.MIN_COMPRESSION_LEVEL, ChunkCodec.MAX_COMPRESSION_LEVEL);
    }

    private static StringColumnOptions randomOptions() {
        final StringColumnOptions options = StringColumnOptions.DEFAULT.withSizes(
            StringColumnOptions.DEFAULT_SIZES.withChunkTargetBytes(
                randomFrom(CHUNK_SIZES[0], CHUNK_SIZES[1], CHUNK_SIZES[2], CHUNK_SIZES[3])
            )
        ).withCompressionLevel(randomLevel());
        return randomBoolean() ? options : options.withPolicies(DictionaryPolicy.NONE, SummaryPolicy.NONE);
    }

    private static StringColumnOptions plain(int chunkSize, int level) {
        return StringColumnOptions.DEFAULT.withPolicies(DictionaryPolicy.NONE, SummaryPolicy.NONE)
            .withSizes(StringColumnOptions.DEFAULT_SIZES.withChunkTargetBytes(chunkSize))
            .withCompressionLevel(level);
    }

    private BytesRef[] randomPayloads(int numDocs) {
        final BytesRef[] payloads = new BytesRef[numDocs];
        for (int doc = 0; doc < numDocs; doc++) {
            if (rarely()) {
                continue;
            }
            final BytesRef[] slots = new BytesRef[rarely() ? 0 : between(1, 3)];
            for (int slot = 0; slot < slots.length; slot++) {
                slots[slot] = switch (between(1, 5)) {
                    case 1 -> new BytesRef("");
                    case 2 -> new BytesRef(randomByteArrayOfLength(between(1, 64)));
                    case 3 -> new BytesRef(randomByteArrayOfLength(rarely() ? between(4 * 1024, 20 * 1024) : between(1, 200)));
                    case 4, 5 -> new BytesRef(randomFrom("nginx", "apache", "envoy").repeat(between(1, 20)));
                    default -> throw new AssertionError("unexpected draw");
                };
            }
            payloads[doc] = slotsPayload(slots);
        }
        return payloads;
    }

    private static BytesRef[] blockRepeatingPayloads(int numDocs) {
        final byte[] block = randomByteArrayOfLength(6 * 1024);
        final BytesRef[] payloads = new BytesRef[numDocs];
        for (int doc = 0; doc < numDocs; doc++) {
            payloads[doc] = slotsPayload(new BytesRef(block));
        }
        return payloads;
    }

    private static BytesRef[] wordPayloads(int numDocs) {
        final String[] words = new String[500];
        for (int i = 0; i < words.length; i++) {
            words[i] = randomAlphaOfLength(between(3, 9));
        }
        final BytesRef[] payloads = new BytesRef[numDocs];
        for (int doc = 0; doc < numDocs; doc++) {
            final StringBuilder value = new StringBuilder();
            for (int word = 0; word < 40; word++) {
                value.append(randomFrom(words)).append(' ');
            }
            payloads[doc] = slotsPayload(new BytesRef(value));
        }
        return payloads;
    }

    private static byte[] repeated(byte[] block, int length) {
        final byte[] value = new byte[length];
        for (int at = 0; at < length; at += block.length) {
            System.arraycopy(block, 0, value, at, Math.min(block.length, length - at));
        }
        return value;
    }

    private void assertSurvivesAFlushAndAMerge(StringColumnOptions options, BytesRef[] payloads) throws IOException {
        try (Directory dir = newDirectory()) {
            final int split = payloads.length / 2;
            try (IndexWriter writer = new IndexWriter(dir, config(name -> options))) {
                for (int doc = 0; doc < payloads.length; doc++) {
                    writer.addDocument(document(Map.of("field", payloads), doc));
                    if (doc == split) {
                        writer.commit();
                    }
                }
                writer.commit();
                assertPayloads(dir, Map.of("field", payloads));
                writer.forceMerge(1);
            }
            assertPayloads(dir, Map.of("field", payloads));
        }
    }

    private long writtenBytes(StringColumnOptions options, BytesRef[] payloads) throws IOException {
        try (Directory dir = newDirectory()) {
            write(dir, options, payloads);
            assertPayloads(dir, Map.of("field", payloads));
            return dataBytes(dir);
        }
    }

    private void write(Directory dir, StringColumnOptions options, BytesRef[] payloads) throws IOException {
        write(dir, options, payloads, 0);
    }

    private void write(Directory dir, StringColumnOptions options, BytesRef[] payloads, int firstId) throws IOException {
        final IndexWriterConfig config = config(name -> options);
        config.setMaxBufferedDocs(payloads.length + 1);
        config.setRAMBufferSizeMB(IndexWriterConfig.DISABLE_AUTO_FLUSH);
        try (IndexWriter writer = new IndexWriter(dir, config)) {
            for (int doc = 0; doc < payloads.length; doc++) {
                writer.addDocument(document(Map.of("field", payloads), doc, firstId + doc));
            }
        }
    }

    private static long dataBytes(Directory dir) throws IOException {
        long bytes = 0;
        try (DirectoryReader reader = DirectoryReader.open(dir)) {
            for (String file : reader.getIndexCommit().getFileNames()) {
                if (file.endsWith("." + ColumNARDocValuesFormat.DATA_EXTENSION)) {
                    bytes += dir.fileLength(file);
                }
            }
        }
        assertThat("no column data files", bytes, greaterThan(0L));
        return bytes;
    }

    private static IndexWriterConfig config(Function<String, StringColumnOptions> options) {
        final StringColumnOptionsSelector selector = (fieldName, type) -> options.apply(fieldName);
        final IndexWriterConfig config = new IndexWriterConfig().setCodec(
            columnarCodec(
                new ColumNARDocValuesFormat(
                    (fieldName, type) -> NumericPipeline::defaultPipeline,
                    field -> ColumnarFieldType.STRING,
                    ColumNARDocValuesFormat.DEFAULT_BLOCK_SIZE,
                    selector,
                    FormatVersion.CURRENT
                )
            )
        );
        final LogDocMergePolicy mergePolicy = new LogDocMergePolicy();
        mergePolicy.setMergeFactor(1000);
        config.setMergePolicy(mergePolicy);
        config.setUseCompoundFile(false);
        // TODO: LUCENE11 (https://github.com/elastic/elasticsearch/issues/163164):
        // forceMerge may pack .cfs under Lucene's 64MB default; need a 0-byte CompoundFormat cutoff
        config.getCodec().compoundFormat().setShouldUseCompoundFile(false);
        return config;
    }

    private static Document document(Map<String, BytesRef[]> payloads, int doc) {
        return document(payloads, doc, doc);
    }

    private static Document document(Map<String, BytesRef[]> payloads, int doc, int id) {
        final FieldType type = columnarBinaryFieldType();
        final Document document = new Document();
        document.add(new StringField("id", Integer.toString(id), Field.Store.NO));
        payloads.forEach((field, values) -> {
            if (values[doc] != null) {
                document.add(new Field(field, values[doc], type));
            }
        });
        return document;
    }

    private static void assertSurvivors(Directory dir, List<BytesRef> expected) throws IOException {
        final List<BytesRef> actual = new ArrayList<>();
        try (DirectoryReader reader = DirectoryReader.open(dir)) {
            for (LeafReaderContext context : reader.leaves()) {
                final LeafReader leaf = context.reader();
                final Bits live = leaf.getLiveDocs();
                final BinaryDocValues values = leaf.getBinaryDocValues("field");
                for (int doc = values.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = values.nextDoc()) {
                    if (live == null || live.get(doc)) {
                        actual.add(BytesRef.deepCopyOf(values.binaryValue()));
                    }
                }
            }
        }
        assertEquals("documents that survive", expected.size(), actual.size());
        for (int i = 0; i < expected.size(); i++) {
            assertEquals("document " + i, expected.get(i), actual.get(i));
        }
    }

    private static void assertPayloads(Directory dir, Map<String, BytesRef[]> payloads) throws IOException {
        try (DirectoryReader reader = DirectoryReader.open(dir)) {
            for (Map.Entry<String, BytesRef[]> field : payloads.entrySet()) {
                final BytesRef[] expected = field.getValue();
                final BytesRef[] actual = new BytesRef[expected.length];
                for (LeafReaderContext context : reader.leaves()) {
                    final LeafReader leaf = context.reader();
                    final BinaryDocValues values = leaf.getBinaryDocValues(field.getKey());
                    if (values == null) {
                        continue;
                    }
                    for (int doc = values.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = values.nextDoc()) {
                        actual[context.docBase + doc] = BytesRef.deepCopyOf(values.binaryValue());
                    }
                }
                assertArrayEquals(field.getKey(), expected, actual);
            }
        }
    }
}
