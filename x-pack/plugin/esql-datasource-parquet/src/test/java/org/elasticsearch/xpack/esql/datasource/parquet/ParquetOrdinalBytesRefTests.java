/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.PositionOutputStream;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Types;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.aggregation.GroupingAggregatorFunction;
import org.elasticsearch.compute.aggregation.blockhash.BlockHash;
import org.elasticsearch.compute.aggregation.blockhash.LongBytesRefBlockHash;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntArrayBlock;
import org.elasticsearch.compute.data.IntBigArrayBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.OrdinalBytesRefBlock;
import org.elasticsearch.compute.data.OrdinalBytesRefVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.DictionaryPredicateEvaluator;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.predicate.regex.WildcardPattern;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasources.CountingBreaker;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.evaluator.EvalMapper;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.WildcardLike;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.NotEquals;
import org.elasticsearch.xpack.esql.planner.Layout;
import org.junit.Before;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.function.BiConsumer;
import java.util.function.IntFunction;

import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;

/**
 * End-to-end tests verifying that {@link PageColumnReader} emits an
 * {@link OrdinalBytesRefBlock} for dictionary-encoded BINARY columns.
 *
 * <p>The ordinal block is the input shape that activates the
 * {@code BytesRefBlockHash#addOrdinalsVector}/{@code addOrdinalsBlock} fast path in the
 * compute engine: hash aggregation runs over the {@code k} dictionary entries instead of
 * the {@code N} row values, which is the win we are after for high-cardinality string
 * GROUP BY on Parquet.
 */
public class ParquetOrdinalBytesRefTests extends ESTestCase {

    private static final int BATCH_SIZE = 1000;

    private BlockFactory blockFactory;

    @Before
    public void initBlockFactory() throws Exception {
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
    }

    /**
     * {@code WHERE f != "-"} on a dictionary-encoded file must match the same predicate on a
     * plain-encoded file. No csv-spec and no capability — this is a reader-level smoke test.
     */
    public void testNotEqualsDashDictionaryMatchesPlain() throws IOException {
        int numRows = 2_000;
        IntFunction<String> valueFor = row -> row % 11 == 0 ? "-" : "v_" + (row % 8);
        byte[] dictFile = writeStringFile(numRows, false, valueFor);
        byte[] plainFile = writePlainStringFile(numRows, valueFor);

        FieldAttribute f = new FieldAttribute(
            Source.EMPTY,
            "name",
            new EsField("name", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        Layout layout = new Layout.Builder().append(f).build();
        ExpressionEvaluator.Factory factory = EvalMapper.toEvaluator(
            FoldContext.small(),
            new NotEquals(Source.EMPTY, f, Literal.keyword(Source.EMPTY, "-")),
            layout
        );
        DriverContext ctx = new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, blockFactory, null);
        boolean[] dictResults = evalAll(factory, ctx, dictFile, true);
        boolean[] plainResults = evalAll(factory, ctx, plainFile, false);
        assertEquals(numRows, dictResults.length);
        assertEquals(numRows, plainResults.length);
        for (int i = 0; i < numRows; i++) {
            assertEquals("row " + i, plainResults[i], dictResults[i]);
            assertEquals("row " + i, valueFor.apply(i).equals("-") == false, dictResults[i]);
        }
    }

    public void testWildcardLikeDictionaryMatchesPlain() throws IOException {
        int numRows = 2_000;
        IntFunction<String> valueFor = row -> row % 11 == 0 ? "-" : "v_" + (row % 8);
        byte[] dictFile = writeStringFile(numRows, false, valueFor);
        byte[] plainFile = writePlainStringFile(numRows, valueFor);

        FieldAttribute f = new FieldAttribute(
            Source.EMPTY,
            "name",
            new EsField("name", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        Layout layout = new Layout.Builder().append(f).build();
        ExpressionEvaluator.Factory factory = EvalMapper.toEvaluator(
            FoldContext.small(),
            new WildcardLike(Source.EMPTY, f, new WildcardPattern("v_*")),
            layout
        );
        DriverContext ctx = new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, blockFactory, null);
        boolean[] dictResults = evalAll(factory, ctx, dictFile, true);
        boolean[] plainResults = evalAll(factory, ctx, plainFile, false);
        assertEquals(numRows, dictResults.length);
        for (int i = 0; i < numRows; i++) {
            assertEquals("row " + i, plainResults[i], dictResults[i]);
            assertEquals("row " + i, valueFor.apply(i).startsWith("v_"), dictResults[i]);
        }
    }

    public void testDictionaryEncodedColumnEmitsOrdinalBlock() throws IOException {
        int numRows = 5_000;
        int dictSize = 64;
        // Many repeats per dictionary entry — the writer keeps the column dictionary-encoded.
        byte[] data = writeStringFile(numRows, false, row -> "v_" + (row % dictSize));

        verifyDictionaryEncoded(data, numRows, false, row -> "v_" + (row % dictSize));
    }

    public void testNullableDictionaryEncodedColumnEmitsOrdinalBlock() throws IOException {
        int numRows = 5_000;
        int dictSize = 32;
        byte[] data = writeStringFile(numRows, true, row -> row % 7 == 0 ? null : "color_" + (row % dictSize));

        verifyDictionaryEncoded(data, numRows, true, row -> row % 7 == 0 ? null : "color_" + (row % dictSize));
    }

    /**
     * End-to-end check that the ordinal block produced by the Parquet reader is consumable by
     * {@link BlockHash}: the hash returns the same group ids and key set whether we feed it the
     * {@link OrdinalBytesRefBlock} from the reader or a freshly-built equivalent
     * {@code BytesRefBlock} populated with the same values. The dictionary size is a small
     * fraction of the row count, so on a correct ordinal path the hash table ends up holding
     * exactly the dictionary entries (k keys for N rows, k &lt;&lt; N).
     *
     * <p>This also exercises the asynchronous-consumer lifetime invariant: we deliberately
     * release every parquet-sourced page and close the underlying iterator <strong>before</strong>
     * extracting keys from the {@link BlockHash}. If the dictionary {@code BytesRefVector}
     * still aliased Parquet-side memory (rather than its own deep copy in
     * {@code BytesRefArray}-backed {@code BigArrays} storage), the keys we read out at the end
     * would be corrupted.
     */
    public void testOrdinalBlockFlowsThroughBlockHashAfterSourceReleased() throws IOException {
        int numRows = 4_000;
        int distinctValues = 50;
        IntFunction<String> valueFor = row -> "term_" + (row % distinctValues);
        byte[] data = writeStringFile(numRows, false, valueFor);

        int[] groupIdsFromOrdinal = new int[numRows];
        BytesRef[] keysFromOrdinal;
        int numKeysOrdinal;
        boolean sawOrdinalBlock = false;
        try (BlockHash hash = newBytesRefHash()) {
            try (CloseableIterator<Page> iter = openIterator(data)) {
                int row = 0;
                while (iter.hasNext()) {
                    Page page = iter.next();
                    try {
                        BytesRefBlock col = page.getBlock(0);
                        if (col.asOrdinals() != null) {
                            sawOrdinalBlock = true;
                        }
                        int rowAtPageStart = row;
                        hash.add(page, new CapturingAddInput(groupIdsFromOrdinal, rowAtPageStart));
                        row += page.getPositionCount();
                    } finally {
                        page.releaseBlocks();
                    }
                }
                assertEquals(numRows, row);
            }
            // Source iterator and pages are now closed. Read keys out of the hash.
            assertTrue("ordinal block should have been observed at least once", sawOrdinalBlock);
            numKeysOrdinal = hash.numKeys();
            keysFromOrdinal = readKeys(hash);
        }

        // Reference path: same data, plain BytesRefBlock.
        int[] groupIdsFromPlain = new int[numRows];
        BytesRef[] keysFromPlain;
        int numKeysPlain;
        try (BlockHash hash = newBytesRefHash()) {
            try (Page page = new Page(buildPlainBytesRefBlock(numRows, valueFor))) {
                hash.add(page, new CapturingAddInput(groupIdsFromPlain, 0));
            }
            numKeysPlain = hash.numKeys();
            keysFromPlain = readKeys(hash);
        }

        // The hash sees one key per logically-distinct value. We deliberately do not pin the
        // count to the writer's dictionary cardinality (which can include unused entries in
        // some encodings) — the structural assertion is that ordinal and plain runs agree.
        assertEquals("logical distinct value count", distinctValues, numKeysPlain);
        assertEquals("plain and ordinal hashes must agree on key count", numKeysPlain, numKeysOrdinal);

        // Group ids may not be byte-equal across runs (insertion order can differ), so compare
        // by mapping each group id to the key it represents.
        for (int i = 0; i < numRows; i++) {
            BytesRef expected = new BytesRef(valueFor.apply(i));
            assertEquals("row " + i + " (ordinal path)", expected, keysFromOrdinal[groupIdsFromOrdinal[i]]);
            assertEquals("row " + i + " (plain path)", expected, keysFromPlain[groupIdsFromPlain[i]]);
        }
    }

    /**
     * End-to-end check that a Parquet file with a dictionary-encoded BYTES_REF column plus a LONG column
     * flows into the {@code (LONG, BYTES_REF)} {@link BlockHash}'s vector-only fast path. This is the
     * input shape produced by the ClickBench q17/q18 query
     * {@code STATS COUNT(*) BY UserID:long, SearchPhrase:keyword}: a dense {@link LongBlock} (a vector
     * for non-nullable columns) paired with an {@link OrdinalBytesRefBlock}.
     */
    public void testLongBytesRefStatsKeepsVectorOnlyFastPath() throws IOException {
        int numRows = 4_000;
        int dictSize = 50;
        int numUsers = 20;
        // Make user and phrase independent so we exercise a non-trivial group count
        // (numUsers * dictSize = 1000 distinct (long, bytesref) pairs).
        IntFunction<String> phraseFor = row -> "phrase_" + (row % dictSize);
        IntFunction<Long> userFor = row -> (long) ((row / dictSize) % numUsers);
        byte[] data = writeLongAndStringFile(numRows, phraseFor, userFor);

        boolean sawOrdinalBlock = false;
        boolean sawLongVector = false;
        Map<List<Object>, Integer> expectedGroupOrds = new HashMap<>();
        try (
            LongBytesRefBlockHash hash = (LongBytesRefBlockHash) BlockHash.build(
                List.of(new BlockHash.GroupSpec(0, ElementType.LONG), new BlockHash.GroupSpec(1, ElementType.BYTES_REF)),
                blockFactory,
                BATCH_SIZE,
                /* allowBrokenOptimizations */ false,
                true
            )
        ) {
            try (CloseableIterator<Page> iter = openIterator(data, List.of("user_id", "search_phrase"))) {
                int row = 0;
                while (iter.hasNext()) {
                    Page page = iter.next();
                    try {
                        LongBlock longs = page.getBlock(0);
                        BytesRefBlock bytes = page.getBlock(1);
                        if (longs.asVector() != null) {
                            sawLongVector = true;
                        }
                        if (bytes instanceof OrdinalBytesRefBlock obrb) {
                            assertNotNull("ordinal vector at row=" + row, obrb.asVector());
                            sawOrdinalBlock = true;
                        } else {
                            BytesRefVector v = bytes.asVector();
                            // OrdinalBytesRefVector is a BytesRefVector; both shapes are vectors here.
                            assertTrue("bytes column must be a vector at row=" + row, v != null);
                            if (v instanceof OrdinalBytesRefVector) {
                                sawOrdinalBlock = true;
                            }
                        }
                        hash.add(page, new GroupCapturingAddInput(expectedGroupOrds, page));
                        row += page.getPositionCount();
                    } finally {
                        page.releaseBlocks();
                    }
                }
                assertEquals(numRows, row);
            }

            // Read final group keys for cross-checking.
            try (IntVector nonEmpty = hash.nonEmpty()) {
                assertEquals("captured one entry per distinct key", expectedGroupOrds.size(), hash.numKeys());
                assertEquals(numUsers * dictSize, hash.numKeys());
                Block[] keys = hash.getKeys(nonEmpty);
                try {
                    LongBlock keyLong = (LongBlock) keys[0];
                    BytesRefBlock keyBytes = (BytesRefBlock) keys[1];
                    BytesRef scratch = new BytesRef();
                    Map<Integer, List<Object>> ordToKey = new HashMap<>();
                    for (int p = 0; p < nonEmpty.getPositionCount(); p++) {
                        int gid = nonEmpty.getInt(p);
                        Long lv = keyLong.isNull(p) ? null : keyLong.getLong(p);
                        String bv = keyBytes.isNull(p) ? null : keyBytes.getBytesRef(p, scratch).utf8ToString();
                        ordToKey.put(gid, List.of(lv == null ? "_NULL_" : lv, bv == null ? "_NULL_" : bv));
                    }
                    for (Map.Entry<List<Object>, Integer> e : expectedGroupOrds.entrySet()) {
                        List<Object> expectedKey = e.getKey();
                        List<Object> actualKey = ordToKey.get(e.getValue());
                        assertNotNull("group id " + e.getValue() + " missing from keys", actualKey);
                        assertEquals(expectedKey, actualKey);
                    }
                } finally {
                    Releasables.closeExpectNoException(keys);
                }
            }
        }
        assertTrue("expected ordinal-encoded bytes block from parquet at least once", sawOrdinalBlock);
        assertTrue("expected long vector from parquet at least once", sawLongVector);
    }

    /**
     * Captures the {@code (long, bytesref)} key for each input row alongside the group ord assigned by the
     * hash so the test can cross-check {@link BlockHash#getKeys} after all pages have been consumed.
     */
    private static final class GroupCapturingAddInput implements GroupingAggregatorFunction.AddInput {
        private final Map<List<Object>, Integer> target;
        private final LongBlock longBlock;
        private final BytesRefBlock bytesBlock;
        private final BytesRef scratch = new BytesRef();

        GroupCapturingAddInput(Map<List<Object>, Integer> target, Page page) {
            this.target = target;
            this.longBlock = page.getBlock(0);
            this.bytesBlock = page.getBlock(1);
        }

        private List<Object> keyAt(int position) {
            Object lv = longBlock.isNull(position) ? "_NULL_" : longBlock.getLong(longBlock.getFirstValueIndex(position));
            Object bv = bytesBlock.isNull(position)
                ? "_NULL_"
                : bytesBlock.getBytesRef(bytesBlock.getFirstValueIndex(position), scratch).utf8ToString();
            return List.of(lv, bv);
        }

        @Override
        public void add(int positionOffset, IntVector groupIds) {
            for (int p = 0; p < groupIds.getPositionCount(); p++) {
                target.put(keyAt(positionOffset + p), groupIds.getInt(p));
            }
        }

        @Override
        public void add(int positionOffset, IntArrayBlock groupIds) {
            for (int p = 0; p < groupIds.getPositionCount(); p++) {
                if (groupIds.isNull(p) || groupIds.getValueCount(p) != 1) {
                    throw new AssertionError("unexpected null/multivalue group at " + p + " (no nulls/MV in this test)");
                }
                target.put(keyAt(positionOffset + p), groupIds.getInt(groupIds.getFirstValueIndex(p)));
            }
        }

        @Override
        public void add(int positionOffset, IntBigArrayBlock groupIds) {
            for (int p = 0; p < groupIds.getPositionCount(); p++) {
                if (groupIds.isNull(p) || groupIds.getValueCount(p) != 1) {
                    throw new AssertionError("unexpected null/multivalue group at " + p + " (no nulls/MV in this test)");
                }
                target.put(keyAt(positionOffset + p), groupIds.getInt(groupIds.getFirstValueIndex(p)));
            }
        }

        @Override
        public void close() {
            throw new AssertionError("BlockHash#add should not close the AddInput");
        }
    }

    /**
     * Late materialization compacts a keyword predicate column to the filter's survivors. When
     * they are dense over the dictionary, the compacted block must stay an
     * {@link OrdinalBytesRefBlock} over the column chunk's shared dictionary vector instead of
     * copying each survivor's bytes, so downstream rechecks can keep working on ordinals.
     */
    public void testLateMaterializedKeywordPredicateKeepsSharedDictionary() throws IOException {
        // Small enough for one row group, so every batch is a full 1000 rows over one dictionary.
        int numRows = 3_000;
        // Small dictionary: each 1000-row batch keeps 750 survivors over three values, dense over 4 entries.
        int dictSize = 4;
        Types.MessageTypeBuilder schemaBuilder = Types.buildMessage();
        schemaBuilder.addField(Types.required(INT64).named("id"));
        schemaBuilder.addField(Types.required(BINARY).as(LogicalTypeAnnotation.stringType()).named("name"));
        MessageType schema = schemaBuilder.named("ordinal_predicate");
        byte[] data = writeFile(schema, numRows, (g, i) -> {
            g.append("id", (long) i);
            g.append("name", "v_" + (i % dictSize));
        });

        ReferenceAttribute nameAttr = new ReferenceAttribute(Source.EMPTY, "name", DataType.KEYWORD);
        Expression filter = new NotEquals(Source.EMPTY, nameAttr, new Literal(Source.EMPTY, new BytesRef("v_0"), DataType.KEYWORD), null);
        SharedDictionaryCounts counts = readCheckingSharedDictionary(data, false, filter, List.of("id", "name"), (id, name) -> {
            assertEquals(new BytesRef("v_" + (id % dictSize)), name);
            assertNotEquals(new BytesRef("v_0"), name);
        });
        assertEquals(numRows - numRows / dictSize, counts.rows);
        assertTrue("batches of one column chunk must share its dictionary vector", counts.pagesSharingPreviousDictionary > 0);
    }

    /**
     * Two-phase I/O decodes a keyword projection column for scattered survivors through
     * {@code readBatchSparse}, one chunk per run of consecutive survivors, joined by
     * {@link BlockChunks#concat}. Runs of two distinct values (no constant run) that are dense over
     * the dictionary must join into one {@link OrdinalBytesRefBlock} over the shared dictionary.
     * Two-phase needs storage that {@link StorageObject#supportsNativeAsync() supports native async}
     * reads. The file is one row group, so every page must reference that one dictionary instance:
     * a concat that copied the runs would leave the page without ordinals. This checks the end-to-end
     * result; {@link BlockChunksTests} pins the concat rules themselves.
     */
    public void testLateMaterializedSparseProjectionKeepsSharedDictionary() throws IOException {
        // Small enough for one row group, so every batch is a full 1000 rows over one dictionary.
        int numRows = 3_000;
        int dictSize = 4;
        Types.MessageTypeBuilder schemaBuilder = Types.buildMessage();
        schemaBuilder.addField(Types.required(INT64).named("id"));
        schemaBuilder.addField(Types.required(INT64).named("keep"));
        schemaBuilder.addField(Types.required(BINARY).as(LogicalTypeAnnotation.stringType()).named("name"));
        MessageType schema = schemaBuilder.named("ordinal_sparse_projection");
        byte[] data = writeFile(schema, numRows, (g, i) -> {
            g.append("id", (long) i);
            // Runs of two consecutive survivors per ten rows; consecutive rows never share a name.
            g.append("keep", i % 10 < 2 ? 1L : 0L);
            g.append("name", "v_" + (i % dictSize));
        });

        ReferenceAttribute keepAttr = new ReferenceAttribute(Source.EMPTY, "keep", DataType.LONG);
        Expression filter = new Equals(Source.EMPTY, keepAttr, new Literal(Source.EMPTY, 1L, DataType.LONG), null);
        SharedDictionaryCounts counts = readCheckingSharedDictionary(
            data,
            true,
            filter,
            List.of("id", "keep", "name"),
            (id, name) -> assertEquals(new BytesRef("v_" + (id % dictSize)), name)
        );
        assertEquals(numRows / 5, counts.rows);
        assertTrue("the projection must span several pages", counts.pages > 1);
        assertEquals(
            "every page must reference the previous page's dictionary instance",
            counts.pages - 1,
            counts.pagesSharingPreviousDictionary
        );
    }

    /**
     * A dictionary-keeping filtered page references only some dictionary entries. Grouping by it
     * must produce groups for the referenced entries only, never for the rest of the dictionary.
     */
    public void testFilteredOrdinalPageGroupsOnlyReferencedEntries() {
        BytesRefVector dictionary;
        try (BytesRefVector.Builder builder = blockFactory.newBytesRefVectorBuilder(4)) {
            for (String term : List.of("a", "b", "c", "d")) {
                builder.appendBytesRef(new BytesRef(term));
            }
            dictionary = builder.build();
        }
        int[] values = new int[20];
        for (int p = 0; p < values.length; p++) {
            values[p] = p % 4;
        }
        Block source = new OrdinalBytesRefBlock(blockFactory.newIntArrayVector(values, values.length).asBlock(), dictionary);
        // Keep the ten rows holding "a" or "b": dense over four entries, two distinct values.
        int[] positions = { 0, 1, 4, 5, 8, 9, 12, 13, 16, 17 };
        Block filtered = PageColumnReader.filterBlock(source, positions, positions.length, blockFactory);
        int[] groupIds = new int[positions.length];
        try (BlockHash hash = newBytesRefHash()) {
            try (Page page = new Page(filtered)) {
                assertNotNull("the filtered page must keep the dictionary", ((BytesRefBlock) page.getBlock(0)).asOrdinals());
                hash.add(page, new CapturingAddInput(groupIds, 0));
            }
            assertEquals("only the referenced entries become groups", 2, hash.numKeys());
            BytesRef[] keys = readKeys(hash);
            for (int i = 0; i < positions.length; i++) {
                assertEquals(new BytesRef(i % 2 == 0 ? "a" : "b"), keys[groupIds[i]]);
            }
        }
    }

    /**
     * Density counts the surviving values, not positions: survivors that are mostly null are copied
     * rather than carrying the dictionary.
     */
    public void testFilterCountsOnlyNonNullSurvivorsTowardDensity() {
        CountingBreaker breaker = new CountingBreaker();
        BlockFactory counting = countingFactory(breaker);
        // 20 rows over four entries, null except every fifth row.
        BitSet nulls = new BitSet();
        int[] values = new int[20];
        for (int p = 0; p < values.length; p++) {
            if (p % 5 == 0) {
                values[p] = p % 4;
            } else {
                nulls.set(p);
            }
        }
        // Twelve survivors, dense by position count over four entries, but only four hold a value.
        int[] positions = { 0, 1, 2, 5, 6, 7, 10, 11, 12, 15, 16, 17 };
        Block filtered = PageColumnReader.filterBlock(ordinalSource(counting, values, nulls), positions, positions.length, counting);
        try {
            BytesRefBlock block = (BytesRefBlock) filtered;
            assertNull("four values over four entries is not dense: copy", block.asOrdinals());
            BytesRef scratch = new BytesRef();
            for (int i = 0; i < positions.length; i++) {
                int source = positions[i];
                if (source % 5 == 0) {
                    assertEquals(new BytesRef(TERMS[source % 4]), block.getBytesRef(block.getFirstValueIndex(i), scratch));
                } else {
                    assertTrue(block.isNull(i));
                }
            }
        } finally {
            filtered.close();
        }
        assertEquals("closing the result must release the source and its dictionary", 0, breaker.used());
    }

    /**
     * A source with nulls whose survivors are all non-null and hold one value becomes a constant
     * block, as a source without nulls does.
     */
    public void testFilterOfNullableSourceToOneValueIsConstant() {
        CountingBreaker breaker = new CountingBreaker();
        BlockFactory counting = countingFactory(breaker);
        BitSet nulls = new BitSet();
        int[] values = new int[20];
        for (int p = 0; p < values.length; p++) {
            if (p % 2 == 0) {
                values[p] = 1;
            } else {
                nulls.set(p);
            }
        }
        int[] positions = { 0, 2, 4, 6, 8, 10, 12, 14, 16, 18 };
        Block filtered = PageColumnReader.filterBlock(ordinalSource(counting, values, nulls), positions, positions.length, counting);
        try {
            BytesRefVector vector = ((BytesRefBlock) filtered).asVector();
            assertNotNull("survivors without nulls must be a vector", vector);
            assertTrue("one surviving value must be constant", vector.isConstant());
            assertEquals(positions.length, vector.getPositionCount());
            assertEquals(new BytesRef(TERMS[1]), vector.getBytesRef(0, new BytesRef()));
        } finally {
            filtered.close();
        }
        assertEquals("closing the result must release the source and its dictionary", 0, breaker.used());
    }

    /**
     * Survivors holding one value become a constant block even when they are too few to be dense
     * over the dictionary: a constant holds no dictionary, so it never copies the value per row.
     */
    public void testFilterOfSparseSurvivorsToOneValueIsConstant() {
        CountingBreaker breaker = new CountingBreaker();
        BlockFactory counting = countingFactory(breaker);
        int[] values = new int[20];
        for (int p = 0; p < values.length; p++) {
            values[p] = p % 2 == 0 ? 2 : 3;
        }
        // Nine values over four entries is not dense.
        int[] positions = { 0, 2, 4, 6, 8, 10, 12, 14, 16 };
        Block filtered = PageColumnReader.filterBlock(ordinalSource(counting, values, new BitSet()), positions, positions.length, counting);
        try {
            BytesRefVector vector = ((BytesRefBlock) filtered).asVector();
            assertNotNull("survivors without nulls must be a vector", vector);
            assertTrue("one surviving value must be constant", vector.isConstant());
            assertEquals(positions.length, vector.getPositionCount());
            assertEquals(new BytesRef(TERMS[2]), vector.getBytesRef(0, new BytesRef()));
        } finally {
            filtered.close();
        }
        assertEquals("closing the result must release the source and its dictionary", 0, breaker.used());
    }

    /**
     * Density is counted in chunks of survivors; values that only reach the threshold in a later
     * chunk, after a long run of null survivors, still keep the dictionary.
     */
    public void testFilterReachesDensityAfterFirstChunks() {
        CountingBreaker breaker = new CountingBreaker();
        BlockFactory counting = countingFactory(breaker);
        int rows = 1200;
        int[] values = new int[rows];
        BitSet nulls = new BitSet();
        // Every other row survives; only the last twelve survivors, past several chunks, hold values.
        int[] positions = new int[rows / 2];
        for (int i = 0; i < positions.length; i++) {
            positions[i] = 2 * i;
        }
        int firstValue = positions[positions.length - 12];
        for (int p = 0; p < rows; p++) {
            if (p >= firstValue) {
                values[p] = p % 4;
            } else {
                nulls.set(p);
            }
        }
        Block filtered = PageColumnReader.filterBlock(ordinalSource(counting, values, nulls), positions, positions.length, counting);
        try {
            BytesRefBlock block = (BytesRefBlock) filtered;
            assertNotNull("twelve values over four entries are dense, so the ordinals are kept", block.asOrdinals());
            assertEquals(positions.length, block.getPositionCount());
            BytesRef scratch = new BytesRef();
            for (int i = 0; i < positions.length; i++) {
                int source = positions[i];
                if (source >= firstValue) {
                    assertEquals(new BytesRef(TERMS[source % 4]), block.getBytesRef(block.getFirstValueIndex(i), scratch));
                } else {
                    assertTrue(block.isNull(i));
                }
            }
        } finally {
            filtered.close();
        }
        assertEquals("closing the result must release the source and its dictionary", 0, breaker.used());
    }

    /** One null among survivors that otherwise share a value is not constant: the null must survive. */
    public void testFilterWithOneNullSurvivorIsNotConstant() {
        CountingBreaker breaker = new CountingBreaker();
        BlockFactory counting = countingFactory(breaker);
        int[] values = new int[20];
        Arrays.fill(values, 1);
        BitSet nulls = new BitSet();
        nulls.set(5);
        // Eleven survivors, ten of them values: dense over four entries, so the ordinals are kept.
        int[] positions = { 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10 };
        Block filtered = PageColumnReader.filterBlock(ordinalSource(counting, values, nulls), positions, positions.length, counting);
        try {
            BytesRefBlock block = (BytesRefBlock) filtered;
            assertNull("a null survivor rules out a constant", block.asVector());
            assertNotNull("ten values over four entries are dense, so the ordinals are kept", block.asOrdinals());
            assertEquals(positions.length, block.getPositionCount());
            BytesRef scratch = new BytesRef();
            for (int i = 0; i < positions.length; i++) {
                if (positions[i] == 5) {
                    assertTrue(block.isNull(i));
                } else {
                    assertEquals(new BytesRef(TERMS[1]), block.getBytesRef(block.getFirstValueIndex(i), scratch));
                }
            }
        } finally {
            filtered.close();
        }
        assertEquals(0, breaker.used());
    }

    /** A multivalued survivor is not constant even when every value is the same ordinal. */
    public void testFilterWithMultivaluedSurvivorIsNotConstant() {
        CountingBreaker breaker = new CountingBreaker();
        BlockFactory counting = countingFactory(breaker);
        // Position 8 holds two values; every other position holds one, all ordinal 1. Nine survivors
        // hold ten values, dense over four entries only when the multivalue counts twice.
        int[] positionOrdinalCounts = new int[20];
        Arrays.fill(positionOrdinalCounts, 1);
        positionOrdinalCounts[8] = 2;
        int[] positions = { 0, 2, 4, 6, 8, 10, 12, 14, 16 };
        Block source;
        try (IntBlock.Builder ordinals = counting.newIntBlockBuilder(21)) {
            for (int count : positionOrdinalCounts) {
                if (count > 1) {
                    ordinals.beginPositionEntry();
                    for (int v = 0; v < count; v++) {
                        ordinals.appendInt(1);
                    }
                    ordinals.endPositionEntry();
                } else {
                    ordinals.appendInt(1);
                }
            }
            source = new OrdinalBytesRefBlock(ordinals.build(), dictionary(counting));
        }
        Block filtered = PageColumnReader.filterBlock(source, positions, positions.length, counting);
        try {
            BytesRefBlock block = (BytesRefBlock) filtered;
            assertNull("a multivalued survivor rules out a constant", block.asVector());
            assertNotNull("ten values over four entries are dense, so the ordinals are kept", block.asOrdinals());
            assertEquals(positions.length, block.getPositionCount());
            assertEquals(2, block.getValueCount(4));
            assertEquals(1, block.getValueCount(0));
        } finally {
            filtered.close();
        }
        assertEquals(0, breaker.used());
    }

    /**
     * Survivors that are all null, from a source with values elsewhere, stay all null. They hold no
     * values so the copying filter handles them, never a constant.
     */
    public void testFilterOfAllNullSurvivorsIsAllNull() {
        CountingBreaker breaker = new CountingBreaker();
        BlockFactory counting = countingFactory(breaker);
        int[] values = new int[20];
        BitSet nulls = new BitSet();
        for (int p = 0; p < values.length; p++) {
            if (p % 2 == 0) {
                nulls.set(p);
            } else {
                values[p] = p % 4;
            }
        }
        int[] positions = { 0, 2, 4, 6, 8, 10, 12, 14, 16, 18 };
        Block filtered = PageColumnReader.filterBlock(ordinalSource(counting, values, nulls), positions, positions.length, counting);
        try {
            assertEquals(positions.length, filtered.getPositionCount());
            for (int i = 0; i < positions.length; i++) {
                assertTrue("position " + i + " must be null", filtered.isNull(i));
            }
        } finally {
            filtered.close();
        }
        assertEquals(0, breaker.used());
    }

    private static final String[] TERMS = { "a", "b", "c", "d" };

    /**
     * Counts the breaker bytes of blocks and dictionary vectors, which catches a leaked reference.
     * It does not see big-array byte storage, as {@code NON_RECYCLING_INSTANCE} has no breaker.
     */
    private static BlockFactory countingFactory(CountingBreaker breaker) {
        return BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
    }

    private static BytesRefVector dictionary(BlockFactory factory) {
        try (BytesRefVector.Builder builder = factory.newBytesRefVectorBuilder(TERMS.length)) {
            for (String term : TERMS) {
                builder.appendBytesRef(new BytesRef(term));
            }
            return builder.build();
        }
    }

    /** An ordinal block over {@link #TERMS}, with nulls where {@code nulls} is set. */
    private static Block ordinalSource(BlockFactory factory, int[] values, BitSet nulls) {
        IntBlock ordinals = factory.newIntArrayBlock(values, values.length, null, nulls, Block.MvOrdering.UNORDERED);
        return new OrdinalBytesRefBlock(ordinals, dictionary(factory));
    }

    private record SharedDictionaryCounts(int rows, int pages, int pagesSharingPreviousDictionary) {}

    /**
     * Reads {@code columns} under the pushed {@code filter} and checks that every non-empty page's
     * {@code name} column (the last column) is ordinal, passing each row's {@code id} (the first)
     * and name to {@code checkRow}.
     */
    private SharedDictionaryCounts readCheckingSharedDictionary(
        byte[] data,
        boolean nativeAsync,
        Expression filter,
        List<String> columns,
        BiConsumer<Long, BytesRef> checkRow
    ) throws IOException {
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(filter));
        int rows = 0;
        int pages = 0;
        int pagesSharingPreviousDictionary = 0;
        BytesRefVector previousDictionary = null;
        try (
            CloseableIterator<Page> iter = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed)
                .read(storageObject(data, nativeAsync), FormatReadContext.of(columns, BATCH_SIZE))
        ) {
            while (iter.hasNext()) {
                Page page = iter.next();
                try {
                    if (page.getPositionCount() == 0) {
                        continue;
                    }
                    LongBlock id = page.getBlock(0);
                    BytesRefBlock name = page.getBlock(columns.size() - 1);
                    OrdinalBytesRefBlock ordinal = name.asOrdinals();
                    assertNotNull("dense keyword column must stay ordinal", ordinal);
                    BytesRef scratch = new BytesRef();
                    for (int p = 0; p < page.getPositionCount(); p++) {
                        checkRow.accept(id.getLong(p), name.getBytesRef(p, scratch));
                    }
                    if (ordinal.getDictionaryVector() == previousDictionary) {
                        pagesSharingPreviousDictionary++;
                    }
                    previousDictionary = ordinal.getDictionaryVector();
                    rows += page.getPositionCount();
                    pages++;
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        return new SharedDictionaryCounts(rows, pages, pagesSharingPreviousDictionary);
    }

    public void testUniqueStringsRemainCorrectAcrossPages() throws IOException {
        // High-cardinality input: every value distinct. Whether the writer keeps the column
        // dictionary-encoded or falls back to PLAIN depends on parquet-mr's per-column
        // heuristics, which we don't try to pin down here. The contract verified is that
        // the reader returns the correct values regardless of the chosen encoding (i.e.
        // both the ordinal and materialized paths agree on the values they emit).
        int numRows = 2_000;
        byte[] data = writeStringFile(numRows, false, row -> "unique_" + row);

        List<Page> pages = readAll(data);
        try {
            int row = 0;
            for (Page page : pages) {
                BytesRefBlock block = page.getBlock(0);
                assertNotNull("page should produce a block", block);
                BytesRef scratch = new BytesRef();
                for (int p = 0; p < page.getPositionCount(); p++) {
                    assertFalse("required column", block.isNull(p));
                    assertEquals(new BytesRef("unique_" + row), block.getBytesRef(p, scratch));
                    row++;
                }
            }
            assertEquals(numRows, row);
        } finally {
            pages.forEach(Page::releaseBlocks);
        }
    }

    // --- helpers ---

    private void verifyDictionaryEncoded(byte[] data, int numRows, boolean optional, IntFunction<String> valueFor) throws IOException {
        List<Page> pages = readAll(data);
        try {
            int seenOrdinalPages = 0;
            int totalRows = 0;
            BytesRef scratch = new BytesRef();
            for (Page page : pages) {
                BytesRefBlock block = page.getBlock(0);
                assertNotNull(block);
                OrdinalBytesRefBlock ordinal = block.asOrdinals();
                if (ordinal != null) {
                    seenOrdinalPages++;
                    assertTrue(
                        "dictionary should be small relative to dataset cardinality",
                        ordinal.getDictionaryVector().getPositionCount() < numRows
                    );
                }
                for (int p = 0; p < page.getPositionCount(); p++) {
                    String expected = valueFor.apply(totalRows);
                    if (expected == null) {
                        assertTrue("expected null at row " + totalRows, block.isNull(p));
                    } else {
                        assertFalse("unexpected null at row " + totalRows, block.isNull(p));
                        assertEquals("row " + totalRows, new BytesRef(expected), block.getBytesRef(p, scratch));
                    }
                    totalRows++;
                }
            }
            assertEquals(numRows, totalRows);
            assertTrue("expected at least one ordinal-encoded page; got " + seenOrdinalPages + " of " + pages.size(), seenOrdinalPages > 0);
        } finally {
            pages.forEach(Page::releaseBlocks);
        }
    }

    private List<Page> readAll(byte[] data) throws IOException {
        List<Page> pages = new ArrayList<>();
        try (CloseableIterator<Page> iter = openIterator(data)) {
            while (iter.hasNext()) {
                pages.add(iter.next());
            }
        }
        return pages;
    }

    private CloseableIterator<Page> openIterator(byte[] data) throws IOException {
        return openIterator(data, List.of("name"));
    }

    private CloseableIterator<Page> openIterator(byte[] data, List<String> columns) throws IOException {
        StorageObject so = storageObject(data, false);
        return new ParquetFormatReader(blockFactory).read(so, FormatReadContext.of(columns, BATCH_SIZE));
    }

    private BlockHash newBytesRefHash() {
        // allowBrokenOptimizations is irrelevant for a single BYTES_REF group (BlockHash.build
        // routes that case directly to BytesRefBlockHash regardless of the flag), but keep it
        // false so readers don't infer the test relies on optimizations with known caveats.
        return BlockHash.build(
            List.of(new BlockHash.GroupSpec(0, ElementType.BYTES_REF)),
            blockFactory,
            randomIntBetween(1, 1000),
            false,
            true
        );
    }

    private BytesRefBlock buildPlainBytesRefBlock(int numRows, IntFunction<String> valueFor) {
        try (var builder = blockFactory.newBytesRefBlockBuilder(numRows)) {
            for (int i = 0; i < numRows; i++) {
                builder.appendBytesRef(new BytesRef(valueFor.apply(i)));
            }
            return builder.build();
        }
    }

    /**
     * Reads the distinct keys held by a {@link BlockHash} into a {@link BytesRef} array indexed
     * by group id (with index 0 reserved for the null group). Used to map captured group ids
     * back to their original values when comparing two hash runs whose group-id assignment may
     * differ in insertion order.
     */
    private BytesRef[] readKeys(BlockHash hash) {
        try (IntVector selected = hash.nonEmpty()) {
            Block[] keyBlocks = hash.getKeys(selected);
            try {
                BytesRefBlock keys = (BytesRefBlock) keyBlocks[0];
                BytesRef[] out = new BytesRef[hash.numKeys() + 1];
                BytesRef scratch = new BytesRef();
                for (int p = 0; p < keys.getPositionCount(); p++) {
                    int groupId = selected.getInt(p);
                    if (keys.isNull(p)) {
                        out[groupId] = null;
                    } else {
                        out[groupId] = BytesRef.deepCopyOf(keys.getBytesRef(p, scratch));
                    }
                }
                return out;
            } finally {
                Releasables.closeExpectNoException(keyBlocks);
            }
        }
    }

    /**
     * Captures the group ids emitted by {@link BlockHash#add(Page, GroupingAggregatorFunction.AddInput)}
     * into a single shared array indexed by the row's position in the input dataset.
     */
    private static final class CapturingAddInput implements GroupingAggregatorFunction.AddInput {
        private final int[] target;
        private final int positionBase;

        CapturingAddInput(int[] target, int positionBase) {
            this.target = target;
            this.positionBase = positionBase;
        }

        @Override
        public void add(int positionOffset, IntVector groupIds) {
            for (int i = 0; i < groupIds.getPositionCount(); i++) {
                target[positionBase + positionOffset + i] = groupIds.getInt(i);
            }
        }

        @Override
        public void add(int positionOffset, IntArrayBlock groupIds) {
            // No multivalues / nulls expected for this test (required column, no MV).
            for (int p = 0; p < groupIds.getPositionCount(); p++) {
                if (groupIds.isNull(p) || groupIds.getValueCount(p) != 1) {
                    throw new AssertionError("unexpected null/multivalue group at " + p);
                }
                target[positionBase + positionOffset + p] = groupIds.getInt(groupIds.getFirstValueIndex(p));
            }
        }

        @Override
        public void add(int positionOffset, IntBigArrayBlock groupIds) {
            for (int p = 0; p < groupIds.getPositionCount(); p++) {
                if (groupIds.isNull(p) || groupIds.getValueCount(p) != 1) {
                    throw new AssertionError("unexpected null/multivalue group at " + p);
                }
                target[positionBase + positionOffset + p] = groupIds.getInt(groupIds.getFirstValueIndex(p));
            }
        }

        @Override
        public void close() {
            // BlockHash#add must not close its AddInput callback (per its Javadoc).
            throw new AssertionError("BlockHash should not close the AddInput callback");
        }
    }

    /**
     * Writes a 2-column Parquet file with a non-null {@code user_id} long and a non-null dictionary-encoded
     * {@code search_phrase} string per row. Models the schema shape ClickBench produces for q17/q18.
     */
    private byte[] writeLongAndStringFile(int numRows, IntFunction<String> phraseFor, IntFunction<Long> userFor) throws IOException {
        Types.MessageTypeBuilder schemaBuilder = Types.buildMessage();
        schemaBuilder.addField(Types.required(INT64).named("user_id"));
        schemaBuilder.addField(Types.required(BINARY).as(LogicalTypeAnnotation.stringType()).named("search_phrase"));
        MessageType schema = schemaBuilder.named("long_bytesref_test");
        return writeFile(schema, numRows, (g, i) -> {
            g.append("user_id", userFor.apply(i));
            g.append("search_phrase", phraseFor.apply(i));
        });
    }

    private boolean[] evalAll(ExpressionEvaluator.Factory factory, DriverContext ctx, byte[] data, boolean expectOrdinals)
        throws IOException {
        List<Boolean> out = new ArrayList<>();
        boolean sawOrdinals = false;
        boolean sawDictionaryPath = false;
        try (ExpressionEvaluator eval = factory.get(ctx); CloseableIterator<Page> iter = openIterator(data)) {
            while (iter.hasNext()) {
                Page page = iter.next();
                try (BooleanBlock result = (BooleanBlock) eval.eval(page)) {
                    BytesRefBlock col = page.getBlock(0);
                    if (col.asOrdinals() != null) {
                        sawOrdinals = true;
                    }
                    if (eval instanceof DictionaryPredicateEvaluator dpe
                        && dpe.lastPath() == DictionaryPredicateEvaluator.Path.DICTIONARY) {
                        sawDictionaryPath = true;
                    }
                    for (int i = 0; i < result.getPositionCount(); i++) {
                        assertFalse("null at " + out.size(), result.isNull(i));
                        out.add(result.getBoolean(result.getFirstValueIndex(i)));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        if (expectOrdinals) {
            assertTrue("dictionary file should emit ordinals", sawOrdinals);
            assertTrue("dictionary predicate path should run", sawDictionaryPath);
        }
        boolean[] arr = new boolean[out.size()];
        for (int i = 0; i < out.size(); i++) {
            arr[i] = out.get(i);
        }
        return arr;
    }

    private byte[] writePlainStringFile(int numRows, IntFunction<String> valueFor) throws IOException {
        Types.MessageTypeBuilder schemaBuilder = Types.buildMessage();
        schemaBuilder.addField(Types.required(BINARY).as(LogicalTypeAnnotation.stringType()).named("name"));
        MessageType schema = schemaBuilder.named("plain_test");
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        PlainParquetConfiguration conf = new PlainParquetConfiguration();
        conf.set("parquet.enable.dictionary", "false");
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile(out))
                .withConf(conf)
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withWriterVersion(ParquetProperties.WriterVersion.PARQUET_1_0)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withDictionaryEncoding(false)
                .withRowGroupSize(64 * 1024L)
                .withPageSize(4 * 1024)
                .build()
        ) {
            for (int i = 0; i < numRows; i++) {
                Group g = factory.newGroup();
                g.append("name", valueFor.apply(i));
                writer.write(g);
            }
        }
        return out.toByteArray();
    }

    private byte[] writeStringFile(int numRows, boolean optional, IntFunction<String> valueFor) throws IOException {
        Types.MessageTypeBuilder schemaBuilder = Types.buildMessage();
        var col = optional ? Types.optional(BINARY) : Types.required(BINARY);
        col.as(LogicalTypeAnnotation.stringType());
        schemaBuilder.addField(col.named("name"));
        MessageType schema = schemaBuilder.named("ordinal_test");

        return writeFile(schema, numRows, (g, i) -> {
            String v = valueFor.apply(i);
            if (v != null) {
                g.append("name", v);
            }
        });
    }

    private byte[] writeFile(MessageType schema, int numRows, BiConsumer<Group, Integer> populate) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        PlainParquetConfiguration conf = new PlainParquetConfiguration();
        conf.set("parquet.enable.dictionary", "true");
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile(out))
                .withConf(conf)
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withWriterVersion(ParquetProperties.WriterVersion.PARQUET_1_0)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withDictionaryEncoding(true)
                .withDictionaryPageSize(64 * 1024)
                .withRowGroupSize(64 * 1024L)
                .withPageSize(4 * 1024)
                .build()
        ) {
            for (int i = 0; i < numRows; i++) {
                Group g = factory.newGroup();
                populate.accept(g, i);
                writer.write(g);
            }
        }
        return out.toByteArray();
    }

    /**
     * @param nativeAsync whether the storage claims native async reads, which turns on two-phase I/O;
     *                    its async reads complete inline from the in-memory bytes
     */
    private static StorageObject storageObject(byte[] data, boolean nativeAsync) {
        return new StorageObject() {
            @Override
            public boolean supportsNativeAsync() {
                return nativeAsync;
            }

            @Override
            public void readBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                DirectReadBuffer buffer;
                try {
                    ByteBuffer bytes = ByteBuffer.wrap(data, (int) position, (int) Math.min(length, data.length - position)).slice();
                    buffer = new DirectReadBuffer(bytes, () -> {});
                } catch (RuntimeException e) {
                    listener.onFailure(e);
                    return;
                }
                listener.onResponse(buffer);
            }

            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return AbstractTestStorageObject.NOOP;
            }

            @Override
            public InputStream newStream() {
                return new ByteArrayInputStream(data);
            }

            @Override
            public InputStream newStream(long position, long length) {
                return new ByteArrayInputStream(data, (int) position, (int) Math.min(length, data.length - position));
            }

            @Override
            public long length() {
                return data.length;
            }

            @Override
            public Instant lastModified() {
                return Instant.EPOCH;
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("memory://ordinal_test.parquet");
            }
        };
    }

    private static OutputFile outputFile(ByteArrayOutputStream out) {
        return new OutputFile() {
            @Override
            public PositionOutputStream create(long blockSizeHint) {
                return new PositionOutputStream() {
                    private long position = 0;

                    @Override
                    public long getPos() {
                        return position;
                    }

                    @Override
                    public void write(int b) throws IOException {
                        out.write(b);
                        position++;
                    }

                    @Override
                    public void write(byte[] b, int off, int len) throws IOException {
                        out.write(b, off, len);
                        position += len;
                    }

                    @Override
                    public void close() throws IOException {
                        out.close();
                    }
                };
            }

            @Override
            public PositionOutputStream createOrOverwrite(long blockSizeHint) {
                return create(blockSizeHint);
            }

            @Override
            public boolean supportsBlockSize() {
                return false;
            }

            @Override
            public long defaultBlockSize() {
                return 0;
            }

            @Override
            public String getPath() {
                return "memory://ordinal_test.parquet";
            }
        };
    }
}
