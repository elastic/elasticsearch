/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.read;

import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.LocalCircuitBreaker;
import org.elasticsearch.compute.data.OrdinalBytesRefBlock;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.KeywordFieldMapper;
import org.elasticsearch.index.mapper.TestBlock;
import org.elasticsearch.indices.CrankyCircuitBreakerService;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.test.MapMatcher.assertMap;
import static org.elasticsearch.test.MapMatcher.matchesMap;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.lessThan;

public class SingletonOrdinalsBuilderTests extends ComputeTestCase {

    public void testReader() throws IOException {
        testRead(blockFactory(), between(10, 1000), randomBoolean());
    }

    public void testReadWithCranky() throws IOException {
        var factory = crankyBlockFactory();
        try {
            testRead(factory, between(10, 1000), randomBoolean());
            // If we made it this far cranky didn't fail us!
        } catch (CircuitBreakingException e) {
            logger.info("cranky", e);
            assertThat(e.getMessage(), equalTo(CrankyCircuitBreakerService.ERROR_MESSAGE));
        }
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    private void testRead(BlockFactory factory, int docCount, boolean withIndexSorts) throws IOException {
        var config = new IndexWriterConfig();
        if (withIndexSorts) {
            config.setIndexSort(new Sort(new SortField("f", SortField.Type.STRING)));
        }
        try (Directory directory = newDirectory(); RandomIndexWriter indexWriter = new RandomIndexWriter(random(), directory, config)) {
            for (int i = 0; i < docCount; i++) {
                for (BytesRef v : new BytesRef[] { new BytesRef("a"), new BytesRef("b"), new BytesRef("c"), new BytesRef("d") }) {
                    indexWriter.addDocument(List.of(new SortedDocValuesField("f", v)));
                }
            }
            Map<String, Integer> counts = new HashMap<>();
            var keywordField = new KeywordFieldMapper.KeywordFieldType("f");
            var blockLoader = keywordField.blockLoader(ValuesSourceReaderOperatorTests.blContext());
            var blockFactory = new ComputeBlockLoaderFactory(factory);
            try (IndexReader reader = indexWriter.getReader()) {
                CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
                for (LeafReaderContext ctx : reader.leaves()) {
                    int start = 0;
                    int numDocs = ctx.reader().numDocs();
                    while (start < numDocs) {
                        int end = start + randomIntBetween(1, numDocs - start);
                        BlockLoader.Docs docs = TestBlock.docsUpTo(end);

                        try (
                            var columnAtATimeReader = blockLoader.columnAtATimeReader(ctx).apply(breaker);
                            BlockLoader.Block block = columnAtATimeReader.read(blockFactory, docs, start, false)
                        ) {
                            BytesRefBlock result = (BytesRefBlock) block;
                            BytesRef scratch = new BytesRef();
                            for (int i = 0; i < result.getPositionCount(); i++) {
                                counts.merge(result.getBytesRef(i, scratch).utf8ToString(), 1, (lhs, rhs) -> lhs + rhs);
                            }
                            boolean singleValue = true;
                            BytesRef first = BytesRef.deepCopyOf(result.getBytesRef(0, scratch));
                            for (int i = 1; i < result.getPositionCount(); i++) {
                                if (first.equals(result.getBytesRef(i, scratch)) == false) {
                                    singleValue = false;
                                    break;
                                }
                            }
                            BytesRefVector valuesVector = result.asVector();
                            assertNotNull(valuesVector);
                            assertThat(valuesVector.isConstant(), equalTo(singleValue));
                        }
                        start = end;
                    }
                }
            }
            assertMap(counts, matchesMap().entry("a", docCount).entry("b", docCount).entry("c", docCount).entry("d", docCount));
        }
    }

    public void testAllNull() throws IOException {
        BlockFactory factory = blockFactory();
        int count = 1000;
        try (Directory directory = newDirectory(); RandomIndexWriter indexWriter = new RandomIndexWriter(random(), directory)) {
            for (int i = 0; i < count; i++) {
                for (BytesRef v : new BytesRef[] { new BytesRef("a"), new BytesRef("b"), new BytesRef("c"), new BytesRef("d") }) {
                    indexWriter.addDocument(List.of(new SortedDocValuesField("f", v)));
                }
            }
            try (IndexReader reader = indexWriter.getReader()) {
                for (LeafReaderContext ctx : reader.leaves()) {
                    SortedDocValues docValues = ctx.reader().getSortedDocValues("f");
                    try (var builder = new SingletonOrdinalsBuilder(factory, docValues, ctx.reader().numDocs(), false)) {
                        for (int i = 0; i < ctx.reader().maxDoc(); i++) {
                            if (ctx.reader().getLiveDocs() == null || ctx.reader().getLiveDocs().get(i)) {
                                assertThat(docValues.advanceExact(i), equalTo(true));
                                builder.appendNull();
                            }
                        }
                        try (BytesRefBlock built = builder.build()) {
                            assertThat(built.elementType(), equalTo(ElementType.BYTES_REF));
                            assertThat(built.getPositionCount(), equalTo(ctx.reader().numDocs()));
                            for (int p = 0; p < built.getPositionCount(); p++) {
                                assertThat(built.isNull(p), equalTo(true));
                            }
                            assertThat(built.areAllValuesNull(), equalTo(true));
                        }
                    }
                }
            }
        }
    }

    public void testEmitOrdinalForHighCardinality() throws IOException {
        BlockFactory factory = blockFactory();
        int numOrds = between(50, 100);
        try (Directory directory = newDirectory(); IndexWriter indexWriter = new IndexWriter(directory, new IndexWriterConfig())) {
            for (int o = 0; o < numOrds; o++) {
                int docPerOrds = between(10, 15);
                for (int d = 0; d < docPerOrds; d++) {
                    indexWriter.addDocument(List.of(new SortedDocValuesField("f", new BytesRef("value-" + o))));
                }
            }
            try (IndexReader reader = DirectoryReader.open(indexWriter)) {
                assertThat(reader.leaves(), hasSize(1));
                for (LeafReaderContext ctx : reader.leaves()) {
                    int batchSize = between(40, 100);
                    int[] rowOrds = new int[batchSize];
                    Arrays.fill(rowOrds, random().nextInt(numOrds));
                    SortedDocValues terms = ctx.reader().getSortedDocValues("f");
                    try (var builder = new SingletonOrdinalsBuilder(factory, terms, batchSize, randomBoolean())) {
                        for (int ord : rowOrds) {
                            appendOrd(builder, ord);
                        }
                        try (BytesRefBlock actual = builder.build(); BytesRefBlock expected = buildExpectedBlock(factory, terms, rowOrds)) {
                            assertThat(actual, equalTo(expected));
                            assertNotNull(actual.asOrdinals());
                        }
                    }
                }
            }
        }
    }

    public void testPooledArrays() throws IOException {
        BlockFactory parent = blockFactory();
        LocalCircuitBreaker local = new LocalCircuitBreaker(parent.breaker(), 0, 0);
        BlockFactory factory = parent.newChildFactory(local);
        int numOrds = between(2, 1000);
        try (Directory directory = newDirectory(); IndexWriter indexWriter = new IndexWriter(directory, new IndexWriterConfig())) {
            for (int o = 0; o < numOrds; o++) {
                indexWriter.addDocument(List.of(new SortedDocValuesField("f", new BytesRef("value-" + o))));
            }
            try (IndexReader reader = DirectoryReader.open(indexWriter)) {
                assertThat(reader.leaves(), hasSize(1));
                LeafReaderContext ctx = reader.leaves().get(0);
                for (int count : new int[] { 8000, 3000, 5000 }) {
                    boolean isDense = randomBoolean();
                    int[] rowOrds = new int[count];
                    SortedDocValues terms = ctx.reader().getSortedDocValues("f");
                    try (var builder = new SingletonOrdinalsBuilder(factory, terms, count, isDense)) {
                        for (int i = 0; i < count; i++) {
                            if (isDense == false && randomBoolean()) {
                                rowOrds[i] = -1;
                                builder.appendNull();
                            } else {
                                rowOrds[i] = random().nextInt(numOrds);
                                builder.appendOrd(rowOrds[i]);
                            }
                        }
                        try (BytesRefBlock actual = builder.build(); BytesRefBlock expected = buildExpectedBlock(factory, terms, rowOrds)) {
                            assertThat(actual.getPositionCount(), equalTo(count));
                            assertThat(actual, equalTo(expected));
                            long distinct = Arrays.stream(rowOrds).filter(ord -> ord != -1).distinct().count();
                            boolean expectOrdinals = OrdinalBytesRefBlock.isDense(expected.getTotalValueCount(), distinct);
                            assertThat(actual.asOrdinals() != null, equalTo(expectOrdinals));
                        }
                    }
                }
            }
        }
        local.close();
        assertThat(parent.breaker().getUsed(), equalTo(0L));
    }

    public void testEmitOrdinalForSparseOrdinals() throws IOException {
        BlockFactory parent = blockFactory();
        LocalCircuitBreaker local = new LocalCircuitBreaker(parent.breaker(), 0, 0);
        testSparseOrdinals(parent.newChildFactory(local), between(2, 50));
        local.close();
        assertThat(parent.breaker().getUsed(), equalTo(0L));
    }

    public void testSparseOrdinalsWithCranky() {
        testWithCrankyBlockFactory(factory -> {
            try {
                testSparseOrdinals(factory, randomBoolean() ? between(2, 50) : between(3000, 5000));
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            assertThat(factory.breaker().getUsed(), equalTo(0L));
        });
    }

    public void testRegularBlockForManyDistinctOrdinals() throws IOException {
        testSparseOrdinals(blockFactory(), between(3000, 5000));
    }

    public void testBranchlessSearch() {
        for (int iter = 0; iter < 100; iter++) {
            int size = randomBoolean() ? between(1, 16) : between(17, 10_000);
            int[] sorted = new int[size + between(0, 8)];
            Arrays.fill(sorted, randomInt());
            int ord = between(0, 100);
            for (int i = 0; i < size; i++) {
                sorted[i] = ord;
                ord += between(1, 1000);
            }
            for (int i = 0; i < size; i++) {
                int key = sorted[i];
                assertThat(
                    SingletonOrdinalsBuilder.branchlessSearch(sorted, size, key),
                    equalTo(Arrays.binarySearch(sorted, 0, size, key))
                );
            }
        }
    }

    public void testDictionarySizingWithVariableLengthTerms() throws IOException {
        try (Directory directory = newDirectory(); IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig())) {
            for (int i = 0; i <= 100; i++) {
                // One shorter term forces an offsets array alongside the string bytes.
                byte[] term = new byte[i == 1 ? 19 : 20];
                term[0] = (byte) i;
                writer.addDocument(List.of(new SortedDocValuesField("f", new BytesRef(term))));
            }
            try (IndexReader reader = DirectoryReader.open(writer)) {
                SortedDocValues terms = reader.leaves().getFirst().reader().getSortedDocValues("f");
                // The gap pushes the range over the density threshold, exercising the runs path.
                for (int lastOrd : new int[] { 99, 100 }) {
                    try (var builder = new SingletonOrdinalsBuilder(blockFactory(), terms, 200, true)) {
                        for (int ord = 0; ord < 99; ord++) {
                            builder.appendOrds(ord, 2);
                        }
                        builder.appendOrds(lastOrd, 2);
                        assertThat(builder.shouldUseRangeOrdinals(), equalTo(lastOrd == 99));
                        try (BytesRefBlock block = builder.build()) {
                            BytesRefVector dictionary = block.asOrdinals().getDictionaryVector();
                            assertThat(dictionary.getPositionCount(), equalTo(100));
                            // 2,000 bytes of capacity and 101 integer offsets leave room for headers under 4 KiB.
                            assertThat(dictionary.ramBytesUsed(), lessThan(ByteSizeValue.ofKb(4).getBytes()));
                        }
                    }
                }
            }
        }
    }

    public void testSparseOrdinalDensityBoundaries() throws IOException {
        try (Directory directory = newDirectory(); IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig())) {
            for (int i = 0; i < 20; i++) {
                writer.addDocument(List.of(new SortedDocValuesField("f", new BytesRef("value-" + i))));
            }
            try (IndexReader reader = DirectoryReader.open(writer)) {
                SortedDocValues terms = reader.leaves().get(0).reader().getSortedDocValues("f");
                // A single repeated term exercises the range check. Two or more force the sparse path.
                assertFalse(buildsOrdinalBlock(terms, 9, 1));
                assertTrue(buildsOrdinalBlock(terms, 10, 1));
                assertFalse(buildsOrdinalBlock(terms, 2, 2));
                assertFalse(buildsOrdinalBlock(terms, 9, 2));
                assertTrue(buildsOrdinalBlock(terms, 10, 5));
                assertFalse(buildsOrdinalBlock(terms, 10, 6));
                assertFalse(buildsOrdinalBlock(terms, 10, 10));
                assertFalse(buildsOrdinalBlock(terms, 11, 11));
                assertTrue(buildsOrdinalBlock(terms, 20, 10));
                assertFalse(buildsOrdinalBlock(terms, 20, 11));
            }
        }
    }

    private boolean buildsOrdinalBlock(SortedDocValues terms, int valueCount, int distinctCount) {
        // Start with the two extremes to force the sparse path even with only two distinct terms.
        int[] ords = { 0, 19, 1, 2, 3, 4, 5, 6, 7, 8, 9 };
        try (var builder = new SingletonOrdinalsBuilder(blockFactory(), terms, 20, false)) {
            for (int i = 0; i < valueCount; i++) {
                builder.appendOrd(ords[i % distinctCount]);
            }
            for (int i = valueCount; i < 20; i++) {
                builder.appendNull();
            }
            try (BytesRefBlock block = builder.build()) {
                assertThat(block.getTotalValueCount(), equalTo(valueCount));
                if (valueCount == block.getPositionCount() && block.asOrdinals() != null) {
                    // With no nulls, the block owns the original array even before the builder closes.
                    assertThat(block.blockFactory().breaker().getUsed(), equalTo(block.ramBytesUsed()));
                }
                return block.asOrdinals() != null;
            }
        }
    }

    private void testSparseOrdinals(BlockFactory factory, int maxTermsPerPage) throws IOException {
        int numOrds = between(10_000, 20_000);
        try (Directory directory = newDirectory(); IndexWriter indexWriter = new IndexWriter(directory, new IndexWriterConfig())) {
            for (int o = 0; o < numOrds; o++) {
                indexWriter.addDocument(List.of(new SortedDocValuesField("f", new BytesRef("value-" + o))));
            }
            try (IndexReader reader = DirectoryReader.open(indexWriter)) {
                assertThat(reader.leaves(), hasSize(1));
                LeafReaderContext ctx = reader.leaves().get(0);
                for (int count : new int[] { 4000, 1000, 2500 }) {
                    // The first and last ordinals keep the range too wide for buildOrdinalFromRange.
                    int[] pageOrds = new int[maxTermsPerPage];
                    pageOrds[0] = 0;
                    pageOrds[1] = numOrds - 1;
                    for (int i = 2; i < pageOrds.length; i++) {
                        pageOrds[i] = random().nextInt(numOrds);
                    }
                    boolean isDense = randomBoolean();
                    double nullRate = isDense ? 0 : randomDoubleBetween(0.01, 0.5, true);
                    boolean runs = randomBoolean();
                    int[] rowOrds = new int[count];
                    int values = 0;
                    for (int i = 0; i < count; i++) {
                        if (random().nextDouble() < nullRate) {
                            rowOrds[i] = -1;
                        } else {
                            rowOrds[i] = pageOrds[values < 2 ? values
                                : runs ? i * pageOrds.length / count
                                : random().nextInt(pageOrds.length)];
                            values++;
                        }
                    }
                    if (randomBoolean()) {
                        // sorted by ordinal
                        int[] sorted = Arrays.stream(rowOrds).filter(o -> o != -1).sorted().toArray();
                        for (int i = 0, v = 0; i < count; i++) {
                            if (rowOrds[i] != -1) {
                                rowOrds[i] = sorted[v++];
                            }
                        }
                    }
                    Set<Integer> distinct = new HashSet<>();
                    SortedDocValues terms = ctx.reader().getSortedDocValues("f");
                    try (var builder = new SingletonOrdinalsBuilder(factory, terms, count, isDense)) {
                        for (int ord : rowOrds) {
                            if (ord == -1) {
                                builder.appendNull();
                            } else {
                                appendOrd(builder, ord);
                                distinct.add(ord);
                            }
                        }
                        assertThat(builder.shouldUseRangeOrdinals(), equalTo(false));
                        try (BytesRefBlock actual = builder.build(); BytesRefBlock expected = buildExpectedBlock(factory, terms, rowOrds)) {
                            assertThat(actual.getPositionCount(), equalTo(count));
                            assertThat(actual, equalTo(expected));
                            assertNull(expected.asOrdinals());
                            if (OrdinalBytesRefBlock.isDense(values, distinct.size())) {
                                OrdinalBytesRefBlock ordinals = actual.asOrdinals();
                                assertNotNull(ordinals);
                                assertTrue(ordinals.isDense());
                                assertThat(ordinals.getDictionaryVector().getPositionCount(), equalTo(distinct.size()));
                            } else {
                                assertNull(actual.asOrdinals());
                            }
                        }
                    }
                }
            }
        }
    }

    private void appendOrd(SingletonOrdinalsBuilder builder, int ord) {
        if (randomBoolean()) {
            builder.appendOrd(ord);
        } else if (randomBoolean()) {
            int prefix = between(0, 2);
            int suffix = between(0, 2);
            int[] ords = new int[prefix + 1 + suffix];
            ords[prefix] = ord;
            builder.appendOrds(ords, prefix, 1, ord, ord);
        } else {
            builder.appendOrds(ord, 1);
        }
    }

    public void testEmitConstantBlocks() throws IOException {
        var config = new IndexWriterConfig();
        config.setIndexSort(new Sort(new SortField("f", SortField.Type.STRING)));
        int totalDocs = between(100, 1000);
        var values = new BytesRef[] { new BytesRef("a"), new BytesRef("b"), new BytesRef("c"), new BytesRef("d") };
        int[] counts = new int[4];
        try (var directory = newDirectory(); var indexWriter = new IndexWriter(directory, config)) {
            for (int i = 0; i < totalDocs; i++) {
                int valueIndex = randomIntBetween(0, values.length - 1);
                counts[valueIndex]++;
                indexWriter.addDocument(List.of(new SortedDocValuesField("f", values[valueIndex])));
            }
            final int[] starts = new int[values.length + 1];
            for (int i = 0; i < values.length; i++) {
                starts[i + 1] = starts[i] + counts[i];
            }
            var keywordField = new KeywordFieldMapper.KeywordFieldType("f");
            var blockLoader = keywordField.blockLoader(ValuesSourceReaderOperatorTests.blContext());
            var blockFactory = new ComputeBlockLoaderFactory(blockFactory());
            try (IndexReader reader = DirectoryReader.open(indexWriter)) {
                CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
                for (LeafReaderContext ctx : reader.leaves()) {
                    int start = 0;
                    int numDocs = ctx.reader().numDocs();
                    while (start < numDocs) {
                        int end = start + randomIntBetween(1, numDocs - start);
                        BlockLoader.Docs docs = TestBlock.docsUpTo(end);
                        try (
                            var columnAtATimeReader = blockLoader.columnAtATimeReader(ctx).apply(breaker);
                            BlockLoader.Block block = columnAtATimeReader.read(blockFactory, docs, start, false)
                        ) {
                            BytesRefBlock result = (BytesRefBlock) block;
                            assertNotNull(result.asVector());
                            boolean enclosedInSingleRange = false;
                            for (int i = 0; i < starts.length - 1; i++) {
                                if (starts[i] <= start && end <= starts[i + 1]) {
                                    enclosedInSingleRange = true;
                                    break;
                                }
                            }
                            assertThat(result.asVector().isConstant(), equalTo(enclosedInSingleRange));
                        }
                        start = end;
                    }
                }
            }
        }
    }

    private static BytesRefBlock buildExpectedBlock(BlockFactory factory, SortedDocValues terms, int[] ords) throws IOException {
        try (BytesRefBlock.Builder builder = factory.newBytesRefBlockBuilder(ords.length)) {
            for (int ord : ords) {
                if (ord == -1) {
                    builder.appendNull();
                } else {
                    builder.appendBytesRef(terms.lookupOrd(ord));
                }
            }
            return builder.build();
        }
    }
}
