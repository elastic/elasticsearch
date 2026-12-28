/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DocBlock;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.IndexedByShardIdFromSingleton;
import org.elasticsearch.compute.lucene.query.DataPartitioning;
import org.elasticsearch.compute.lucene.query.LuceneOperator;
import org.elasticsearch.compute.lucene.query.LuceneSliceQueue;
import org.elasticsearch.compute.lucene.query.LuceneSourceOperator;
import org.elasticsearch.compute.lucene.query.LuceneSourceOperatorTests;
import org.elasticsearch.compute.lucene.read.ValuesSourceReaderOperator;
import org.elasticsearch.compute.lucene.read.ValuesSourceReaderOperatorTests;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.querydsl.query.QueryWarnings;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.compute.test.TestDriverFactory;
import org.elasticsearch.compute.test.TestDriverRunner;
import org.elasticsearch.compute.test.TestResultPageSinkOperator;
import org.elasticsearch.index.mapper.KeywordFieldMapper;
import org.elasticsearch.index.mapper.NumberFieldMapper;
import org.elasticsearch.index.mapper.SourceLoader;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;

/**
 * {@link ReaderDocColumns} loads a column for chosen docs of one segment through the engine's own
 * {@link ValuesSourceReaderOperator}, so what it returns is what a field extraction would load for the same docs.
 */
public class ReaderDocColumnsTests extends ComputeTestCase {
    private BlockFactory factory;
    private SourcePassFixture index;
    private DriverContext driverContext;

    @Before
    public void buildIndex() throws IOException {
        factory = blockFactory();
        index = new SourcePassFixture();
        driverContext = new DriverContext(nonBreakingBigArrays(), factory, null);
    }

    @After
    public void closeIndex() throws IOException {
        index.close();
    }

    public void testItLoadsTheRequestedDocsOfEverySegment() throws IOException {
        try (ReaderDocColumns columns = columns("price", "quantity")) {
            for (LeafReaderContext leaf : index.reader.leaves()) {
                int[] docs = sortedSample(leaf.reader().maxDoc());
                try (LongBlock prices = (LongBlock) columns.load("price", leaf, docs)) {
                    assertThat(prices.getPositionCount(), equalTo(docs.length));
                    for (int position = 0; position < docs.length; position++) {
                        Long expected = index.price[leaf.docBase + docs[position]];
                        assertThat(prices.isNull(position), is(expected == null));
                        if (expected != null) {
                            assertThat(prices.getLong(prices.getFirstValueIndex(position)), equalTo(expected));
                        }
                    }
                }
            }
        }
    }

    public void testEachFieldLoadsItsOwnValues() throws IOException {
        LeafReaderContext leaf = index.reader.leaves().get(1);
        int[] docs = sortedSample(leaf.reader().maxDoc());
        try (ReaderDocColumns columns = columns("price", "quantity")) {
            try (
                LongBlock quantities = (LongBlock) columns.load("quantity", leaf, docs);
                LongBlock prices = (LongBlock) columns.load("price", leaf, docs)
            ) {
                for (int position = 0; position < docs.length; position++) {
                    long expected = index.quantity[leaf.docBase + docs[position]];
                    assertThat(quantities.getLong(quantities.getFirstValueIndex(position)), equalTo(expected));
                    assertThat(prices.isNull(position), is(index.price[leaf.docBase + docs[position]] == null));
                }
            }
        }
    }

    public void testTheSameReaderServesWindowAfterWindow() throws IOException {
        LeafReaderContext leaf = index.reader.leaves().get(0);
        try (ReaderDocColumns columns = columns("quantity")) {
            for (int window = 0; window < 4; window++) {
                int[] docs = sortedSample(leaf.reader().maxDoc());
                try (LongBlock quantities = (LongBlock) columns.load("quantity", leaf, docs)) {
                    for (int position = 0; position < docs.length; position++) {
                        long expected = index.quantity[leaf.docBase + docs[position]];
                        assertThat(quantities.getLong(quantities.getFirstValueIndex(position)), equalTo(expected));
                    }
                }
            }
        }
    }

    public void testItHandsOverTheDocIdsOfItsShardAndTheSegment() throws IOException {
        LeafReaderContext leaf = index.reader.leaves().get(1);
        int[] docs = sortedSample(leaf.reader().maxDoc());
        try (
            ReaderDocColumns columns = new ReaderDocColumns(driverContext, 3, Map.of());
            DocBlock block = (DocBlock) columns.docs(leaf, docs)
        ) {
            DocVector vector = block.asVector();
            assertThat(vector.getPositionCount(), equalTo(docs.length));
            for (int position = 0; position < docs.length; position++) {
                assertThat(vector.shards().getInt(position), equalTo(3));
                assertThat(vector.segments().getInt(position), equalTo(leaf.ord));
                assertThat(vector.docs().getInt(position), equalTo(docs[position]));
            }
        }
    }

    public void testAKeywordIsLoadedAsOrdinalsWheneverAFieldExtractionLoadsItAsOrdinals() throws IOException {
        KeywordFieldMapper.KeywordFieldType keyword = new KeywordFieldMapper.KeywordFieldType("kw");
        try (Directory directory = newDirectory()) {
            IndexReader reader;
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), directory)) {
                Document doc = new Document();
                for (int i = 0; i < 500; i++) {
                    doc.clear();
                    doc.add(new SortedDocValuesField("kw", new BytesRef("kw=" + i % 7)));
                    writer.addDocument(doc);
                }
                reader = writer.getReader();
            }
            try (reader) {
                Operator.OperatorFactory extraction = ValuesSourceReaderOperatorTests.factory(reader, keyword, ElementType.BYTES_REF);
                List<Page> extracted = new ArrayList<>();
                LuceneSourceOperator.Factory source = new LuceneSourceOperator.Factory(
                    new IndexedByShardIdFromSingleton<>(new LuceneSourceOperatorTests.MockShardContext(reader, 0)),
                    ctx -> List.of(new LuceneSliceQueue.QueryAndTags(Queries.ALL_DOCS_INSTANCE, List.of())),
                    DataPartitioning.SEGMENT,
                    DataPartitioning.AutoStrategy.DEFAULT,
                    LuceneOperator.SMALL_INDEX_BOUNDARY,
                    1,
                    between(16, 128),
                    LuceneOperator.NO_LIMIT,
                    false,
                    () -> 0L,
                    LuceneSliceQueue.MIN_DOCS_PER_SLICE,
                    QueryWarnings.EMIT
                );
                new TestDriverRunner().run(
                    TestDriverFactory.create(
                        driverContext,
                        source.get(driverContext),
                        List.of(extraction.get(driverContext)),
                        new TestResultPageSinkOperator(extracted::add)
                    )
                );
                assertThat(extracted, is(not(empty())));
                int ordinalPages = 0;
                try (ReaderDocColumns columns = new ReaderDocColumns(driverContext, 0, Map.of("kw", extraction))) {
                    for (Page page : extracted) {
                        DocVector docs = ((DocBlock) page.getBlock(0)).asVector();
                        LeafReaderContext leaf = reader.leaves().get(docs.segments().getInt(0));
                        int[] docIds = new int[docs.getPositionCount()];
                        for (int i = 0; i < docIds.length; i++) {
                            docIds[i] = docs.docs().getInt(i);
                        }
                        boolean extractedAsOrdinals = ((BytesRefBlock) page.getBlock(1)).asOrdinals() != null;
                        try (BytesRefBlock loaded = (BytesRefBlock) columns.load("kw", leaf, docIds)) {
                            assertThat(loaded.asOrdinals() != null, equalTo(extractedAsOrdinals));
                        }
                        if (extractedAsOrdinals) {
                            ordinalPages++;
                        }
                        page.releaseBlocks();
                    }
                }
                assertThat(ordinalPages, greaterThan(0));
            }
        }
    }

    public void testAFieldWithoutAReaderIsRejected() throws IOException {
        try (ReaderDocColumns columns = columns("price")) {
            IllegalArgumentException failure = expectThrows(
                IllegalArgumentException.class,
                () -> columns.load("nope", index.reader.leaves().get(0), new int[] { 0 })
            );
            assertThat(failure.getMessage(), equalTo("no reader for field [nope]"));
        }
    }

    public void testATrippedBreakerReleasesEverythingTheLoadHeld() throws IOException {
        LeafReaderContext leaf = index.reader.leaves().get(1);
        int[] docs = sortedSample(leaf.reader().maxDoc());
        int tripped = 0;
        for (long limit : new long[] { 1, 32, 128, 512, 1024, 2048, 4096, 16384 }) {
            BlockFactory limited = blockFactory(ByteSizeValue.ofBytes(limit));
            DriverContext limitedContext = new DriverContext(nonBreakingBigArrays(), limited, null);
            try (ReaderDocColumns columns = columns(limitedContext, "price")) {
                columns.load("price", leaf, docs).close();
            } catch (CircuitBreakingException e) {
                tripped++;
            }
            assertThat("breaker after limit [" + limit + "]", limited.breaker().getUsed(), equalTo(0L));
        }
        assertThat(tripped, greaterThan(0));
    }

    public void testACrankyBreakerNeverLeaksWhileLoading() {
        LeafReaderContext leaf = index.reader.leaves().get(2);
        for (int attempt = 0; attempt < 30; attempt++) {
            int[] docs = sortedSample(leaf.reader().maxDoc());
            testWithCrankyBlockFactory(cranky -> {
                DriverContext crankyContext = new DriverContext(nonBreakingBigArrays(), cranky, null);
                try (ReaderDocColumns columns = columns(crankyContext, "price", "quantity")) {
                    columns.load("quantity", leaf, docs).close();
                    columns.load("price", leaf, docs).close();
                } catch (IOException e) {
                    throw new AssertionError(e);
                }
            });
        }
    }

    private ReaderDocColumns columns(String... fields) {
        return columns(driverContext, fields);
    }

    private ReaderDocColumns columns(DriverContext context, String... fields) {
        Map<String, Operator.OperatorFactory> readers = new HashMap<>();
        for (String field : fields) {
            readers.put(field, reader(index.reader, field));
        }
        return new ReaderDocColumns(context, 0, readers);
    }

    private static Operator.OperatorFactory reader(IndexReader reader, String field) {
        NumberFieldMapper.NumberFieldType type = new NumberFieldMapper.NumberFieldType(field, NumberFieldMapper.NumberType.LONG);
        return new ValuesSourceReaderOperator.Factory(
            ByteSizeValue.ofBytes(Long.MAX_VALUE),
            List.of(new ValuesSourceReaderOperator.FieldInfo(field, ElementType.LONG, false, (ctx, shard) -> {
                assertThat(shard, equalTo(0));
                return ValuesSourceReaderOperator.load(type.blockLoader(ValuesSourceReaderOperatorTests.blContext()));
            })),
            new IndexedByShardIdFromSingleton<>(
                new ValuesSourceReaderOperator.ShardContext(reader, sourcePaths -> SourceLoader.FROM_STORED_SOURCE, 0.2)
            ),
            randomBoolean(),
            0,
            1.0,
            () -> 0L
        );
    }

    private static int[] sortedSample(int maxDoc) {
        TreeSet<Integer> sample = new TreeSet<>();
        int wanted = between(1, Math.min(maxDoc, 64));
        while (sample.size() < wanted) {
            sample.add(randomIntBetween(0, maxDoc - 1));
        }
        List<Integer> docs = new ArrayList<>(sample);
        return docs.stream().mapToInt(Integer::intValue).toArray();
    }
}
