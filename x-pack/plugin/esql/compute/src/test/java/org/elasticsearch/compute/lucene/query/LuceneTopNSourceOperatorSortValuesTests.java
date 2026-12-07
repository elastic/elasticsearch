/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.query;

import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.analysis.MockAnalyzer;
import org.apache.lucene.tests.util.TestUtil;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.common.time.DateUtils;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.DocBlock;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.IndexedByShardIdFromSingleton;
import org.elasticsearch.compute.lucene.ShardContext;
import org.elasticsearch.compute.operator.Driver;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.querydsl.query.QueryWarnings;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.compute.test.TestDriverFactory;
import org.elasticsearch.compute.test.TestDriverRunner;
import org.elasticsearch.compute.test.TestResultPageSinkOperator;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.fielddata.IndexNumericFieldData;
import org.elasticsearch.index.fielddata.plain.SortedNumericIndexFieldData;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.index.mapper.IndexType;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.NumberFieldMapper;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.MultiValueMode;
import org.elasticsearch.search.aggregations.support.CoreValuesSourceType;
import org.elasticsearch.search.sort.FieldSortBuilder;
import org.elasticsearch.search.sort.ScoreSortBuilder;
import org.elasticsearch.search.sort.SortAndFormats;
import org.elasticsearch.search.sort.SortBuilder;
import org.elasticsearch.search.sort.SortOrder;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * Tests that {@link LuceneTopNSourceOperator} copies the values of the sort keys from the collector into blocks: the
 * value of a document that has one, even when it is the sentinel of the missing values, and a null otherwise. The sorts
 * come from the field data of Elasticsearch, so the collector holds the same values and sentinels as in production.
 */
public class LuceneTopNSourceOperatorSortValuesTests extends ComputeTestCase {
    private static final String FIELD = "v";
    /**
     * The first sort key of the tests that read the values of the second one.
     */
    private static final String OTHER_FIELD = "w";

    public void testLongValues() throws IOException {
        assertSortValues(IndexNumericFieldData.NumericType.LONG, IndexVersion.current());
    }

    public void testIntValues() throws IOException {
        assertSortValues(IndexNumericFieldData.NumericType.INT, IndexVersion.current());
    }

    /**
     * A {@code date_nanos} document without a value sorts as {@code 0} at the start of the order, not as the smallest long.
     * {@code 0} is a valid value of the field too. Every order and position of the missing values runs, since each picks
     * the start or the end. The field is the first key, so an ascending sort with the missing values first emits them.
     */
    public void testDateNanosValues() throws IOException {
        for (boolean descending : new boolean[] { false, true }) {
            for (String missing : List.of("_first", "_last")) {
                assertSortValues(IndexNumericFieldData.NumericType.DATE_NANOSECONDS, IndexVersion.current(), descending, missing, false);
            }
        }
    }

    /**
     * Integer fields of the indices created in 9.0 sort as longs, so the collector holds longs for an int block.
     */
    public void testIntValuesSortedAsLongs() throws IOException {
        assertSortValues(IndexNumericFieldData.NumericType.INT, IndexVersions.UPGRADE_TO_LUCENE_10_0_0);
    }

    /**
     * A shard that doesn't map the field sorts every document as missing.
     */
    public void testUnmappedFieldIsNull() throws IOException {
        Long[] values = new Long[between(1, 100)];
        boolean otherKeyFirst = randomBoolean();
        try (Shard shard = new Shard(values, IndexNumericFieldData.NumericType.LONG)) {
            boolean descending = randomBoolean();
            String missing = randomFrom("_first", "_last");
            ShardContext context = shard.context(
                sort(IndexNumericFieldData.NumericType.LONG, IndexVersion.current(), descending, missing, otherKeyFirst),
                false
            );
            Run run = run(
                context,
                values.length,
                sorts(descending, missing, otherKeyFirst),
                false,
                new LuceneTopNSourceOperator.SortValueColumn(otherKeyFirst ? 1 : 0, ElementType.LONG)
            );
            Rows rows = readRows(run.pages(), shard, 1);
            assertThat(rows.emitted().size(), equalTo(values.length));
            assertThat(rows.emitted(), equalTo(rows.expected()));
            assertThat(run.valuesLoaded(), equalTo(0L));
        }
    }

    public void testRejectsSortsWithoutSentinels() throws IOException {
        try (Shard shard = new Shard(new Long[] { 1L }, IndexNumericFieldData.NumericType.LONG)) {
            ShardContext context = shard.context(
                sort(IndexNumericFieldData.NumericType.LONG, IndexVersion.current(), false, "_last", false),
                true
            );
            List<LuceneTopNSourceOperator.SortValueColumn> columns = List.of(
                new LuceneTopNSourceOperator.SortValueColumn(0, ElementType.LONG)
            );
            // A missing value the request picks can be a real value too
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> factory(context, List.of(new FieldSortBuilder(FIELD).missing(42)), 10, false, columns)
            );
            assertThat(e.getMessage(), containsString("can't read the values of sort"));
            e = expectThrows(IllegalArgumentException.class, () -> factory(context, List.of(new ScoreSortBuilder()), 10, true, columns));
            assertThat(e.getMessage(), containsString("can't read the values of sort"));
        }
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> new LuceneTopNSourceOperator.SortValueColumn(0, ElementType.DOUBLE)
        );
        assertThat(e.getMessage(), containsString("can't read sort values into blocks of type [DOUBLE]"));
    }

    /**
     * {@link #assertSortValues(IndexNumericFieldData.NumericType, IndexVersion, boolean, String, boolean)} with a random
     * order, position of the missing values and order of the sort keys.
     */
    private void assertSortValues(IndexNumericFieldData.NumericType numericType, IndexVersion indexVersion) throws IOException {
        assertSortValues(numericType, indexVersion, randomBoolean(), randomFrom("_first", "_last"), randomBoolean());
    }

    /**
     * Sorts random documents, some without a value and some with the smallest and the largest value of the field, which
     * are the missing values of the sorts, and checks that each emitted row carries the value of its document.
     *
     * @param otherKeyFirst whether {@code OTHER_FIELD} is the first sort key and {@code FIELD} the second
     */
    private void assertSortValues(
        IndexNumericFieldData.NumericType numericType,
        IndexVersion indexVersion,
        boolean descending,
        String missing,
        boolean otherKeyFirst
    ) throws IOException {
        Long[] values = new Long[between(1, 300)];
        long min = switch (numericType) {
            case INT -> Integer.MIN_VALUE;
            case LONG -> Long.MIN_VALUE;
            case DATE_NANOSECONDS -> 0L;
            default -> throw new IllegalArgumentException("unexpected type [" + numericType + "]");
        };
        long max = switch (numericType) {
            case INT -> Integer.MAX_VALUE;
            case LONG -> Long.MAX_VALUE;
            case DATE_NANOSECONDS -> DateUtils.MAX_NANOSECOND;
            default -> throw new IllegalArgumentException("unexpected type [" + numericType + "]");
        };
        for (int d = 0; d < values.length; d++) {
            values[d] = switch (between(0, 9)) {
                case 0, 1 -> null;
                case 2 -> min;
                case 3 -> max;
                default -> randomLongBetween(min, max);
            };
        }
        // At least one document without a value, which the top N holds when it sorts by FIELD first with the missing values first
        values[between(0, values.length - 1)] = null;
        boolean needsScore = randomBoolean();
        int limit = between(1, values.length + 10);
        try (Shard shard = new Shard(values, numericType)) {
            ShardContext context = shard.context(sort(numericType, indexVersion, descending, missing, otherKeyFirst), true);
            ElementType elementType = numericType == IndexNumericFieldData.NumericType.INT ? ElementType.INT : ElementType.LONG;
            Run run = run(
                context,
                limit,
                sorts(descending, missing, otherKeyFirst),
                needsScore,
                new LuceneTopNSourceOperator.SortValueColumn(otherKeyFirst ? 1 : 0, elementType)
            );
            // The page is (doc, score, sort values) or (doc, sort values)
            Rows rows = readRows(run.pages(), shard, needsScore ? 2 : 1);
            assertThat(rows.emitted().size(), equalTo(Math.min(limit, values.length)));
            assertThat(rows.emitted(), equalTo(rows.expected()));
            // The source reports the values it emitted, as a ValuesSourceReaderOperator would for the same field
            assertThat(run.valuesLoaded(), equalTo(rows.emitted().stream().filter(Objects::nonNull).count()));
        }
    }

    /**
     * The pages a driver emitted, and the number of values its source reported loading.
     */
    private record Run(List<Page> pages, long valuesLoaded) {}

    private Run run(
        ShardContext context,
        int limit,
        List<SortBuilder<?>> sorts,
        boolean needsScore,
        LuceneTopNSourceOperator.SortValueColumn column
    ) {
        LuceneTopNSourceOperator.Factory factory = factory(context, sorts, limit, needsScore, List.of(column));
        List<Page> results = new CopyOnWriteArrayList<>();
        var blockFactory = blockFactory();
        DriverContext driverContext = new DriverContext(blockFactory.bigArrays(), blockFactory, null);
        SourceOperator source = factory.get(driverContext);
        Driver driver = TestDriverFactory.create(driverContext, source, List.of(), new TestResultPageSinkOperator(results::add));
        new TestDriverRunner().run(driver);
        return new Run(results, source.status().valuesLoaded());
    }

    private LuceneTopNSourceOperator.Factory factory(
        ShardContext context,
        List<SortBuilder<?>> sorts,
        int limit,
        boolean needsScore,
        List<LuceneTopNSourceOperator.SortValueColumn> columns
    ) {
        return new LuceneTopNSourceOperator.Factory(
            new IndexedByShardIdFromSingleton<>(context),
            c -> List.of(new LuceneSliceQueue.QueryAndTags(Queries.ALL_DOCS_INSTANCE, List.of())),
            DataPartitioning.SHARD,
            DataPartitioning.AutoStrategy.DEFAULT,
            1,
            between(1, 50),
            limit,
            sorts,
            randomLongBetween(10, 20),
            needsScore,
            () -> 0L,
            QueryWarnings.EMIT,
            null,
            columns
        );
    }

    /**
     * The values of the emitted rows, from the block at {@code channel}, and the values their documents hold.
     */
    private record Rows(List<Long> emitted, List<Long> expected) {}

    private static Rows readRows(List<Page> pages, Shard shard, int channel) {
        List<Long> emitted = new ArrayList<>();
        List<Long> expected = new ArrayList<>();
        try {
            for (Page page : pages) {
                DocVector docs = page.<DocBlock>getBlock(0).asVector();
                Block block = page.getBlock(channel);
                for (int p = 0; p < page.getPositionCount(); p++) {
                    int doc = shard.reader.leaves().get(docs.segments().getInt(p)).docBase + docs.docs().getInt(p);
                    expected.add(shard.values[doc]);
                    if (block.isNull(p)) {
                        emitted.add(null);
                    } else if (block instanceof IntBlock ints) {
                        emitted.add((long) ints.getInt(ints.getFirstValueIndex(p)));
                    } else {
                        LongBlock longs = (LongBlock) block;
                        emitted.add(longs.getLong(longs.getFirstValueIndex(p)));
                    }
                }
            }
        } finally {
            pages.forEach(Page::releaseBlocks);
        }
        return new Rows(emitted, expected);
    }

    /**
     * The sort the shard builds: {@code OTHER_FIELD} and then {@code FIELD} if {@code otherKeyFirst}, else the reverse.
     * {@code FIELD} sorts as Elasticsearch sorts it for {@code sorts(descending, missing, otherKeyFirst)}.
     */
    private static Sort sort(
        IndexNumericFieldData.NumericType numericType,
        IndexVersion indexVersion,
        boolean descending,
        String missing,
        boolean otherKeyFirst
    ) {
        SortField field = fieldData(FIELD, numericType).sortField(
            false,
            indexVersion,
            missing,
            descending ? MultiValueMode.MAX : MultiValueMode.MIN,
            null,
            descending
        );
        SortField other = fieldData(OTHER_FIELD, IndexNumericFieldData.NumericType.LONG).sortField(
            false,
            IndexVersion.current(),
            "_last",
            MultiValueMode.MIN,
            null,
            false
        );
        return otherKeyFirst ? new Sort(other, field) : new Sort(field, other);
    }

    private static List<SortBuilder<?>> sorts(boolean descending, String missing, boolean otherKeyFirst) {
        FieldSortBuilder field = new FieldSortBuilder(FIELD).order(descending ? SortOrder.DESC : SortOrder.ASC).missing(missing);
        FieldSortBuilder other = new FieldSortBuilder(OTHER_FIELD);
        return otherKeyFirst ? List.of(other, field) : List.of(field, other);
    }

    private static SortedNumericIndexFieldData fieldData(String name, IndexNumericFieldData.NumericType numericType) {
        return new SortedNumericIndexFieldData(name, numericType, CoreValuesSourceType.NUMERIC, null, IndexType.docValuesOnly());
    }

    /**
     * A shard of a few segments whose document {@code d} holds {@code values[d]} in {@code FIELD}, or nothing if it is
     * {@code null}, and a random value in {@code OTHER_FIELD}.
     */
    private static class Shard implements Closeable {
        private final Directory directory = newDirectory();
        private final IndexReader reader;
        private final Long[] values;
        private final IndexNumericFieldData.NumericType numericType;

        Shard(Long[] values, IndexNumericFieldData.NumericType numericType) throws IOException {
            this.values = values;
            this.numericType = numericType;
            IndexWriterConfig config = new IndexWriterConfig(new MockAnalyzer(random())).setCodec(TestUtil.getDefaultCodec())
                .setMergePolicy(NoMergePolicy.INSTANCE);
            int flushEvery = between(1, 50);
            try (IndexWriter writer = new IndexWriter(directory, config)) {
                for (int d = 0; d < values.length; d++) {
                    List<IndexableField> doc = new ArrayList<>();
                    if (values[d] != null) {
                        doc.add(new SortedNumericDocValuesField(FIELD, values[d]));
                    }
                    doc.add(new SortedNumericDocValuesField(OTHER_FIELD, randomLong()));
                    writer.addDocument(doc);
                    if (d % flushEvery == 0) {
                        writer.flush();
                    }
                }
                reader = DirectoryReader.open(writer);
            }
        }

        /**
         * The context of the shard, which sorts by {@code sort}, and maps {@code FIELD} if {@code mapped}.
         */
        ShardContext context(Sort sort, boolean mapped) {
            MappedFieldType fieldType = switch (numericType) {
                case INT -> new NumberFieldMapper.NumberFieldType(FIELD, NumberFieldMapper.NumberType.INTEGER);
                case LONG -> new NumberFieldMapper.NumberFieldType(FIELD, NumberFieldMapper.NumberType.LONG);
                case DATE_NANOSECONDS -> new DateFieldMapper.DateFieldType(FIELD, DateFieldMapper.Resolution.NANOSECONDS);
                default -> throw new IllegalArgumentException("unexpected type [" + numericType + "]");
            };
            return new LuceneSourceOperatorTests.MockShardContext(reader, 0) {
                @Override
                public Optional<SortAndFormats> buildSort(List<SortBuilder<?>> sorts) {
                    DocValueFormat[] formats = new DocValueFormat[sort.getSort().length];
                    Arrays.fill(formats, DocValueFormat.RAW);
                    return Optional.of(new SortAndFormats(sort, formats));
                }

                @Override
                public MappedFieldType fieldType(String name) {
                    return mapped && FIELD.equals(name) ? fieldType : null;
                }
            };
        }

        @Override
        public void close() throws IOException {
            IOUtils.close(reader, directory);
        }
    }
}
