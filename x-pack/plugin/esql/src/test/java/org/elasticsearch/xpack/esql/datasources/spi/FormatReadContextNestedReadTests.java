/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.util.List;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.sameInstance;

/**
 * What a read description carries for its {@link NestedRead}s: the reads themselves, through every copy, and nothing
 * else changed, since a nested read keeps the rows the file's rows.
 */
public class FormatReadContextNestedReadTests extends ESTestCase {

    private static final NestedRead ITEMS = new NestedRead("items", List.of(new NestedRead.Leaf("sku", DataType.KEYWORD)));
    private static final NestedRead TAGS = new NestedRead("tags", List.of());

    public void testNoNestedReadsByDefault() {
        assertThat(FormatReadContext.of(List.of("id"), 10).nestedReads(), empty());
        assertThat(FormatReadContext.builder().batchSize(10).nestedReads(null).build().nestedReads(), empty());
        RangeReadContext range = new RangeReadContext(List.of("id"), 10, 0, 100, List.of(), ErrorPolicy.STRICT);
        assertThat(range.nestedReads(), empty());
    }

    /** The reads survive every copy of the description, in order. */
    public void testNestedReadsCarriedThroughCopies() {
        FormatReadContext context = FormatReadContext.builder().batchSize(10).nestedReads(List.of(ITEMS, TAGS)).build();
        assertThat(context.nestedReads(), equalTo(List.of(ITEMS, TAGS)));
        assertThat(context.withRowLimit(5).nestedReads(), equalTo(List.of(ITEMS, TAGS)));
        assertThat(context.withErrorPolicy(ErrorPolicy.STRICT).nestedReads(), equalTo(List.of(ITEMS, TAGS)));
        assertThat(context.withSplit(false, true).nestedReads(), equalTo(List.of(ITEMS, TAGS)));

        RangeReadContext range = rangeContext(List.of("id"), List.of(TAGS, ITEMS));
        assertThat(range.nestedReads(), equalTo(List.of(TAGS, ITEMS)));
    }

    /**
     * Rows stay the file's rows, so a nested read changes nothing else the description asks for: statistics are harvested
     * as asked, and a row position may be projected beside it.
     */
    public void testNestedReadLeavesStatisticsAndRowPositionsAlone() {
        StripeStatsSink sink = (location, identity, ordinal, start, end, atStart, atEnd, eof, statistics) -> {};
        List<String> withPosition = List.of("id", ColumnExtractor.ROW_POSITION_COLUMN);
        FormatReadContext context = FormatReadContext.builder()
            .projectedColumns(withPosition)
            .batchSize(10)
            .statsColumnScope(StripeColumnScope.ALL)
            .statsStripeSink(sink)
            .nestedReads(List.of(ITEMS))
            .build();
        assertThat(context.statsColumnScope(), equalTo(StripeColumnScope.ALL));
        assertThat(context.statsStripeSink(), sameInstance(sink));
        assertThat(context.projectedColumns(), equalTo(withPosition));
        assertThat(rangeContext(withPosition, List.of(ITEMS)).projectedColumns(), equalTo(withPosition));
    }

    /** Two reads of one collection would add blocks nothing can tell apart; both descriptions refuse them. */
    public void testCollectionReadTwiceRefused() {
        NestedRead other = new NestedRead("items", List.of(new NestedRead.Leaf("qty", DataType.INTEGER)));
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> FormatReadContext.builder().batchSize(10).nestedReads(List.of(ITEMS, other)).build()
        );
        assertThat(e.getMessage(), containsString("collection [items] is read twice"));
        e = expectThrows(IllegalArgumentException.class, () -> rangeContext(List.of("id"), List.of(ITEMS, other)));
        assertThat(e.getMessage(), containsString("collection [items] is read twice"));
    }

    /** A read must name its collection and every leaf once; its blocks are the element counts and two per leaf. */
    public void testNestedReadValidation() {
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> new NestedRead("", List.of()));
        assertThat(e.getMessage(), containsString("needs the path of the collection"));
        e = expectThrows(IllegalArgumentException.class, () -> new NestedRead("items", List.of(new NestedRead.Leaf("", DataType.LONG))));
        assertThat(e.getMessage(), containsString("a leaf of [items] needs a name"));
        NestedRead.Leaf sku = new NestedRead.Leaf("sku", DataType.KEYWORD);
        e = expectThrows(IllegalArgumentException.class, () -> new NestedRead("items", List.of(sku, sku)));
        assertThat(e.getMessage(), containsString("leaf [sku] of [items] is requested twice"));

        assertThat(TAGS.blocks(), equalTo(1));
        assertThat(ITEMS.blocks(), equalTo(3));
        assertThat(NestedRead.blocks(List.of(ITEMS, TAGS)), equalTo(4));
        assertThat(NestedRead.blocks(List.of()), equalTo(0));
    }

    /** A reader that does not say it honours a nested read does not, so only one that overrides the default may get one. */
    public void testReaderDoesNotSupportNestedReadUnlessItSaysSo() throws Exception {
        try (FormatReader reader = new MinimalReader()) {
            assertFalse(reader.supportsNestedRead());
        }
    }

    private static RangeReadContext rangeContext(List<String> projected, List<NestedRead> reads) {
        return new RangeReadContext(projected, 10, 0, 100, List.of(), ErrorPolicy.STRICT, null, FormatReader.NO_LIMIT, null, null, reads);
    }

    /** A reader with nothing but the methods every reader must have. */
    private static class MinimalReader implements NoConfigFormatReader {
        @Override
        public SourceMetadata metadata(StorageObject object) {
            throw new UnsupportedOperationException();
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
            throw new UnsupportedOperationException();
        }

        @Override
        public String formatName() {
            return "minimal";
        }

        @Override
        public List<String> fileExtensions() {
            return List.of();
        }

        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        @Override
        public void close() {}
    }
}
