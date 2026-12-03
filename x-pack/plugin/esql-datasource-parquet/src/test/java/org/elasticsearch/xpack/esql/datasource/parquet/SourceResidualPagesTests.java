/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Div;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.NoSuchElementException;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.sameInstance;

/**
 * The residual a parquet source evaluates on the pages its reader emits. It owns the page it has filtered until the caller takes it,
 * and the warnings its evaluation raises belong to the query, not to the iterator.
 */
public class SourceResidualPagesTests extends ESTestCase {
    private CircuitBreaker breaker;
    private BlockFactory blockFactory;
    private final Attribute x = new ReferenceAttribute(Source.EMPTY, "x", DataType.LONG);

    @Before
    public void createBlockFactory() {
        breaker = new LimitedBreaker("test", ByteSizeValue.ofMb(10));
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
    }

    public void testClosingReleasesAPageThatWasFilteredButNotTaken() throws IOException {
        CloseableIterator<Page> wrapped = SourceResidualPages.wrap(
            pages(page(1, 2, 3)),
            new ParquetPushedExpressions(List.of(), List.of(greaterThan(x, 0L))),
            List.of(x),
            blockFactory,
            FormatReader.NO_LIMIT,
            null
        );

        assertThat(wrapped.hasNext(), equalTo(true));
        wrapped.close();

        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testTheWarningsAResidualEvaluationRaisesAreNotDropped() throws IOException {
        Expression divisionByZero = new GreaterThan(
            Source.EMPTY,
            new Div(Source.EMPTY, x, new Literal(Source.EMPTY, 0L, DataType.LONG), DataType.LONG),
            new Literal(Source.EMPTY, 1L, DataType.LONG),
            null
        );
        CloseableIterator<Page> wrapped = SourceResidualPages.wrap(
            pages(page(1, 2, 3)),
            new ParquetPushedExpressions(List.of(), List.of(divisionByZero)),
            List.of(x),
            blockFactory,
            FormatReader.NO_LIMIT,
            null
        );

        while (wrapped.hasNext()) {
            wrapped.next().releaseBlocks();
        }
        wrapped.close();

        assertWarnings(false, List.of(containsString("treating result as null"), containsString("/ by zero")));
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testTheWarningsAResidualEvaluationRaisesGoToTheSinkOfTheRead() throws IOException {
        Expression divisionByZero = new GreaterThan(
            Source.EMPTY,
            new Div(Source.EMPTY, x, new Literal(Source.EMPTY, 0L, DataType.LONG), DataType.LONG),
            new Literal(Source.EMPTY, 1L, DataType.LONG),
            null
        );
        List<String> sunk = new ArrayList<>();
        CloseableIterator<Page> wrapped = SourceResidualPages.wrap(
            pages(page(1, 2, 3)),
            new ParquetPushedExpressions(List.of(), List.of(divisionByZero)),
            List.of(x),
            blockFactory,
            FormatReader.NO_LIMIT,
            sunk::add
        );

        while (wrapped.hasNext()) {
            wrapped.next().releaseBlocks();
        }
        wrapped.close();

        assertThat(sunk.size(), equalTo(2));
        assertThat(sunk.get(0), containsString("treating result as null"));
        assertThat(sunk.get(1), containsString("/ by zero"));
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testAPageWithoutAResidualIsReturnedAsIs() throws IOException {
        CloseableIterator<Page> source = pages(page(1, 2, 3));

        CloseableIterator<Page> wrapped = SourceResidualPages.wrap(
            source,
            new ParquetPushedExpressions(List.of(greaterThan(x, 0L)), List.of()),
            List.of(x),
            blockFactory,
            FormatReader.NO_LIMIT,
            null
        );

        assertThat(wrapped, sameInstance(source));
        wrapped.close();
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testANullComparisonDropsTheRow() throws IOException {
        Page withNull;
        try (LongBlock.Builder builder = blockFactory.newLongBlockBuilder(3)) {
            builder.appendLong(5L).appendNull().appendLong(1L);
            withNull = new Page(builder.build());
        }
        CloseableIterator<Page> wrapped = SourceResidualPages.wrap(
            pages(withNull),
            new ParquetPushedExpressions(List.of(), List.of(greaterThan(x, 2L))),
            List.of(x),
            blockFactory,
            FormatReader.NO_LIMIT,
            null
        );

        assertThat(drain(wrapped), equalTo(List.of(5L)));
        wrapped.close();
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testTheLimitCutsAPageToTheRowsTheResidualKept() throws IOException {
        CloseableIterator<Page> wrapped = SourceResidualPages.wrap(
            pages(page(1, 5, 6, 7), page(8, 9)),
            new ParquetPushedExpressions(List.of(), List.of(greaterThan(x, 2L))),
            List.of(x),
            blockFactory,
            2,
            null
        );

        assertThat(drain(wrapped), equalTo(List.of(5L, 6L)));
        wrapped.close();
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testTheLimitCountsTheRowsOfEveryPageTheResidualKept() throws IOException {
        CloseableIterator<Page> wrapped = SourceResidualPages.wrap(
            pages(page(1, 5), page(2, 2), page(6, 7, 8)),
            new ParquetPushedExpressions(List.of(), List.of(greaterThan(x, 2L))),
            List.of(x),
            blockFactory,
            3,
            null
        );

        assertThat(drain(wrapped), equalTo(List.of(5L, 6L, 7L)));
        wrapped.close();
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testAColumnTheResidualReadsMustBeOnThePage() {
        Attribute y = new ReferenceAttribute(Source.EMPTY, "y", DataType.LONG);

        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> SourceResidualPages.wrap(
                pages(),
                new ParquetPushedExpressions(List.of(), List.of(greaterThan(y, 0L))),
                List.of(x),
                blockFactory,
                FormatReader.NO_LIMIT,
                null
            )
        );

        assertThat(e.getMessage(), containsString("[y]"));
    }

    private List<Long> drain(CloseableIterator<Page> wrapped) {
        List<Long> values = new ArrayList<>();
        while (wrapped.hasNext()) {
            Page page = wrapped.next();
            LongBlock block = page.getBlock(0);
            for (int i = 0; i < block.getPositionCount(); i++) {
                values.add(block.getLong(block.getFirstValueIndex(i)));
            }
            page.releaseBlocks();
        }
        return values;
    }

    private Expression greaterThan(Attribute attribute, long value) {
        return new GreaterThan(Source.EMPTY, attribute, new Literal(Source.EMPTY, value, DataType.LONG), null);
    }

    private Page page(long... values) {
        return new Page(blockFactory.newLongArrayVector(values, values.length).asBlock());
    }

    /** Hands out the pages in order, and on close releases the ones it never handed out. */
    private static CloseableIterator<Page> pages(Page... pages) {
        Deque<Page> remaining = new ArrayDeque<>(List.of(pages));
        return new CloseableIterator<>() {
            @Override
            public boolean hasNext() {
                return remaining.isEmpty() == false;
            }

            @Override
            public Page next() {
                if (remaining.isEmpty()) {
                    throw new NoSuchElementException();
                }
                return remaining.poll();
            }

            @Override
            public void close() {
                remaining.forEach(Page::releaseBlocks);
                remaining.clear();
            }
        };
    }
}
