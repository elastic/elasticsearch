/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.FilterOperator;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.evaluator.EvalMapper;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.planner.Layout;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.function.Consumer;

/**
 * Runs a source residual on each page a parquet reader emits. The reader has already applied its native filter.
 * The residual uses the expression evaluator {@code FilterExec} uses, so a null comparison drops the row.
 */
final class SourceResidualPages implements CloseableIterator<Page> {
    static CloseableIterator<Page> wrap(
        CloseableIterator<Page> pages,
        ParquetPushedExpressions pushed,
        List<Attribute> attributes,
        BlockFactory blockFactory,
        int rowLimit,
        @Nullable Consumer<String> warningSink
    ) {
        if (pushed == null || pushed.sourceResidual().isEmpty()) {
            return pages;
        }
        return new SourceResidualPages(pages, pushed.sourceResidual(), attributes, blockFactory, rowLimit, warningSink);
    }

    private final CloseableIterator<Page> pages;
    private final DriverContext driverContext;
    private final FilterOperator filter;
    @Nullable
    private final Consumer<String> warningSink;
    private Page pending;
    private boolean finished;
    private int remaining;

    private SourceResidualPages(
        CloseableIterator<Page> pages,
        List<Expression> residual,
        List<Attribute> attributes,
        BlockFactory blockFactory,
        int rowLimit,
        @Nullable Consumer<String> warningSink
    ) {
        this.pages = pages;
        this.remaining = rowLimit;
        this.warningSink = warningSink;
        Map<String, Attribute> byName = new HashMap<>();
        for (Attribute attribute : attributes) {
            byName.put(attribute.name(), attribute);
        }
        Expression combined = Predicates.combineAnd(residual).transformUp(Attribute.class, attribute -> {
            Attribute onPage = byName.get(attribute.name());
            if (onPage == null) {
                throw new IllegalStateException("parquet residual reads [" + attribute.name() + "] and that column is not on the page");
            }
            return onPage;
        });
        var evaluator = EvalMapper.toEvaluator(FoldContext.small(), combined, new Layout.Builder().append(attributes).build());
        this.driverContext = new DriverContext(blockFactory.bigArrays(), blockFactory, null);
        this.filter = new FilterOperator(evaluator.get(driverContext));
    }

    @Override
    public boolean hasNext() {
        if (pending != null) {
            return true;
        }
        if (finished) {
            return false;
        }
        pending = pull();
        finished = pending == null;
        return pending != null;
    }

    @Override
    public Page next() {
        if (hasNext() == false) {
            throw new NoSuchElementException();
        }
        Page page = pending;
        pending = null;
        return page;
    }

    private Page pull() {
        while (remaining != 0 && pages.hasNext()) {
            Page page = pages.next();
            if (page.getPositionCount() == 0) {
                return page;
            }
            filter.addInput(page);
            Page kept = filter.getOutput();
            if (kept != null) {
                return limited(kept);
            }
        }
        return null;
    }

    /** Cuts {@code kept} to the rows the limit still allows. A remaining of {@link FormatReader#NO_LIMIT} allows them all. */
    private Page limited(Page kept) {
        if (remaining == FormatReader.NO_LIMIT) {
            return kept;
        }
        if (kept.getPositionCount() > remaining) {
            Page cut = kept.slice(0, remaining);
            kept.releaseBlocks();
            kept = cut;
        }
        remaining -= kept.getPositionCount();
        return kept;
    }

    /**
     * Releases the page that was filtered and not taken, and what the residual's evaluator holds. The warnings its evaluation raised
     * go to the read's sink, or to the response headers when the read has none, because this iterator is the only owner of its
     * context and nothing else would report them.
     */
    @Override
    public void close() {
        Page notTaken = pending;
        pending = null;
        try {
            Releasables.closeExpectNoException(notTaken == null ? () -> {} : notTaken::releaseBlocks, filter);
            driverContext.finish();
            for (String warning : driverContext.warnings()) {
                if (warningSink != null) {
                    warningSink.accept(warning);
                } else {
                    HeaderWarning.addWarning("{}", warning);
                }
            }
            Releasables.closeExpectNoException(driverContext.getSnapshot());
        } finally {
            try {
                IOUtils.close(pages);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }
}
