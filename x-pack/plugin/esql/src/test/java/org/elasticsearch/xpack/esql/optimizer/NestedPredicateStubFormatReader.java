/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer;

import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.datasources.FormatReaderRegistry;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.NoConfigFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;

import java.util.ArrayList;
import java.util.List;

/**
 * A planning-only {@code parquet} reader that accepts {@link NestedPredicate} filters, and the same under {@code NOT}, as exact
 * pushes, and accepts {@link NestedPredicate} computed columns. It cannot read data. The real reader lives in a plugin that the
 * ES|QL tests cannot depend on, and these tests only look at the plans.
 */
public class NestedPredicateStubFormatReader implements NoConfigFormatReader {
    private final List<Expression> offered;

    public NestedPredicateStubFormatReader(List<Expression> offered) {
        this.offered = offered;
    }

    public static FormatReaderRegistry registry(List<Expression> offered) {
        FormatReaderRegistry registry = new FormatReaderRegistry(null);
        NestedPredicateStubFormatReader parquet = new NestedPredicateStubFormatReader(offered);
        registry.registerLazy("parquet", (settings, blockFactory) -> parquet, null, null);
        return registry;
    }

    @Override
    public FilterPushdownSupport filterPushdownSupport() {
        return new FilterPushdownSupport() {
            @Override
            public PushdownResult pushFilters(List<Expression> filters) {
                return pushFilters(filters, List.of());
            }

            @Override
            public PushdownResult pushFilters(List<Expression> filters, List<Alias> columns) {
                offered.addAll(filters);
                offered.addAll(columns);
                List<Expression> pushed = new ArrayList<>(
                    filters.stream()
                        .filter(f -> f instanceof NestedPredicate || f instanceof Not not && not.field() instanceof NestedPredicate)
                        .toList()
                );
                List<Expression> remainder = filters.stream().filter(f -> pushed.contains(f) == false).toList();
                pushed.addAll(columns);
                return pushed.isEmpty()
                    ? FilterPushdownSupport.PushdownResult.none(filters)
                    : new FilterPushdownSupport.PushdownResult("stub-nested-filter", pushed, remainder);
            }
        };
    }

    @Override
    public boolean dropsRowsUnderPushedFilter() {
        return true;
    }

    @Override
    public RowPositionStrategy rowPositionStrategy() {
        return PassThroughRowPositionStrategy.INSTANCE;
    }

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
        return "parquet";
    }

    @Override
    public List<String> fileExtensions() {
        return List.of(".parquet");
    }

    @Override
    public void close() {}
}
