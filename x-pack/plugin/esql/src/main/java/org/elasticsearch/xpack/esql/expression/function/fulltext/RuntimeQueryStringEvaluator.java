/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.fulltext;

import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.index.memory.MemoryIndex;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Warnings;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.core.tree.Source;

import java.io.IOException;
import java.util.List;

/**
 * Whether a query matches each row, where a row is one document with a field per column. All values of a column form that
 * field's values, so the terms of a query can match across values, while the position gap of its analyzer keeps phrases within
 * one value.
 */
final class RuntimeQueryStringEvaluator implements ExpressionEvaluator {
    private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(RuntimeQueryStringEvaluator.class);

    private final Source source;
    private final List<String> fields;
    private final ExpressionEvaluator[] columns;
    private final List<Analyzer> analyzers;
    private final Query query;
    private final DriverContext driverContext;
    private final MemoryIndex memoryIndex = new MemoryIndex();
    private BytesRef scratch = new BytesRef();
    private Warnings warnings;

    private RuntimeQueryStringEvaluator(
        Source source,
        List<String> fields,
        ExpressionEvaluator[] columns,
        List<Analyzer> analyzers,
        Query query,
        DriverContext driverContext
    ) {
        this.source = source;
        this.fields = fields;
        this.columns = columns;
        this.analyzers = analyzers;
        this.query = query;
        this.driverContext = driverContext;
    }

    @Override
    public Block eval(Page page) {
        BytesRefBlock[] values = new BytesRefBlock[columns.length];
        try {
            for (int c = 0; c < columns.length; c++) {
                values[c] = (BytesRefBlock) columns[c].eval(page);
            }
            return eval(page.getPositionCount(), values);
        } finally {
            Releasables.closeExpectNoException(values);
        }
    }

    private BooleanBlock eval(int positionCount, BytesRefBlock[] values) {
        try (BooleanBlock.Builder result = driverContext.blockFactory().newBooleanBlockBuilder(positionCount)) {
            for (int p = 0; p < positionCount; p++) {
                try {
                    result.appendBoolean(matches(p, values));
                } catch (IOException e) {
                    warnings().registerException(e);
                    result.appendNull();
                }
            }
            return result.build();
        }
    }

    private boolean matches(int position, BytesRefBlock[] values) throws IOException {
        memoryIndex.reset();
        for (int c = 0; c < values.length; c++) {
            BytesRefBlock column = values[c];
            int valueCount = column.getValueCount(position);
            int first = column.getFirstValueIndex(position);
            for (int v = 0; v < valueCount; v++) {
                scratch = column.getBytesRef(first + v, scratch);
                memoryIndex.addField(fields.get(c), scratch.utf8ToString(), analyzers.get(c));
            }
        }
        IndexSearcher searcher = memoryIndex.createSearcher();
        return searcher.search(query, 1).scoreDocs.length > 0;
    }

    @Override
    public long baseRamBytesUsed() {
        long baseRamBytesUsed = BASE_RAM_BYTES_USED;
        for (ExpressionEvaluator column : columns) {
            baseRamBytesUsed += column.baseRamBytesUsed();
        }
        return baseRamBytesUsed;
    }

    @Override
    public String toString() {
        return "RuntimeQueryStringEvaluator[fields=" + fields + ", query=" + query + "]";
    }

    @Override
    public void close() {
        Releasables.closeExpectNoException(columns);
    }

    private Warnings warnings() {
        if (warnings == null) {
            warnings = driverContext.createWarnings(source);
        }
        return warnings;
    }

    record Factory(Source source, List<String> fields, List<ExpressionEvaluator.Factory> columns, List<Analyzer> analyzers, Query query)
        implements
            ExpressionEvaluator.Factory {

        @Override
        public ExpressionEvaluator get(DriverContext context) {
            ExpressionEvaluator[] evaluators = new ExpressionEvaluator[columns.size()];
            boolean success = false;
            try {
                for (int c = 0; c < evaluators.length; c++) {
                    evaluators[c] = columns.get(c).get(context);
                }
                RuntimeQueryStringEvaluator result = new RuntimeQueryStringEvaluator(source, fields, evaluators, analyzers, query, context);
                success = true;
                return result;
            } finally {
                if (success == false) {
                    Releasables.closeExpectNoException(evaluators);
                }
            }
        }

        @Override
        public String toString() {
            return "RuntimeQueryStringEvaluator[fields=" + fields + ", query=" + query + "]";
        }
    }
}
